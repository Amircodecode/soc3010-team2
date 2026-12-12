#define _POSIX_C_SOURCE 200809L

#include "jobs.h"
#include "journal.h"
#include "net.h"
#include "proto.h"
#include "sched.h"

#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/select.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

#define TEAM                2
#define MAX_WORKERS         64
#define MAX_SLOTS           64          /* the largest K a worker may announce */
#define MAX_OUTPUT          (64u << 20) /* 64 MiB: a bigger RESULT body is refused */
#define CANCEL_WAIT_SECONDS 3
#define JOURNAL_PATH        "jobs.log"

/* ---------- log ---------- */

/* One line per event on stdout, always starting with "server: ".
 * flockfile keeps the line whole when several threads log at once. */
static void say(const char *format, ...)
{
    va_list args;

    va_start(args, format);
    flockfile(stdout);
    fputs("server: ", stdout);
    vfprintf(stdout, format, args);
    fputc('\n', stdout);
    funlockfile(stdout);
    va_end(args);
}

/* ---------- workers ---------- */

/*
 * workers_lock protects this array AND every write to a worker's socket,
 * so a RUN from one thread and a CANCEL from another never mix their bytes.
 * Lock order: workers_lock first, then the scheduler or the job table
 * (their functions lock and unlock inside). Never the other way round.
 *
 * finished_cond is signalled whenever a job ends or a worker leaves;
 * a CANCEL of a running job waits on it for the worker's answer.
 */
struct worker {
    int id;     /* 0 = this place is empty; ids start at 1 and never repeat */
    int fd;
    int slots;  /* K from HELLO */
    int busy;   /* how many of the K slots run a job right now */
};

static struct worker workers[MAX_WORKERS];
static int last_worker_id;
static pthread_mutex_t workers_lock = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t finished_cond = PTHREAD_COND_INITIALIZER;

/* Call with workers_lock held. */
static struct worker *find_worker(int id)
{
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (workers[i].id == id)
            return &workers[i];
    }
    return NULL;
}

/* Call with workers_lock held. The first worker with a free slot. */
static struct worker *free_worker(void)
{
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (workers[i].id != 0 && workers[i].busy < workers[i].slots)
            return &workers[i];
    }
    return NULL;
}

/* Returns the new worker's id, or -1 if there is no room. */
static int worker_add(int fd, int slots)
{
    struct worker *place;
    int id = -1;

    pthread_mutex_lock(&workers_lock);
    place = find_worker(0);
    if (place != NULL) {
        id = ++last_worker_id;
        place->id = id;
        place->fd = fd;
        place->slots = slots;
        place->busy = 0;
    }
    pthread_mutex_unlock(&workers_lock);
    return id;
}

static void worker_remove(int id)
{
    struct worker *w;

    pthread_mutex_lock(&workers_lock);
    w = find_worker(id);
    if (w != NULL)
        w->id = 0;
    pthread_cond_broadcast(&finished_cond);
    pthread_mutex_unlock(&workers_lock);
}

/* A RESULT came: one slot of this worker is free again. */
static void worker_slot_freed(int id)
{
    struct worker *w;

    pthread_mutex_lock(&workers_lock);
    w = find_worker(id);
    if (w != NULL && w->busy > 0)
        w->busy--;
    pthread_cond_broadcast(&finished_cond);
    pthread_mutex_unlock(&workers_lock);
}

/* Returns 0, or -1 if the worker is gone or the send failed. */
static int send_to_worker(int id, const char *line)
{
    struct worker *w;
    int result = -1;

    pthread_mutex_lock(&workers_lock);
    w = find_worker(id);
    if (w != NULL)
        result = send_line(w->fd, line);
    pthread_mutex_unlock(&workers_lock);
    return result;
}

/* ---------- dispatch ---------- */

/*
 * Give queued jobs to free worker slots, as many as fit.
 * Called when a job is submitted, when a worker connects and when a
 * worker sends a RESULT: the three moments a job or a slot can appear.
 */
static void dispatch(void)
{
    struct sched_pick pick;
    struct worker *w;
    struct job job;
    char line[PROTO_MAX_LINE];

    pthread_mutex_lock(&workers_lock);
    while ((w = free_worker()) != NULL && sched_next(&pick)) {
        /* The job may have been cancelled after it was queued:
         * then job_change refuses and we simply skip it. */
        if (!job_find(pick.id, &job) ||
            !job_change(pick.id, JOB_QUEUED, JOB_RUNNING, 0, w->id))
            continue;

        say("pick T%d-%d -> worker %d (priority %d, waited %d s, score %d)",
            TEAM, pick.id, w->id, pick.priority, pick.waited, pick.score);

        snprintf(line, sizeof line, "RUN T%d-%d %d %s",
                 TEAM, job.number, job.timeout, job.command);
        if (send_line(w->fd, line) == -1) {
            /* The worker's own thread sees the broken connection
             * and handles its jobs as a worker that has gone. */
            say("could not send RUN to worker %d (%s)", w->id, strerror(errno));
        }
        w->busy++;
    }
    pthread_mutex_unlock(&workers_lock);
}

/* ---------- job ids ---------- */

/* "T2-7" -> 7. Anything that is not one of our ids -> 0. */
static int id_number(const char *text)
{
    char prefix[16];
    size_t length;
    long number = 0;

    snprintf(prefix, sizeof prefix, "T%d-", TEAM);
    length = strlen(prefix);
    if (strncmp(text, prefix, length) != 0 || text[length] == '\0')
        return 0;

    for (const char *p = text + length; *p != '\0'; p++) {
        if (*p < '0' || *p > '9' || number > 100000000)
            return 0;
        number = number * 10 + (*p - '0');
    }
    return (int)number;
}

/* After a restart the job table comes back from the journal (Ali's
 * jobs_restore). Every job that is QUEUED there goes back into the queue
 * with its original submit time, so its aging is not lost. */
static void requeue_restored_jobs(void)
{
    int *numbers;
    size_t count;
    struct job job;

    if (!jobs_list_queued(&numbers, &count)) {
        say("could not read the queued jobs from the table");
        return;
    }
    for (size_t i = 0; i < count; i++) {
        if (job_find(numbers[i], &job))
            sched_add(job.number, job.priority, job.submitted_at);
    }
    if (count > 0)
        say("%zu job(s) back in the queue after restart", count);
    free(numbers);
}

/* ---------- parsing ---------- */

/* Reads the decimal digits at *p (at most max) and moves *p past them.
 * Returns 0, or -1 if there are no digits or the number is too big. */
static int take_digits(const char **p, long max, long *value)
{
    const char *s = *p;
    long n = 0;

    if (*s < '0' || *s > '9')
        return -1;
    while (*s >= '0' && *s <= '9') {
        n = n * 10 + (*s - '0');
        if (n > max)
            return -1;
        s++;
    }
    *value = n;
    *p = s;
    return 0;
}

/* A number that is followed by exactly one space (a field in the middle). */
static int take_number(const char **p, long max, long *value)
{
    if (take_digits(p, max, value) == -1 || **p != ' ')
        return -1;
    (*p)++;
    return 0;
}

/* ---------- client requests ---------- */

static void reply(int fd, const char *line)
{
    if (send_line(fd, line) == -1)
        say("could not send the answer (%s)", strerror(errno));
}

/* "<id> <text>", with the id exactly as the client wrote it. */
static void reply_id(int fd, const char *id, const char *text)
{
    char line[PROTO_MAX_ID + 32];

    snprintf(line, sizeof line, "%s %s", id, text);
    reply(fd, line);
}

/* SUBMIT <timeout> <priority> <command...> */
static void handle_submit(int fd, const char *args)
{
    long timeout, priority;
    const char *command = args;
    size_t command_length;
    char id_text[32];
    int id;

    if (take_number(&command, 1000000, &timeout) == -1 || timeout < 1 ||
        take_number(&command, SCHED_MAX_PRIORITY, &priority) == -1) {
        reply(fd, "ERROR 400 bad SUBMIT fields");
        return;
    }
    command_length = strlen(command);
    if (command_length == 0 || command_length > PROTO_MAX_COMMAND) {
        reply(fd, "ERROR 400 command must be 1-4000 bytes");
        return;
    }

    /* job_new writes the SUBMIT line to the journal before it returns,
     * so the id is on disk before the client ever sees it. */
    id = job_new(command, (int)timeout, (int)priority);
    if (id == -1) {
        reply(fd, "ERROR 500 could not save the job");
        return;
    }
    if (sched_add(id, (int)priority, time(NULL)) == -1)
        say("queue is full, T%d-%d stays QUEUED in the table only", TEAM, id);

    snprintf(id_text, sizeof id_text, "T%d-%d", TEAM, id);
    say("job %s accepted (timeout %ld, priority %ld): %s",
        id_text, timeout, priority, command);
    reply(fd, id_text);
    dispatch();
}

/* STATUS, CANCEL and FETCH all name one id. Returns its number, or 0
 * after the answer was already sent (bad id, or an id we never issued). */
static int known_id(int fd, const char *id)
{
    struct job job;
    int number;

    if (id[0] == '\0' || strlen(id) > PROTO_MAX_ID || strchr(id, ' ') != NULL) {
        reply(fd, "ERROR 400 bad id");
        return 0;
    }
    number = id_number(id);
    if (number == 0 || !job_find(number, &job)) {
        reply_id(fd, id, "UNKNOWN");
        return 0;
    }
    return number;
}

static void handle_status(int fd, const char *id)
{
    char line[PROTO_MAX_LINE];
    int number = known_id(fd, id);

    if (number == 0)
        return;
    if (!job_status_line(number, line, sizeof line)) {
        reply(fd, "ERROR 500 status failed");
        return;
    }
    reply(fd, line);
}

/* Send "OUTPUT <size>\n" and then exactly <size> bytes of the file. */
static int send_output(int fd, int file)
{
    struct stat info;
    char header[48];
    char buffer[8192];
    off_t left;

    if (fstat(file, &info) == -1)
        return -1;
    snprintf(header, sizeof header, "OUTPUT %lld", (long long)info.st_size);
    if (send_line(fd, header) == -1)
        return -1;

    for (left = info.st_size; left > 0; ) {
        size_t chunk = left > (off_t)sizeof buffer ? sizeof buffer : (size_t)left;
        ssize_t n = read(file, buffer, chunk);

        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return -1;   /* the file got shorter: the client sees a cut body */
        if (proto_send_all(fd, buffer, (size_t)n) == -1)
            return -1;
        left -= n;
    }
    return 0;
}

static void handle_fetch(int fd, const char *id)
{
    int number = known_id(fd, id);
    int file;

    if (number == 0)
        return;

    switch (job_open_output(number, &file)) {
    case JOB_FETCH_OK:
        if (send_output(fd, file) == -1)
            say("fetch %s: could not send the output", id);
        close(file);
        break;
    case JOB_FETCH_NOT_FINISHED:
        reply_id(fd, id, "NOT FINISHED");
        break;
    case JOB_FETCH_UNKNOWN:
        reply_id(fd, id, "UNKNOWN");
        break;
    case JOB_FETCH_IO_ERROR:
        reply(fd, "ERROR 500 cannot read the output");
        break;
    }
}

/* Wait until the job is no longer RUNNING, at most `seconds`.
 * Returns the state it has then. */
static enum job_state wait_until_finished(int number, int seconds)
{
    struct timespec deadline;
    struct job job;

    clock_gettime(CLOCK_REALTIME, &deadline);
    deadline.tv_sec += seconds;

    pthread_mutex_lock(&workers_lock);
    while (job_find(number, &job) && job.state == JOB_RUNNING) {
        if (pthread_cond_timedwait(&finished_cond, &workers_lock, &deadline) == ETIMEDOUT) {
            job_find(number, &job);
            break;
        }
    }
    pthread_mutex_unlock(&workers_lock);
    return job.state;
}

/*
 * A queued job is cancelled at once. A running job is cancelled by its
 * worker: we send CANCEL and answer only after the worker's
 * RESULT ... CANCELLED is in the table. So when the client sees
 * "CANCELLED", a status right after it says CANCELLED too (row 5), and
 * the output file exists for fetch. If the job finished on its own first,
 * the answer is ALREADY FINISHED.
 */
static void handle_cancel(int fd, const char *id)
{
    int number = known_id(fd, id);
    int worker_id;
    char line[64];

    if (number == 0)
        return;

    switch (job_request_cancel(number, &worker_id)) {
    case JOB_CANCEL_OK:
        sched_remove(number);
        say("job %s cancelled while queued", id);
        reply_id(fd, id, "CANCELLED");
        return;
    case JOB_CANCEL_ALREADY_FINISHED:
        reply_id(fd, id, "ALREADY FINISHED");
        return;
    case JOB_CANCEL_UNKNOWN:
        reply_id(fd, id, "UNKNOWN");
        return;
    case JOB_CANCEL_IO_ERROR:
        reply(fd, "ERROR 500 could not save the cancel");
        return;
    case JOB_CANCEL_NEEDS_WORKER:
        break;
    }

    snprintf(line, sizeof line, "CANCEL T%d-%d", TEAM, number);
    if (send_to_worker(worker_id, line) == -1) {
        reply(fd, "ERROR 503 the job's worker is not reachable");
        return;
    }
    say("asked worker %d to cancel %s", worker_id, id);

    switch (wait_until_finished(number, CANCEL_WAIT_SECONDS)) {
    case JOB_CANCELLED:
        reply_id(fd, id, "CANCELLED");
        break;
    case JOB_RUNNING:
    case JOB_QUEUED:
        reply(fd, "ERROR 504 worker did not confirm the cancel");
        break;
    default:
        reply_id(fd, id, "ALREADY FINISHED");
        break;
    }
}

static void handle_client(int fd, const char *line)
{
    if (strncmp(line, "SUBMIT ", 7) == 0)
        handle_submit(fd, line + 7);
    else if (strncmp(line, "STATUS ", 7) == 0)
        handle_status(fd, line + 7);
    else if (strncmp(line, "CANCEL ", 7) == 0)
        handle_cancel(fd, line + 7);
    else if (strncmp(line, "FETCH ", 6) == 0)
        handle_fetch(fd, line + 6);
    else
        reply(fd, "ERROR 400 unknown request");
}

/* ---------- worker connection ---------- */

/* "DONE 0 6" / "KILLED TIMEOUT 0 6" / "KILLED SIGNAL 9 6" / "CANCELLED 0 6"
 * -> state, result number, nbytes. Returns 0, or -1 for a bad line. */
static int parse_result_tail(const char *tail, enum job_state *state,
                             int *result, size_t *nbytes)
{
    static const struct {
        const char *word;
        enum job_state state;
    } kinds[] = {
        { "DONE ",           JOB_DONE },
        { "KILLED TIMEOUT ", JOB_KILLED_TIMEOUT },
        { "KILLED SIGNAL ",  JOB_KILLED_SIGNAL },
        { "CANCELLED ",      JOB_CANCELLED },
    };
    long number, length;

    for (size_t i = 0; i < sizeof kinds / sizeof kinds[0]; i++) {
        size_t n = strlen(kinds[i].word);
        const char *p = tail + n;

        if (strncmp(tail, kinds[i].word, n) != 0)
            continue;
        if (take_number(&p, 255, &number) == -1 ||
            take_digits(&p, MAX_OUTPUT, &length) == -1 || *p != '\0')
            return -1;

        *state = kinds[i].state;
        *result = (int)number;
        *nbytes = (size_t)length;
        return 0;
    }
    return -1;
}

/*
 * RESULT <id> <DONE n | KILLED TIMEOUT 0 | KILLED SIGNAL n | CANCELLED 0> <nbytes>
 * followed by exactly nbytes bytes. The length is in the header line,
 * so the body is read with proto_recv_exact.
 * Returns 0, or -1 when the connection can no longer be trusted.
 */
static int handle_result(int fd, int worker_id, const char *args)
{
    char id[PROTO_MAX_ID + 1];
    const char *space = strchr(args, ' ');
    enum job_state state;
    int result, number;
    size_t nbytes;
    char *output;

    if (space == NULL || (size_t)(space - args) > PROTO_MAX_ID ||
        parse_result_tail(space + 1, &state, &result, &nbytes) == -1) {
        say("worker %d sent a bad RESULT line: RESULT %s", worker_id, args);
        return -1;
    }
    memcpy(id, args, (size_t)(space - args));
    id[space - args] = '\0';

    output = malloc(nbytes > 0 ? nbytes : 1);
    if (output == NULL)
        return -1;
    if (nbytes > 0 && proto_recv_exact(fd, output, nbytes) == -1) {
        say("worker %d closed in the middle of the output of %s", worker_id, id);
        free(output);
        return -1;
    }

    number = id_number(id);
    if (number != 0 &&
        job_finish_from_worker(number, worker_id, state, result, output, nbytes))
        say("job %s finished on worker %d, %zu bytes of output", id, worker_id, nbytes);
    else
        say("worker %d: RESULT for %s was not accepted", worker_id, id);
    free(output);

    worker_slot_freed(worker_id);
    dispatch();
    return 0;
}

/*
 * A worker has gone: its RUNNING jobs must not stay RUNNING forever.
 * Ali's jobs_worker_gone() turns them back into QUEUED (and journals it);
 * we put them back into the queue and give them to another worker.
 * They start again from the beginning, the same rule as after a restart.
 */
static void requeue_jobs_of_worker(int worker_id)
{
    int *numbers = NULL;
    size_t count = jobs_worker_gone(worker_id, &numbers);
    struct job job;

    for (size_t i = 0; i < count; i++) {
        if (job_find(numbers[i], &job))
            sched_add(job.number, job.priority, job.submitted_at);
        say("job T%d-%d back in the queue (its worker left)", TEAM, numbers[i]);
    }
    free(numbers);

    if (count > 0)
        dispatch();
}

/* The worker stays connected: it sends HELLO once, then RESULTs. */
static void handle_worker(int fd, const char *hello)
{
    char line[PROTO_MAX_LINE];
    long slots;
    int id;

    if (strlen(hello) > 2 || strspn(hello, "0123456789") != strlen(hello) ||
        (slots = strtol(hello, NULL, 10)) < 1 || slots > MAX_SLOTS) {
        say("bad HELLO \"%s\", closing", hello);
        return;
    }

    id = worker_add(fd, (int)slots);
    if (id == -1) {
        say("too many workers, refusing one");
        return;
    }
    say("worker %d connected, K=%ld", id, slots);
    dispatch();

    while (proto_read_line(fd, line, sizeof line) == 1) {
        if (strncmp(line, "RESULT ", 7) == 0) {
            if (handle_result(fd, id, line + 7) == -1)
                break;
        } else {
            say("worker %d sent an unknown line: %s", id, line);
        }
    }

    worker_remove(id);
    say("worker %d disconnected", id);
    requeue_jobs_of_worker(id);
}

/* ---------- one thread per connection ---------- */

/* The first line decides who is on the other side: HELLO means a worker,
 * anything else is a client with exactly one request. */
static void *connection_thread(void *arg)
{
    int fd = *(int *)arg;
    char line[PROTO_MAX_LINE];
    int result;

    free(arg);

    /* A client that dies half way through its line ends up here:
     * proto_read_line returns 0 (closed before any byte) or -1
     * (closed in the middle of the line). We just close and go on. */
    result = proto_read_line(fd, line, sizeof line);
    if (result == 1) {
        if (strncmp(line, "HELLO ", 6) == 0)
            handle_worker(fd, line + 6);
        else
            handle_client(fd, line);
    } else if (result == -1) {
        say("client left in the middle of a request (%s)", strerror(errno));
    }

    close(fd);
    return NULL;
}

static void start_thread(int fd)
{
    pthread_t thread;
    int *arg = malloc(sizeof *arg);

    if (arg == NULL) {
        close(fd);
        return;
    }
    *arg = fd;   /* its own copy: the main loop reuses its variable at once */

    if (pthread_create(&thread, NULL, connection_thread, arg) != 0) {
        say("cannot start a thread, dropping the connection");
        free(arg);
        close(fd);
        return;
    }
    pthread_detach(thread);
}

/* ---------- SIGTERM ---------- */

/*
 * The handler only sets a flag; the main loop does the work.
 *
 * SIGTERM is blocked in every thread from the very start of main (threads
 * inherit the mask), and it is let through only inside pselect() while
 * the main thread waits for a connection. So:
 *  - the signal never lands in a client or worker thread, where nobody
 *    would look at the flag;
 *  - it cannot arrive between "check the flag" and "start waiting":
 *    pselect unblocks it and starts waiting in one atomic step.
 */
static volatile sig_atomic_t stopping;

static void on_sigterm(int signo)
{
    (void)signo;
    stopping = 1;
}

/* Wait for the next connection. Returns its descriptor, or -1 when the
 * server must stop (SIGTERM) or accept failed for real. */
static int wait_for_connection(int listen_fd, const sigset_t *wait_mask)
{
    fd_set ready;

    while (!stopping) {
        FD_ZERO(&ready);
        FD_SET(listen_fd, &ready);
        if (pselect(listen_fd + 1, &ready, NULL, NULL, NULL, wait_mask) == -1) {
            if (errno == EINTR)
                continue;           /* the loop condition looks at the flag */
            return -1;
        }

        /* The listening socket is non-blocking: if the client gave up
         * between pselect and accept, we get EAGAIN instead of hanging
         * in accept with SIGTERM blocked. */
        int fd = accept(listen_fd, NULL, NULL);
        if (fd >= 0)
            return fd;
        if (errno != EAGAIN && errno != EWOULDBLOCK &&
            errno != ECONNABORTED && errno != EINTR)
            return -1;
    }
    return -1;
}

int main(int argc, char *argv[])
{
    struct sigaction action;
    sigset_t term, wait_mask;
    char *end;
    long port;
    int listen_fd;
    int journal_fd;

    if (argc != 2) {
        fprintf(stderr, "usage: %s <port>\n", argv[0]);
        return 1;
    }
    port = strtol(argv[1], &end, 10);
    if (*end != '\0' || port < 1 || port > 65535) {
        fprintf(stderr, "server: bad port %s\n", argv[1]);
        return 1;
    }

    /* Writing to a client that has gone must give an error, not kill us. */
    signal(SIGPIPE, SIG_IGN);
    /* Logs appear at once, even when stdout goes to a file. */
    setvbuf(stdout, NULL, _IOLBF, 0);

    /* No SA_RESTART: pselect must return with EINTR. */
    memset(&action, 0, sizeof action);
    action.sa_handler = on_sigterm;
    sigemptyset(&action.sa_mask);
    sigaction(SIGTERM, &action, NULL);

    /* Block SIGTERM now, before any thread exists; wait_mask is the
     * same mask with SIGTERM let through, used only by pselect. */
    sigemptyset(&term);
    sigaddset(&term, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &term, &wait_mask);
    sigdelset(&wait_mask, SIGTERM);

    sched_init(POLICY_PRIORITY_AGING);

    /* Order matters: first replay the old journal into the table,
     * then open it for appending. Ali's jobs_restore refuses to run
     * once a journal is attached. */
    if (!jobs_restore(JOURNAL_PATH)) {
        fprintf(stderr, "server: cannot replay %s\n", JOURNAL_PATH);
        return 1;
    }
    journal_fd = journal_open(JOURNAL_PATH);
    if (journal_fd == -1) {
        fprintf(stderr, "server: cannot open %s\n", JOURNAL_PATH);
        return 1;
    }
    jobs_attach_journal(journal_fd);

    listen_fd = server_listen((int)port);
    fcntl(listen_fd, F_SETFL, fcntl(listen_fd, F_GETFL) | O_NONBLOCK);
    say("listening on port %ld", port);
    say("policy: %s", sched_policy_name());
    requeue_restored_jobs();

    for (;;) {
        int fd = wait_for_connection(listen_fd, &wait_mask);

        if (fd >= 0) {
            start_thread(fd);
            continue;
        }
        if (stopping)
            break;
        say("accept failed (%s), trying again", strerror(errno));
        sleep(1);
    }

    /* Every journal line is already on disk (journal_append calls fsync),
     * so nothing is left to save. Closing the listening socket frees the
     * port at once (server_listen set SO_REUSEADDR), and exit closes the
     * rest: workers see the connection end, and the RUNNING jobs become
     * QUEUED again at the next start. */
    say("SIGTERM, shutting down");
    close(listen_fd);
    return 0;
}
