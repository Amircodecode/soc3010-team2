#define _POSIX_C_SOURCE 200809L

#include "jobs.h"
#include "journal.h"
#include "net.h"
#include "proto.h"
#include "sched.h"

#include <errno.h>
#include <pthread.h>
#include <signal.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>
#include <unistd.h>

#define TEAM        2
#define MAX_WORKERS 64
#define MAX_SLOTS   64     /* the largest K a worker may announce */
#define JOURNAL_PATH "jobs.log"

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

struct worker {
    int fd;          /* -1 = this place is empty */
    int slots;       /* K from HELLO */
    int free_slots;  /* how many more jobs it can take right now */
};

static struct worker workers[MAX_WORKERS];
static pthread_mutex_t workers_lock = PTHREAD_MUTEX_INITIALIZER;

static void workers_init(void)
{
    for (int i = 0; i < MAX_WORKERS; i++)
        workers[i].fd = -1;
}

/* Returns the worker's number, or -1 if there is no room. */
static int worker_add(int fd, int slots)
{
    int index = -1;

    pthread_mutex_lock(&workers_lock);
    for (int i = 0; i < MAX_WORKERS; i++) {
        if (workers[i].fd == -1) {
            workers[i].fd = fd;
            workers[i].slots = slots;
            workers[i].free_slots = slots;
            index = i;
            break;
        }
    }
    pthread_mutex_unlock(&workers_lock);
    return index;
}

static void worker_remove(int index)
{
    pthread_mutex_lock(&workers_lock);
    workers[index].fd = -1;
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

/* Reads a decimal number at *p, followed by exactly one space.
 * Moves *p past the space. Returns 0, or -1 if the field is bad. */
static int take_number(const char **p, long max, long *value)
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
    if (*s != ' ')
        return -1;

    *value = n;
    *p = s + 1;
    return 0;
}

/* ---------- client requests ---------- */

static void reply(int fd, const char *line)
{
    if (send_line(fd, line) == -1)
        say("could not send the answer (%s)", strerror(errno));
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
    if (sched_add(id, (int)priority, time(NULL)) == -1) {
        say("queue is full, T%d-%d stays QUEUED in the table only", TEAM, id);
    }

    snprintf(id_text, sizeof id_text, "T%d-%d", TEAM, id);
    say("job %s accepted (timeout %ld, priority %ld): %s",
        id_text, timeout, priority, command);
    reply(fd, id_text);
}

/* STATUS, CANCEL and FETCH all name one id. Returns its number, or 0
 * after the answer was already sent (bad id, or an id we never issued). */
static int known_id(int fd, const char *id)
{
    char line[PROTO_MAX_ID + 32];
    struct job job;
    int number;

    if (id[0] == '\0' || strlen(id) > PROTO_MAX_ID || strchr(id, ' ') != NULL) {
        reply(fd, "ERROR 400 bad id");
        return 0;
    }
    number = id_number(id);
    if (number == 0 || !job_find(number, &job)) {
        snprintf(line, sizeof line, "%s UNKNOWN", id);
        reply(fd, line);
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

/* CANCEL and FETCH need the worker side: Day 2 and Day 3. */
static void handle_later(int fd, const char *verb, const char *id)
{
    if (known_id(fd, id) == 0)
        return;
    say("%s %s: not implemented yet", verb, id);
    reply(fd, "ERROR 501 not implemented yet");
}

static void handle_client(int fd, const char *line)
{
    if (strncmp(line, "SUBMIT ", 7) == 0)
        handle_submit(fd, line + 7);
    else if (strncmp(line, "STATUS ", 7) == 0)
        handle_status(fd, line + 7);
    else if (strncmp(line, "CANCEL ", 7) == 0)
        handle_later(fd, "CANCEL", line + 7);
    else if (strncmp(line, "FETCH ", 6) == 0)
        handle_later(fd, "FETCH", line + 6);
    else
        reply(fd, "ERROR 400 unknown request");
}

/* ---------- worker connection ---------- */

/* The worker stays connected. Day 1: register it and print what it says.
 * Day 2: RESULT has a body after its line, so this loop will read the
 * body with proto_recv_payload, and a dispatcher will send RUN. */
static void handle_worker(int fd, const char *hello)
{
    char line[PROTO_MAX_LINE];
    long slots;
    const char *p = hello;
    int index;

    if (strlen(p) > 2 || strspn(p, "0123456789") != strlen(p) ||
        (slots = strtol(p, NULL, 10)) < 1 || slots > MAX_SLOTS) {
        say("bad HELLO \"%s\", closing", hello);
        return;
    }

    index = worker_add(fd, (int)slots);
    if (index == -1) {
        say("too many workers, refusing one");
        return;
    }
    say("worker %d connected, K=%ld", index, slots);

    while (proto_read_line(fd, line, sizeof line) == 1)
        say("worker %d says: %s", index, line);

    worker_remove(index);
    say("worker %d disconnected", index);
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

/* net.h's server_accept() exits the whole server if accept fails.
 * Here a signal (EINTR) or a client that gave up (ECONNABORTED) is
 * not a reason to stop: we simply accept again. */
static int accept_connection(int listen_fd)
{
    for (;;) {
        int fd = accept(listen_fd, NULL, NULL);

        if (fd >= 0)
            return fd;
        if (errno == EINTR || errno == ECONNABORTED)
            continue;
        return -1;
    }
}

int main(int argc, char *argv[])
{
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

    workers_init();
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
    say("listening on port %ld", port);
    say("policy: %s", sched_policy_name());
    requeue_restored_jobs();

    for (;;) {
        int fd = accept_connection(listen_fd);

        if (fd == -1) {
            say("accept failed (%s), trying again", strerror(errno));
            sleep(1);
            continue;
        }
        start_thread(fd);
    }
}
