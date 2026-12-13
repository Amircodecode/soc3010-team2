/* worker.c — runs the jobs the server sends, up to K at once.
 *
 *   ./worker <host> <port> [K]
 *
 * Protocol: docs/protocol.md (branch abbos).
 *
 * The worker never waits for one job. One poll() watches the server socket
 * and the output pipe of every running job; finished children are collected
 * with waitpid(WNOHANG) after SIGCHLD. On SIGTERM (or Ctrl-C) it kills the
 * jobs, reports them and exits.
 */
#include "proto.h"

#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

#define MAX_K       64             /* the server accepts K up to 64 */
#define MAX_OUTPUT  (64u << 20)    /* the server refuses a bigger RESULT body */
#define TICK_MS     100
#define DRAIN_MS    500            /* after a kill, wait this long for EOF */
#define EXIT_MS     1500           /* SIGTERM: we must be gone within 2 s */

/* Why the worker killed a job. waitpid only says "signal 9". */
enum why { NOT_KILLED, BY_TIMEOUT, BY_CANCEL, BY_SHUTDOWN };

/* One running job. pid == 0 means the slot is free. */
struct job {
    pid_t  pid;                    /* also the id of its process group */
    char   id[PROTO_MAX_ID + 1];
    int    fd;                     /* read end of the pipe, -1 after EOF */
    int    reaped;                 /* waitpid has returned it */
    int    status;                 /* from waitpid */
    char  *out;                    /* stdout and stderr, merged */
    size_t len, cap;
    long long deadline;            /* ms, CLOCK_MONOTONIC */
    enum why why;
    long long killed_at;
};

static struct job jobs[MAX_K];

static volatile sig_atomic_t child_exited;
static volatile sig_atomic_t stop_requested;

static void on_sigchld(int sig)
{
    (void)sig;
    child_exited = 1;              /* the main loop does the waitpid */
}

static long long now_ms(void)
{
    struct timespec t;
    clock_gettime(CLOCK_MONOTONIC, &t);
    return (long long)t.tv_sec * 1000 + t.tv_nsec / 1000000;
}

static void on_stop(int sig)
{
    (void)sig;
    stop_requested = 1;            /* the main loop does the work */
}

static int running_jobs(void)
{
    int n = 0;
    for (int i = 0; i < MAX_K; i++)
        if (jobs[i].pid != 0)
            n++;
    return n;
}

/* Fork /bin/sh -c cmd into slot j. Returns 0, or -1 if pipe/fork failed. */
static int start_job(struct job *j, const char *id, long timeout,
                     const char *cmd)
{
    int fds[2];
    pid_t pid;

    if (pipe(fds) == -1) {
        perror("worker: pipe");
        return -1;
    }
    /* Later jobs must not inherit the read end of this one. */
    fcntl(fds[0], F_SETFD, FD_CLOEXEC);

    pid = fork();
    if (pid == -1) {
        perror("worker: fork");
        close(fds[0]);
        close(fds[1]);
        return -1;
    }

    if (pid == 0) {
        /* Child. Own process group, so that kill(-pid, ...) reaches the
         * shell AND everything it started (e.g. the "sleep" in "sleep 30"). */
        setpgid(0, 0);
        signal(SIGPIPE, SIG_DFL);  /* "ignored" would survive exec */
        int null = open("/dev/null", O_RDONLY);
        if (null > STDIN_FILENO) {
            dup2(null, STDIN_FILENO);
            close(null);
        }
        dup2(fds[1], STDOUT_FILENO);
        dup2(fds[1], STDERR_FILENO);
        close(fds[0]);
        close(fds[1]);
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        _exit(127);                /* exec failed */
    }

    /* Parent. Also call setpgid here: whichever of parent and child runs
     * first, the group exists before anyone sends a signal to it. */
    setpgid(pid, pid);
    close(fds[1]);                 /* otherwise we never see EOF */

    memset(j, 0, sizeof *j);
    j->pid = pid;
    j->fd = fds[0];
    j->deadline = now_ms() + (long long)timeout * 1000;
    snprintf(j->id, sizeof j->id, "%s", id);
    return 0;
}

static void close_pipe(struct job *j)
{
    if (j->fd != -1) {
        close(j->fd);
        j->fd = -1;
    }
}

/* One read() from a job's pipe, called when poll says it will not block. */
static void read_output(struct job *j)
{
    char chunk[4096];
    ssize_t n = read(j->fd, chunk, sizeof chunk);

    if (n == 0 || (n == -1 && errno != EINTR)) {
        close_pipe(j);             /* every write end is closed */
        return;
    }
    if (n == -1)
        return;

    size_t keep = (size_t)n;
    if (keep > MAX_OUTPUT - j->len)
        keep = MAX_OUTPUT - j->len;    /* drop the rest, but keep reading */

    if (j->len + keep > j->cap) {
        size_t cap = j->cap ? j->cap : 4096;
        while (cap < j->len + keep)
            cap *= 2;
        char *bigger = realloc(j->out, cap);
        if (bigger == NULL) {
            perror("worker: realloc");
            return;
        }
        j->out = bigger;
        j->cap = cap;
    }
    if (keep > 0) {
        memcpy(j->out + j->len, chunk, keep);
        j->len += keep;
    }
}

/* The reaper: collect every child that has ended, so there are no zombies. */
static void reap_children(void)
{
    int status;
    pid_t pid;

    while ((pid = waitpid(-1, &status, WNOHANG)) > 0) {
        for (int i = 0; i < MAX_K; i++) {
            if (jobs[i].pid == pid) {
                jobs[i].reaped = 1;
                jobs[i].status = status;
            }
        }
    }
}

/* Kill the whole process group (note the minus): sh and all it started. */
static void kill_job(struct job *j, enum why why)
{
    if (j->why != NOT_KILLED)
        return;
    j->why = why;
    j->killed_at = now_ms();
    kill(-j->pid, SIGKILL);
}

/* Send "RESULT <id> ..." followed by the output bytes. */
static int send_result(int server, const char *id, const char *state,
                       const char *out, size_t len)
{
    char header[PROTO_MAX_ID + 96];

    snprintf(header, sizeof header, "RESULT %s %s %zu\n", id, state, len);
    if (proto_send_all(server, header, strlen(header)) == -1)
        return -1;
    if (len > 0 && proto_send_all(server, out, len) == -1)
        return -1;
    return 0;
}

/* The job has ended and all its output is here: report it, free the slot. */
static int finish_job(int server, struct job *j)
{
    char state[32];
    int result;

    /* The reason is checked first, so a timeout kill is never "DONE 0". */
    if (j->why == BY_CANCEL)
        snprintf(state, sizeof state, "CANCELLED 0");
    else if (j->why == BY_TIMEOUT)
        snprintf(state, sizeof state, "KILLED TIMEOUT 0");
    else if (WIFSIGNALED(j->status))
        snprintf(state, sizeof state, "KILLED SIGNAL %d", WTERMSIG(j->status));
    else
        snprintf(state, sizeof state, "DONE %d", WEXITSTATUS(j->status));

    result = send_result(server, j->id, state, j->out, j->len);
    free(j->out);
    memset(j, 0, sizeof *j);
    return result;
}

/*
 * Split "RUN <id> <timeout> <command...>". The command is everything after the
 * third space and is not split into words. Returns 0 if the line is well formed.
 */
static int parse_run(char *line, char **id, long *timeout, char **cmd)
{
    char *p, *end;

    *id = line + 4;                /* after "RUN " */

    p = strchr(*id, ' ');
    if (p == NULL)
        return -1;
    *p++ = '\0';

    *timeout = strtol(p, &end, 10);
    if (end == p || *end != ' ')
        return -1;
    *cmd = end + 1;

    if (**cmd == '\0' || (*id)[0] == '\0')
        return -1;
    return 0;
}

/* One line from the server. */
static int handle_line(int server, char *line, int k)
{
    if (strncmp(line, "RUN ", 4) == 0) {
        char *id, *cmd;
        long timeout;
        struct job *j = NULL;

        if (parse_run(line, &id, &timeout, &cmd) == -1) {
            fprintf(stderr, "worker: bad RUN line\n");
            return 0;
        }
        for (int i = 0; i < k && j == NULL; i++)
            if (jobs[i].pid == 0)
                j = &jobs[i];
        if (j == NULL) {
            fprintf(stderr, "worker: no free slot for %s\n", id);
            return 0;
        }
        if (start_job(j, id, timeout, cmd) == -1)
            return send_result(server, id, "DONE 127", NULL, 0);
    } else if (strncmp(line, "CANCEL ", 7) == 0) {
        /* Not found means it has already ended and its RESULT is sent. */
        for (int i = 0; i < k; i++)
            if (jobs[i].pid != 0 && strcmp(jobs[i].id, line + 7) == 0)
                kill_job(&jobs[i], BY_CANCEL);
    }
    return 0;
}

int main(int argc, char **argv)
{
    char line[PROTO_MAX_LINE];
    const char *host;
    int port, k = 1, server;
    struct sigaction sa;

    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: %s <host> <port> [K]\n", argv[0]);
        return 1;
    }
    host = argv[1];
    port = atoi(argv[2]);
    if (argc == 4)
        k = atoi(argv[3]);
    if (port <= 0 || port > 65535 || k < 1 || k > MAX_K) {
        fprintf(stderr, "worker: bad port or K\n");
        return 1;
    }

    /* A server that disconnects must give us an error from write, not kill us. */
    signal(SIGPIPE, SIG_IGN);

    memset(&sa, 0, sizeof sa);
    sigemptyset(&sa.sa_mask);
    sa.sa_handler = on_sigchld;
    sigaction(SIGCHLD, &sa, NULL);
    sa.sa_handler = on_stop;
    sigaction(SIGTERM, &sa, NULL);
    sigaction(SIGINT, &sa, NULL);  /* jobs are in other groups: Ctrl-C too */

    server = proto_connect(host, port);
    if (server == -1) {
        fprintf(stderr, "worker: cannot connect to %s:%d\n", host, port);
        return 1;
    }
    /* Jobs must not inherit the connection: exec closes it in the child. */
    fcntl(server, F_SETFD, FD_CLOEXEC);

    /* tests/check.sh waits for exactly this line; stdout is a file there,
     * so without fflush it would sit in the buffer. */
    printf("worker: connected to %s:%d, K=%d\n", host, port, k);
    fflush(stdout);

    snprintf(line, sizeof line, "HELLO %d", k);
    if (send_line(server, line) == -1) {
        fprintf(stderr, "worker: cannot send HELLO\n");
        return 1;
    }

    int connected = 1;
    long long give_up = 0;         /* set when we start to shut down */

    while ((connected && !stop_requested) || running_jobs() > 0) {
        struct pollfd fds[MAX_K + 1];
        struct job *owner[MAX_K + 1];
        int n = 0;

        if (stop_requested && give_up == 0) {
            /* A server that does not read must not make us hang in write. */
            struct timeval limit = { 0, 500000 };
            setsockopt(server, SOL_SOCKET, SO_SNDTIMEO, &limit, sizeof limit);
            give_up = now_ms() + EXIT_MS;
        }

        /* While shutting down we take no more RUN lines. */
        if (connected && !stop_requested) {
            fds[n].fd = server;
            fds[n].events = POLLIN;
            owner[n++] = NULL;
        }
        for (int i = 0; i < MAX_K; i++) {
            if (jobs[i].pid != 0 && jobs[i].fd != -1) {
                fds[n].fd = jobs[i].fd;
                fds[n].events = POLLIN;
                owner[n++] = &jobs[i];
            }
        }

        if (poll(fds, n, TICK_MS) == -1) {
            if (errno != EINTR) {
                perror("worker: poll");
                break;
            }
            n = 0;                 /* revents are not valid */
        }

        for (int i = 0; i < n; i++) {
            if (fds[i].revents == 0)
                continue;
            if (owner[i] != NULL) {
                read_output(owner[i]);
            } else if (proto_read_line(server, line, sizeof line) != 1 ||
                       handle_line(server, line, k) == -1) {
                connected = 0;     /* the server is gone */
            }
        }

        if (child_exited) {
            child_exited = 0;
            reap_children();
        }

        for (int i = 0; i < MAX_K; i++) {
            struct job *j = &jobs[i];
            if (j->pid == 0)
                continue;
            if (stop_requested)
                kill_job(j, BY_SHUTDOWN);  /* reported as KILLED SIGNAL 9 */
            else if (!connected && !j->reaped)
                kill(-j->pid, SIGKILL);    /* nobody will take the result */
            if (now_ms() >= j->deadline)
                kill_job(j, BY_TIMEOUT);
            /* A process that left the group (setsid) can keep the pipe
             * open for ever: stop waiting for it. */
            if (j->why != NOT_KILLED && now_ms() - j->killed_at > DRAIN_MS)
                close_pipe(j);
            if (j->reaped && j->fd == -1 && finish_job(server, j) == -1)
                connected = 0;
        }

        if (give_up != 0 && now_ms() > give_up)
            break;                 /* init reaps whatever is left */
    }

    close(server);
    return 0;
}
