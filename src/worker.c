/* worker.c — runs the jobs the server sends.
 *
 *   ./worker <host> <port> [K]
 *
 * Day 2: one job at a time (K is announced to the server but not used yet).
 * Protocol: docs/protocol.md (branch abbos).
 */
#include "proto.h"

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

/* What happened to a job. */
struct job_result {
    int   signaled;   /* 0: the shell exited with `code`; 1: killed by signal `code` */
    int   code;       /* exit status or signal number */
    char *out;        /* stdout and stderr, merged; malloc'ed, may be NULL when len == 0 */
    size_t len;
};

/*
 * Run one command with /bin/sh -c and collect everything it prints.
 * Returns 0 on success, -1 if pipe/fork/read/waitpid failed.
 * The caller frees r->out.
 */
static int run_job(const char *cmd, struct job_result *r)
{
    int fds[2];
    pid_t pid;
    size_t cap = 4096;

    r->signaled = 0;
    r->code = 0;
    r->len = 0;
    r->out = NULL;

    if (pipe(fds) == -1) {
        perror("worker: pipe");
        return -1;
    }

    pid = fork();
    if (pid == -1) {
        perror("worker: fork");
        close(fds[0]);
        close(fds[1]);
        return -1;
    }

    if (pid == 0) {
        /* Child. Own process group, so that kill(-pid, ...) later reaches the
         * shell AND everything it started (e.g. the "sleep" in "sleep 30"). */
        setpgid(0, 0);
        dup2(fds[1], STDOUT_FILENO);
        dup2(fds[1], STDERR_FILENO);
        close(fds[0]);
        close(fds[1]);
        execl("/bin/sh", "sh", "-c", cmd, (char *)NULL);
        _exit(127);                      /* exec failed */
    }

    /* Parent. Also call setpgid here: whichever of parent and child runs
     * first, the group exists before anyone sends a signal to it. */
    setpgid(pid, pid);
    close(fds[1]);                       /* otherwise we never see EOF */

    r->out = malloc(cap);
    if (r->out == NULL) {
        perror("worker: malloc");
        close(fds[0]);
        kill(-pid, SIGKILL);
        waitpid(pid, NULL, 0);
        return -1;
    }

    for (;;) {
        ssize_t n;
        if (r->len == cap) {
            char *bigger = realloc(r->out, cap * 2);
            if (bigger == NULL) {
                perror("worker: realloc");
                break;
            }
            r->out = bigger;
            cap *= 2;
        }
        n = read(fds[0], r->out + r->len, cap - r->len);
        if (n > 0) {
            r->len += (size_t)n;
        } else if (n == 0) {
            break;                       /* every write end is closed */
        } else if (errno != EINTR) {
            perror("worker: read");
            break;
        }
    }
    close(fds[0]);

    for (;;) {
        int status;
        if (waitpid(pid, &status, 0) == -1) {
            if (errno == EINTR)
                continue;
            perror("worker: waitpid");
            return -1;
        }
        if (WIFEXITED(status)) {
            r->signaled = 0;
            r->code = WEXITSTATUS(status);
        } else if (WIFSIGNALED(status)) {
            r->signaled = 1;
            r->code = WTERMSIG(status);
        }
        return 0;
    }
}

/* Send "RESULT <id> ..." followed by the output bytes. */
static int send_result(int fd, const char *id, const struct job_result *r)
{
    char header[PROTO_MAX_ID + 96];

    if (r->signaled)
        snprintf(header, sizeof header, "RESULT %s KILLED SIGNAL %d %zu\n",
                 id, r->code, r->len);
    else
        snprintf(header, sizeof header, "RESULT %s DONE %d %zu\n",
                 id, r->code, r->len);

    if (proto_send_all(fd, header, strlen(header)) == -1)
        return -1;
    if (r->len > 0 && proto_send_all(fd, r->out, r->len) == -1)
        return -1;
    return 0;
}

/*
 * Split "RUN <id> <timeout> <command...>". The command is everything after the
 * second space and is not split into words. Returns 0 if the line is well formed.
 */
static int parse_run(char *line, char **id, long *timeout, char **cmd)
{
    char *p, *end;

    if (strncmp(line, "RUN ", 4) != 0)
        return -1;
    *id = line + 4;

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

int main(int argc, char **argv)
{
    char line[PROTO_MAX_LINE];
    const char *host;
    int port, k = 1, fd;

    if (argc < 3 || argc > 4) {
        fprintf(stderr, "usage: %s <host> <port> [K]\n", argv[0]);
        return 1;
    }
    host = argv[1];
    port = atoi(argv[2]);
    if (argc == 4)
        k = atoi(argv[3]);
    if (port <= 0 || port > 65535 || k < 1) {
        fprintf(stderr, "worker: bad port or K\n");
        return 1;
    }

    /* A server that disconnects must give us an error from write, not kill us. */
    signal(SIGPIPE, SIG_IGN);

    fd = proto_connect(host, port);
    if (fd == -1) {
        fprintf(stderr, "worker: cannot connect to %s:%d\n", host, port);
        return 1;
    }
    /* Jobs must not inherit the connection: exec closes it in the child. */
    fcntl(fd, F_SETFD, FD_CLOEXEC);

    /* tests/check.sh waits for exactly this line; stdout is a file there,
     * so without fflush it would sit in the buffer. */
    printf("worker: connected to %s:%d, K=%d\n", host, port, k);
    fflush(stdout);

    snprintf(line, sizeof line, "HELLO %d", k);
    if (send_line(fd, line) == -1) {
        fprintf(stderr, "worker: cannot send HELLO\n");
        return 1;
    }

    for (;;) {
        char *id, *cmd;
        long timeout;
        struct job_result r;
        int got = proto_read_line(fd, line, sizeof line);

        if (got == 0)
            break;                       /* server closed the connection */
        if (got == -1) {
            fprintf(stderr, "worker: read error or bad line from server\n");
            break;
        }

        if (strncmp(line, "RUN ", 4) == 0) {
            if (parse_run(line, &id, &timeout, &cmd) == -1) {
                fprintf(stderr, "worker: bad RUN line\n");
                continue;
            }
            /* Day 2: timeout is parsed but not enforced yet (Day 3). */
            if (run_job(cmd, &r) == -1) {
                free(r.out);
                break;
            }
            if (send_result(fd, id, &r) == -1) {
                fprintf(stderr, "worker: cannot send RESULT\n");
                free(r.out);
                break;
            }
            free(r.out);
        }
        /* CANCEL <id>: Day 3. Anything else is ignored. */
    }

    close(fd);
    return 0;
}
