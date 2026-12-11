#include "proto.h"

#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static void usage(const char *program)
{
    fprintf(stderr,
            "usage:\n"
            "  %s <host> <port> submit \"<command>\" <timeout> [priority]\n"
            "  %s <host> <port> status <id>\n"
            "  %s <host> <port> cancel <id>\n"
            "  %s <host> <port> fetch <id>\n",
            program, program, program, program);
}

static int parse_unsigned(const char *text, unsigned long max_value,
                          unsigned long *value)
{
    char *end;
    unsigned long parsed;

    if (text == NULL || text[0] == '\0')
        return -1;
    for (size_t i = 0; text[i] != '\0'; i++) {
        if (text[i] < '0' || text[i] > '9')
            return -1;
    }

    errno = 0;
    parsed = strtoul(text, &end, 10);
    if (errno == ERANGE || *end != '\0' || parsed > max_value)
        return -1;

    *value = parsed;
    return 0;
}

static int valid_job_id(const char *id)
{
    size_t i = 0;
    size_t length;

    if (id == NULL)
        return 0;
    length = strlen(id);
    if (length < 4 || length > PROTO_MAX_ID || id[0] != 'T')
        return 0;

    i = 1;
    if (id[i] < '0' || id[i] > '9')
        return 0;
    while (id[i] >= '0' && id[i] <= '9')
        i++;
    if (id[i] != '-')
        return 0;
    i++;
    if (id[i] < '0' || id[i] > '9')
        return 0;
    while (id[i] >= '0' && id[i] <= '9')
        i++;

    return id[i] == '\0';
}

static int valid_id_argument(const char *id)
{
    size_t length;

    if (id == NULL)
        return 0;

    length = strlen(id);
    if (length == 0 || length > PROTO_MAX_ID)
        return 0;

    for (size_t i = 0; i < length; i++) {
        unsigned char ch = (unsigned char)id[i];

        if (ch <= 0x20 || ch >= 0x7f)
            return 0;
    }

    return 1;
}

static int print_stdout_line(const char *line)
{
    if (printf("%s\n", line) < 0 || fflush(stdout) == EOF)
        return -1;
    return 0;
}

static int print_server_error(const char *line)
{
    if (strncmp(line, "ERROR ", 6) != 0)
        return 0;
    fprintf(stderr, "%s\n", line);
    return 1;
}

static int is_unknown_reply(const char *line, const char *id)
{
    char expected[PROTO_MAX_ID + 16];
    int n = snprintf(expected, sizeof expected, "%s UNKNOWN", id);

    return n >= 0 && (size_t)n < sizeof expected && strcmp(line, expected) == 0;
}

static int has_id_prefix(const char *line, const char *id, const char **tail)
{
    size_t id_length = strlen(id);

    if (strncmp(line, id, id_length) != 0 || line[id_length] != ' ')
        return 0;
    *tail = line + id_length + 1;
    return 1;
}

static int valid_status_tail(const char *tail)
{
    unsigned long number;
    const char *value;

    if (strcmp(tail, "QUEUED") == 0 || strcmp(tail, "RUNNING") == 0 ||
        strcmp(tail, "CANCELLED") == 0 || strcmp(tail, "KILLED TIMEOUT") == 0)
        return 1;

    if (strncmp(tail, "DONE ", 5) == 0) {
        value = tail + 5;
        return parse_unsigned(value, 255, &number) == 0;
    }

    if (strncmp(tail, "KILLED SIGNAL ", 14) == 0) {
        value = tail + 14;
        return parse_unsigned(value, 255, &number) == 0 && number > 0;
    }

    return 0;
}

static int read_server_line(int fd, char *line, size_t capacity)
{
    int result = proto_read_line(fd, line, capacity);

    if (result != 1) {
        fprintf(stderr, "client: server closed the connection or sent an invalid line\n");
        return -1;
    }
    return 0;
}

static int run_submit(int fd, const char *command, unsigned long timeout,
                      unsigned long priority)
{
    char request[PROTO_MAX_LINE];
    char reply[PROTO_MAX_LINE];
    int n;

    n = snprintf(request, sizeof request, "SUBMIT %lu %lu %s",
                 timeout, priority, command);
    if (n < 0 || (size_t)n >= sizeof request) {
        fprintf(stderr, "client: command is too long\n");
        return 1;
    }
    if (send_line(fd, request) == -1) {
        fprintf(stderr, "client: failed to send request\n");
        return 1;
    }
    if (read_server_line(fd, reply, sizeof reply) == -1)
        return 1;

    if (print_server_error(reply))
        return 1;
    if (!valid_job_id(reply)) {
        fprintf(stderr, "client: invalid server response\n");
        return 1;
    }

    return print_stdout_line(reply) == 0 ? 0 : 1;
}

static int run_status(int fd, const char *id)
{
    char request[PROTO_MAX_ID + 16];
    char reply[PROTO_MAX_LINE];
    const char *tail;
    int n;

    n = snprintf(request, sizeof request, "STATUS %s", id);
    if (n < 0 || (size_t)n >= sizeof request || send_line(fd, request) == -1) {
        fprintf(stderr, "client: failed to send request\n");
        return 1;
    }
    if (read_server_line(fd, reply, sizeof reply) == -1)
        return 1;
    if (print_server_error(reply))
        return 1;
    if (is_unknown_reply(reply, id))
        return print_stdout_line(reply) == 0 ? 2 : 1;
    if (!has_id_prefix(reply, id, &tail) || !valid_status_tail(tail)) {
        fprintf(stderr, "client: invalid server response\n");
        return 1;
    }

    return print_stdout_line(reply) == 0 ? 0 : 1;
}

static int run_cancel(int fd, const char *id)
{
    char request[PROTO_MAX_ID + 16];
    char expected[PROTO_MAX_ID + 32];
    char reply[PROTO_MAX_LINE];
    int n;
    int result_code;

    n = snprintf(request, sizeof request, "CANCEL %s", id);
    if (n < 0 || (size_t)n >= sizeof request || send_line(fd, request) == -1) {
        fprintf(stderr, "client: failed to send request\n");
        return 1;
    }
    if (read_server_line(fd, reply, sizeof reply) == -1)
        return 1;
    if (print_server_error(reply))
        return 1;

    if (is_unknown_reply(reply, id))
        result_code = 2;
    else {
        n = snprintf(expected, sizeof expected, "%s CANCELLED", id);
        if (n >= 0 && (size_t)n < sizeof expected && strcmp(reply, expected) == 0)
            result_code = 0;
        else {
            n = snprintf(expected, sizeof expected, "%s ALREADY FINISHED", id);
            if (n >= 0 && (size_t)n < sizeof expected && strcmp(reply, expected) == 0)
                result_code = 1;
            else {
                fprintf(stderr, "client: invalid server response\n");
                return 1;
            }
        }
    }

    return print_stdout_line(reply) == 0 ? result_code : 1;
}

static int parse_output_length(const char *line, uint64_t *length)
{
    const char *number;
    uint64_t parsed = 0;

    if (strncmp(line, "OUTPUT ", 7) != 0)
        return -1;
    number = line + 7;
    if (*number == '\0')
        return -1;

    for (size_t i = 0; number[i] != '\0'; i++) {
        unsigned int digit;
        if (number[i] < '0' || number[i] > '9')
            return -1;
        digit = (unsigned int)(number[i] - '0');
        if (parsed > (UINT64_MAX - digit) / 10)
            return -1;
        parsed = parsed * 10 + digit;
    }

    *length = parsed;
    return 0;
}

static int run_fetch(int fd, const char *id)
{
    char request[PROTO_MAX_ID + 16];
    char reply[PROTO_MAX_LINE];
    char expected[PROTO_MAX_ID + 32];
    uint64_t output_length;
    int n;

    n = snprintf(request, sizeof request, "FETCH %s", id);
    if (n < 0 || (size_t)n >= sizeof request || send_line(fd, request) == -1) {
        fprintf(stderr, "client: failed to send request\n");
        return 1;
    }
    if (read_server_line(fd, reply, sizeof reply) == -1)
        return 1;
    if (print_server_error(reply))
        return 1;

    if (is_unknown_reply(reply, id))
        return print_stdout_line(reply) == 0 ? 2 : 1;

    n = snprintf(expected, sizeof expected, "%s NOT FINISHED", id);
    if (n >= 0 && (size_t)n < sizeof expected && strcmp(reply, expected) == 0) {
        fprintf(stderr, "%s\n", reply);
        return 1;
    }

    if (parse_output_length(reply, &output_length) == -1) {
        fprintf(stderr, "client: invalid server response\n");
        return 1;
    }
    if (proto_copy_exact(fd, STDOUT_FILENO, output_length) == -1) {
        fprintf(stderr, "client: incomplete output received\n");
        return 1;
    }

    return 0;
}

int main(int argc, char *argv[])
{
    unsigned long port_value;
    unsigned long timeout = 0;
    unsigned long priority = 0;
    const char *host;
    const char *verb;
    const char *id = NULL;
    int fd;
    int result;

    if (argc < 5) {
        usage(argv[0]);
        return 1;
    }

    host = argv[1];
    verb = argv[3];
    if (parse_unsigned(argv[2], 65535, &port_value) == -1 || port_value == 0) {
        fprintf(stderr, "client: invalid port\n");
        return 1;
    }

    if (strcmp(verb, "submit") == 0) {
        if (argc != 6 && argc != 7) {
            usage(argv[0]);
            return 1;
        }
        if (parse_unsigned(argv[5], INT_MAX, &timeout) == -1 || timeout == 0) {
            fprintf(stderr, "client: timeout must be a positive number of seconds\n");
            return 1;
        }
        if (argc == 7 && (parse_unsigned(argv[6], 9, &priority) == -1)) {
            fprintf(stderr, "client: priority must be an integer from 0 to 9\n");
            return 1;
        }
        if (argv[4][0] == '\0' || strlen(argv[4]) > PROTO_MAX_COMMAND ||
            strchr(argv[4], '\n') != NULL || strchr(argv[4], '\r') != NULL) {
            fprintf(stderr, "client: command must be 1-%d bytes and contain no newline\n",
                    PROTO_MAX_COMMAND);
            return 1;
        }
    } else if (strcmp(verb, "status") == 0 || strcmp(verb, "cancel") == 0 ||
               strcmp(verb, "fetch") == 0) {
        if (argc != 5) {
            usage(argv[0]);
            return 1;
        }
        id = argv[4];
        if (!valid_job_argument(id)) {
            fprintf(stderr, "client: invalid job id\n");
            return 1;
        }
    } else {
        usage(argv[0]);
        return 1;
    }

    fd = proto_connect(host, (int)port_value);
    if (fd == -1) {
        fprintf(stderr, "client: cannot connect to %s:%s\n", host, argv[2]);
        return 3;
    }

    if (strcmp(verb, "submit") == 0)
        result = run_submit(fd, argv[4], timeout, priority);
    else if (strcmp(verb, "status") == 0)
        result = run_status(fd, id);
    else if (strcmp(verb, "cancel") == 0)
        result = run_cancel(fd, id);
    else
        result = run_fetch(fd, id);

    close(fd);
    return result;
}
