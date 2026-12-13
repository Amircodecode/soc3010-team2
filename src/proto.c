#define _POSIX_C_SOURCE 200112L

#include "proto.h"

#include <errno.h>
#include <inttypes.h>
#include <limits.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

int proto_send_all(int fd, const void *data, size_t length)
{
    const unsigned char *bytes = data;
    size_t sent = 0;

    while (sent < length) {
        ssize_t n = send(fd, bytes + sent, length - sent,
#ifdef MSG_NOSIGNAL
                         MSG_NOSIGNAL
#else
                         0
#endif
        );

        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0) {
            errno = EPIPE;
            return -1;
        }
        sent += (size_t)n;
    }

    return 0;
}

int proto_recv_exact(int fd, void *buffer, size_t length)
{
    unsigned char *bytes = buffer;
    size_t received = 0;

    while (received < length) {
        ssize_t n = recv(fd, bytes + received, length - received, 0);

        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0) {
            errno = ECONNRESET;
            return -1;
        }
        received += (size_t)n;
    }

    return 0;
}

int proto_write_all(int fd, const void *data, size_t length)
{
    const unsigned char *bytes = data;
    size_t written = 0;

    while (written < length) {
        ssize_t n = write(fd, bytes + written, length - written);

        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0) {
            errno = EIO;
            return -1;
        }
        written += (size_t)n;
    }

    return 0;
}

int send_line(int fd, const char *line)
{
    size_t length;

    if (line == NULL) {
        errno = EINVAL;
        return -1;
    }

    length = strlen(line);
    if (length >= PROTO_MAX_LINE || strchr(line, '\n') != NULL ||
        strchr(line, '\r') != NULL) {
        errno = EMSGSIZE;
        return -1;
    }

    if (proto_send_all(fd, line, length) == -1)
        return -1;
    return proto_send_all(fd, "\n", 1);
}

int proto_read_line(int fd, char *buffer, size_t capacity)
{
    size_t used = 0;

    if (buffer == NULL || capacity < 2) {
        errno = EINVAL;
        return -1;
    }

    for (;;) {
        unsigned char ch;
        ssize_t n = recv(fd, &ch, 1, 0);

        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0) {
            buffer[used] = '\0';
            if (used == 0)
                return 0;
            errno = ECONNRESET;
            return -1;
        }
        if (ch == '\n') {
            buffer[used] = '\0';
            return 1;
        }
        if (ch == '\0' || ch == '\r') {
            errno = EPROTO;
            return -1;
        }
        if (used + 1 >= capacity) {
            errno = EMSGSIZE;
            return -1;
        }

        buffer[used++] = (char)ch;
    }
}

int proto_send_payload(int fd, const void *payload, size_t length)
{
    char length_line[32];
    int n = snprintf(length_line, sizeof length_line, "%zu", length);

    if (n < 0 || (size_t)n >= sizeof length_line) {
        errno = EOVERFLOW;
        return -1;
    }
    if (send_line(fd, length_line) == -1)
        return -1;
    if (length == 0)
        return 0;
    if (payload == NULL) {
        errno = EINVAL;
        return -1;
    }
    return proto_send_all(fd, payload, length);
}

int proto_read_u64_line(int fd, uint64_t *value)
{
    char line[32];
    char *end;
    unsigned long long parsed;
    int result;

    if (value == NULL) {
        errno = EINVAL;
        return -1;
    }

    result = proto_read_line(fd, line, sizeof line);
    if (result != 1)
        return result == 0 ? 0 : -1;

    if (line[0] == '\0') {
        errno = EPROTO;
        return -1;
    }
    for (size_t i = 0; line[i] != '\0'; i++) {
        if (line[i] < '0' || line[i] > '9') {
            errno = EPROTO;
            return -1;
        }
    }

    errno = 0;
    parsed = strtoull(line, &end, 10);
    if (errno == ERANGE || *end != '\0') {
        errno = EOVERFLOW;
        return -1;
    }

    *value = (uint64_t)parsed;
    return 1;
}

int proto_recv_payload(int fd, void **payload, size_t *length, size_t max_length)
{
    uint64_t wire_length;
    unsigned char *data;
    int result;

    if (payload == NULL || length == NULL) {
        errno = EINVAL;
        return -1;
    }
    *payload = NULL;
    *length = 0;

    result = proto_read_u64_line(fd, &wire_length);
    if (result != 1)
        return result == 0 ? 0 : -1;
    if (wire_length > (uint64_t)max_length || wire_length > (uint64_t)SIZE_MAX) {
        errno = EMSGSIZE;
        return -1;
    }

    data = malloc(wire_length == 0 ? 1 : (size_t)wire_length);
    if (data == NULL)
        return -1;

    if (wire_length > 0 && proto_recv_exact(fd, data, (size_t)wire_length) == -1) {
        free(data);
        return -1;
    }

    *payload = data;
    *length = (size_t)wire_length;
    return 1;
}

int proto_copy_exact(int socket_fd, int output_fd, uint64_t nbytes)
{
    unsigned char buffer[8192];

    while (nbytes > 0) {
        size_t chunk = nbytes > sizeof buffer ? sizeof buffer : (size_t)nbytes;
        ssize_t n = recv(socket_fd, buffer, chunk, 0);

        if (n < 0) {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (n == 0) {
            errno = ECONNRESET;
            return -1;
        }
        if (proto_write_all(output_fd, buffer, (size_t)n) == -1)
            return -1;
        nbytes -= (uint64_t)n;
    }

    return 0;
}

int proto_connect(const char *host, int port)
{
    struct addrinfo hints;
    struct addrinfo *addresses = NULL;
    struct addrinfo *address;
    char port_text[16];
    int fd = -1;
    int last_error = ECONNREFUSED;
    int gai_result;

    if (host == NULL || host[0] == '\0' || port < 1 || port > 65535) {
        errno = EINVAL;
        return -1;
    }

    if (snprintf(port_text, sizeof port_text, "%d", port) >=
        (int)sizeof port_text) {
        errno = EINVAL;
        return -1;
    }

    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    hints.ai_protocol = IPPROTO_TCP;

    gai_result = getaddrinfo(host, port_text, &hints, &addresses);
    if (gai_result != 0) {
        errno = EHOSTUNREACH;
        return -1;
    }

    for (address = addresses; address != NULL; address = address->ai_next) {
        fd = socket(address->ai_family, address->ai_socktype,
                    address->ai_protocol);
        if (fd == -1) {
            last_error = errno;
            continue;
        }

        if (connect(fd, address->ai_addr, address->ai_addrlen) == 0)
            break;

        last_error = errno;
        close(fd);
        fd = -1;
    }

    freeaddrinfo(addresses);
    if (fd == -1)
        errno = last_error;

    return fd;
}
