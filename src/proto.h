#ifndef PROTO_H
#define PROTO_H

#include <stddef.h>
#include <stdint.h>

/* Protocol limits. Commands are kept below journal.h's 4095-byte line limit. */
#define PROTO_MAX_LINE 8192
#define PROTO_MAX_ID 63
#define PROTO_MAX_COMMAND 4000

/* Send all bytes or fail. Returns 0 on success and -1 on error. */
int proto_send_all(int fd, const void *data, size_t length);

/* Receive exactly length bytes. EOF before that is an error. */
int proto_recv_exact(int fd, void *buffer, size_t length);

/* Write all bytes to an ordinary file descriptor, such as stdout. */
int proto_write_all(int fd, const void *data, size_t length);

/* Send one LF-terminated text line. The input must not contain CR or LF. */
int send_line(int fd, const char *line);

/*
 * Read one LF-terminated line, without LF.
 * Returns 1 for a complete line, 0 for clean EOF before any byte, -1 for
 * an I/O error, an unterminated line, an embedded NUL/CR, or an overlong line.
 */
int proto_read_line(int fd, char *buffer, size_t capacity);

/* A length-prefixed body is: decimal byte count + LF + exactly that many bytes. */
int proto_send_payload(int fd, const void *payload, size_t length);
int proto_read_u64_line(int fd, uint64_t *value);
int proto_recv_payload(int fd, void **payload, size_t *length, size_t max_length);

/* Copy exactly nbytes from a socket to an output descriptor, without buffering
 * the whole body in memory. */
int proto_copy_exact(int socket_fd, int output_fd, uint64_t nbytes);

/* IPv4 TCP connect. Unlike net.h's client_connect(), this returns -1 on error
 * and never prints or exits, so client.c can implement the required exit 3. */
int proto_connect(const char *host, int port);

#endif
