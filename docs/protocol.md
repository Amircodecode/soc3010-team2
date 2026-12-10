# Job Runner Wire Protocol

Version 1.0. Client, server, and worker use TCP. The client opens one connection
per request. A worker keeps one connection open after its handshake.

## Framing

1. A text message is one line of ASCII fields separated by single spaces and
   terminated by `\n` (LF). There is no CRLF.
2. TCP is a byte stream. Receivers must read in a loop until the line delimiter
   or the exact body length arrives. One `write()` is not one message, and one
   `read()` is not guaranteed to return a whole message.
3. A binary/output body is framed by a decimal byte count followed by `\n`,
   followed by exactly that many bytes. Do not add a delimiter after the body.
   The next message begins immediately after the last body byte.
4. Decimal fields contain digits only. Commands contain no CR or LF. The
   command is always the final field and is not split into words.
5. Job IDs have the form `T<team-number>-<job-number>`, for example `T12-7`.
   The server assigns IDs and must never issue an ID twice.
6. A command is 1 to 4000 bytes. This keeps the corresponding journal record
   safely below `JOURNAL_LINE` (4096 bytes including the terminating LF).

## Client to server

Each connection carries exactly one request. The server sends one response,
then closes that client connection.

| Request line | Meaning | Response |
|---|---|---|
| `SUBMIT <timeout> <priority> <command...>` | Submit a shell command. Timeout is whole seconds and at least 1. Priority is 0 to 9. The client sends 0 when the optional CLI priority is omitted. | The newly assigned job ID alone, e.g. `T12-7`. The server must journal the accepted job before sending this ID. |
| `STATUS <id>` | Ask for the current state. | `<id> QUEUED`, `<id> RUNNING`, `<id> DONE <exit-code>`, `<id> KILLED TIMEOUT`, `<id> KILLED SIGNAL <signal-number>`, or `<id> CANCELLED`. |
| `CANCEL <id>` | Cancel a queued or running job. | `<id> CANCELLED` when cancellation succeeds, or `<id> ALREADY FINISHED` when it has already finished. |
| `FETCH <id>` | Fetch captured stdout and stderr, merged in the order written. | If unfinished: `<id> NOT FINISHED`. If finished: `OUTPUT <nbytes>\n` followed by exactly `nbytes` output bytes. |

For any request that names an ID the server has never issued, respond with
`<id> UNKNOWN`. This applies to `STATUS`, `CANCEL`, and `FETCH`.

A malformed request or a request with an invalid field may receive
`ERROR <code> <message>`. The client prints an `ERROR` response to stderr and
exits with code 1. A server must not send debugging text before or after a
protocol response.

## Server to worker

A worker initiates its TCP connection to the server. The first line from the
worker is `HELLO <K>`, where K is the worker's maximum number of simultaneous
jobs. The server registers the worker and starts sending `RUN` messages when jobs are available. No separate handshake reply is sent.

| Message | Meaning |
|---|---|
| `RUN <id> <timeout> <command...>` | Server assigns a job. The command is the final field and is passed to `/bin/sh -c` unchanged. |
| `CANCEL <id>` | Server asks the worker to cancel the named running job. |

## Worker to server

A worker sends one result for each job. The result header includes the output
length, followed by the exact output bytes:

| Message | Meaning |
|---|---|
| `RESULT <id> DONE <exit-code> <nbytes>\n<output>` | Job exited normally. `exit-code` is the shell command's exit status. |
| `RESULT <id> KILLED TIMEOUT 0 <nbytes>\n<output>` | Worker killed the job after its timeout. |
| `RESULT <id> KILLED SIGNAL <signal-number> <nbytes>\n<output>` | Job was killed by a signal not classified as timeout or cancellation. |
| `RESULT <id> CANCELLED 0 <nbytes>\n<output>` | Worker completed a cancellation requested by the server. |

After the `nbytes` body, the worker may send its next line message on the same
connection. `nbytes` is the exact number of following bytes, not a count of
characters or lines.

## Client command line and exit codes

```text
./client <host> <port> submit "<command>" <timeout> [priority]
./client <host> <port> status <id>
./client <host> <port> cancel <id>
./client <host> <port> fetch <id>
```

| Case | Standard output | Standard error | Exit |
|---|---|---|---:|
| Successful submit | Job ID only | empty | 0 |
| Successful status | One status line | empty | 0 |
| Successful cancel | `<id> CANCELLED` | empty | 0 |
| Cancel already finished | `<id> ALREADY FINISHED` | empty | 1 |
| Successful fetch | Exact output bytes only | empty | 0 |
| Fetch unfinished | empty | `<id> NOT FINISHED` | 1 |
| Unknown ID for status/cancel/fetch | `<id> UNKNOWN` | empty | 2 |
| Cannot connect | empty | `client: cannot connect to <host>:<port>` | 3 |
| Invalid local arguments or protocol/communication error | empty, unless fetch had already streamed bytes | Diagnostic | 1 |

The first line of standard output for non-fetch commands contains only the
contracted result. The fetch command never prints a header or an extra newline.

## C helper API

`src/proto.h` and `src/proto.c` provide `send_line`, `proto_read_line`,
`proto_send_payload`, `proto_read_u64_line`, `proto_recv_payload`,
`proto_copy_exact`, and the complete-send/complete-receive functions. They handle
partial TCP reads/writes and `EINTR`. `proto_connect` returns `-1` instead of
printing or exiting, so the client can return the required exit code 3.
