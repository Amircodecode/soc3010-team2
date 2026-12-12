# Job Runner Wire Protocol

Version 1.1. This document describes the current Team 2 implementation in `server.c`, `worker.c`, and the client.

## 1. Connections and framing

- Client and server use TCP. Each client connection carries exactly one request. The server sends one response and closes that connection.
- A worker opens one TCP connection to the server, sends `HELLO <K>`, and keeps the connection open for `RUN`, `CANCEL`, and `RESULT` messages.
- A text header is one line of ASCII fields separated by single spaces and terminated by LF (`\n`). TCP is a byte stream. Code must read or write in loops because one `read()` or `write()` is not guaranteed to transfer a complete message.
- A message with a body uses a decimal byte count in its header, then LF, then exactly that many bytes. There is no extra delimiter after the body. The body can contain any byte values, including newlines, NUL bytes, or no final newline.
- Commands are the final field. They are passed to `/bin/sh -c` and are not split into separate words by the worker. A command must contain 1 to 4000 bytes and must not contain CR or LF.
- Job IDs created by this server have the form `T2-<job-number>`, for example `T2-7`. The server assigns the ID.

## 2. Client to server

Each row below is one client request. After handling it, the server closes the client connection.

| Request | Meaning | Server response |
|---|---|---|
| `SUBMIT <timeout> <priority> <command...>` | Submit a command. Timeout is 1 to 1,000,000 seconds. Priority is 0 to 9. | Job ID only, for example `T2-7`. If the job cannot be saved, an `ERROR` line is returned. |
| `STATUS <id>` | Ask for a job's state. | `<id> QUEUED`, `<id> RUNNING`, `<id> DONE <exit-code>`, `<id> KILLED TIMEOUT`, `<id> KILLED SIGNAL <signal-number>`, or `<id> CANCELLED`. |
| `CANCEL <id>` | Cancel a queued or running job. | `<id> CANCELLED`, `<id> ALREADY FINISHED`, or an `ERROR` line. A running job is not confirmed as cancelled until the worker's `RESULT ... CANCELLED` has been received and processed. |
| `FETCH <id>` | Fetch the captured command output. Stdout and stderr are merged by the worker. | If the job is unfinished: `<id> NOT FINISHED`. If finished: `OUTPUT <nbytes>\n` followed by exactly `nbytes` output bytes. |

For an ID token that is not a job issued by this server, `STATUS`, `CANCEL`, and `FETCH` return `<id> UNKNOWN`. For example, `STATUS hello` returns `hello UNKNOWN`. An empty ID, an ID longer than the protocol limit, or an ID containing a space is rejected with `ERROR 400 bad id`.

### Server error responses

The server currently sends these exact error lines:

| Error line | When it is sent |
|---|---|
| `ERROR 400 bad SUBMIT fields` | SUBMIT timeout or priority fields are invalid. |
| `ERROR 400 command must be 1-4000 bytes` | SUBMIT command is empty or longer than 4000 bytes. |
| `ERROR 400 bad id` | ID field is empty, too long, or contains a space. |
| `ERROR 400 unknown request` | Request does not begin with a supported request name. |
| `ERROR 500 could not save the job` | Server cannot save a submitted job. |
| `ERROR 500 status failed` | Server cannot construct the status response. |
| `ERROR 500 cannot read the output` | Server cannot read the saved output for FETCH. |
| `ERROR 500 could not save the cancel` | Server cannot save the cancellation state. |
| `ERROR 503 the job's worker is not reachable` | Server cannot send CANCEL to the worker assigned to the running job. |
| `ERROR 504 worker did not confirm the cancel` | The server did not receive a confirmed cancellation within 3 seconds. |

The client prints an `ERROR ...` response exactly as received to stderr and exits with code 1.

## 3. Server to worker

The worker connects to the server and sends `HELLO <K>` as its first line, where `K` is its maximum number of simultaneous jobs (1 to 64). The server does not send a separate handshake reply.

| Message | Meaning |
|---|---|
| `RUN <id> <timeout> <command...>` | Assign the job to this worker. The worker runs the command using `/bin/sh -c`. |
| `CANCEL <id>` | Ask the worker to cancel that running job. The worker does not send a separate textual acknowledgement. It reports the job result using `RESULT <id> CANCELLED 0 <nbytes>\n` followed by the output body. |

When a queued job is cancelled, the server can mark it cancelled and answer the client immediately without sending a worker message.

When cancelling a running job, the server sends `CANCEL <id>` to the worker and waits up to 3 seconds. If the worker's `RESULT ... CANCELLED` is received and processed, the server answers `<id> CANCELLED`. If the job finishes normally before cancellation is confirmed, the server answers `<id> ALREADY FINISHED`. If the worker cannot be reached, the server answers `ERROR 503 the job's worker is not reachable`. If no confirmation arrives within 3 seconds, the server answers `ERROR 504 worker did not confirm the cancel`.

## 4. Worker to server

The worker sends one result for each completed job. The header is followed by exactly `nbytes` bytes of captured output:

| Message header | Meaning |
|---|---|
| `RESULT <id> DONE <exit-code> <nbytes>\n` | The command exited normally. `exit-code` is its exit status. |
| `RESULT <id> KILLED TIMEOUT 0 <nbytes>\n` | The worker killed the command because its timeout expired. |
| `RESULT <id> KILLED SIGNAL <signal-number> <nbytes>\n` | The command was killed by a signal. |
| `RESULT <id> CANCELLED 0 <nbytes>\n` | The worker completed a cancellation requested by the server. |

After the body, the worker may send its next line message on the same connection. The body is exactly `nbytes` long. The worker merges stdout and stderr into one byte stream. The current worker retains at most 64 MiB of output per job; bytes beyond that limit are discarded while the worker continues draining the pipe.

## 5. Worker disconnect and retry behavior

If a worker disconnects while it has jobs in `RUNNING`, the server changes those jobs back to `QUEUED`, records the change, and dispatches them again when a worker slot is available. The retried command starts from the beginning. A command may therefore run again if its worker disconnects before the result is accepted.

## 6. Client command line and exit codes

```text
./client <host> <port> submit "<command>" <timeout> [priority]
./client <host> <port> status <id>
./client <host> <port> cancel <id>
./client <host> <port> fetch <id>
```

| Case | Standard output | Standard error | Exit code |
|---|---|---|---:|
| Successful submit | Job ID only | Empty | 0 |
| Successful status | One status line | Empty | 0 |
| Successful cancel | `<id> CANCELLED` | Empty | 0 |
| Cancel already finished | `<id> ALREADY FINISHED` | Empty | 1 |
| Successful fetch | Exact output bytes only | Empty | 0 |
| Fetch unfinished | Empty | `<id> NOT FINISHED` | 1 |
| Unknown ID for status/cancel/fetch | `<id> UNKNOWN` | Empty | 2 |
| Cannot connect | Empty | `client: cannot connect to <host>:<port>` | 3 |
| Server `ERROR ...` response | Empty | Exact error line | 1 |
| Other local argument or communication error | Empty, unless fetch had already copied some bytes | Client diagnostic | 1 |

The client does not print the `OUTPUT <nbytes>` header for FETCH. It copies exactly the announced number of body bytes to stdout, then exits. It does not add a newline. Therefore an empty output produces no stdout bytes, and an output such as `printf abc` remains exactly `abc`.

## 7. Startup messages

These are process log lines on stdout, not TCP protocol messages:

```text
server: listening on port <p>
worker: connected to <host>:<port>, K=<K>
```
