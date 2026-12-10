# SOC3010 Operating Systems — Term Project, Team 2

A small job runner in C: a **client** submits shell commands, a **server** keeps the queue
and decides which job runs next, and a **worker** on another machine runs each job.

Job ids issued by this team: `T2-1`, `T2-2`, …

## Team

**Team number:** 2
**Team leader:** Nazarov Amirjon

| Component | Owner |
|---|---|
| Protocol and client | Mannopov Abbos |
| Scheduler and policy | Nusratullayev Sanjarbek |
| Worker and limits | Olimov Ruslan |
| Durability and recovery | Muxitdinov Alijon |
| Operations and report | Nazarov Amirjon |
| Testing and load | Ofoqov Abdulboriy |

## Build

```
make
```

Produces `server`, `worker` and `client` in the root. `make clean` removes them.
Needs only `build-essential` on Ubuntu 22.04 or 24.04.

## Run

```
./server <port>
./worker <server-host> <server-port> [K]
./client <server-host> <server-port> <verb> ...
```

Client verbs: `submit "<command>" <timeout> [priority]`, `status <id>`, `cancel <id>`, `fetch <id>`.

## Layout

```
src/      server.c, sched.c, jobs.c (server), worker.c, client.c, proto.c (shared by all three)
          net.h (from Homework 2) and journal.h (Details 2) are the given files, unchanged
tests/    test scripts
```

The server keeps its journal in `jobs.log` and job output in `out/`, both in the directory it was
started from. Neither is part of the repository.
