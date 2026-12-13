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
The priority is 0–9 (default 0); the server picks the waiting job with the highest
priority + seconds waited / 5.

## Run on two machines

Two Ubuntu 24.04 virtual machines (QEMU/KVM) joined by a private network on `ens4`:
vm-server is 192.168.100.10, vm-worker is 192.168.100.20. Two laptops work the same way.

```
vm-server:  git clone https://github.com/Amircodecode/soc3010-team2.git && cd soc3010-team2 && make
            ./server 5000
vm-worker:  git clone https://github.com/Amircodecode/soc3010-team2.git && cd soc3010-team2 && make
            ./worker 192.168.100.10 5000 1
any VM:     ./client 192.168.100.10 5000 submit 'echo hello from $(hostname)' 10
            ./client 192.168.100.10 5000 status T2-1        ->  T2-1 DONE 0
            ./client 192.168.100.10 5000 fetch T2-1         ->  hello from vm-worker
both:       ip a
```

If the server is killed (`kill -9`) and started again in the same directory, it reads `jobs.log`
and every accepted job is still there; jobs that were RUNNING go back to QUEUED. The worker
does not reconnect by itself: start it again after the server.

## Tests

```
tests/check.sh              all 13 rows of Details 1 (builds, starts a server and a worker)
tests/check.sh 4 5 12       only some rows (row 1 always runs)
HOST=192.168.100.10 tests/check.sh    the same, with the server's address instead of 127.0.0.1
tests/fds.sh                no leaked descriptors around 100 jobs
tests/zombies.sh            no zombie children
tests/load8.sh              8 clients at once: 8 different ids, all DONE 0
```

`check.sh` starts its own server and worker. `fds.sh`, `zombies.sh` and `load8.sh` need them
already running: `./server 5000 &` and `./worker 127.0.0.1 5000 1 &`.

## Layout

```
src/      server.c, sched.c, jobs.c (server), worker.c, client.c, proto.c (shared by all three)
          net.h (from Homework 2) and journal.h (Details 2) are the given files, unchanged
docs/     protocol.md: every message, its fields and its answer
tests/    check.sh, fds.sh, zombies.sh, load8.sh
report.pdf
```

The server keeps its journal in `jobs.log` and job output in `out/`, both in the directory it was
started from. Neither is part of the repository.
