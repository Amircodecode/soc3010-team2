#!/usr/bin/env bash
#
# tests/zombies.sh - zero zombies (Details 1 §4.4, §5.4 row 10).
# First it runs four jobs that end in four different ways, so every path that
# reaps a child is used once:
#     echo hi               -> DONE 0
#     exit 3                -> DONE 3
#     sleep 5, timeout 1    -> KILLED TIMEOUT
#     sleep 30, cancelled   -> CANCELLED
# When they are finished it runs, for the worker and for the server:
#     ps -o pid,ppid,stat,comm --ppid <pid>
# PASS when no child is in state Z.
#
# Start the server and a worker first, then:
#     tests/zombies.sh                          pids found with pgrep -x worker / server
#     tests/zombies.sh <worker pid> <server pid>
#     tests/zombies.sh -n [...]                 only look, run no jobs

cd "$(dirname "$0")/.." || exit 1

HOST=${HOST:-127.0.0.1}                # server address, as in check.sh
C="./client $HOST 5000"
ID_RE='^T2-[0-9]+$'

NOJOBS=0
if [ "$1" = -n ]; then NOJOBS=1; shift; fi

# one_pid <name>: the pid of the one process called exactly <name>
one_pid() {
    local p
    p=$(pgrep -x "$1")
    if [ "$(echo "$p" | grep -c .)" != 1 ]; then
        echo "need exactly one process called $1, found: ${p:-none}; give the pids as arguments" >&2
        return 1
    fi
    echo "$p"
}

if [ -n "$1" ]; then WPID=$1; else WPID=$(one_pid worker) || exit 2; fi
if [ -n "$2" ]; then SPID=$2; else SPID=$(one_pid server) || exit 2; fi

submit() { timeout 5 $C submit "$1" "$2" | head -n 1; }
status() { timeout 5 $C status "$1" | head -n 1; }

if [ "$NOJOBS" = 0 ]; then
    end=$(( $(date +%s) + 20 ))
    ids="$(submit "echo hi" 10) $(submit "exit 3" 10) $(submit "sleep 5" 1)"
    cancel_id=$(submit "sleep 30" 60)
    for id in $ids $cancel_id; do
        [[ $id =~ $ID_RE ]] || { echo "a submit failed: ids \"$ids $cancel_id\""; exit 2; }
    done
    echo "jobs: $ids $cancel_id"

    # cancel the last job while it runs (with K=1 it waits behind the others)
    until [ "$(status "$cancel_id")" = "$cancel_id RUNNING" ]; do
        if [ "$(date +%s)" -ge "$end" ]; then echo "$cancel_id never RUNNING"; exit 2; fi
        sleep 0.25
    done
    timeout 5 $C cancel "$cancel_id" | head -n 1

    # wait until all four are finished: no longer QUEUED or RUNNING
    for id in $ids $cancel_id; do
        while :; do
            s=$(status "$id")
            case "$s" in
                *" QUEUED" | *" RUNNING" | "") ;;
                *) echo "$s"; break ;;
            esac
            if [ "$(date +%s)" -ge "$end" ]; then echo "$id not finished: \"$s\""; exit 2; fi
            sleep 0.25
        done
    done
    sleep 0.5       # give the reaper a moment
fi

fail=0
# look <name> <pid>: print its children and fail on any zombie
look() {
    local z
    if ! kill -0 "$2" 2>/dev/null; then
        echo "$1: no process $2"
        fail=1
        return
    fi
    echo "== $1 (pid $2): ps -o pid,ppid,stat,comm --ppid $2"
    ps -o pid,ppid,stat,comm --ppid "$2"
    z=$(ps -o pid=,stat= --ppid "$2" | awk '$2 ~ /^Z/ { print $1 }')
    if [ -n "$z" ]; then
        echo "zombie(s) under the $1: $(echo $z)"
        fail=1
    fi
}
look worker "$WPID"
look server "$SPID"

if [ "$fail" = 0 ]; then
    echo "zombies: PASS"
    exit 0
fi
echo "zombies: FAIL"
exit 1
