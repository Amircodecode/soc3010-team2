#!/usr/bin/env bash
#
# tests/fds.sh - zero leaked file descriptors (Details 1 §4.4, §5.4 row 11).
# Counts the open descriptors of the server and the worker with
#     ls /proc/<pid>/fd | wc -l
# runs 100 "echo hi" jobs, waits until all of them are DONE 0, and counts again.
# PASS when both numbers are the same before and after.
# When a number grows it prints the new descriptors and what they point to:
#     socket:[...]   a connection that was never closed
#     pipe:[...]     a pipe end that was never closed
#     /some/path     a file (job output?) that was never closed
#
# Start the server and a worker first, then:
#     tests/fds.sh                              100 jobs, pids found with pgrep -x server / worker
#     tests/fds.sh 500                          500 jobs
#     tests/fds.sh 100 <server pid> <worker pid>

cd "$(dirname "$0")/.." || exit 1

HOST=${HOST:-127.0.0.1}                # server address, as in check.sh
C="./client $HOST 5000"
ID_RE='^T2-[0-9]+$'
N=${1:-100}
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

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

if [ -n "$2" ]; then SPID=$2; else SPID=$(one_pid server) || exit 2; fi
if [ -n "$3" ]; then WPID=$3; else WPID=$(one_pid worker) || exit 2; fi
for p in "$SPID" "$WPID"; do
    [ -d "/proc/$p/fd" ] || { echo "no /proc/$p/fd (wrong pid, or not Linux?)"; exit 2; }
done

count() { ls /proc/$1/fd | wc -l; }

# list <pid>: one line per open descriptor, e.g. "4 -> socket:[12345]"
list() {
    local f
    for f in /proc/$1/fd/*; do
        echo "${f##*/} -> $(readlink "$f")"
    done
}

list "$SPID" >"$TMP/server.before"
list "$WPID" >"$TMP/worker.before"
s0=$(count "$SPID")
w0=$(count "$WPID")
echo "before: server $s0, worker $w0"

echo "submitting $N \"echo hi\" jobs..."
ids=()
for ((i = 1; i <= N; i++)); do
    id=$(timeout 5 $C submit "echo hi" 10 | head -n 1)
    [[ $id =~ $ID_RE ]] || { echo "submit $i failed: \"$id\""; exit 2; }
    ids+=("$id")
done

echo "waiting until all $N are DONE 0..."
end=$(( $(date +%s) + 120 ))
for id in "${ids[@]}"; do
    until [ "$(timeout 5 $C status "$id" | head -n 1)" = "$id DONE 0" ]; do
        if [ "$(date +%s)" -ge "$end" ]; then
            echo "$id is not DONE 0 after 120 s"
            exit 2
        fi
        sleep 0.2
    done
done
sleep 1         # let both programs close what they still hold

s1=$(count "$SPID")
w1=$(count "$WPID")
echo "after:  server $s1, worker $w1"

fail=0
# compare <name> <pid> <before> <after>
compare() {
    if [ "$3" = "$4" ]; then
        echo "$1: same before and after ($3)"
        return
    fi
    fail=1
    echo "$1: $3 before, $4 after; new descriptors:"
    list "$2" >"$TMP/$1.after"
    diff "$TMP/$1.before" "$TMP/$1.after" | sed -n 's/^> /    /p'
}
compare server "$SPID" "$s0" "$s1"
compare worker "$WPID" "$w0" "$w1"

if [ "$fail" = 0 ]; then
    echo "fds: PASS"
    exit 0
fi
echo "fds: FAIL"
exit 1
