#!/usr/bin/env bash
#
# tests/check.sh - runs the 13 checked rows by itself and prints PASS or FAIL
# for each one:
#     rows 1-12  Details 1, section 5.4
#     row  13    Details 2, section 4
#
#     tests/check.sh            all 13 rows
#     tests/check.sh 2 3 9      only rows 2, 3 and 9 (row 1 always runs:
#                               it builds and starts the server and the worker)
#
# Like the assistant's script it runs everything on one machine over 127.0.0.1
# by default; HOST=<server address> tests/check.sh uses another address,
# and from the client it compares only the FIRST line of standard output and
# the exit code. "Within 2 s" in a row is generous: like the assistant's script
# we wait twice that (4 s). Written for Ubuntu: rows 10 and 11 need
# ps --ppid and /proc.

# Messages in English on every laptop: on a Russian system ls prints
# "Нет такого файла" and row 3 would fail although the code is right.
export LC_ALL=C

cd "$(dirname "$0")/.." || exit 1      # always run from the repository root

HOST=${HOST:-127.0.0.1}                # server address: HOST=192.168.100.10 tests/check.sh
PORT=5000
C="./client $HOST $PORT"
TEAM=T2                                # our job ids are T2-1, T2-2, ...
ID_RE="^$TEAM-[0-9]+\$"
SERVER_LINE="server: listening on port $PORT"
WORKER_LINE="worker: connected to $HOST:$PORT, K=1"

PASSED=0
TOTAL=0
SPID=          # pid of the server we started
WPID=          # pid of the worker we started
NCPID=         # pid of the silent nc client (row 8)
ROW_IDS=()     # ids the current row submitted, cancelled by clean_row


# ---------------------------------------------------------------- helpers

now_ms() { date +%s%3N; }

# Every row does: start_row N, then bad "..." for each problem, then end_row.
start_row() { ROW=$1; WHY=; ROW_IDS=(); TOTAL=$((TOTAL + 1)); }
bad()       { WHY="${WHY:+$WHY; }$*"; }
end_row() {
    if [ -z "$WHY" ]; then
        echo "row $ROW: PASS"
        PASSED=$((PASSED + 1))
    else
        echo "row $ROW: FAIL (got $WHY)"
    fi
    clean_row
}

# The commands the rows run as jobs. A job left running would keep the only
# worker (K=1) busy, and then the next rows would fail too.
JOB_CMDS=("sleep 100" "sleep 30" "sleep 3" "sleep 2")

# clean_row: each row starts clean. After a FAIL, cancel every job of the row
# that is still QUEUED or RUNNING, so it is not run later; then kill any job
# process that is still there, and give the worker a moment to report it.
# A row that passed has nothing left, so this costs nothing then.
clean_row() {
    local id p left=0
    if [ -n "$WHY" ] && [ -x ./client ]; then
        for id in "${ROW_IDS[@]}"; do
            c status "$id"
            case "$OUT" in
                "$id QUEUED" | "$id RUNNING") c cancel "$id" ;;
            esac
        done
    fi
    for p in "${JOB_CMDS[@]}"; do
        pgrep -xf "$p" >/dev/null || continue
        pkill -KILL -xf "$p"
        left=1
    done
    [ "$left" = 1 ] && sleep 1
    ROW_IDS=()
}

# c <verb> <args...>: the same as $C <verb> <args...>, at most 5 s, and it
# remembers the answer: OUT = first line of stdout, ALL = all of stdout,
# ERR = first line of stderr, RC = exit code.
c() {
    timeout 5 $C "$@" >"$WORK/out" 2>"$WORK/err"
    RC=$?
    OUT=$(head -n 1 "$WORK/out")
    ALL=$(cat "$WORK/out")
    ERR=$(head -n 1 "$WORK/err")
    # remember the ids this row submitted, for clean_row
    [ "$1" = submit ] && [ "$RC" = 0 ] && [[ $OUT =~ $ID_RE ]] && ROW_IDS+=("$OUT")
    return 0
}

# got: what the last client call gave, for a FAIL message.
got() {
    local s="\"$OUT\" exit $RC"
    [ "$RC" = 124 ] && s="$s (client timed out after 5 s)"
    [ -n "$ERR" ] && s="$s, stderr \"$ERR\""
    echo "$s"
}

# expect <label> <first line> <exit code>: check the last client call.
expect() {
    [ "$OUT" = "$2" ] && [ "$RC" = "$3" ] && return 0
    bad "$1 $(got), want \"$2\" exit $3"
    return 1
}

# expect_id <label>: the last client call printed a job id alone and exited 0.
expect_id() {
    [ "$RC" = 0 ] && [[ $OUT =~ $ID_RE ]] && return 0
    bad "$1 $(got), want an id like $TEAM-7 exit 0"
    return 1
}

# have_client: rows 2-13 need ./client, fail at once without it.
have_client() {
    [ -x ./client ] && return 0
    bad "no ./client (make failed?)"
    return 1
}

# wait_status <id> <first line> <seconds>: ask status every 0.25 s until it
# prints <first line>.
wait_status() {
    local end=$(( $(now_ms) + $3 * 1000 ))
    while :; do
        c status "$1"
        [ "$OUT" = "$2" ] && [ "$RC" = 0 ] && return 0
        [ "$(now_ms)" -ge "$end" ] && return 1
        sleep 0.25
    done
}

# wait_all_done <deadline in ms> <id...>: true when every id says
# "<id> DONE 0" before the deadline.
wait_all_done() {
    local end=$1 id
    shift
    for id in "$@"; do
        while :; do
            c status "$id"
            [ "$OUT" = "$id DONE 0" ] && break
            [ "$(now_ms)" -ge "$end" ] && return 1
            sleep 0.25
        done
    done
}

# none_running <command>: no process has exactly this command line
# (pgrep -xf). Gives it up to 1 s to die.
none_running() {
    local i
    for i in 1 2 3 4 5 6 7 8 9 10; do
        pgrep -xf "$1" >/dev/null || return 0
        sleep 0.1
    done
    bad "pgrep -xf \"$1\" still finds pid $(pgrep -xf "$1" | tr '\n' ' ')"
    return 1
}

# gone <pid>: the process has exited (a zombie of THIS script counts as exited).
gone() {
    local st
    st=$(ps -o stat= -p "$1" 2>/dev/null | tr -d ' ')
    [ -z "$st" ] || [ "${st#Z}" != "$st" ]
}

# wait_gone <pid> <seconds>
wait_gone() {
    local end=$(( $(now_ms) + $2 * 1000 ))
    until gone "$1"; do
        [ "$(now_ms)" -ge "$end" ] && return 1
        sleep 0.1
    done
}

# wait_line <file> <text> <seconds>: until the first line of the file is <text>.
wait_line() {
    local end=$(( $(now_ms) + $3 * 1000 ))
    until [ "$(head -n 1 "$1" 2>/dev/null)" = "$2" ]; do
        [ "$(now_ms)" -ge "$end" ] && return 1
        sleep 0.1
    done
}

# first_line_problem <name> <wanted line>: why a start line did not come.
first_line_problem() {
    local line err
    line=$(head -n 1 "$WORK/$1.out" 2>/dev/null)
    err=$(head -n 1 "$WORK/$1.err" 2>/dev/null)
    if [ -z "$line" ]; then line="nothing (missing fflush(stdout)?)"; else line="\"$line\""; fi
    bad "$1 printed $line${err:+, stderr \"$err\"}, want \"$2\""
}

# start_server <name> / start_worker <name>: start it in the background,
# stdout to $WORK/<name>.out, stderr to $WORK/<name>.err, and wait up to 4 s
# for its start line.
start_server() {
    ./server $PORT >"$WORK/$1.out" 2>"$WORK/$1.err" &
    SPID=$!
    wait_line "$WORK/$1.out" "$SERVER_LINE" 4 || first_line_problem "$1" "$SERVER_LINE"
}
start_worker() {
    ./worker $HOST $PORT 1 >"$WORK/$1.out" 2>"$WORK/$1.err" &
    WPID=$!
    wait_line "$WORK/$1.out" "$WORKER_LINE" 4 || first_line_problem "$1" "$WORKER_LINE"
}

# stop <pid>: SIGTERM, and SIGKILL if it is still there after 3 s.
stop() {
    [ -n "$1" ] || return 0
    kill -TERM "$1" 2>/dev/null
    wait_gone "$1" 3 || kill -9 "$1" 2>/dev/null
    wait "$1" 2>/dev/null
}

# On exit (also on Ctrl-C) stop everything this script started.
cleanup() {
    [ -n "$NCPID" ] && kill "$NCPID" 2>/dev/null
    stop "$WPID"
    stop "$SPID"
}


# ---------------------------------------------------------------- the rows

# 1  make ; ./server 5000 & ; ./worker 127.0.0.1 5000 1 &
#    -> three executables; the two start lines are printed
row1() {
    start_row 1
    rm -f jobs.log      # start like a fresh clone: no journal
    rm -rf out          # and no old job output
    make >"$WORK/make.log" 2>&1 || bad "make failed: $(tail -n 1 "$WORK/make.log")"
    for p in server worker client; do
        [ -x "$p" ] || bad "no ./$p"
    done
    if [ -x server ] && [ -x worker ]; then
        start_server server
        start_worker worker
    fi
    end_row
}

# 2  $C submit "echo hello" 10 -> id ; 2 s later $C status <id> ; $C fetch <id>
#    -> an id ; <id> DONE 0 ; hello
row2() {
    start_row 2
    have_client || { end_row; return; }
    local id
    c submit "echo hello" 10
    expect_id "submit" || { end_row; return; }
    id=$OUT
    sleep 2
    c status "$id"; expect "status" "$id DONE 0" 0
    c fetch "$id";  expect "fetch" "hello" 0
    end_row
}

# 3  $C submit "exit 3" 10 ; $C submit "ls /nonexistent" 10 ; status and fetch of both
#    -> DONE 3 ; DONE 2 and the fetched output contains "No such file"
row3() {
    start_row 3
    have_client || { end_row; return; }
    local a b
    c submit "exit 3" 10
    expect_id "submit \"exit 3\"" || { end_row; return; }
    a=$OUT
    c submit "ls /nonexistent" 10
    expect_id "submit \"ls /nonexistent\"" || { end_row; return; }
    b=$OUT
    wait_status "$a" "$a DONE 3" 4 || expect "status $a" "$a DONE 3" 0
    wait_status "$b" "$b DONE 2" 4 || expect "status $b" "$b DONE 2" 0
    c fetch "$a"; expect "fetch $a" "" 0
    c fetch "$b"
    [ "$RC" = 0 ] || bad "fetch $b $(got), want exit 0"
    case "$ALL" in
        *"No such file"*) ;;
        *) bad "fetch $b \"$OUT\", want it to contain \"No such file\" (is stderr captured?)" ;;
    esac
    end_row
}

# 4  $C submit "sleep 100" 2 ; 4 s later $C status <id> ; then pgrep -xf "sleep 100"
#    -> KILLED TIMEOUT ; pgrep finds nothing
row4() {
    start_row 4
    have_client || { end_row; return; }
    local id
    c submit "sleep 100" 2
    expect_id "submit" || { end_row; return; }
    id=$OUT
    sleep 4
    c status "$id"; expect "status" "$id KILLED TIMEOUT" 0
    none_running "sleep 100"
    end_row
}

# 5  $C submit "sleep 30" 60 ; 1 s later status ; $C cancel <id> ; status ;
#    pgrep -xf "sleep 30"
#    -> RUNNING ; CANCELLED ; CANCELLED ; nothing running
row5() {
    start_row 5
    have_client || { end_row; return; }
    local id
    c submit "sleep 30" 60
    expect_id "submit" || { end_row; return; }
    id=$OUT
    sleep 1
    c status "$id"; expect "status" "$id RUNNING" 0
    c cancel "$id"; expect "cancel" "$id CANCELLED" 0
    c status "$id"; expect "status after cancel" "$id CANCELLED" 0
    none_running "sleep 30"
    end_row
}

# 6  With K = 1: three "sleep 3" jobs submitted back to back ;
#    pgrep -xfc "sleep 3" every half second until all three are DONE
#    -> the count never exceeds 1 ; all three DONE 0 within 12 s
row6() {
    start_row 6
    have_client || { end_row; return; }
    local ids=() i n max=0 finished end
    end=$(( $(now_ms) + 12000 ))
    for i in 1 2 3; do
        c submit "sleep 3" 10
        expect_id "submit $i" || { end_row; return; }
        ids+=("$OUT")
    done
    while :; do
        n=$(pgrep -xfc "sleep 3")
        [ "$n" -gt "$max" ] && max=$n
        finished=0
        for i in "${ids[@]}"; do
            c status "$i"
            [ "$OUT" = "$i DONE 0" ] && finished=$((finished + 1))
        done
        [ "$finished" = 3 ] && break
        if [ "$(now_ms)" -ge "$end" ]; then
            bad "only $finished of 3 DONE 0 after 12 s, last status \"$OUT\""
            break
        fi
        sleep 0.5
    done
    [ "$max" -le 1 ] || bad "$max \"sleep 3\" running at the same time with K=1"
    end_row
}

# 7  Eight clients started in the same second, each $C submit "sleep 2" 10
#    -> eight different ids within 2 s ; all eight DONE 0 within 25 s
row7() {
    start_row 7
    have_client || { end_row; return; }
    local i rc id t0 took n pid=() ids=()
    t0=$(now_ms)
    for i in 1 2 3 4 5 6 7 8; do
        timeout 5 $C submit "sleep 2" 10 >"$WORK/row7.$i" 2>/dev/null &
        pid[$i]=$!
    done
    for i in 1 2 3 4 5 6 7 8; do
        wait "${pid[$i]}"
        rc=$?
        id=$(head -n 1 "$WORK/row7.$i")
        if [ "$rc" = 0 ] && [[ $id =~ $ID_RE ]]; then
            ids+=("$id")
            ROW_IDS+=("$id")
        else
            bad "client $i \"$id\" exit $rc"
        fi
    done
    took=$(( $(now_ms) - t0 ))
    [ "$took" -le 4000 ] || bad "the ids took $took ms, want within 2 s"
    n=$(printf '%s\n' "${ids[@]}" | sort -u | grep -c .)
    if [ "${#ids[@]}" = 8 ] && [ "$n" != 8 ]; then
        bad "only $n different ids: ${ids[*]}"
    fi
    if [ "${#ids[@]}" -gt 0 ]; then
        wait_all_done $(( t0 + 25000 )) "${ids[@]}" ||
            bad "not all DONE 0 within 25 s, last status \"$OUT\""
    fi
    end_row
}

# 8  nc $HOST 5000 connects and types nothing ; meanwhile $C submit "echo x" 10
#    -> the submit gets its id within 2 s
row8() {
    start_row 8
    have_client || { end_row; return; }
    local t0 took
    # "sleep 20 |" keeps nc's input open, so nc stays connected and says nothing
    sleep 20 | nc $HOST $PORT >/dev/null 2>&1 &
    NCPID=$!
    sleep 0.5
    t0=$(now_ms)
    c submit "echo x" 10
    took=$(( $(now_ms) - t0 ))
    if expect_id "submit while nc is connected"; then
        [ "$took" -le 4000 ] || bad "the id took $took ms, want within 2 s"
    fi
    kill "$NCPID" 2>/dev/null
    wait "$NCPID" 2>/dev/null
    NCPID=
    end_row
}

# 9  $C status T2-99999
#    -> T2-99999 UNKNOWN, exit code 2
row9() {
    start_row 9
    have_client || { end_row; return; }
    c status "$TEAM-99999"
    expect "status" "$TEAM-99999 UNKNOWN" 2
    end_row
}

# 10 ps -o pid,ppid,stat,comm --ppid <worker pid> after all of the above
#    -> no process in state Z
#    (we look under the server too: "zero zombies" is for every program)
row10() {
    start_row 10
    local z
    if [ -z "$WPID" ] || gone "$WPID"; then
        bad "the worker is not running"
    else
        z=$(ps -o pid=,stat=,comm= --ppid "$WPID" | awk '$2 ~ /^Z/')
        [ -n "$z" ] && bad "zombies under the worker: $(echo $z)"
    fi
    if [ -n "$SPID" ] && ! gone "$SPID"; then
        z=$(ps -o pid=,stat=,comm= --ppid "$SPID" | awk '$2 ~ /^Z/')
        [ -n "$z" ] && bad "zombies under the server: $(echo $z)"
    fi
    end_row
}

# 11 ls /proc/<pid>/fd | wc -l for server and worker, before and after
#    100 "echo hi" jobs
#    -> the same number before and after, for both
row11() {
    start_row 11
    have_client || { end_row; return; }
    if [ -z "$SPID" ] || gone "$SPID" || [ -z "$WPID" ] || gone "$WPID"; then
        bad "the server or the worker is not running"
        end_row
        return
    fi
    local s0 w0 s1 w1 i ids=()
    sleep 1                     # let the server close the connections of the earlier rows
    s0=$(ls /proc/$SPID/fd | wc -l)
    w0=$(ls /proc/$WPID/fd | wc -l)
    for ((i = 1; i <= 100; i++)); do
        c submit "echo hi" 10
        expect_id "submit $i" || break
        ids+=("$OUT")
    done
    if [ -z "$WHY" ]; then
        wait_all_done $(( $(now_ms) + 60000 )) "${ids[@]}" ||
            bad "not all 100 DONE 0 after 60 s, last status \"$OUT\""
    fi
    sleep 1                     # let both programs close what they still hold
    s1=$(ls /proc/$SPID/fd | wc -l)
    w1=$(ls /proc/$WPID/fd | wc -l)
    [ "$s0" = "$s1" ] || bad "server $s0 fds before, $s1 after (tests/fds.sh shows which)"
    [ "$w0" = "$w1" ] || bad "worker $w0 fds before, $w1 after (tests/fds.sh shows which)"
    end_row
}

# 12 $C submit "sleep 30" 60 ; 1 s later kill -TERM <worker pid> ;
#    2 s later $C status <id> and pgrep -xf "sleep 30" ;
#    then kill -TERM <server pid> and ./server 5000 again at once
#    -> KILLED SIGNAL 9 ; nothing running ; the worker has exited with no zombies ;
#       the server exits within 2 s and the new one starts without
#       "Address already in use"
row12() {
    start_row 12
    have_client || { end_row; return; }
    local id
    c submit "sleep 30" 60
    expect_id "submit" || { end_row; return; }
    id=$OUT
    sleep 1
    kill -TERM "$WPID" 2>/dev/null
    sleep 2
    c status "$id"; expect "status" "$id KILLED SIGNAL 9" 0
    none_running "sleep 30"
    if wait_gone "$WPID" 2; then
        wait "$WPID" 2>/dev/null
    else
        bad "the worker is still running 4 s after SIGTERM"
        kill -9 "$WPID" 2>/dev/null
    fi
    WPID=
    # the server: SIGTERM, exit within 2 s (we wait 4), then a new one at once
    kill -TERM "$SPID" 2>/dev/null
    if wait_gone "$SPID" 4; then
        wait "$SPID" 2>/dev/null
        start_server server-after-sigterm
    else
        bad "the server is still running 4 s after SIGTERM"
        kill -9 "$SPID" 2>/dev/null
        SPID=
    fi
    end_row
}

# 13 (Details 2) Delete jobs.log ; ./server 5000 & ; ./worker 127.0.0.1 5000 1 & .
#    $C submit "echo a" 10 -> A ; 2 s later $C submit "sleep 4" 20 -> B and
#    $C submit "echo c" 10 -> C ; 1 s later kill -9 <server pid> and
#    kill -TERM <worker pid> ; when both have exited, ./server 5000 & and then
#    ./worker 127.0.0.1 5000 1 & ; 12 s later status of A, B and C ;
#    fetch of A and of C ; $C submit "echo d" 10 -> D
#    -> A DONE 0 . B DONE 0 . C DONE 0 ; a ; c ; D differs from A, B and C
row13() {
    start_row 13
    have_client || { end_row; return; }
    local a b cc d
    stop "$WPID"; WPID=          # stop what the earlier rows left running
    stop "$SPID"; SPID=
    rm -f jobs.log
    start_server server13
    start_worker worker13
    c submit "echo a" 10
    expect_id "submit A" || { end_row; return; }
    a=$OUT
    sleep 2
    c submit "sleep 4" 20
    expect_id "submit B" || { end_row; return; }
    b=$OUT
    c submit "echo c" 10
    expect_id "submit C" || { end_row; return; }
    cc=$OUT
    sleep 1
    kill -9 "$SPID" 2>/dev/null
    kill -TERM "$WPID" 2>/dev/null
    wait_gone "$SPID" 4 || bad "the server is still running after kill -9"
    if ! wait_gone "$WPID" 4; then
        bad "the worker is still running 4 s after SIGTERM"
        kill -9 "$WPID" 2>/dev/null
    fi
    wait "$SPID" "$WPID" 2>/dev/null
    start_server server13-restarted
    start_worker worker13-restarted
    sleep 12
    c status "$a";  expect "status A" "$a DONE 0" 0
    c status "$b";  expect "status B" "$b DONE 0" 0
    c status "$cc"; expect "status C" "$cc DONE 0" 0
    c fetch "$a";   expect "fetch A" "a" 0
    c fetch "$cc";  expect "fetch C" "c" 0
    c submit "echo d" 10
    if expect_id "submit D"; then
        d=$OUT
        if [ "$d" = "$a" ] || [ "$d" = "$b" ] || [ "$d" = "$cc" ]; then
            bad "D is $d, an id that was already issued"
        fi
    fi
    end_row
}


# ---------------------------------------------------------------- main

ROWS=${*:-1 2 3 4 5 6 7 8 9 10 11 12 13}
want() { case " $ROWS " in *" $1 "*) return 0 ;; esac; return 1; }

[ "$(uname)" = Linux ] ||
    echo "warning: written for Ubuntu; rows 10 and 11 need /proc and ps --ppid"

if nc -z -w 1 $HOST $PORT 2>/dev/null; then
    echo "port $PORT is busy: stop the server that is running (pkill -xf \"./server $PORT\")"
    exit 1
fi
for p in "sleep 100" "sleep 30" "sleep 3"; do
    pgrep -xf "$p" >/dev/null &&
        echo "warning: \"$p\" is already running (left from an earlier run?), rows 4, 5, 6 or 12 may fail"
done

WORK=$(mktemp -d "${TMPDIR:-/tmp}/check.XXXXXX")     # logs of this run
trap cleanup EXIT
trap 'exit 130' INT TERM

row1                            # always: it builds and starts everything
for n in 2 3 4 5 6 7 8 9 10 11 12 13; do
    want "$n" && "row$n"
done

echo "passed: $PASSED/$TOTAL rows"
if [ "$PASSED" = "$TOTAL" ]; then
    rm -rf "$WORK"
    exit 0
fi
echo "logs of make, the server and the worker: $WORK"
exit 1
