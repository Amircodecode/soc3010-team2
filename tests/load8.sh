#!/usr/bin/env bash
#
# tests/load8.sh - eight clients in the same second (Details 1 §5.4 row 7).
# Each client runs   $C submit "sleep 2" 10   in the background (&), then we
# wait for all of them.
# PASS when every client printed an id, all the ids are different, and every
# job ends DONE 0 in time. With K=1 the jobs run one after another: 2 s each
# plus 9 s slack, which is the 25 s of row 7 for eight clients.
#
# Start the server and a worker first, then:
#     ./server 5000 &
#     ./worker $HOST 5000 1 &
#     tests/load8.sh            eight clients
#     tests/load8.sh 20         twenty clients

cd "$(dirname "$0")/.." || exit 1

HOST=${HOST:-127.0.0.1}                # server address, as in check.sh
C="./client $HOST 5000"
ID_RE='^T2-[0-9]+$'
N=${1:-8}
LIMIT=$(( N * 2 + 9 ))          # seconds until every job must be DONE 0
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

now_ms() { date +%s%3N; }

# start all N clients at once
t0=$(now_ms)
for ((i = 1; i <= N; i++)); do
    timeout 5 $C submit "sleep 2" 10 >"$TMP/$i.out" 2>"$TMP/$i.err" &
    pid[i]=$!
done

# wait for each one and collect its id
ok=1
ids=()
for ((i = 1; i <= N; i++)); do
    wait "${pid[i]}"
    rc=$?
    id=$(head -n 1 "$TMP/$i.out")
    err=$(head -n 1 "$TMP/$i.err")
    echo "client $i: \"$id\" exit $rc${err:+, stderr \"$err\"}"
    if [ "$rc" = 0 ] && [[ $id =~ $ID_RE ]]; then
        ids+=("$id")
    else
        ok=0
    fi
done
echo "all $N clients answered after $(( $(now_ms) - t0 )) ms"

different=$(printf '%s\n' "${ids[@]}" | sort -u | grep -c .)
echo "$different different ids out of $N"
[ "$different" = "$N" ] || ok=0

# every job must end DONE 0
for id in "${ids[@]}"; do
    until [ "$(timeout 5 $C status "$id" | head -n 1)" = "$id DONE 0" ]; do
        if [ $(( $(now_ms) - t0 )) -ge $(( LIMIT * 1000 )) ]; then
            echo "$id is not DONE 0 after $LIMIT s: \"$(timeout 5 $C status "$id" | head -n 1)\""
            ok=0
            break 2
        fi
        sleep 0.25
    done
done
[ "$ok" = 1 ] && echo "all $N DONE 0 after $(( ($(now_ms) - t0) / 1000 )) s"

if [ "$ok" = 1 ]; then
    echo "load8: PASS"
    exit 0
fi
echo "load8: FAIL"
exit 1
