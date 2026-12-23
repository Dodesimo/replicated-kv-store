#!/bin/bash
# Runs a real three-process cluster, kills nodes with SIGKILL while a client
# writes, and checks that every acknowledged write is on every replica.
set -u
bin=${1:-build/kvnode}
dir=$(mktemp -d)
base=$((20000 + RANDOM % 20000))
leader_pid= f1_pid= f2_pid= writer=
cleanup() { kill -9 $leader_pid $f1_pid $f2_pid $writer 2>/dev/null; wait 2>/dev/null; rm -rf "$dir"; }
trap cleanup EXIT
fail() { echo "FAIL  crash test: $1"; exit 1; }

start_leader() { "$bin" --id leader --data "$dir/leader" --port $base --followers f1,f2 >>"$dir/out" 2>&1 & leader_pid=$!; }
start_f1() { "$bin" --id f1 --data "$dir/f1" --port $((base + 1)) --leader 127.0.0.1:$base >>"$dir/out" 2>&1 & f1_pid=$!; }
start_f2() { "$bin" --id f2 --data "$dir/f2" --port $((base + 2)) --leader 127.0.0.1:$base >>"$dir/out" 2>&1 & f2_pid=$!; }
crash() { kill -9 "$1"; wait "$1" 2>/dev/null; }

start_leader; start_f1; start_f2
(
  i=0
  while [ ! -e "$dir/stop" ]; do
    i=$((i + 1))
    code=$(curl -s -m 8 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:$base/txn" \
      -d "{\"ops\":[{\"op\":\"put\",\"key\":\"a$i\",\"value\":\"$i\"},{\"op\":\"put\",\"key\":\"b$i\",\"value\":\"$i\"}]}")
    [ "$code" = 200 ] && echo "$i" >>"$dir/acked"
    [ "$code" = 000 ] && sleep 0.05
  done
) &
writer=$!
sleep 1;   crash $f1_pid
sleep 0.7; start_f1
sleep 0.7; crash $leader_pid
sleep 0.3; start_leader
sleep 1.5; crash $f2_pid; crash $leader_pid
start_leader; start_f2
sleep 2;   touch "$dir/stop"; wait $writer; writer=

acked=$(wc -l <"$dir/acked" | tr -d ' ')
[ "$acked" -gt 20 ] || fail "only $acked writes were acknowledged"
for _ in $(seq 100); do
  for p in 0 1 2; do curl -s "http://127.0.0.1:$((base + p))/kv?limit=1000000" >"$dir/kv$p"; done
  cmp -s "$dir/kv0" "$dir/kv1" && cmp -s "$dir/kv0" "$dir/kv2" && same=1 && break
  sleep 0.1
done
[ "${same:-}" = 1 ] || fail "replicas did not converge"
while read -r i; do
  grep -q "\"a$i\":\"$i\"" "$dir/kv0" && grep -q "\"b$i\":\"$i\"" "$dir/kv0" || fail "acknowledged write $i was lost"
done <"$dir/acked"
a=$(grep -o '"a[0-9]*":' "$dir/kv0" | wc -l) b=$(grep -o '"b[0-9]*":' "$dir/kv0" | wc -l)
[ "$a" = "$b" ] || fail "a transaction was applied in part"
echo "ok    crash test: $acked acknowledged writes survived 4 SIGKILLs on 3 processes"
