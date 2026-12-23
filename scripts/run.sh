#!/bin/bash
# Starts one leader and two followers as separate processes. Ctrl-C stops all.
# PORT sets the leader's port (default 7100); followers use the next two.
# DATA sets the data folder (default ./data). Delete it to start empty.
set -eu
cd "$(dirname "$0")/.."
make -s all
port=${PORT:-7100} data=${DATA:-data}
pids=()
stop() { trap - EXIT INT TERM; kill "${pids[@]}" 2>/dev/null || true; wait; }
trap stop EXIT
trap 'exit 0' INT TERM
build/kvnode --id leader --data "$data/leader" --port "$port" --followers follower-1,follower-2 & pids+=($!)
for i in 1 2; do
  build/kvnode --id "follower-$i" --data "$data/follower-$i" --port $((port + i)) --leader "127.0.0.1:$port" & pids+=($!)
done
for i in 0 1 2; do
  for _ in $(seq 70); do
    curl -s -o /dev/null "http://127.0.0.1:$((port + i))/status" && kill -0 "${pids[$i]}" 2>/dev/null && continue 2
    kill -0 "${pids[$i]}" 2>/dev/null || break
    sleep 0.1
  done
  echo "A node did not start, so the cluster is shutting down." >&2
  exit 1
done
echo "Open http://127.0.0.1:$port"
wait
