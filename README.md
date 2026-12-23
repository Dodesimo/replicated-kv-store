# Replicated key-value store

A distributed key-value store in C++20: one leader, any number of followers, a durable
replication log, atomic transactions, and a web page that draws how each write travels
between the replicas. No dependencies beyond a C++ compiler and `make`.

It exists to show the ideas in *Designing Data-Intensive Applications* (DDIA) working in
real code. Most of this README walks through those ideas and where each one lives here.

## Run it

    scripts/run.sh     # builds, starts 1 leader + 2 followers, serves http://127.0.0.1:7100
    make test          # unit tests, in-process cluster tests, SIGKILL crash test
    make sanitize      # the same unit tests under thread, address and UB sanitizers

Data lives in `data/`; delete it to start empty. `PORT` and `DATA` override the defaults.

## Try it in the web page

| Do this | You see |
| --- | --- |
| Commit a key | The normal path; often one follower finishes after the commit |
| Set 1000 ms delay on one follower, write | Its entry arrives late, and the write commits anyway |
| Disconnect one follower, write | A lost message, and the write commits with the other two |
| Disconnect both, write | The entry waits on the leader, uncommitted and unreadable |
| Reconnect | Catch-up: the follower reads everything it missed |
| `check` a wrong value together with a `put` | The entry aborts on every replica, and nothing changes |

The diagram is drawn from messages the nodes recorded; nothing in it is simulated.

## API

| Request | Effect |
| --- | --- |
| `POST /txn` | Atomic transaction, see below |
| `PUT /kv/KEY`, `DELETE /kv/KEY` | Single write; the body is the value |
| `GET /kv/KEY`, `GET /kv` | Read from this replica |
| `GET /log`, `/status`, `/trace` | Inspect a node |

    curl http://127.0.0.1:7100/txn -d '{"ops":[
      {"op":"check","key":"seat-12a","value":null},
      {"op":"put","key":"seat-12a","value":"dev"},
      {"op":"put","key":"bookings","value":"1"}]}'

In a check, `null` means "must not exist". Writes return 200 committed, 409 aborted, or 202 pending.

## Limits

- No failover (see above), and the set of replicas is fixed at startup.
- The log is never compacted, and all data is held in memory.
- No partitioning (chapter 6): every replica holds everything, so adding followers adds read
  capacity but not write capacity or space.
- No authentication or encryption. Nodes listen on 127.0.0.1 unless given `--host`.
- Requests are limited to 4 MB; keys and values are UTF-8.

## Code

| File | What it does |
| --- | --- |
| `src/log.*` | Record format, checksums, the file on disk |
| `src/store.h` | The state machine: applies one transaction |
| `src/node.*` | Leader, follower, commit rule, HTTP API |
| `src/trace.h` | Event recording and the hybrid logical clock |
| `src/http.*`, `src/json.*` | Minimal protocol code |
| `ui/index.html` | The web page, compiled into the binary |
| `tests/` | Unit and cluster tests, and the crash test |
