# Single-leader replicated key-value store w/ append-only logs

A distributed key-value store in C++20: one leader, any number of followers, a durable
replication log, atomic transactions, and a web page that draws how each write travels
between the replicas. It needs only a C++ compiler and `make`;
the one library it uses, [nlohmann/json](https://github.com/nlohmann/json), is included.

It exists to show the ideas in *Designing Data-Intensive Applications* (DDIA) working in
real code. Most of this README walks through those ideas and where each one lives here.

## Run it

    scripts/run.sh     # builds, starts 1 leader + 2 followers, serves http://127.0.0.1:7100
    make test          # unit tests, in-process cluster tests, SIGKILL crash test
    make sanitize      # the same unit tests under thread, address and UB sanitizers

Data lives in `data/`; delete it to start empty. `PORT` and `DATA` override the defaults.

## The life of one write

```mermaid
sequenceDiagram
  participant C as client
  participant L as leader
  participant F1 as follower-1
  participant F2 as follower-2
  F1->>L: read log from 5, have 4
  F2->>L: read log from 5, have 4
  Note over L: nothing new, so both requests wait
  C->>L: put city=Kolkata
  Note over L: append 5 to disk
  L-->>F1: entry 5
  L-->>F2: entry 5
  Note over F1: append 5 to disk
  F1->>L: read log from 6, have 5
  Note over L: 2 of 3 have entry 5: commit and apply
  L-->>C: committed 5
  L-->>F1: nothing new, commit is 5
  Note over F1: apply 5
  Note over F2: still writing, catches up on its own
```

Two different things happen to an entry, and most of the design follows from keeping them apart:

- **Appended:** it is in a replica's log, on its disk. It may not be visible to anyone yet.
- **Committed:** a majority has appended it. Only now is it applied to the data and
  readable, and only now does the client hear "yes".

## The DDIA concepts, one by one

### Single-leader replication (chapter 5)

Every replica must process every write, or the copies drift apart. With one leader, all
writes go through one node, which picks their order; followers replay that order. There are
no write conflicts to resolve, which is the hard part of multi-leader and leaderless designs.

*In the code:* `Node::writerLoop` is the only thread that appends to the leader's log. A
follower that receives a write answers `421` with the leader's address.

### Synchronous, asynchronous, or in between (chapter 5)

- **Synchronous:** wait for every follower. Nothing is lost, but one dead follower blocks all writes.
- **Asynchronous:** wait for none. Always fast, but if the leader's disk dies, writes the
  client was told about are gone.
- **Semi-synchronous:** wait for some. This project does that, waiting for a **majority**
  of replicas, counting the leader.

With three replicas a write waits for whichever *one* follower answers first. The other is
effectively asynchronous. So one follower can be down or slow without stopping writes, and
every acknowledged write is on at least two disks.

*In the code:* `Node::advanceCommit` sorts how far each replica's log reaches and takes the
middle value. That is the highest entry a majority has.

This looks like the `w + r > n` quorum of leaderless databases, but it covers only writes.
Reads ask a single node, so there is no overlap that would make a follower read fresh.

### What goes in the replication log (chapter 5)

| DDIA's option | What is sent | Trouble |
| --- | --- | --- |
| Statement-based | the command itself | `NOW()` or `RAND()` give each replica a different result |
| Write-ahead log shipping | which bytes changed in which disk block | tied to one storage engine and version |
| **Logical log (this project)** | `put key value`, `delete key` | needs its own format |

An entry says what changed in terms of keys and values, not disk blocks. One shortcut: the
same bytes are used on disk and on the network (`encodeFrame`), so a format change would
affect both.

### Followers read the log; the leader doesn't push it (chapters 5 and 11)

Each entry has a **log sequence number**, its index. A follower asks "give me the log from
index N", like a consumer with an offset in a log-based message broker. That one request
does three jobs:

1. It fetches new entries.
2. It **acknowledges** old ones: asking for N means everything before N is on my disk.
3. It carries back the commit index, so the follower knows what it may apply.

If there is nothing new, the leader holds the request open until there is (a long poll), so
followers don't have to keep asking.

*In the code:* `Node::followOnce` on the follower, `Node::handleReplicate` on the leader.

### Follower outage: catch-up recovery (chapter 5)

A follower that was down looks at the last entry in its own log and asks from the next one.
There is no special recovery path; it is the same request as always.

A brand new follower works the same way, starting from entry 1. DDIA describes starting from
a **snapshot** plus the log after it. That matters once old log entries get deleted, which
this project never does.

### Leader outage: failover (chapters 5, 8 and 9) — not implemented

If the leader dies, writes stop until it restarts. This is deliberate. Promoting a follower
looks simple, but a lot can go wrong:

- **Is it dead, or slow?** A timeout can't tell a crashed node from a paused one or a bad network.
- **Split brain:** the old leader comes back still thinking it is in charge, and two nodes accept writes.
- **Lost writes:** a new leader without the newest entries would drop writes that clients were told succeeded.

Doing it safely takes consensus: elections decided by a majority, and an **epoch number** on
every leader so that messages from an old one are rejected. That is what Raft adds. Here the
leader is fixed by configuration. DDIA calls this a "dictatorial" kind of consensus: safe,
but a human has to step in.

### Replication lag and what readers see (chapter 5)

Followers apply entries slightly late, so the system is **eventually consistent** when read
through them. The guarantees in between:

| Guarantee | Here? | Why |
| --- | --- | --- |
| Read your own writes | On the leader: yes. On a follower: not by default | Writes return their `index` and reads return `applied`. If `applied >= index`, the read includes your write |
| Monotonic reads (never go back in time) | If you stay on one replica | A second replica may be further behind |
| Consistent prefix (no answer before its question) | Yes, on every replica | There is one log, applied in order |

To see lag, set a delay on a follower in the web page, write a key, and read it from that
follower. Lag is also a plain number: the leader's log index minus the follower's, in `/status`.

### Linearizability (chapter 9)

A linearizable store behaves as if there were one copy of the data: once a write finishes,
every later read sees it.

- **Leader reads are linearizable.** The leader applies an entry before it answers the
  client, and there is only ever one leader.
- **Follower reads are not.** They can be stale.

Restarts need care. A recovered log says what was *appended*, not what was *committed*. If a
restarted leader served data straight away, it could miss a write it had already
acknowledged. So a node answers `503` to reads until its whole recovered log is confirmed
committed (`Node::ready`).

### When the network breaks: CAP (chapters 8 and 9)

If the leader can't reach a majority, it can't commit. It picks consistency over
availability: new writes wait. After 5 seconds the client gets `202 pending`, not an error,
because the leader doesn't *know* that the write failed. It is in the log and commits when a
follower comes back. A disconnected follower still answers reads, but they may be stale.

A client that loses its connection is in the same position: the write may or may not have
happened. Blindly retrying could apply it twice. Adding a `check` on the old value makes a
retry safe.

### Total order broadcast and state machine replication (chapters 9 and 11)

If every replica starts empty and applies the same **deterministic** operations in the same
order, they all end up with the same data. Getting the same messages to every node in the
same order is total order broadcast, and the replication log is exactly that. `Store::apply`
uses no clocks, no randomness, nothing but the entry and the current data.

### Atomic commit and ACID (chapters 7 and 9)

- **Atomicity:** a transaction with ten operations is *one* log record with one checksum. It
  is either in the log or it isn't, so a crash can't leave half of it.
- **Consistency:** up to the application. `check` operations help enforce its rules.
- **Isolation:** serializable, by the simplest method in chapter 7: run transactions one at
  a time. A client sends the whole transaction at once, like a stored procedure, so nothing
  waits on a client mid-transaction.
- **Durability:** synced to disk on a majority of replicas before the client hears "committed".

`check` is **compare-and-set**. Two clients that both read `n = 5` and both write `6` would
lose an update. If each sends `check n = 5, put n = 6`, the second one aborts and can retry.
Checks run when the entry is *applied*, so every replica makes the same decision.

This is not **two-phase commit**. 2PC is for transactions across nodes holding *different*
data, where any one can vote no. Here every replica holds the same data, nobody votes, and a
majority is enough. That is why one dead node can't block a commit.

### The write-ahead log on disk (chapter 3)

The log file is only ever appended to. The data itself lives in memory and is rebuilt by
replaying the log.

- **Half-written records:** each has a CRC checksum. A torn last record is a crash during an
  append, so it is cut off. Damage anywhere earlier stops the node, because cutting there
  would silently drop committed data.
- **`fsync`:** a plain write only reaches the operating system's cache, so every append is
  synced before it counts. Transactions that arrive during a sync share the next one (group commit).
- **Chained checksums:** each record includes the previous one's checksum. If a follower's last
  checksum matches the leader's, their whole histories match. If not, it is refused.

### Clocks (chapters 8 and 9)

Clocks on different machines disagree, so sorting events by wall-clock time can show a reply
before its request. **Lamport timestamps** fix this: every message carries the sender's
counter, and the receiver moves its own past it. The sequence diagram uses a hybrid logical
clock, which is a Lamport clock that also stays close to real time (`src/trace.h`). It is only
used for drawing. The order of *writes* always comes from the log index.

### Faults it handles, and faults it doesn't (chapter 8)

It assumes **crash-recovery** faults: nodes stop, come back, and keep what was on disk.
Checksums catch accidental corruption on disk or the network. If `fsync` fails, the node
crashes on purpose, since it no longer knows what is on disk. It is not Byzantine fault
tolerant: a node that lies would be believed.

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
| `src/http.*` | Minimal HTTP server and client |
| `src/json.h` | Small helpers around nlohmann/json |
| `third_party/` | nlohmann/json 3.12.0, MIT license |
| `ui/index.html` | The web page, compiled into the binary |
| `tests/` | Unit and cluster tests, and the crash test |
