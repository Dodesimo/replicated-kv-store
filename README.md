# Single-leader replicated key-value store w/ append-only logs

A distributed key-value store in C++20: one leader, any number of followers, a durable
replication log, atomic transactions, and a web page that draws how each write travels
between the replicas. It needs only a C++ compiler and `make`;
the two libraries it uses, [nlohmann/json](https://github.com/nlohmann/json) and
[cpp-httplib](https://github.com/yhirose/cpp-httplib), are included.

It exists to show the ideas in *Designing Data-Intensive Applications* (DDIA) working in
real code. Most of this README walks through those ideas and exactly how the code implements each one.
What it leaves out is at the [end](#not-implemented).

## Run it

    scripts/run.sh     # builds, starts 1 leader + 2 followers, serves http://127.0.0.1:7100
    make test          # unit tests, in-process cluster tests, SIGKILL crash test
    make sanitize      # the same unit tests under thread, address and UB sanitizers

Data lives in `data/`; delete it to start empty. `PORT` and `DATA` override the defaults.

## High-level flow and code paths

```mermaid
flowchart TD
  C["client"] -->|"POST /txn<br/>PUT or DELETE /kv/KEY"| H["Node::route<br/>Node::handleTxn"]
  subgraph leader
    H --> S["Node::submit<br/>queue, then wait"]
    S --> W["Node::writerLoop<br/>number and encode"]
    W --> D["Wal::append<br/>write and fsync"]
    D --> R["Node::handleReplicate<br/>send entries, record acks"]
    R --> A["Node::advanceCommit<br/>majority has it?"]
    A --> P["Node::applyUpTo<br/>Store::apply"]
  end
  subgraph follower
    F["Node::followOnce<br/>ask from N"] --> FD["Wal::append<br/>write and fsync"]
    FD --> FP["Node::applyUpTo<br/>Store::apply"]
  end
  R -->|"entries and<br/>commit index"| F
  FD -->|"next request<br/>acknowledges"| R
  P -->|"committed<br/>or aborted"| C
```

Functions are in [`src/node.cpp`](src/node.cpp) unless another file is named. Every request,
from a client or a follower, arrives through the cpp-httplib server set up in `Node::start`,
then `Node::handle` (origin check) and `Node::route` (picks the handler).

### Write, on the leader

| Step | Code path |
| --- | --- |
| 1. Parse the request into `Op`s | `parseTxn` for `POST /txn`; `route` builds the single `Op` for `PUT` and `DELETE` |
| 2. Queue it and block the client's thread | `handleTxn` → `submit` |
| 3. Take everything queued, number it, encode it | `writerLoop` → `encodeFrame` (`src/log.cpp`) |
| 4. Write and sync to disk, once per batch | `Wal::append` → `syncFd` (`src/log.cpp`) |
| 5. Add it to `log_`, wake waiting followers | `writerLoop` → `cv_.notify_all` |
| 6. A follower's next request acknowledges it | `handleReplicate` sets `Follower::match` → `advanceCommit` |
| 7. A majority has it: commit and apply | `advanceCommit` → `applyUpTo` → `Store::apply` (`src/store.h`) |
| 8. Wake the client's thread and answer | `submit` returns → `handleTxn` sends 200, 409 or 202 |

### Replication, on a follower

| Step | Code path |
| --- | --- |
| 1. Ask for the log from the next index | `followLoop` → `followOnce` → `httplib::Client::Get` |
| 2. The leader answers now, or holds the request until there is news | `handleReplicate` on the leader |
| 3. Check each entry's checksum, index and link | `followOnce` → `decodeFrame` (`src/log.cpp`) |
| 4. Write and sync to disk, then add to `log_` | `followOnce` → `Wal::append` |
| 5. Apply what the leader says is committed | `followOnce` → `applyUpTo` → `Store::apply` |
| 6. Ask again, which acknowledges step 4 | back to step 1 |

### Read, on any replica

`route` → `handleRead` → `ready` (503 while recovering) → `Store::get`. `GET /kv` is handled
inside `route` itself, with the same `ready` check. Reads never touch the disk or another node.

### Startup and recovery

| Step | Code path |
| --- | --- |
| 1. Read the flags | `main` ([`src/main.cpp`](src/main.cpp)) → `Config` |
| 2. Lock the log file and check every record | `Node::Node` → `Wal::Wal` → `Wal::recover` → `decodeFrame` |
| 3. Cut a half-written last record, or refuse a damaged log | `Wal::recover` → `intactRecordAfter` |
| 4. Load entries into `log_` without applying them | `Node::Node` sets `bootLast_` |
| 5. Start serving, and start the role's thread | `Node::start` → `writerLoop` or `followLoop` |
| 6. Apply the recovered log once it is known to be committed | `advanceCommit` on the leader, `followOnce` on a follower → `applyUpTo` |

### When something fails

| Failure | Code path |
| --- | --- |
| Write sent to a follower | `handleTxn` answers 421 with the leader's address |
| No majority within 5 seconds | `submit` times out → `handleTxn` answers 202 |
| A `check` doesn't hold | `Store::apply` returns false → `applyUpTo` marks the entry aborted → 409 |
| Disk write or `fsync` fails | `Wal::append` throws → `writerLoop` or `followOnce` calls `std::abort` |
| Leader unreachable | `followOnce` throws → `followLoop` waits 1 second and retries |
| Follower's history differs | `handleReplicate` answers 409 and sets `Follower::diverged` |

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

## DDIA concepts, and how the code implements them

Each section gives the idea, then exactly how this code does it. Everything here is
implemented; what isn't is listed under [Not implemented](#not-implemented) at the end.
Quoted test names are in [`tests/tests.cpp`](tests/tests.cpp).

| Concept | DDIA chapter | Where |
| --- | --- | --- |
| [Single-leader replication](#single-leader-replication) | 5 | `Node::writerLoop`, `Node::handleTxn` |
| [Semi-synchronous replication](#semi-synchronous-replication) | 5 | `Node::submit`, `Node::advanceCommit` |
| [Logical replication log](#logical-replication-log) | 5 | `Entry`, `encodeFrame` |
| [Log sequence numbers and pull-based followers](#log-sequence-numbers-and-pull-based-followers) | 5, 11 | `Node::followOnce`, `Node::handleReplicate` |
| [Follower catch-up](#follower-catch-up) | 5 | `Node::followLoop`, `Node::handleReplicate` |
| [Replication lag and read guarantees](#replication-lag-and-read-guarantees) | 5 | `Node::handleRead`, `Node::statusJson` |
| [Linearizable leader reads](#linearizable-leader-reads) | 9 | `Node::applyUpTo`, `Node::ready` |
| [Consistency over availability](#consistency-over-availability) | 8, 9 | `Node::submit` |
| [State machine replication](#state-machine-replication) | 9, 11 | `Store::apply` |
| [Atomic, serializable transactions](#atomic-serializable-transactions) | 7 | `Entry`, `Store::apply` |
| [Compare-and-set](#compare-and-set) | 7 | `Store::apply` |
| [Write-ahead log](#write-ahead-log) | 3 | `Wal`, `decodeFrame` |
| [Logical clocks](#logical-clocks) | 8, 9 | `Trace::add` |
| [Crash-recovery faults](#crash-recovery-faults) | 8 | `Node::writerLoop`, `Wal::recover` |

### Single-leader replication

**Idea.** Every replica must process every write, or the copies drift apart. With one
leader, a single node picks the order of all writes and followers replay it. There are no
write conflicts to resolve.

**In the code** ([`src/node.cpp`](src/node.cpp)):

- The role comes from the command line. A node started with `--leader HOST:PORT` is a
  follower; one without it is the leader (`Config::isLeader`).
- On the leader, `Node::submit` puts each transaction in `queue_`. One thread, running
  `Node::writerLoop`, takes them out, numbers them (`first + records.size()`) and appends
  them to the log. Being the only appender is what makes the order single.
- On a follower, `Node::handleTxn` rejects writes with `421` and the leader's address in the
  body. It does not forward them.

**Tested by** "cluster: a write reaches every replica", "http api: transactions, errors and routing".

### Semi-synchronous replication

**Idea.** Waiting for every follower means one dead follower blocks all writes. Waiting for
none means that losing the leader's disk loses acknowledged writes. Semi-synchronous waits
for some; this project waits for a **majority** of replicas, counting the leader.

**In the code** ([`src/node.cpp`](src/node.cpp)):

- For each follower the leader keeps `Follower::match`, the highest entry known to be on
  that follower's disk.
- `Node::advanceCommit` runs after every leader append and every follower request. It sorts
  how far each replica got and picks the highest entry that a majority has:

  ```cpp
  std::vector<uint64_t> have{log_.size()};
  for (auto& [id, f] : followers_) have.push_back(f.match);
  std::sort(have.rbegin(), have.rend());   // highest first
  applyUpTo(have[have.size() / 2]);
  ```

- `Node::submit` blocks the client's request on a condition variable until
  `commit_ >= p->index`.

With three replicas, a write waits for whichever *one* follower answers first, and the other
is effectively asynchronous. So one follower can be down without stopping writes, and every
acknowledged write is on at least two disks.

This looks like the `w + r > n` quorum of leaderless databases, but it covers only writes.
Reads ask a single node, so no overlap makes a follower read fresh.

**Tested by** "cluster: commits with one follower down, which catches up later",
"cluster: five replicas need three on disk".

### Logical replication log

**Idea.** What do you send to followers?

| DDIA's option | What is sent | Trouble |
| --- | --- | --- |
| Statement-based | the command itself | `NOW()` or `RAND()` give each replica a different result |
| Write-ahead log shipping | which bytes changed in which disk block | tied to one storage engine and version |
| **Logical log (used here)** | `put key value`, `delete key` | needs its own format |

**In the code** ([`src/log.h`](src/log.h), [`src/log.cpp`](src/log.cpp)):

- An `Entry` is one transaction: an `index`, the previous entry's checksum `prevCrc`, and a
  list of `Op`s. An `Op` is `Put`, `Delete` or `Check`, with a key and a value.
- `encodeFrame` turns it into bytes, with integers written little endian by hand so that
  the format is the same on any machine:

  ```text
  frame   = u32 payload length | u32 crc32(payload) | payload
  payload = u64 index | u32 prevCrc | u32 op count | ops
  op      = u8 type | u8 absent | u32 length, key | u32 length, value
  ```

- One shortcut: the same bytes go to disk and over the network. The leader keeps each
  encoded frame in memory and sends it as is, and the follower writes the bytes it received
  to its own file. A format change would therefore affect both.

**Tested by** "an entry survives encoding, including binary data".

### Log sequence numbers and pull-based followers

**Idea.** Each entry has a log sequence number. A follower asks for the log from a position,
like a consumer with an offset in a log-based message broker.

**In the code** ([`src/node.cpp`](src/node.cpp)): the sequence number is `Entry::index`, which
starts at 1 and has no gaps. `Node::followOnce` sends one request per round, answered by
`Node::handleReplicate`:

    GET /replicate?follower=ID&addr=HOST:PORT&from=N&crc=C&commit=K&msg=M&time=T

That one request does three jobs:

1. **It fetches entries.** The reply body is the frames from `N` on, up to about 1 MB
   (`kMaxBatch`) but always at least one if any exist.
2. **It acknowledges earlier ones.** Asking for `N` means everything before `N` is on this
   follower's disk, so the leader sets `f.match = from - 1` and calls `advanceCommit`. The
   follower may promise this because it calls `wal_->append` before adding entries to `log_`,
   and `N` is `log_.size() + 1`.
3. **It carries back the commit index**, in the `X-Commit` header. The follower applies up to
   `min(leaderCommit, last)`, since the leader may have committed more than fit in the reply.

If there is nothing new, the leader holds the request open for up to 10 seconds (`pollMs`)
and answers as soon as there is a new entry or a newer commit index: a long poll.

Before anything touches its log, the follower checks each frame's checksum, index and link
to the previous entry.

**Tested by** "trace: every receive is stamped after its send, and replication is recorded".

### Follower catch-up

**Idea.** A follower that was down looks at the last entry in its own log and asks for
everything after it.

**In the code** ([`src/node.cpp`](src/node.cpp)):

- There is no special recovery path. The `Node` constructor loads the log from disk, and the
  first `followOnce` asks from `log_.size() + 1` as always. A brand new follower asks from 1.
- `Node::followLoop` retries one second after any error, so a returning leader or network is
  picked up without help.
- The follower also sends the checksum of its last entry. Checksums are
  [chained](#write-ahead-log), so if it equals the leader's checksum at that index, the
  whole histories match. If not, or if the follower's log is longer than the leader's, the
  leader answers `409`, marks it `diverged`, and stops counting it towards the majority.

**Tested by** "cluster: commits with one follower down, which catches up later",
"cluster: a follower with a different history is refused".

### Replication lag and read guarantees

**Idea.** Followers apply entries slightly late, so reading through them is only
**eventually consistent**. DDIA names three guarantees in between.

| Guarantee | Here? | How |
| --- | --- | --- |
| Read your own writes | On the leader: yes. On a follower: the client has to check | Writes return their `index`, reads return `applied`. If `applied >= index`, the read includes your write |
| Monotonic reads (never go back in time) | If you stay on one replica | `commit_` only grows, and after a restart reads are refused until the recovered log is applied |
| Consistent prefix (no answer before its question) | Yes, on every replica | `applyUpTo` applies one log strictly in index order |

**In the code** ([`src/node.cpp`](src/node.cpp)):

- `Node::handleRead` takes the value and `applied` under the same lock, so they describe the
  same moment.
- Lag is a plain number. The leader's `/status` has its own `last` and each follower's
  `match`; the difference is how many entries that follower is behind.
- To see it, set a delay on a follower in the web page (`Node::setDelay`), write a key, and
  read it from that follower.

### Linearizable leader reads

**Idea.** A linearizable store behaves as if there were one copy of the data: once a write
finishes, every later read sees it.

**In the code** ([`src/node.cpp`](src/node.cpp)):

- **Leader reads are linearizable.** `applyUpTo` raises `commit_` and changes the data under
  one lock, `mu_`. A client only hears "committed" after that, and reads take the same lock.
  There is only ever one leader, so no other node can have newer data.
- **Restarts need care.** A recovered log says what was *appended*, not what was *committed*.
  The constructor therefore loads the log without applying it and remembers its length in
  `bootLast_`. Until `ready()`, meaning `commit_ >= bootLast_`, reads answer `503`. Otherwise
  a restarted leader could miss a write it had already acknowledged.
- **Follower reads are not linearizable.** They can be stale.

**Tested by** "cluster: everything survives a restart of all nodes".

### Consistency over availability

**Idea.** When the network breaks, a system can stay consistent or stay available, not both (CAP).

**In the code** ([`src/node.cpp`](src/node.cpp)):

- A leader that can't reach a majority can't commit, so new writes wait and stay invisible.
- After 5 seconds (`commitTimeoutMs`), `Node::submit` gives up waiting and the client gets
  `202 pending`. It is not an error, because the write has not failed: it commits when enough
  followers come back.
- A disconnected follower still answers reads, but they may be stale.

A client that loses its connection doesn't know whether its write happened, and blindly
retrying could apply it twice. Adding a [`check`](#compare-and-set) on the old value makes a
retry safe.

**Tested by** "cluster: without a quorum a write stays pending and invisible, then commits".

### State machine replication

**Idea.** If every replica starts empty and applies the same **deterministic** operations in
the same order, all end up with the same data. Getting the same messages to every node in the
same order is total order broadcast, and the replication log is exactly that.

**In the code:**

- `Store` ([`src/store.h`](src/store.h)) is the state machine: a `std::map` from key to value.
  `Store::apply` uses only the entry and the current data; no clock and no randomness.
- Leader and followers both reach it through `Node::applyUpTo`, which walks the log one entry
  at a time.

**Tested by** "cluster: aborted transactions abort on every replica", and by the crash test,
which compares the full contents of all three replicas.

### Atomic, serializable transactions

**Idea.** ACID, using the simplest route to serializability in chapter 7: run transactions
one at a time.

**In the code:**

- **Atomicity.** A transaction with ten operations is *one* `Entry` in one frame with one
  checksum. It is either in the log or not, so a crash can't leave half of it. In memory,
  `Store::apply` runs every check before it writes anything.
- **Consistency.** Up to the application. `check` operations help enforce its rules.
- **Isolation.** `applyUpTo` applies entries one by one while holding `mu_`, and reads take
  the same lock, so nobody sees a transaction half done. A client sends the whole transaction
  in one `POST /txn`, like a stored procedure, so nothing waits on a client midway.
- **Durability.** The client hears "committed" only once the entry is synced to disk on a
  majority of replicas.

**Tested by** "store: a transaction applies fully or not at all",
"cluster: readers on every replica never see half a transaction".

### Compare-and-set

**Idea.** Two clients that both read `n = 5` and both write `6` lose an update. If each sends
`check n = 5, put n = 6`, the second one aborts and can retry.

**In the code** ([`src/store.h`](src/store.h)):

- `Store::apply` tests every `Check` against the data as it was *before* the transaction,
  wherever the check appears in the list. If one fails, nothing is written.
- `"value": null` sets `Op::absent`, meaning that the key must not exist.
- Checks run when the entry is *applied*, not when it is received. They are part of the log,
  so every replica makes the same decision. An aborted transaction keeps its place in the log,
  and the client gets `409`.

**Tested by** "cluster: concurrent increments with check-and-put lose nothing".

### Write-ahead log

**Idea.** Write every change to an append-only file first. The data itself lives in memory
and is rebuilt by replaying the file.

**In the code** (`Wal` in [`src/log.cpp`](src/log.cpp); the file is `log.wal` in each node's
data folder):

- **`fsync`.** A plain write only reaches the operating system's cache, so `Wal::append` syncs
  before it returns. On macOS it uses `F_FULLFSYNC`, because `fsync` alone leaves data in the
  drive's cache.
- **Group commit.** `Node::writerLoop` takes everything in the queue at once
  (`batch.swap(queue_)`) and writes it with one sync. Transactions that arrive during a sync
  share the next one. The lock is released meanwhile, so reads carry on.
- **Half-written records.** On startup `Wal::recover` checks every record from the front. An
  incomplete record, or a last record with a bad checksum, is treated as a crash during an
  append and cut off.
- **Damaged records.** A bad checksum or a broken link before the last record stops the node,
  because cutting there would silently drop committed data. A damaged *length* field can make a
  record in the middle look like a half-written last one. So before cutting anything, `recover`
  scans the rest of the file for an intact later record (`intactRecordAfter`), and if it finds
  one, the node stops.
- **Chained checksums.** Each record contains the previous one's checksum (`prevCrc`), and its
  own checksum covers that. One matching checksum therefore vouches for the whole history
  before it, which is how [diverged followers](#follower-catch-up) are found.
- **One owner.** `flock` stops two processes from using the same file.

**Tested by** the "wal: ..." tests, and "every flipped byte and every truncation of a frame is
detected".

### Logical clocks

**Idea.** Clocks on different machines disagree, so sorting events by wall-clock time can show
a reply before its request. **Lamport timestamps** fix this: messages carry the sender's
counter, and the receiver moves its own past it.

**In the code** ([`src/trace.h`](src/trace.h)):

- `Trace::add` stamps events with a hybrid logical clock, a Lamport clock that also stays
  close to real time:

  ```cpp
  clock_ = std::max({clock_ + 1, seen + 1, now});   // seen: the sender's stamp
  ```

- Replication messages carry the stamp in the `time` parameter one way and in the `X-Time`
  header the other way.
- It is used only to draw the sequence diagram. The order of *writes* always comes from the
  log index.

**Tested by** "trace: a stamp never falls behind one seen from another node".

### Crash-recovery faults

**Idea.** Decide which faults to survive. This project assumes **crash-recovery**: nodes stop,
come back, and keep what was on disk.

**In the code:**

- A restarted node rebuilds itself from its log, as described above.
- If a write or `fsync` fails, the node calls `std::abort()`, since it no longer knows what is
  on disk. Recovering from the file is the only safe way on.
- Checksums catch accidental corruption on disk and on the network.
- Faults can be injected on followers: `Node::setPartitioned` drops the connection to the
  leader, and `Node::setDelay` holds back its replies.

**Tested by** [`tests/crash_test.sh`](tests/crash_test.sh), which kills nodes with `SIGKILL`
while a client writes, then checks that every acknowledged write is on every replica.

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

Requests are limited to 4 MB; keys and values are UTF-8.

## Code

| File | What it does |
| --- | --- |
| `src/log.*` | Record format, checksums, the file on disk |
| `src/store.h` | The state machine: applies one transaction |
| `src/node.*` | Leader, follower, commit rule, HTTP API |
| `src/trace.h` | Event recording and the hybrid logical clock |
| `src/json.h` | Small helpers around nlohmann/json |
| `third_party/` | nlohmann/json 3.12.0 and cpp-httplib 0.72.0 (HTTP server and client), both MIT license |
| `ui/index.html` | The web page, compiled into the binary |
| `tests/` | Unit and cluster tests, and the crash test |

## Not implemented

### Leader failover (chapters 5, 8 and 9)

If the leader dies, writes stop until it restarts. This is deliberate. Promoting a follower
looks simple, but a lot can go wrong:

- **Is it dead, or slow?** A timeout can't tell a crashed node from a paused one or a bad network.
- **Split brain:** the old leader comes back still thinking it is in charge, and two nodes accept writes.
- **Lost writes:** a new leader without the newest entries would drop writes that clients were told succeeded.

Doing it safely takes consensus: elections decided by a majority, and an **epoch number** on
every leader so that messages from an old one are rejected. That is what Raft adds. Here the
leader is fixed by configuration. DDIA calls this a "dictatorial" kind of consensus: safe,
but a human has to step in.

### Snapshots and log compaction (chapters 3 and 5)

DDIA describes starting a new follower from a **snapshot** plus the log after it. Here it
replays the log from entry 1, which works because old entries are never deleted. The price is
that the log grows forever, and the whole log and all data are held in memory.

### Stronger guarantees on follower reads (chapters 5 and 9)

Followers don't wait until they have caught up with a client's last write. The client has to
compare `applied` with `index` itself. Nothing keeps a client on one replica either, so
switching replicas can go back in time.

### Partitioning (chapter 6)

Every replica holds everything, so adding followers adds read capacity but not write capacity
or space.

### Two-phase commit (chapters 7 and 9)

2PC is for transactions across nodes holding *different* data, where any one can vote no.
Without partitioning there is no need for it: every replica holds the same data, nobody votes,
and a majority is enough. That is why one dead follower can't block a commit.

### Byzantine fault tolerance (chapter 8)

A node that lies would be believed. Checksums catch accidents, not attacks.

### Also missing

- **Membership changes:** the set of replicas is fixed at startup.
- **Security:** no authentication or encryption. Nodes listen on 127.0.0.1 unless given `--host`.
