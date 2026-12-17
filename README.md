# raft-kv

A fault-tolerant, linearizable key-value store in Go, built on my own
implementation of the **Raft consensus algorithm**. Three or five replicas
agree on one ordered log of operations; the store keeps working, and never
loses an acknowledged write, as long as a majority of replicas is up.

Standard library only. No etcd/raft or hashicorp/raft: election, replication,
persistence, snapshots and the client protocol are all written here.

## Results

3-node cluster, in-memory network, 16 concurrent clients, committed `PUT`s
(`go test -bench=. ./kv/`, AMD Ryzen 7 7435HS):

| snapshot threshold | commits/s | p50 latency | p99 latency |
|---|---|---|---|
| 8 KB   | 7,514 | 1.9 ms  | 5.7 ms  |
| 64 KB  | 3,318 | 4.2 ms  | 17.4 ms |
| 1 MB   | 1,028 | 14.2 ms | 42.4 ms |

The table shows a real trade-off. Each persist re-encodes the whole log since
the last snapshot, so the cost of a write grows with the log. Snapshotting
more often keeps writes cheap but costs more snapshot work. The fix a
production system uses is an append-only log file, so a persist writes only
the new entries (my [lsm-kv](https://github.com/christmasboii/lsm-kv) WAL
does exactly that).

Correctness, all under the Go race detector, repeated in CI to catch flakes:

- 9 Raft tests: elections, re-election after leader loss, no leader without a
  majority, agreement with failed followers, no commit without a majority,
  divergent logs repaired after a partition heals, persistence across full
  cluster restarts, snapshot catch-up via InstallSnapshot, and a chaos test
  (10% message loss, random delays, partitions every 400 ms).
- 4 KV tests, including 5 concurrent clients appending through random
  partitions with frequent snapshots: every client's key ends up holding
  exactly its appends, in order. Nothing lost, nothing applied twice.
- An end-to-end script starts 3 real processes over HTTP, writes a value,
  kills the leader, and reads the value back from the new leader.

Tuning found by profiling: a lost-wakeup race between `Start` and registering
the client's waiter made some requests sit out a full 2 s timeout. Fixing it
(hold the server lock across both) raised throughput 2.5x.

## Features

- **Leader election** with randomized timeouts and the election restriction
  (only a candidate with an up-to-date log can win).
- **Log replication** with fast backtracking (followers report the
  conflicting term and its first index, so the leader skips a whole term per
  round trip), batching (512 entries per RPC), one in-flight RPC per follower.
- **Commit rule** that only counts replicas for current-term entries (the
  paper's Figure 8 case).
- **Persistence**: term, vote and log are made durable before replying to any
  RPC. The file persister writes to a temp file, fsyncs, then renames. The
  leader uses **group commit**: one persist per broadcast, not per command.
- **Snapshots / log compaction**, including `InstallSnapshot` for followers
  that fell behind the leader's compacted log.
- **Linearizable KV layer**: every operation, reads included, goes through the
  log. **Exactly-once writes** with per-client sequence numbers; the dedup
  table is part of the snapshot.
- **Test network** that partitions, drops and delays messages.
- **HTTP node** (`cmd/kvnode`): followers answer `421` with an `X-Raft-Leader`
  header so clients can redirect.

## Build, test, run

```bash
go test -race ./...                 # all tests
go test -run='^$' -bench=. ./kv/    # benchmark table above
./scripts/smoke.sh                  # 3 real processes, kill the leader
./scripts/cluster.sh                # local 3-node cluster on :9000-9002
```

```bash
curl -X PUT --data-binary hello http://127.0.0.1:9000/kv/greeting   # may get 421 + leader address
curl http://127.0.0.1:9001/status
curl http://127.0.0.1:9002/kv/greeting
```

## Layout

```
raft/        types.go      RPC messages, Transport and Persister interfaces
             raft.go       the algorithm: election, replication, commit, snapshots, apply loop
             persister.go  in-memory (tests) and crash-safe file persister
             memnet.go     unreliable in-memory network for tests
             raft_test.go  9 tests incl. chaos; checks every peer applies the same command at each index
kv/          server.go     state machine on top of Raft, dedup, snapshots
             client.go     Clerk: leader caching, retries, sequence numbers
             kv_test.go    linearizability-style tests and the benchmark
transport/   http.go       JSON-over-HTTP RPCs
cmd/kvnode/  main.go       one replica as an HTTP server
scripts/                   cluster.sh, smoke.sh
```

## Study guide

### The problem

One server is a single point of failure. Copying data to several servers is
easy; keeping the copies identical while servers crash and networks split is
the hard part. If two servers each think they are in charge and accept
different writes, the copies diverge ("split brain").

Raft's answer: elect one **leader**, send every write through it, and only
treat a write as done ("committed") once a **majority** has stored it. Any two
majorities overlap in at least one server, so a later leader always meets
someone who knows about every committed write.

### Terms and elections

Time is divided into numbered **terms**. Each term has at most one leader.

- Every server starts as a **follower**. If it hears nothing from a leader for
  its election timeout (randomized 300-600 ms), it becomes a **candidate**:
  increments the term, votes for itself, and asks the others for votes.
- A server grants at most **one vote per term** (and saves that vote to disk
  before answering, or after a crash it could vote twice and two leaders
  could win the same term).
- A majority of votes makes the candidate leader. It sends heartbeats
  (empty AppendEntries) every 60 ms to stop new elections.
- **Randomized timeouts** make it unlikely that two servers time out together
  and split the vote.
- **Any message with a higher term makes the receiver step down** to follower.
  This is how a stale leader that was partitioned away learns it is no longer
  in charge.

**Election restriction**: a server refuses to vote for a candidate whose log
is less up to date than its own (compare last term, then length). Since a
committed entry is on a majority, and the winner needs a majority of votes,
at least one voter has the entry and would refuse an out-of-date candidate.
So every leader already has every committed entry.

### Log replication

The leader appends a command to its log and sends `AppendEntries(prevIndex,
prevTerm, entries, leaderCommit)` to each follower. The follower accepts only
if its log has an entry at `prevIndex` with `prevTerm`; this **consistency
check**, applied inductively, guarantees that if two logs agree at an index
they agree on everything before it (the **Log Matching property**).

If the check fails, the leader moves `nextIndex` back and retries. Naively
that is one entry per round trip. Here the follower replies with the term of
its conflicting entry and the first index of that term, so the leader skips
the whole term at once.

The follower **only truncates on a real conflict**. A delayed, older
AppendEntries can arrive after a newer one; blindly cutting the log to its
length would erase entries the newer one added.

### When is an entry committed?

When the leader knows a majority stores it, and **the entry is from the
leader's current term**. Why the second condition: an old-term entry can be
on a majority and still be overwritten by a future leader (the paper's
Figure 8). Counting only current-term entries avoids that; the earlier ones
become committed indirectly, since the Log Matching property commits
everything before a committed entry.

### Applying commands

A single applier goroutine sends committed entries to the state machine on
a channel, strictly in log order. It sends without holding the Raft lock,
so a slow state machine never blocks elections or heartbeats.

### Persistence and crashes

Before answering any RPC that changed `currentTerm`, `votedFor` or the log,
the server writes them to disk. The file persister writes a temp file, calls
fsync, then renames it over the old one, so a crash leaves either the old
or the new file, never half of one.

**Group commit**: the leader doesn't persist on every `Start`. It persists
once per broadcast for all entries added since, and when counting replicas it
counts its own copy only up to the index it has persisted. That is safe
because an entry is committed only if a majority has it durably, whichever
servers those are.

### Snapshots

Without compaction the log grows forever and a restart must replay all of
it. When the persisted state passes a threshold, the KV server serializes its
map (plus the dedup table) and calls `Snapshot(index)`; Raft drops the log up
to that index and keeps a sentinel entry with the snapshot's last index and
term, so the consistency check still works at the boundary.

If a follower needs entries the leader has already discarded, the leader
sends the whole snapshot with `InstallSnapshot`. The follower keeps any part
of its log after the snapshot that agrees with it, and hands the snapshot to
its state machine through the same apply channel, so ordering is preserved.

### Linearizability and exactly-once

**Linearizable** means every operation appears to happen at one instant
between its request and its response, like on a single machine. Here every
operation, including `GET`, is a log entry, and the server answers only after
applying it. A leader that has been deposed but doesn't know yet cannot
answer a read, because its read entry never commits. (Optimisations like
leader leases or ReadIndex avoid the log for reads; I kept the simple,
obviously-correct version.)

**Exactly-once**: if a reply is lost, the client retries, possibly at a new
leader, and the write could be applied twice. Each client has a random ID and
numbers its requests. The state machine remembers the highest sequence number
applied per client and its result, and skips duplicates. This table is
replicated (it's part of the state machine) and included in snapshots, or a
replica restored from a snapshot would re-apply a retried write.

**Lost leadership mid-request**: the server waits for the result at the
log index `Start` returned. If a different entry shows up there, a new
leader overwrote ours, and the client is told to retry elsewhere.

### Bugs worth talking about

1. **Lost wakeup.** The server called `Start`, then took its lock to register
   a waiter for that index. Under load the entry could commit and be applied
   in between, with nobody waiting, and the client hung until its 2 s timeout.
   Found by measuring latency percentiles (p99 was huge while p50 was fine);
   fixed by registering under the same lock as `Start`.
2. **A stale leader in the tests.** The test helper submitted to "whichever
   peer says it is leader", which picked a partitioned old leader that still
   believed it led. Real clients can't reach a partitioned node, so the
   helper now skips disconnected peers. Raft itself was right; the test was
   wrong, which is worth checking first in distributed systems.
3. **Re-election test.** The test assumed which node led after a heal; leaders
   don't step down without hearing a higher term, so the test now checks the
   follower that lost its majority, which is what the property actually says.

### Things I would add next

- Append-only log file instead of rewriting state (see Results).
- Pipelined AppendEntries (several RPCs in flight per follower).
- ReadIndex / lease reads, so reads don't write to the log.
- Membership changes (joint consensus) to add or remove servers live.
- PreVote and check-quorum so a rejoining partitioned server doesn't disrupt
  the cluster with a high term.

### Questions an interviewer may ask

- *Why do you need a majority rather than, say, two servers?* Overlap: any
  two majorities share a server, which carries committed entries into the
  next term.
- *Why randomized election timeouts?* To make split votes rare without
  coordination.
- *What happens during a network partition?* The majority side elects a
  leader and keeps working; the minority side cannot commit anything. When
  the partition heals, the old leader sees a higher term and steps down, and
  its uncommitted entries are overwritten.
- *Is a read from the leader always up to date?* Not if the leader has been
  deposed without knowing. That's why reads go through the log here.
- *What's the cost of a write?* One round trip to a majority, plus a durable
  write on each. Throughput comes from batching many commands per round trip.
