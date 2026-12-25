# raftkv — Architecture

This document explains how raftkv is built and why it is built this way. The
binding contract is [SPEC.md](SPEC.md); this document stays consistent with it
and adds the reasoning behind the decisions. Everything described here is
either implemented by the packages referenced below or pinned as their required
behavior in the SPEC.

## System overview

raftkv is a distributed key-value store that replicates data across a fixed
set of nodes with the Raft consensus algorithm. Clients speak plain HTTP to
any node; a node that is not the leader redirects the request to the leader
with `307`, and a node that cannot serve at all answers `503` with
`Retry-After: 1`. Every write goes through the replicated log before it is
acknowledged, so a committed value survives node crashes and leader failures.

Three design pillars shape the whole system:

1. **Tick-driven Raft core** — the consensus core never reads the wall clock.
   It advances only through an explicit `Tick()` call and exposes work through
   a `Ready()`/`Advance()` loop, which makes election, replication, and
   snapshot logic fully deterministic and unit-testable without sleeps. This
   mirrors the proven etcd/raft architecture.
2. **Durable by default** — every state change persists to a CRC-checked
   write-ahead log before any message leaves the node. `fsync` can be turned
   off for benchmarks and tests.
3. **Explicit consistency** — reads are leader-local by default (a documented
   staleness window), while `?quorum=true` performs a linearizable read by
   proposing a no-op barrier entry and waiting for it to be applied.

## System topology

The data path crosses four layers, each owned by one package:

```text
            +--------+   HTTP    +---------------+
 client --> | client | --------> | HTTP server   |  internal/client, internal/server
            +--------+           |  /kv, /status |
                                 +---------------+
                                         |
                                         v
                                 +---------------+
                                 | raft host loop|  internal/server (owns ticker,
                                 | persist/send/ |   applies committed entries)
                                 | apply/advance |
                                 +---------------+
                                    |       |
                                    v       v
                            +---------+ +-----------+
                            | raft    | | transport |  internal/raft (no I/O),
                            | node    | | (HTTP RPC)|  internal/transport
                            +---------+ +-----------+
                                |
                                v
                            +---------+
                            | WAL     |  internal/wal (implements raft.Storage)
                            +---------+
```

- `internal/client` turns CLI/library calls into HTTP requests, follows
  leader redirects manually, and polls peers when no leader is known.
- `internal/server` owns the HTTP API and the **raft host loop** — the single
  goroutine that drives the raft node.
- `internal/raft` is the consensus core. It performs no I/O of any kind: no
  `net/http`, no file system, no wall clock. Persistence goes through the
  `Storage` interface and message delivery through the `Transport` interface,
  both implemented elsewhere. This separation is what makes every raft
  behavior testable with plain function calls.
- `internal/wal` implements `raft.Storage`: segmented CRC-checked log files,
  hard-state metadata, and snapshot storage under the node's data directory.
- `internal/transport` implements `raft.Transport` on top of HTTP: one
  sender goroutine per peer with a bounded queue.
- `internal/store` is the replicated state machine: an in-memory map plus a
  hand-rolled, deterministic command codec.

The import rule follows the layering: `internal/raft` imports nothing from
other internal packages; `internal/wal` imports `internal/raft` (for the
`Storage` types); `internal/server` imports everything. Nothing outside the
Go standard library is imported anywhere.

## The tick-driven core and the Ready/Advance contract

The raft node is driven by two clocks, neither of which is a timer inside the
core:

- **`Tick()`** advances the logical clock once. Election timeouts and
  heartbeats are measured in ticks, not milliseconds. The host loop fires a
  ticker at `TickInterval` (default 100 ms) and calls `Tick()` on each beat.
- **`Ready()`/`Advance()`** move work out of the node. `ReadyChan()` is
  signaled whenever new work exists; the host drains it in a loop until no
  `Ready` is pending, then goes back to its `select`.

A `Ready` bundles everything the node produced since the last one:

- `HardState` — the term/vote/commit triple to persist first.
- `Entries` — log entries to append to `Storage` (persist **before** sending).
- `Messages` — raft messages to send **after** the entries they carry are
  durable.
- `CommittedEntries` — entries to apply to the state machine, in order.
- `Snapshot` — non-zero when a snapshot must be installed before anything
  else.

The host-loop contract (implemented in `internal/server`, defined by
`internal/raft`) is strict about ordering:

1. Persist `HardState`, then persist `Entries`, then send `Messages` — never
   send a message before the entries it references are durable.
2. If `Ready.Snapshot` is set: restore the state machine from
   `Snapshot.Data`, call `Storage.SaveSnapshot`, then
   `Storage.Compact(Snapshot.Index - trailing)`, then `Node.Compacted(...)`.
3. Apply `CommittedEntries` to the state machine, skipping empty
   `EntryNormal.Data` entries (barriers), then call `Node.Advance()`.
4. Loop while another `Ready` is available before returning to the `select`.

Because the core never sleeps and never reads the clock, unit tests drive it
with explicit ticks: "after 10 ticks the single node has elected itself" is a
statement without a single `time.Sleep`, which is why the stability and race
checks in CI can run the same tests twice in shuffled order without flakes.

## Leader election

The implemented election rules are the standard Raft ones with the paper's
safety conditions:

- Each node randomizes its election timeout in
  `[ElectionTicks, 2*ElectionTicks)` ticks (default 10–20 ticks, i.e. 1–2 s
  at the 100 ms default tick interval) at every election reset, which makes
  simultaneous elections unlikely.
- A candidate votes for itself first, then requests votes from all peers
  (`MsgVote`). Majority, counted over `len(Peers)` including self, wins.
- A node votes at most once per term, and the vote is persisted in the
  hard-state write before the reply leaves the node; a duplicate vote request
  in the same term never flips the vote.
- Messages carrying a stale term are rejected with `ErrIgnored` semantics;
  a higher term makes the receiver adopt the term and step down — the
  §5.1/§5.2 step-down rule of the Raft paper.
- `Campaign()` force-starts an election; a single-node cluster elects itself
  immediately at boot this way.

## Log replication and commit

Replication follows the leader-driven model:

- The leader maintains `nextIndex` per follower and batches up to 64 entries
  per `MsgApp`; a `MsgHeartbeat` goes out on every heartbeat tick
  (`HeartbeatTicks`, default 1).
- A `MsgAppResp` rejection steps back using `RejectHint` (the follower's last
  known index) with clamping to `matchIndex+1..nextIndex`, so probing
  converges quickly instead of decrementing one index at a time.
- Commit advances only to an entry of the **current term** replicated on a
  majority — Raft §5.4.2 — which prevents committing entries from a previous
  term that a new leader has not yet re-replicated.
- The leader counts its own copy of an entry as matched only after the host
  called `Advance()` for the `Ready` that contained it, so commit literally
  means "persisted locally plus a majority of followers".
- Uncommitted entries of a previous leader are overwritten by the current
  leader's entries on conflict; the WAL truncates the conflicting tail at
  `entries[0].Index` before appending. The §5.3/§5.4.1 scenario (a partitioned
  old leader's entry replaced after re-join) is covered by a dedicated test.

## Snapshots and log compaction

Snapshots bound both WAL growth and restart time:

- The host triggers an automatic snapshot every `SnapshotEvery` committed
  entries (default 2048). It calls `store.SnapshotData()`, saves the snapshot
  with `wal.SaveSnapshot`, compacts with `wal.Compact(applied-256)`, and
  informs the core with `Node.Compacted(index)`.
- The compaction point trails the applied index by 256 entries on purpose:
  **trailing entries** keep serving followers that are slightly behind the
  log floor, so a slow follower still gets plain `MsgApp` entries and only a
  genuinely lagging node needs a full snapshot install. Without a trail, the
  first follower to fall a few entries behind would immediately force a
  snapshot round-trip.
- When a follower's `nextIndex` drops to or below the compacted index — the
  leader learns this through reject hints — the leader sends `MsgSnapshot`
  from `Storage.LatestSnapshot()`. The follower restores its state machine
  and WAL, sets match/next beyond the snapshot, and resumes with `MsgApp`.
- Compaction must never break serving lagging followers; the core behaves
  correctly whenever `Compacted()` is called, and tests cover the
  "snapshot install then catch up" path explicitly.

## The write-ahead log

`internal/wal` implements the `raft.Storage` interface: everything the
consensus core needs to survive a crash. The on-disk layout in a node's data
directory is:

```text
<dir>/seg-000001.wal ...        segmented append-only log files
<dir>/state.meta                hard state (atomic replace via tmp + rename)
<dir>/snapshots/snap-<idx>-<term>.bin
```

Each record inside a segment is self-describing and CRC-checked:

```text
| u32 payloadLen | u32 crc32(payload) | u8 recordType | payload |
  little-endian     checksum over        1 = raft.Entry
                    the payload bytes    2 = HardState
```

- `payloadLen` and `crc32` are little-endian 32-bit integers; the CRC covers
  exactly the payload bytes that follow the type byte, so a torn or corrupted
  record is detected rather than decoded.
- Entry payloads are hand-rolled fixed-width encodings (little-endian fields)
  rather than `gob`. Hand-rolled codecs are preferred for fuzz friendliness:
  the `FuzzWALReplay` target throws arbitrary bytes at the decoder and it
  must never panic, which is easy to guarantee for a total, fixed-width
  decoder and hard to guarantee for reflection-based serialization.
- Segments roll after `MaxSegmentBytes` (default 4 MiB); `Compact(index)`
  rewrites the affected segments so the log stays append-only between
  compactions.
- Hard state (term, vote, commit — each a little-endian `uint64`) lives in
  `state.meta`, replaced atomically via write-to-temp-plus-rename, so a crash
  mid-write can never leave a half-updated file under the real name.
- Snapshots are named by index and term (`snap-<idx>-<term>.bin`), and
  `LatestSnapshot()` is safe to call concurrently with the host loop's
  writes (mutex-guarded; tests exercise concurrent readers).

Replay guarantees at `Open`:

- A CRC mismatch or torn record **at the end of the final segment** stops
  replay at the last valid record — the log simply ends there, which is the
  crash-recovery story for a node killed mid-append.
- Corruption in the middle of a segment (a valid record after an invalid
  one) is returned as an error: the node refuses to start on a WAL it cannot
  trust rather than silently discarding data.
- Opening a corrupt-but-unreplayable directory returns an error, never a
  panic.

Together with the persist-before-send host rule this yields the crash
guarantee: term/vote/commit are durable before any message is sent, entries
are durable before a follower or the state machine sees them, and a
restarted node rebuilds term, vote, commit, log and latest snapshot purely
from `Storage.InitialState()`.

## The state machine and command codec

`internal/store` applies committed commands to an in-memory map. The command
frame is a fixed little-endian layout so every replica applies identical
bytes to identical state:

```text
OpSet:    [op:u8][keyLen:u16][key bytes][valLen:u32][value bytes]
OpDelete: [op:u8][keyLen:u16][key bytes]        (valLen omitted)
```

- `EncodeCommand` enforces the limits the server also enforces on the HTTP
  boundary: keys at most 512 bytes, values at most 1 MiB, and both must be
  valid UTF-8.
- `DecodeCommand` is total: truncated input, oversized lengths, or an
  unknown op return `ErrInvalidCommand` instead of panicking, which is what
  the `FuzzDecodeCommand` target verifies.
- Deleting a missing key is a no-op success; applying an empty command (the
  quorum-read barrier) must succeed and change nothing.
- `SnapshotData()` produces a deterministic binary encoding — a `u32` count
  followed by sorted `[u16 klen][key][u32 vlen][value]` tuples — so two
  replicas at the same index hold byte-identical snapshots.

## Consistency model

Writes are always linearizable: they go through the leader's replicated log
and are acknowledged only after commit. Reads are where consistency has a
dial:

- **Leader-local read (default).** `GET /kv/{key}` on the leader reads the
  applied state machine directly. This is fast and needs no quorum round
  trip, but it can be stale by at most the window between a new leader
  committing and its applied index catching up — a documented staleness
  window, never a lost write.
- **Quorum read.** `GET /kv/{key}?quorum=true` proposes an empty barrier
  entry (an `EntryNormal` with empty `Data`) and waits up to 10 s for it to
  be applied. Because the barrier commits only under the current leader's
  term, every write committed before the barrier is visible when the read
  executes — a linearizable read achieved with one log round trip instead of
  a read-quorum exchange.
- A follower receiving a read answers `307` with `Location` set to the
  leader's base URL (query string preserved); a node with no known leader
  answers `503` with `Retry-After: 1`. The `307` preserves method and body
  per RFC 7231, which is why PUT/DELETE redirect transparently.

## Failure model

- **Leader crash.** Committed writes are on a majority's WALs. Remaining
  nodes time out their election timers (1–2 s at defaults), elect a new
  leader, and the client library's retries (five attempts, exponential
  backoff from 100 ms capped at 2 s) ride out the gap. The old leader's
  uncommitted tail is overwritten; committed data is never lost.
- **Follower crash.** Nothing changes until the leader's heartbeats go
  unanswered; on re-join the follower replays its WAL, receives `MsgApp`
  entries for the gap, or receives a snapshot if the gap reaches the log
  floor.
- **Full node restart.** `wal.Open` replays segments, restores
  term/vote/commit from `state.meta`, and hands the node its last snapshot
  plus retained entries via `InitialState()`. A restarted node catches up
  before participating in quorum again; the integration suite exercises
  "restart from WAL, catch up, accept future writes" as a first-class
  scenario.
- **Quorum loss.** With two of three nodes down, writes fail cleanly (no
  leader can be elected); when quorum returns, the cluster recovers and
  writes resume. Reads on surviving nodes stay available at leader-local
  consistency on the last leader.
- **Corrupt tail.** A torn final WAL record is tolerated as end-of-log; a
  mid-file corruption is a hard error at startup, by design refusing to
  silently rewrite history.

## HTTP surface and transport

The server exposes a deliberately small API: `GET /status` (JSON with
`node_id`, `leader_id`, `term`, `state`, `applied_index`, `commit_index`),
`GET/PUT/DELETE /kv/{key}` with the `?quorum=true` read dial, `POST
/raft/msg` as the raft RPC receiver (token-checked via `X-Raft-Token` when
configured, decode errors answered with `400`, never leaking stack traces),
and `GET /healthz` for liveness probes.

`internal/transport` serializes outbound raft RPC per peer: one sender
goroutine per peer with a bounded queue (capacity 256) posts JSON messages to
`<peer>/raft/msg`. `Send` blocks until queued or `RPCTimeout` (default 2 s)
expires and returns an error afterwards — the raft core tolerates send
failures and simply tries again on the next heartbeat. A 200 response means
delivered. HTTP connection pooling is reused per peer, and `Close` drains
queues for clean shutdown.

## Static membership

Cluster membership is fixed at boot: every node is started with the full
voter list (`-peer id=addr`, self included) and the cluster is exactly those
IDs forever. This is a scope decision, not an accident — dynamic
reconfiguration is the single largest source of subtle bugs in raft
implementations (joint consensus, staged log handoffs), and leaving it out
keeps the correctness story small and testable. Static membership also means
the peer list doubles as the discovery answer for the client's
`DiscoverPeers` polling. It is the first item in future work, with the joint
consensus approach as the intended design.

## Non-goals and future work

SPEC section 11 lists the deliberate non-goals. Each deferral has a concrete
rationale:

- **Dynamic membership changes.** Adding/removing voters requires joint
  consensus so that two majorities can never form independently; it also
  interacts with snapshot delivery and compaction. The static-membership
  core (IDs are config, not state) is the right substrate for it, but the
  safety analysis deserves its own design round rather than a bolt-on.
- **Leader transfer.** `TimeoutNow` is simple to add but only pays off with
  dynamic membership or deliberate load balancing (moving the leader off a
  node scheduled for maintenance); with a fixed three-node dev-oriented
  cluster, failover via election is sufficient.
- **Lease-based reads.** Leases remove the barrier round trip from quorum
  reads by letting the leader serve linearizable reads alone for a bounded
  time. They require careful clock-drift reasoning and interact with leader
  transfer; the barrier-entry mechanism already provides correctness at one
  log round trip, which is the right trade-off for this scope.
- **Multi-raft-group sharding.** Sharding multiplies consensus groups and
  demands cross-group placement, rebalancing, and (eventually) distributed
  transactions. raftkv's goal is a deep, provably correct single group, not a
  shallow distributed one.
- **TLS between nodes.** The raft RPC path accepts an optional shared secret
  (`X-Raft-Token`) for the local/dev setting. Real deployments need mutual
  TLS with rotation; that is deployment plumbing layered on
  `internal/transport`, best added once the core is stable.
- **gRPC.** The RPC wire format is plain JSON over HTTP, which keeps the
  transport debuggable with `curl` and the client dependency-free. A gRPC
  transport would shave framing overhead but pull in protobuf tooling and a
  third-party dependency tree — directly against the zero-dependency rule.

## Testing strategy

The architecture is engineered so that tests need no infrastructure:

- **Tick-driven determinism.** `internal/raft` tests advance the node with
  explicit ticks and drive elections, replication, overwrites of stale
  leaders, snapshot installs, and hard-state replay with zero sleeps — which
  is why CI can run the same tests twice in shuffled order (stability check)
  and under `-race` without flakes.
- **Unit + race.** Every internal package is tested under the race detector;
  the WAL's concurrent-reader guarantees get direct coverage.
- **Stability.** `-count=2 -shuffle=on` over the consensus/WAL/store packages
  catches order-dependent tests.
- **Integration.** `internal/integration` (build tag `integration`) spins up
  real three-node clusters over real HTTP with temp data dirs: election and
  redirect paths, leader kill and re-election within 5 s, restart from WAL,
  quorum loss and recovery, and linearizable quorum reads across leader
  changes.
- **Fuzzing.** `FuzzDecodeCommand` (store) and `FuzzWALReplay` (wal) feed
  arbitrary bytes to the two parsers that must never panic; CI runs 20 s per
  target per commit so regressions surface within days, not quarters.
- **Benchmarks.** Benchmark smoke runs compile and briefly execute every
  benchmark so performance regressions in entry encoding, WAL appends, or
  store applies are noticed early.
