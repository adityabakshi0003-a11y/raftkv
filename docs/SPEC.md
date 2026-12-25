# raftkv — Design Specification

This document is the authoritative contract for the implementation. Every package,
interface, and function signature below is pinned: implement exactly these names and
signatures. The core rule of the codebase: **zero third-party dependencies** — only the
Go standard library (`go 1.23`).

## 1. Overview

raftkv is a distributed key-value store that replicates data across a fixed set of
nodes using the Raft consensus algorithm. Clients talk to any node over HTTP; the node
redirects writes to the leader. Data survives node crashes (persistent WAL) and leader
failures (automatic re-election). A cluster is a fixed membership defined at boot
(static membership; dynamic reconfiguration is out of scope and listed as future work).

Design pillars:

1. **Tick-driven Raft core** — the consensus core never reads the wall clock. It
   advances through an explicit `Tick()` call and a `Ready()`/`Advance()` loop, so
   election, replication, and snapshot logic are fully deterministic and unit-testable
   without sleeps. This mirrors the proven etcd/raft architecture.
2. **Durable by default** — every state change persists to a CRC-checked WAL before a
   message leaves the node. `fsync` can be disabled for benchmarks/tests.
3. **Reads are explicit about consistency** — `?quorum=true` performs a linearizable
   read (no-op proposal barrier + wait for apply); the default read is leader-local
   (documented staleness window).

## 2. Repository layout

```
raftkv/
  cmd/raftkv-server/main.go     # server entrypoint (flags, graceful shutdown)
  cmd/raftkv-client/main.go     # CLI client
  internal/raft/                # consensus core (no I/O, no net/http, no fs)
  internal/wal/                 # write-ahead log + snapshots (implements raft.Storage)
  internal/store/               # KV state machine + command codec
  internal/transport/           # outbound raft RPC over HTTP
  internal/server/              # HTTP API + raft host loop (ties everything together)
  internal/client/              # client library (redirects, retry, discovery)
  internal/integration/         # 3-node end-to-end tests (build tag: integration)
  scripts/                      # dev + CI helper shell scripts
  docs/                         # SPEC.md, ARCHITECTURE.md
```

Import rule: `internal/raft` imports nothing from other internal packages. `internal/wal`
imports `internal/raft` (for the `Storage` interface types). `internal/server` imports
all. Nothing outside the standard library, anywhere.

## 3. internal/raft — consensus core

Package `raft`. Error values:

```go
var (
    ErrNotLeader  = errors.New("raft: not the leader")
    ErrStopped    = errors.New("raft: node stopped")
    ErrDropped    = errors.New("raft: proposal dropped")
    ErrCompacted  = errors.New("raft: required log entry compacted")
    ErrIgnored    = errors.New("raft: message ignored") // Step() on stale/invalid term
)
```

### 3.1 Types

```go
type State int8

const (
    StateFollower State = iota
    StateCandidate
    StateLeader
)

func (s State) String() string // "Follower", "Candidate", "Leader"

type EntryType uint8

const (
    EntryNormal EntryType = iota // empty Data = barrier entry used by quorum reads
)

type Entry struct {
    Index uint64
    Term  uint64
    Type  EntryType
    Data  []byte
}

type HardState struct {
    Term   uint64 // current term
    Vote   uint64 // candidate voted for in current term (0 = none)
    Commit uint64 // commit index
}

type Snapshot struct {
    Index uint64
    Term  uint64
    Data  []byte // opaque state-machine snapshot (produced by internal/store)
}

type MessageType uint8

const (
    MsgVote MessageType = iota
    MsgVoteResp
    MsgApp        // Entries empty + no Snapshot = pure heartbeat-ish append (still carries Commit)
    MsgAppResp
    MsgHeartbeat
    MsgHeartbeatResp
    MsgSnapshot   // leader -> follower: install snapshot
)

type Message struct {
    Type    MessageType
    From    uint64
    To      uint64
    Term    uint64 // sender's term
    LogTerm uint64 // term of entry immediately preceding Entries (or snapshot term)
    Index   uint64 // index of entry immediately preceding Entries (or snapshot index)
    Commit  uint64 // leader's commit index
    Entries []Entry
    Reject  bool   // MsgVoteResp / MsgAppResp
    RejectHint uint64 // MsgAppResp: follower's last index to speed up backoff
    Snapshot Snapshot // MsgSnapshot payload (zero = not a snapshot)
}

type Status struct {
    ID     uint64
    Term   uint64
    State  State
    Leader uint64 // 0 = unknown
}

// Storage is the durability contract implemented by internal/wal.
type Storage interface {
    InitialState() (HardState, Snapshot, []Entry, error)
    SaveHardState(HardState) error
    AppendEntries([]Entry) error // entries are contiguous from Entries[0].Index; truncate any conflicting local tail, then append
    Compact(index uint64) error  // drop persisted entries <= index (snapshot already saved)
    SaveSnapshot(Snapshot) error
    LatestSnapshot() (Snapshot, bool, error)
    LastIndex() uint64  // last persisted entry index; 0 when empty
    FirstIndex() uint64 // first retained entry index; snapshot.Index+1 when snapshot exists, else 1
}

// Transport sends one message to one peer. Implementations must not block indefinitely.
type Transport interface {
    Send(msg Message) error
}

type Config struct {
    ID            uint64
    Peers         []uint64 // all voter IDs including self
    ElectionTicks int      // max election ticks; timeout randomized in [ElectionTicks, 2*ElectionTicks)
    HeartbeatTicks int     // leader sends heartbeat every N ticks
    Storage       Storage
    Transport     Transport // may be nil in tests (messages just accumulate in Ready)
}
```

### 3.2 Node API

```go
func NewNode(cfg Config) *Node          // panics on invalid config (nil Storage, empty Peers)
func (n *Node) Tick()                   // advance logical clock once
func (n *Node) Campaign() error         // force election start (used at boot for single-node clusters)
func (n *Node) Propose(data []byte) error // ErrNotLeader | ErrDropped | ErrStopped
func (n *Node) Step(m Message) error    // inbound message; ErrIgnored for stale terms
func (n *Node) ReadyChan() <-chan struct{} // signaled (non-blocking send) whenever new Ready work exists
func (n *Node) Ready() Ready            // snapshot of pending work; empty Ready is possible
func (n *Node) Advance()                // release the last Ready; caller MUST have persisted its pieces
func (n *Node) Compacted(index uint64)  // inform the node the log now starts at index (after compaction)
func (n *Node) Status() Status
func (n *Node) Stop()                   // idempotent; unblocks ReadyChan consumers via ErrStopped semantics in host loop
```

```go
type Ready struct {
    HardState        HardState // zero value = nothing to save
    Entries          []Entry   // to append to Storage (persist BEFORE sending Messages)
    Messages         []Message // to send AFTER persisting Entries/HardState
    CommittedEntries []Entry   // to apply to the state machine, in order
    Snapshot         Snapshot  // non-zero: restore state machine + Storage before anything else
}
```

Host-loop contract (implemented in `internal/server`, but the rules belong to raft):

1. `persist(HardState)` then `persist(Entries)` then `send(Messages)` — never send
   before the entries it carries are durable.
2. If `Ready.Snapshot` is set: restore state machine from `Snapshot.Data`, call
   `Storage.SaveSnapshot`, then `Storage.Compact(Snapshot.Index - trailing)`, then
   `Node.Compacted(...)`.
3. Apply `CommittedEntries` to the state machine (skipping empty `EntryNormal.Data`
   barrier entries), then `Node.Advance()`.
4. Loop while a new `Ready` is available before going back to the `select`.

### 3.3 Required raft behavior

- **Election**: randomized timeout in `[ElectionTicks, 2*ElectionTicks)` ticks, drawn
  per election reset. Candidate votes for itself first, then requests votes from all
  peers. Majority (including self, using `len(Peers)`) wins. Stale-term messages are
  rejected with `ErrIgnored` semantics and trigger the receiver bumping term
  (step-down rule of §5.1/5.2 of the paper). Duplicate votes in a term are never
  changed (vote once per term, persist first).
- **Replication**: leader maintains `nextIndex` per follower; sends `MsgApp` batches
  (cap 64 entries per message) plus `MsgHeartbeat` on the heartbeat tick. On
  `MsgAppResp.Reject`, step back using `RejectHint` (no more than one probe round of
  halving from `matchIndex+1..nextIndex` is acceptable; simplest correct behavior:
  `nextIndex--` with hint clamping). Commit rule: `commitIndex` advances only to an
  entry of the **current term** replicated on a majority (Raft §5.4.2).
- **Snapshot install**: when a follower's `nextIndex <= compacted index` (leader learns
  via reject hint or `MsgAppResp` of a compacted region), the leader sends
  `MsgSnapshot` from `Storage.LatestSnapshot()`. Follower restores, sets
  match/next beyond the snapshot, and continues with `MsgApp`.
- **Compaction**: the host decides when (default: every 2048 applied entries). The core
  must behave correctly whenever `Compacted()` is called: serve appends from the
  snapshot when a follower is below the log floor.
- **Local commit accounting**: the leader counts its own entry as matched only after
  the host called `Advance()` for the `Ready` that contained it (self-match on
  Advance), so "commit = persisted locally + majority of followers".

### 3.4 Tests required (package-internal, no sleeps, tick-driven)

- election: single-node elects self immediately after Campaign; 3-node elects after
  ticks; split vote resolves within randomized retries; stale candidate steps down.
- replication: entries replicated to majority commit; uncommitted entries of a
  previous leader overwritten (§5.3/§5.4.1 scenario: A writes in term 1, partitions,
  B writes in term 2, A recovers -> A's entry replaced).
- snapshot: follower far behind gets snapshot install and catches up; compaction never
  loses the ability to serve lagging followers.
- storage-failure: hard-state replay from Storage.InitialState restores term/vote/commit.
- all tests use deterministic tick loops (no `time.Sleep` in raft tests).

## 4. internal/wal — write-ahead log

Package `wal`. Implements `raft.Storage`.

```go
type Options struct {
    Sync            bool  // fsync after each append/hardstate save (default true)
    MaxSegmentBytes int64 // roll to a new segment after this size (default 4 MiB)
}

func Open(dir string, opts Options) (*WAL, error) // replays existing dir; creates if absent
func (w *WAL) InitialState() (raft.HardState, raft.Snapshot, []raft.Entry, error)
func (w *WAL) SaveHardState(hs raft.HardState) error
func (w *WAL) AppendEntries(entries []raft.Entry) error // truncate conflicting tail >= entries[0].Index, append
func (w *WAL) Compact(index uint64) error               // drop entries <= index; rewrite affected segments
func (w *WAL) SaveSnapshot(s raft.Snapshot) error       // snapshots/snap-<index>-<term>.bin + meta
func (w *WAL) LatestSnapshot() (raft.Snapshot, bool, error)
func (w *WAL) LastIndex() uint64
func (w *WAL) FirstIndex() uint64
func (w *WAL) Close() error
```

On-disk format (documented in ARCHITECTURE.md):

```
<dir>/seg-000001.wal ...        segmented append-only log files
<dir>/state.meta                little-endian term u64 + vote u64 + commit u64 (atomic replace via tmp+rename)
<dir>/snapshots/snap-<idx>-<term>.bin
```

Record format inside a segment: `u32 payloadLen | u32 crc32(payload) | u8 recordType | payload`.
Record types: `1 = raft.Entry` (gob or hand-rolled little-endian encoding), `2 = HardState`.
Hand-rolled fixed-width encoders are preferred over gob for fuzz friendliness (the fuzz
target throws arbitrary bytes at the decoder and must never panic).

Replay guarantees: CRC mismatch or a torn final record stops replay at the last valid
record (truncated tail tolerated, mid-file corruption returned as an error). `Open` on a
corrupt-but-unreplayable directory returns an error, never panics. Concurrent access from
multiple goroutines must be safe (mutex) — the server host loop is the only writer, but
tests exercise concurrent readers of `LatestSnapshot`.

## 5. internal/store — KV state machine + command codec

Package `store`.

```go
type Op uint8

const (
    OpSet Op = iota + 1
    OpDelete
)

// Command frame (little-endian, hand-rolled):
// [op:u8][keyLen:u16][key bytes][valLen:u32][value bytes]  (valLen omitted for OpDelete)
func EncodeCommand(op Op, key, value string) ([]byte, error)
func DecodeCommand(data []byte) (op Op, key, value string, err error) // err on truncated/oversized/unknown-op input
var ErrInvalidCommand = errors.New("store: invalid command")

func New() *Store
func (s *Store) Apply(data []byte) error    // decode + apply; rejects OpDelete for missing key? NO: delete of missing key is a no-op success
func (s *Store) Get(key string) (string, bool)
func (s *Store) Delete(key string) bool     // reports whether the key existed
func (s *Store) Len() int
func (s *Store) SnapshotData() ([]byte, error) // deterministic binary encoding: u32 count, then sorted [u16 klen][key][u32 vlen][value]
func (s *Store) Restore(data []byte) error
func (s *Store) Copy() map[string]string   // for status/debug endpoints
```

Limits enforced in `EncodeCommand` and server: key <= 512 bytes, value <= 1 MiB,
key/value must be valid UTF-8. `Apply` of an empty command (barrier) must succeed and
change nothing.

## 6. internal/transport — outbound raft RPC

Package `transport`.

```go
type Config struct {
    ID        uint64
    Peers     map[uint64]string // peer id -> base URL, e.g. 2 -> "http://127.0.0.1:7002"
    Token     string            // optional shared secret, sent as X-Raft-Token
    RPCTimeout time.Duration    // per-message timeout (default 2s)
}

func New(cfg Config) *transport.Transport // name: New returns *Transport
// Implements raft.Transport:
func (t *Transport) Send(msg raft.Message) error
func (t *Transport) Close() error
```

`Send` posts JSON to `<peer>/raft/msg`:

```json
{"type":3,"from":1,"to":2,"term":5,"log_term":4,"index":9,"commit":7,
 "entries":[{"index":10,"term":5,"type":0,"data":"base64"}],
 "reject":false,"reject_hint":0,"snapshot":{"index":0,"term":0,"data":"base64"}}
```

Field names as above; omit `entries`/`snapshot` when empty. Per-peer serialization: one
sender goroutine per peer with a bounded queue (capacity 256); `Send` blocks until
queued or `RPCTimeout` expires (returns error, raft core tolerates send failures and
relies on the next heartbeat). A 200 response means delivered. HTTP client with
connection pooling; `Close` drains.

## 7. internal/server — HTTP API + host loop

Package `server`.

```go
type Config struct {
    ID            uint64
    Addr          string            // listen address, e.g. "127.0.0.1:7001"
    Peers         map[uint64]string // full membership incl. self
    DataDir       string            // WAL + snapshots under <DataDir>/wal
    RaftToken     string            // optional; must match on all nodes
    TickInterval  time.Duration     // default 100ms
    ElectionTicks int               // default 10
    HeartbeatTicks int              // default 1
    Fsync         bool              // default true
    MaxSegmentBytes int64           // default 4 MiB
    SnapshotEvery uint64            // committed entries between automatic snapshots (default 2048)
    LogOutput     io.Writer         // for node logging (default os.Stderr)
}

func New(cfg Config) (*Server, error) // opens WAL, constructs raft node + transport, starts host loop
func (s *Server) Addr() net.Addr      // actual bound address
func (s *Server) Status() Status      // {ID, Leader, Term, State, Applied, CommitIndex}
func (s *Server) ListenAndServe() error
func (s *Server) Close() error        // stops HTTP server + host loop, closes WAL; idempotent

type Status struct {
    ID        uint64 `json:"node_id"`
    Leader    uint64 `json:"leader_id"`
    Term      uint64 `json:"term"`
    State     string `json:"state"`
    Applied   uint64 `json:"applied_index"`
    CommitIndex uint64 `json:"commit_index"`
}
```

HTTP endpoints:

- `GET /status` -> 200 JSON `Status`.
- `GET /kv/{key}` -> 200 value body, `404` when missing. `?quorum=true` performs the
  linearizable read: propose empty barrier entry, wait (10s max) for it to be applied,
  then read the store. Not leader -> `307` with `Location: <leader>/kv/{key}` (query
  string preserved). Leader unknown -> `503` with `Retry-After: 1`.
- `PUT /kv/{key}` body = value (`text/plain`, 1 MiB limit, valid UTF-8) -> `204` on
  commit. Validation failures -> `413`/`400`. Not leader -> `307` as above.
- `DELETE /kv/{key}` -> `204` (even if the key was absent). Not leader -> `307`.
- `POST /raft/msg` -> raft RPC receiver: validates `X-Raft-Token` (when configured),
  decodes JSON, `node.Step(msg)`, `200` with `{}`. Decode errors -> `400`. Never leaks
  panic stack traces; returns `500` with `{}` on internal failure.
- `GET /healthz` -> `200 ok` (liveness only, used by Docker/ops).

Leader redirect semantics: `Location` uses the peer's base URL from the peers map.
The `307` preserves method and body per RFC 7231.

Host loop: owns ticker (TickInterval), consumes `ReadyChan`, performs the §3.2 host
contract, applies committed entries to the store (skipping barrier entries), signals
apply-waiters, triggers automatic snapshots per `SnapshotEvery` (via
`store.SnapshotData` + `wal.SaveSnapshot` + `wal.Compact(applied-256)` +
`node.Compacted`), and on `Ready.Snapshot` restores the store via `store.Restore`.

## 8. internal/client — client library

```go
type Options struct {
    Timeout       time.Duration // per request (default 5s)
    MaxRetries    int           // default 5
    BackoffStart  time.Duration // default 100ms (exponential, 2x, capped 2s)
    DiscoverPeers []string      // base URLs to poll when leader is unknown
}

func New(opts Options) *Client
func (c *Client) Get(ctx context.Context, key string, quorum bool) (string, bool, error)
func (c *Client) Put(ctx context.Context, key, value string) error
func (c *Client) Delete(ctx context.Context, key string) error
func (c *Client) Status(ctx context.Context) (server.Status, error) // of the current leader
```

Behavior: disable net/http auto-redirects and follow `307` manually (max 8 hops);
treat `503` as retryable (poll DiscoverPeers `/status` for a leader); exponential
backoff with context cancellation respected. `Get` returns `(value, found, err)`.
Client never mutates cluster state on read paths.

## 9. cmd/ — entrypoints

`cmd/raftkv-server`:

```
-addr string            listen address (required, e.g. 127.0.0.1:7001)
-id uint                node id (required)
-data-dir string        data directory (required)
-peer id=addr           repeatable, e.g. -peer 1=http://127.0.0.1:7001 (self included)
-raft-token string      optional shared secret
-tick-interval duration (100ms)
-election-ticks int (10)
-heartbeat-ticks int (1)
-fsync bool (true)
-max-segment-bytes int (4194304)
-snapshot-every int (2048)
```

Graceful shutdown on SIGINT/SIGTERM: stop HTTP server, stop host loop, close WAL.
Print startup line: `raftkv-server: node <id> listening on <addr> with peers <list>`.
Logging via the standard `log` package (no deps).

`cmd/raftkv-client`:

```
-peers string   comma-separated base URLs (required), e.g. http://127.0.0.1:7001,...
-timeout duration (5s)
retries int (5)
commands: get <key> [--quorum] | put <key> <value> | delete <key> | status
exit codes: 0 ok, 1 usage error, 2 not found (get), 3 cluster unavailable
```

## 10. internal/integration — end-to-end tests

Build tag `//go:build integration`. Scenarios (3 nodes, real HTTP, temp data dirs):

1. Elect leader, put/get through any node (redirect path exercised).
2. Kill leader; cluster re-elects within 5s; committed values survive.
3. Restart a node from its WAL; it catches up and gets future writes.
4. Quorum loss (2/3 down): writes fail with a clean error; recovery restores writes.
5. Quorum read (`quorum=true`) returns linearizable results across leader changes.

## 11. Non-goals (documented in ARCHITECTURE.md)

Dynamic membership changes, leader transfer, lease-based reads, multi-raft-group
sharding, TLS between nodes, gRPC. Each is listed as future work with a rationale.

## 12. Code quality gates (enforced by CI)

- `gofmt`/`gofumpt` clean; `go vet` clean; staticcheck + golangci-lint clean.
- All tests pass under `-race` (unit + integration).
- No `time.Sleep`-based synchronization in tests except bounded polling helpers
  (`waitForLeader`, `waitForIndex`) with context timeouts.
- Every exported symbol has a doc comment starting with the symbol name.
- Error strings lowercase, no punctuation, wrapped with `%w`.
- No panics outside of `NewNode` config validation and genuine impossible states.
