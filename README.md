# raftkv

A distributed, fault-tolerant key-value store in Go, built from scratch on the
Raft consensus algorithm — pure standard library, zero third-party
dependencies.

[![CI](https://github.com/adityabakshi0003-a11y/raftkv/actions/workflows/ci.yml/badge.svg)](https://github.com/adityabakshi0003-a11y/raftkv/actions/workflows/ci.yml)
![Go 1.23](https://img.shields.io/badge/Go-1.23-00ADD8?logo=go)
![License](https://img.shields.io/badge/License-MIT-blue)

raftkv replicates data across a fixed set of nodes with leader election, log
replication, and snapshotting. Clients speak plain HTTP to any node; writes go
through a CRC-checked, segmented write-ahead log before they are acknowledged,
so committed values survive node crashes and leader failures. A non-leader
node redirects with `307`, and reads are explicit about consistency:
leader-local by default, linearizable with `?quorum=true`.

## Why this project

This is a systems-engineering showcase: consensus, persistence, and
replication implemented from the Raft paper rather than imported. The core is
a tick-driven raft implementation in the style of etcd/raft — it never reads
the wall clock, advances only through explicit `Tick()` calls, and hands its
work to a host loop through a `Ready()`/`Advance()` contract, which makes
every election, replication, and snapshot path deterministic and unit-testable
without sleeps. There is not a single third-party module in `go.mod`: the
linter checks it, and CI fails if one appears. The point is depth over surface
area — a small cluster store whose correctness story you can actually read.

## Features

- Raft consensus from scratch: randomized elections, per-follower replication
  with bounded batches, commit only on current-term majorities (Raft §5.4.2).
- Tick-driven, I/O-free consensus core (`internal/raft`): deterministic
  behavior, testable without sleeps, in the etcd/raft architecture.
- Durable write-ahead log (`internal/wal`): segmented, CRC-checked records,
  atomic hard-state replacement, snapshot storage; torn tails tolerated,
  mid-file corruption refused.
- Snapshotting with trailing-entry compaction so lagging followers keep
  catching up from the log instead of forcing snapshot installs.
- Replicated KV state machine (`internal/store`) with a hand-rolled, fuzzed
  command codec (keys up to 512 bytes, values up to 1 MiB, UTF-8 enforced).
- HTTP API with leader redirects (`307`), `503 Retry-After` when leaderless,
  and an optional shared secret on the raft RPC path.
- Explicit read consistency: leader-local by default, linearizable via a
  no-op barrier entry with `?quorum=true`.
- Multi-node replication with automatic failover; nodes restart from their
  WAL and catch up before serving quorum again.
- CLI client with redirect following, exponential-backoff retries, and
  peer discovery when no leader is known.

## Quickstart

Thirty seconds, three terminals' worth of work in two commands per step.
Build and start a local 3-node cluster (nodes 1–3 on ports 7001–7003, data
under `data/n1..n3`, logs in `data/n*.log`):

```bash
make build
./scripts/dev-cluster.sh --keep
```

Then write and read through any node with the CLI client:

```bash
./bin/raftkv-client -peers http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003 put greeting "hello, raft"
./bin/raftkv-client -peers http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003 get greeting
./bin/raftkv-client -peers http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003 get greeting --quorum
./bin/raftkv-client -peers http://127.0.0.1:7001,http://127.0.0.1:7002,http://127.0.0.1:7003 status
```

Or the same thing with curl — any node serves reads and redirects writes:

```bash
curl -s -X PUT --data "hello, raft" http://127.0.0.1:7001/kv/greeting
curl -s http://127.0.0.1:7002/kv/greeting
curl -s "http://127.0.0.1:7002/kv/greeting?quorum=true"
curl -s -X DELETE http://127.0.0.1:7003/kv/greeting
```

To start nodes by hand instead of the script, the server takes the exact
flags below (`-peer` is repeatable and lists every member, self included):

```bash
bin/raftkv-server -addr 127.0.0.1:7001 -id 1 -data-dir data/n1 \
  -peer 1=http://127.0.0.1:7001 \
  -peer 2=http://127.0.0.1:7002 \
  -peer 3=http://127.0.0.1:7003
```

Useful server flags: `-fsync=false` for benchmarks, `-tick-interval`,
`-election-ticks`, `-heartbeat-ticks`, `-max-segment-bytes`,
`-snapshot-every`, and `-raft-token` for a shared secret on raft RPCs.

## HTTP API

All endpoints are served by every node; non-leaders answer writes and reads
with `307` to the leader and a leaderless node answers `503` with
`Retry-After: 1`.

| Endpoint | Behavior |
| -------- | -------- |
| `PUT /kv/{key}` | Body is the value (`text/plain`, 1 MiB limit, valid UTF-8); `204` on commit, `413`/`400` on invalid input. |
| `GET /kv/{key}` | `200` value body, `404` when missing. Add `?quorum=true` for a linearizable read (no-op barrier entry, 10 s max wait). |
| `DELETE /kv/{key}` | `204`, even if the key was absent. |
| `GET /status` | Node and raft state as JSON (shape below). |
| `GET /healthz` | `200 ok`, liveness only. |
| `POST /raft/msg` | Internal raft RPC receiver; requires `X-Raft-Token` when configured. |

`GET /status` shape:

```json
{
  "node_id": 1,
  "leader_id": 2,
  "term": 3,
  "state": "Follower",
  "applied_index": 42,
  "commit_index": 42
}
```

The CLI client (`cmd/raftkv-client`) wraps the same API with `get | put |
delete | status` commands, follows `307` redirects manually, retries with
exponential backoff (five attempts by default), and polls its `-peers` list
when no leader is known. Exit codes: `0` ok, `1` usage error, `2` not found,
`3` cluster unavailable.

## Architecture

The system is layered so the consensus core does no I/O and everything else
plugs in around it. Full details, the tick contract, the WAL byte format, and
the failure model live in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md); the
binding contract for every package and signature is
[docs/SPEC.md](docs/SPEC.md).

```text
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

## Design highlights

- **Tick-driven core.** Elections and heartbeats are measured in ticks, not
  wall-clock time; the host loop persists hard state, then entries, then sends
  messages — never the other way around — and applies committed entries
  between `Ready()` and `Advance()`.
- **WAL format.** Each record is `u32 payloadLen | u32 crc32(payload) |
  u8 recordType | payload`, little-endian and hand-rolled so the decoder is
  total and fuzz-clean; hard state is replaced atomically via temp-file
  rename, and a torn final record is treated as end-of-log.
- **Snapshot compaction with a trail.** Snapshots happen every 2048 applied
  entries and compaction keeps 256 trailing entries, so a slightly-lagging
  follower is served from the log floor instead of being forced into a
  snapshot install.
- **Quorum reads.** A linearizable read is one empty barrier entry proposed
  and applied — one log round trip, no read quorum, no leases.

## Testing

The testing story exists because the architecture makes tests deterministic:

- **Unit** — every `internal` package, driven by explicit ticks: elections,
  split votes, stale-leader overwrites (Raft §5.3/§5.4.1), snapshot install
  and catch-up, hard-state replay. No `time.Sleep`-based synchronization.
- **Race** — the full suite under `-race`, including concurrent WAL snapshot
  readers.
- **Stability** — consensus/WAL/store tests run twice in shuffled order
  (`-count=2 -shuffle=on`) to catch order-dependent and flaky tests.
- **Integration** — `go test -tags integration ./internal/integration/...`
  spins up real 3-node clusters over real HTTP: leader kill and re-election
  within 5 s, restart from WAL and catch-up, quorum loss and recovery, and
  linearizable quorum reads across leader changes.
- **Fuzz** — `FuzzDecodeCommand` (store) and `FuzzWALReplay` (wal) feed
  arbitrary bytes to the two decoders that must never panic; CI fuzzes each
  for 20 s per commit.
- **Benchmarks** — every benchmark compiles and runs briefly in CI
  (`-benchtime 10x`) so regressions in entry encoding, WAL appends, or store
  applies are noticed early.

## CI

One workflow, twenty jobs, all required on `main`. Tooling is pinned to exact
versions everywhere.

| Job | What it guards |
| ------- | ---------------------------------------------- |
| `fmt` | `gofmt` and `gofumpt` report nothing to reformat. |
| `vet` | `go vet` passes over every package. |
| `staticcheck` | Staticcheck finds no bug patterns (pinned v0.5.1). |
| `golangci-lint` | Repo `.golangci.yml` linter set is clean (v1.62.2). |
| `govulncheck` | No reachable vulnerabilities in Go stdlib or the module (v1.1.3, current toolchain). |
| `mod-tidy` | `go mod tidy` leaves no diff and the dependency graph is stdlib-only — the zero-dependency rule is enforced, not assumed. |
| `build-linux` | Server and client binaries compile with `-trimpath -ldflags '-s -w'`; artifacts uploaded. |
| `build-cross` | Server cross-compiles to windows/amd64, darwin/arm64, linux/arm64 in a single job (no matrix). |
| `test-unit` | Unit tests pass across all internal packages. |
| `test-race` | The whole suite passes under the race detector. |
| `test-stability` | Consensus/WAL/store tests pass twice in shuffled order — flaky tests are caught here, not in production. |
| `test-integration` | The 3-node end-to-end suite (real HTTP, real WALs) is green. |
| `test-windows` | Consensus/WAL/store tests pass on Windows, not just Linux. |
| `coverage` | Race-mode coverage with a 70% gate via `scripts/check-coverage.sh`; profile uploaded and per-function summary logged. |
| `bench-smoke` | Every benchmark compiles and runs briefly. |
| `fuzz-smoke` | Both fuzz targets run 20 s each; a decoder regression fails the build. |
| `docker` | Dockerfile is hadolint-clean (v2.12.0, checksum-verified), the image builds, and the container starts. |
| `shellcheck` | Every script in `scripts/` passes shellcheck. |
| `workflows-lint` | actionlint (v1.7.7) validates the workflow and yamllint (1.35.1) validates all YAML. |
| `docs-lint` | markdownlint-cli2 (0.17.1), the typos spelling checker (v1.31.1), and `scripts/check-docs.sh` (README sections, docs presence, badge URLs) all pass. |

Local equivalents live in the [Makefile](Makefile): `make check` runs
fmt-check + vet + unit + race, `make integration`, `make fuzz-short`,
`make coverage`, `make docker`.

## Roadmap

Future work, in the order the SPEC lists it (each item and its rationale is
spelled out in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)):

- Dynamic membership changes (joint consensus)
- Leader transfer
- Lease-based reads
- Multi-raft-group sharding
- TLS between nodes
- gRPC transport

## Contributing

Read [CONTRIBUTING.md](CONTRIBUTING.md) for development setup, the
conventional-commit style, and the code rules (doc comments on every exported
symbol, lowercase unpunctuated error strings wrapped with `%w`, no panics
outside config validation, tick-driven tests). PRs must keep all twenty CI
checks green.

## License

[MIT](LICENSE) — Copyright (c) 2025 raftkv contributors.
