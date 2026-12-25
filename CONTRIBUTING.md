# Contributing to raftkv

Thanks for looking at this project. It is built as a demonstration of a
correct, readable, dependency-free distributed system, so the contribution
rules are strict — and short.

## Development setup

- Go 1.23 or newer (`go.mod` pins the language version).
- Optional local tools, installed with `go install` when needed:
  - gofumpt: `go install mvdan.cc/gofumpt@v0.7.0`
  - staticcheck: `go install honnef.co/go/tools/cmd/staticcheck@v0.5.1`
  - golangci-lint: `go install github.com/golangci/golangci-lint/cmd/golangci-lint@v1.62.2`
- A working `docker`, `shellcheck`, `node`/`npm`, and `python3`/`pip` if you
  want to run the full CI surface locally.

Everyday work happens through the Makefile:

| Target | What it does |
| ------ | ------------ |
| `make help` | List all targets with descriptions. |
| `make build` | Build `bin/raftkv-server` and `bin/raftkv-client`. |
| `make fmt` | Rewrite sources with gofmt + gofumpt. |
| `make fmt-check` | Fail if any file is not formatted. |
| `make vet` | `go vet ./...`. |
| `make lint` | staticcheck and golangci-lint when installed. |
| `make test` | Unit tests. |
| `make race` | All tests under `-race`. |
| `make integration` | 3-node end-to-end tests (build tag `integration`). |
| `make bench` | Compile and briefly run all benchmarks. |
| `make fuzz-short` | 30 s per fuzz target. |
| `make coverage` | Coverage profile plus per-function summary. |
| `make docker` | Build the release image. |
| `make check` | fmt-check + vet + test + race — the pre-push gate. |
| `make clean` | Remove binaries, coverage output, and `data/` clusters. |

A local 3-node cluster for manual testing: `./scripts/dev-cluster.sh` (add
`--keep` to leave it running). It uses the exact server flags from
docs/SPEC.md section 9 with `-fsync=false`.

## Commit style

Conventional commits, one of these prefixes:

- `feat:` — user-visible behavior or a new pinned API.
- `fix:` — a bug fix.
- `ci:` — workflow, pipeline, or tooling-version changes.
- `docs:` — documentation only.
- `test:` — test-only changes.
- `chore:` — housekeeping (deps tooling, configs, cleanup).

Example: `ci: pin actionlint to v1.7.7`.

## The binding contract

docs/SPEC.md is the contract. Package names, exported symbols, signatures,
flags, wire formats, and the repository layout are pinned there. If a change
would alter any of them, the change starts with a SPEC update in the same PR
— and that is rare, deliberate, and discussed.

## Code style (enforced by CI)

The rules from docs/SPEC.md section 12:

- `gofmt` and `gofumpt` clean; `go vet`, staticcheck, and golangci-lint clean.
- All tests pass under `-race`, including the integration suite.
- No `time.Sleep`-based synchronization in tests; use bounded polling helpers
  (`waitForLeader`, `waitForIndex`) with context timeouts, or drive the raft
  core with ticks.
- Every exported symbol has a doc comment that starts with the symbol name.
- Error strings are lowercase, without punctuation, and wrapped with `%w`.
- No panics outside `NewNode` config validation and genuinely impossible
  states.
- Zero third-party dependencies, anywhere, ever: `go.mod` stays empty of
  requirements and CI fails if that changes.

## Pull request expectations

1. Rebase on the latest `main` so the twenty CI checks mean something.
2. `make check` green locally before pushing.
3. All 20 required status checks must be green for review to start: fmt, vet,
   staticcheck, golangci-lint, govulncheck, mod-tidy, build-linux,
   build-cross, test-unit, test-race, test-stability, test-integration,
   test-windows, coverage, bench-smoke, fuzz-smoke, docker, shellcheck,
   workflows-lint, docs-lint.
4. Use the PR template; keep one logical change per PR.
5. If you touched raft, WAL, or store behavior, run `make fuzz-short` and
   mention the result in the PR description.
