# raftkv

**A distributed, fault-tolerant key-value store written in Go, built from scratch on the Raft consensus algorithm.**

> Work in progress — initial implementation is being developed on a feature branch and will land here once all CI checks pass.

- Zero third-party dependencies (pure Go standard library)
- Raft leader election, log replication, and snapshotting implemented from scratch
- Persistent write-ahead log with CRC-checked, segmented records
- Multi-node replication with automatic failover
- HTTP API with leader redirects and quorum (linearizable) reads
- 20 CI checks: unit, race, stability, integration, fuzz, coverage, static analysis, security scanning, Docker, docs
