package wal

// Benchmarks for the write-ahead log. They are named BenchmarkWAL* to sit
// alongside the existing BenchmarkAppendEntries / BenchmarkReplay in
// wal_test.go rather than duplicating them (that pair already covers
// 64-entry batch append and 50k-entry replay). Everything here uses
// Sync:false — fsync-per-append benchmarks would measure the disk, not the
// code, and would time out the CI bench-smoke job.

import (
	"fmt"
	"testing"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
)

// benchOpen opens a WAL in dir or fails the benchmark.
func benchOpen(b *testing.B, dir string) *WAL {
	b.Helper()
	w, err := Open(dir, Options{Sync: false})
	if err != nil {
		b.Fatalf("open wal: %v", err)
	}
	return w
}

// benchBatch builds count contiguous entries starting at start.
func benchBatch(start, count, term uint64) []raft.Entry {
	entries := make([]raft.Entry, 0, count)
	for i := uint64(0); i < count; i++ {
		entries = append(entries, raft.Entry{
			Index: start + i,
			Term:  term,
			Type:  raft.EntryNormal,
			Data:  []byte(fmt.Sprintf("bench-%d", start+i)),
		})
	}
	return entries
}

// benchmarkAppend is the shared body for batched-append benchmarks.
func benchmarkAppend(b *testing.B, batchLen uint64) {
	w := benchOpen(b, b.TempDir())
	defer func() { _ = w.Close() }()
	batch := benchBatch(1, batchLen, 1)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		base := uint64(i)*batchLen + 1
		for j := range batch {
			batch[j].Index = base + uint64(j)
		}
		if err := w.AppendEntries(batch); err != nil {
			b.Fatalf("append: %v", err)
		}
	}
	b.StopTimer()
}

// BenchmarkWALAppend64 measures appending entries in 64-entry batches, the
// raft core's MsgApp batch cap and thus the natural host-loop append size.
func BenchmarkWALAppend64(b *testing.B) { benchmarkAppend(b, 64) }

// BenchmarkWALAppend512 measures appending 512-entry batches: the amortized
// per-entry cost once framing dominates and per-append bookkeeping fades.
func BenchmarkWALAppend512(b *testing.B) { benchmarkAppend(b, 512) }

// BenchmarkWALReplay10k appends 10k entries once, then times Open() over
// the populated directory: the full replay path (record framing, CRC, entry
// decode, sequence validation) at a realistic log size.
func BenchmarkWALReplay10k(b *testing.B) {
	dir := b.TempDir()
	w := benchOpen(b, dir)
	if err := w.AppendEntries(benchBatch(1, 10000, 1)); err != nil {
		b.Fatalf("append: %v", err)
	}
	if err := w.Close(); err != nil {
		b.Fatalf("close: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := Open(dir, Options{Sync: false})
		if err != nil {
			b.Fatalf("replay: %v", err)
		}
		if _, _, _, err := r.InitialState(); err != nil {
			b.Fatalf("initial state: %v", err)
		}
		if err := r.Close(); err != nil {
			b.Fatalf("close: %v", err)
		}
	}
	b.StopTimer()
}

// BenchmarkWALSaveHardState measures the atomic hard-state save (tmp+rename,
// no fsync): the per-term-change and per-commit persist path.
func BenchmarkWALSaveHardState(b *testing.B) {
	w := benchOpen(b, b.TempDir())
	defer func() { _ = w.Close() }()
	hs := raft.HardState{Term: 1, Vote: 0, Commit: 0}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		hs.Commit = uint64(i)
		if err := w.SaveHardState(hs); err != nil {
			b.Fatalf("save hard state: %v", err)
		}
	}
	b.StopTimer()
}
