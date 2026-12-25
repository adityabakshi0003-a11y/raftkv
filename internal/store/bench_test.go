package store

// Benchmarks for the KV state machine: mixed command apply, snapshot
// encoding/decoding of a 10k-key store, and read-heavy Get. All use
// b.ReportAllocs and pre-encoded commands so only the measured operation
// runs in the timed loop.

import (
	"fmt"
	"testing"
)

// benchPopulate fills s with n keys of the form key-%06d.
func benchPopulate(b *testing.B, s *Store, n int) {
	b.Helper()
	for i := 0; i < n; i++ {
		cmd, err := EncodeCommand(OpSet, fmt.Sprintf("key-%06d", i), fmt.Sprintf("value-%06d", i))
		if err != nil {
			b.Fatalf("encode: %v", err)
		}
		if err := s.Apply(cmd); err != nil {
			b.Fatalf("apply: %v", err)
		}
	}
}

// benchMixedCommands pre-encodes n commands: 3 sets followed by 1 delete,
// repeated, all over a rotating key space.
func benchMixedCommands(b *testing.B, n int) [][]byte {
	b.Helper()
	cmds := make([][]byte, 0, n)
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("key-%06d", i%1024)
		var cmd []byte
		var err error
		if i%4 == 3 {
			cmd, err = EncodeCommand(OpDelete, key, "")
		} else {
			cmd, err = EncodeCommand(OpSet, key, fmt.Sprintf("value-%06d", i))
		}
		if err != nil {
			b.Fatalf("encode %d: %v", i, err)
		}
		cmds = append(cmds, cmd)
	}
	return cmds
}

// BenchmarkApply measures the decode-plus-map-apply cost of committed
// commands, mixed set/delete, on a store that already holds data.
func BenchmarkApply(b *testing.B) {
	cmds := benchMixedCommands(b, 4096)
	s := New()
	benchPopulate(b, s, 1024)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.Apply(cmds[i%len(cmds)]); err != nil {
			b.Fatalf("apply: %v", err)
		}
	}
	b.StopTimer()
}

// BenchmarkApplyBarrier measures the barrier-entry path: an empty command
// must decode-free no-op. It is the per-quorum-read cost in the host loop.
func BenchmarkApplyBarrier(b *testing.B) {
	s := New()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := s.Apply(nil); err != nil {
			b.Fatalf("apply barrier: %v", err)
		}
	}
	b.StopTimer()
}

// BenchmarkSnapshotData measures encoding the full state of a 10k-key
// store: the sort plus the single deterministic byte-image build.
func BenchmarkSnapshotData(b *testing.B) {
	s := New()
	benchPopulate(b, s, 10000)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.SnapshotData(); err != nil {
			b.Fatalf("snapshot data: %v", err)
		}
	}
	b.StopTimer()
}

// BenchmarkRestore measures decoding a snapshot of a 10k-key store into a
// fresh store, the follower-side snapshot install cost.
func BenchmarkRestore(b *testing.B) {
	s := New()
	benchPopulate(b, s, 10000)
	data, err := s.SnapshotData()
	if err != nil {
		b.Fatalf("snapshot data: %v", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r := New()
		if err := r.Restore(data); err != nil {
			b.Fatalf("restore: %v", err)
		}
	}
	b.StopTimer()
}

// BenchmarkGet measures read-heavy map access under the RWMutex: a hit and
// a miss interleaved, matching the read pattern of GET /kv/{key}.
func BenchmarkGet(b *testing.B) {
	s := New()
	benchPopulate(b, s, 10000)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if i%10 == 9 {
			s.Get("missing-key")
		} else {
			s.Get(fmt.Sprintf("key-%06d", i%10000))
		}
	}
	b.StopTimer()
}
