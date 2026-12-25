package wal

// Tests for the write-ahead log. Every test uses t.TempDir, avoids
// sleeps, and drives concurrency through goroutines and channels so the
// suite passes under -race deterministically.

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
)

// makeEntries builds count contiguous entries starting at start, each
// with term and a distinctive payload.
func makeEntries(start, count, term uint64) []raft.Entry {
	entries := make([]raft.Entry, 0, count)
	for i := uint64(0); i < count; i++ {
		entries = append(entries, raft.Entry{
			Index: start + i,
			Term:  term,
			Type:  raft.EntryNormal,
			Data:  []byte(fmt.Sprintf("data-%d", start+i)),
		})
	}
	return entries
}

// requireEntriesEqual asserts the two entry slices are identical in
// index, term, type and data.
func requireEntriesEqual(t *testing.T, got, want []raft.Entry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("entry count: got %d want %d", len(got), len(want))
	}
	for i := range want {
		g, wd := got[i], want[i]
		if g.Index != wd.Index || g.Term != wd.Term || g.Type != wd.Type || !bytes.Equal(g.Data, wd.Data) {
			t.Fatalf("entry %d mismatch: got {index %d term %d type %d data %q} want {index %d term %d type %d data %q}",
				i, g.Index, g.Term, g.Type, g.Data, wd.Index, wd.Term, wd.Type, wd.Data)
		}
	}
}

// openForTest opens a WAL and fails the test on error.
func openForTest(t *testing.T, dir string, opts Options) *WAL {
	t.Helper()
	w, err := Open(dir, opts)
	if err != nil {
		t.Fatalf("open wal: %v", err)
	}
	return w
}

// segmentCount counts segment files in the wal directory.
func segmentCount(t *testing.T, dir string) int {
	t.Helper()
	files, err := listSegments(dir)
	if err != nil {
		t.Fatalf("list segments: %v", err)
	}
	return len(files)
}

func TestOpenFreshDirectory(t *testing.T) {
	dir := t.TempDir()

	w := openForTest(t, dir, Options{Sync: true})
	defer w.Close()

	hs, snap, entries, err := w.InitialState()
	if err != nil {
		t.Fatalf("initial state: %v", err)
	}
	if !hs.IsZero() {
		t.Fatalf("hard state: got %+v want zero", hs)
	}
	if snap.Index != 0 || snap.Term != 0 || len(snap.Data) != 0 {
		t.Fatalf("snapshot: got %+v want none", snap)
	}
	if len(entries) != 0 {
		t.Fatalf("entries: got %d want 0", len(entries))
	}
	if w.LastIndex() != 0 {
		t.Fatalf("last index: got %d want 0", w.LastIndex())
	}
	if w.FirstIndex() != 1 {
		t.Fatalf("first index: got %d want 1", w.FirstIndex())
	}
	if _, ok, err := w.LatestSnapshot(); err != nil || ok {
		t.Fatalf("latest snapshot: got ok=%v err=%v want ok=false err=nil", ok, err)
	}

	// The directory structure must exist: one empty segment and the
	// snapshots directory.
	if n := segmentCount(t, dir); n != 1 {
		t.Fatalf("segment files: got %d want 1", n)
	}
	if info, err := os.Stat(filepath.Join(dir, "seg-000001.wal")); err != nil || info.Size() != 0 {
		t.Fatalf("seg-000001.wal: stat err=%v", err)
	}
	if info, err := os.Stat(filepath.Join(dir, "snapshots")); err != nil || !info.IsDir() {
		t.Fatalf("snapshots dir: stat err=%v", err)
	}

	// Open also creates missing parent directories.
	nested := filepath.Join(dir, "a", "b", "wal")
	w2 := openForTest(t, nested, Options{})
	if got := w2.FirstIndex(); got != 1 {
		t.Fatalf("nested first index: got %d want 1", got)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("close nested wal: %v", err)
	}
}

func TestAppendReplayRoundTrip(t *testing.T) {
	dir := t.TempDir()
	want := makeEntries(1, 100, 2)

	w := openForTest(t, dir, Options{Sync: true})
	if err := w.AppendEntries(want[:50]); err != nil {
		t.Fatalf("append first half: %v", err)
	}
	if err := w.AppendEntries(want[50:]); err != nil {
		t.Fatalf("append second half: %v", err)
	}
	if got := w.LastIndex(); got != 100 {
		t.Fatalf("last index: got %d want 100", got)
	}
	if got := w.FirstIndex(); got != 1 {
		t.Fatalf("first index: got %d want 1", got)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	w2 := openForTest(t, dir, Options{Sync: false})
	defer w2.Close()
	hs, snap, entries, err := w2.InitialState()
	if err != nil {
		t.Fatalf("replay initial state: %v", err)
	}
	if !hs.IsZero() {
		t.Fatalf("replayed hard state: got %+v want zero", hs)
	}
	if snap.Index != 0 {
		t.Fatalf("replayed snapshot: got %+v want none", snap)
	}
	requireEntriesEqual(t, entries, want)
	if got := w2.LastIndex(); got != 100 {
		t.Fatalf("replayed last index: got %d want 100", got)
	}
	if got := w2.FirstIndex(); got != 1 {
		t.Fatalf("replayed first index: got %d want 1", got)
	}
}

func TestHardStateRoundTrip(t *testing.T) {
	dir := t.TempDir()
	w := openForTest(t, dir, Options{Sync: true})

	first := raft.HardState{Term: 5, Vote: 2, Commit: 10}
	if err := w.SaveHardState(first); err != nil {
		t.Fatalf("save hard state: %v", err)
	}
	second := raft.HardState{Term: 7, Vote: 4, Commit: 33}
	if err := w.SaveHardState(second); err != nil {
		t.Fatalf("save second hard state: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// state.meta holds exactly three little-endian u64s.
	meta, err := os.ReadFile(filepath.Join(dir, "state.meta"))
	if err != nil {
		t.Fatalf("read state.meta: %v", err)
	}
	if len(meta) != hardStateLen {
		t.Fatalf("state.meta size: got %d want %d", len(meta), hardStateLen)
	}

	w2 := openForTest(t, dir, Options{})
	defer w2.Close()
	hs, _, _, err := w2.InitialState()
	if err != nil {
		t.Fatalf("initial state: %v", err)
	}
	if hs != second {
		t.Fatalf("hard state: got %+v want %+v", hs, second)
	}

	// No state.meta at all means a zero hard state.
	empty := t.TempDir()
	w3 := openForTest(t, empty, Options{})
	defer w3.Close()
	hs, _, _, err = w3.InitialState()
	if err != nil {
		t.Fatalf("fresh initial state: %v", err)
	}
	if !hs.IsZero() {
		t.Fatalf("fresh hard state: got %+v want zero", hs)
	}
}

func TestConflictingTailTruncation(t *testing.T) {
	t.Run("single segment", func(t *testing.T) {
		dir := t.TempDir()
		w := openForTest(t, dir, Options{})
		original := makeEntries(1, 10, 1)
		if err := w.AppendEntries(original); err != nil {
			t.Fatalf("append: %v", err)
		}

		overwrite := makeEntries(6, 5, 2)
		for i := range overwrite {
			overwrite[i].Data = []byte(fmt.Sprintf("new-%d", overwrite[i].Index))
		}
		if err := w.AppendEntries(overwrite); err != nil {
			t.Fatalf("append conflicting tail: %v", err)
		}

		got := w.entries
		requireEntriesEqual(t, got[:5], original[:5])
		requireEntriesEqual(t, got[5:], overwrite)
		if got := w.LastIndex(); got != 10 {
			t.Fatalf("last index: got %d want 10", got)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}

		w2 := openForTest(t, dir, Options{})
		defer w2.Close()
		_, _, entries, err := w2.InitialState()
		if err != nil {
			t.Fatalf("replay: %v", err)
		}
		if len(entries) != 10 {
			t.Fatalf("replayed count: got %d want 10", len(entries))
		}
		requireEntriesEqual(t, entries[:5], original[:5])
		requireEntriesEqual(t, entries[5:], overwrite)
	})

	t.Run("across segments", func(t *testing.T) {
		// A small segment size forces the conflicting tail to span several
		// segments; truncation must remove every stale segment.
		dir := t.TempDir()
		w := openForTest(t, dir, Options{MaxSegmentBytes: 512})
		original := makeEntries(1, 30, 1)
		if err := w.AppendEntries(original); err != nil {
			t.Fatalf("append: %v", err)
		}
		if n := segmentCount(t, dir); n < 2 {
			t.Fatalf("segment files: got %d want at least 2", n)
		}

		overwrite := makeEntries(6, 10, 2)
		for i := range overwrite {
			overwrite[i].Data = []byte(fmt.Sprintf("new-%d", overwrite[i].Index))
		}
		if err := w.AppendEntries(overwrite); err != nil {
			t.Fatalf("append conflicting tail: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatalf("close: %v", err)
		}

		w2 := openForTest(t, dir, Options{})
		defer w2.Close()
		_, _, entries, err := w2.InitialState()
		if err != nil {
			t.Fatalf("replay: %v", err)
		}
		want := append(append([]raft.Entry{}, original[:5]...), overwrite...)
		requireEntriesEqual(t, entries, want)
		if got := w2.LastIndex(); got != 15 {
			t.Fatalf("last index: got %d want 15", got)
		}
	})

	t.Run("rejects invalid batches", func(t *testing.T) {
		dir := t.TempDir()
		w := openForTest(t, dir, Options{})
		defer w.Close()
		if err := w.AppendEntries(makeEntries(1, 5, 1)); err != nil {
			t.Fatalf("append: %v", err)
		}

		if err := w.AppendEntries(makeEntries(0, 2, 1)); err == nil {
			t.Fatal("append with index 0: got nil error")
		}
		gap := makeEntries(7, 2, 1) // next expected is 6
		if err := w.AppendEntries(gap); err == nil {
			t.Fatal("append with a gap: got nil error")
		}
		nonContiguous := makeEntries(6, 2, 1)
		nonContiguous[1].Index = 9
		if err := w.AppendEntries(nonContiguous); err == nil {
			t.Fatal("append non-contiguous batch: got nil error")
		}
		if err := w.AppendEntries(nil); err != nil {
			t.Fatalf("append empty batch: got %v want nil", err)
		}
		if got := w.LastIndex(); got != 5 {
			t.Fatalf("last index after rejects: got %d want 5", got)
		}
	})
}

func TestCompactDropsPrefix(t *testing.T) {
	dir := t.TempDir()
	want := makeEntries(1, 100, 1)

	w := openForTest(t, dir, Options{})
	if err := w.AppendEntries(want); err != nil {
		t.Fatalf("append: %v", err)
	}
	snap := raft.Snapshot{Index: 50, Term: 1, Data: []byte("snapshot-at-50")}
	if err := w.SaveSnapshot(snap); err != nil {
		t.Fatalf("save snapshot: %v", err)
	}
	if err := w.Compact(50); err != nil {
		t.Fatalf("compact: %v", err)
	}

	if got := w.FirstIndex(); got != 51 {
		t.Fatalf("first index after compact: got %d want 51", got)
	}
	if got := w.LastIndex(); got != 100 {
		t.Fatalf("last index after compact: got %d want 100", got)
	}
	if n := segmentCount(t, dir); n != 1 {
		t.Fatalf("segment files after compact: got %d want 1", n)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	w2 := openForTest(t, dir, Options{})
	defer w2.Close()
	hs, gotSnap, entries, err := w2.InitialState()
	if err != nil {
		t.Fatalf("replay after compact: %v", err)
	}
	if !hs.IsZero() {
		t.Fatalf("hard state: got %+v want zero", hs)
	}
	if gotSnap.Index != 50 || gotSnap.Term != 1 || !bytes.Equal(gotSnap.Data, snap.Data) {
		t.Fatalf("snapshot: got {index %d term %d data %q}", gotSnap.Index, gotSnap.Term, gotSnap.Data)
	}
	requireEntriesEqual(t, entries, want[50:])
	if got := w2.FirstIndex(); got != 51 {
		t.Fatalf("replayed first index: got %d want 51", got)
	}

	// Compacting below the current floor is a no-op; compacting past the
	// snapshot index is rejected.
	if err := w2.Compact(10); err != nil {
		t.Fatalf("compact below floor: %v", err)
	}
	if err := w2.Compact(60); err == nil {
		t.Fatal("compact past snapshot index: got nil error")
	}
	if got := w2.FirstIndex(); got != 51 {
		t.Fatalf("first index after no-op compact: got %d want 51", got)
	}
}

func TestSnapshotLifecycle(t *testing.T) {
	dir := t.TempDir()
	w := openForTest(t, dir, Options{})
	if err := w.AppendEntries(makeEntries(1, 100, 2)); err != nil {
		t.Fatalf("append: %v", err)
	}

	first := raft.Snapshot{Index: 50, Term: 2, Data: []byte("snap-50")}
	if err := w.SaveSnapshot(first); err != nil {
		t.Fatalf("save snapshot: %v", err)
	}
	got, ok, err := w.LatestSnapshot()
	if err != nil || !ok {
		t.Fatalf("latest snapshot: got ok=%v err=%v want ok=true err=nil", ok, err)
	}
	if got.Index != first.Index || got.Term != first.Term || !bytes.Equal(got.Data, first.Data) {
		t.Fatalf("snapshot: got {index %d term %d data %q}", got.Index, got.Term, got.Data)
	}
	// The snapshot immediately raises the log floor.
	if gotIdx := w.FirstIndex(); gotIdx != 51 {
		t.Fatalf("first index: got %d want 51", gotIdx)
	}

	// Saving the same index and term again replaces the file atomically,
	// so LatestSnapshot stays deterministic.
	replaced := raft.Snapshot{Index: 50, Term: 2, Data: []byte("snap-50-v2")}
	if err := w.SaveSnapshot(replaced); err != nil {
		t.Fatalf("save replacement: %v", err)
	}
	got, ok, err = w.LatestSnapshot()
	if err != nil || !ok {
		t.Fatalf("latest snapshot after replace: got ok=%v err=%v", ok, err)
	}
	if !bytes.Equal(got.Data, replaced.Data) {
		t.Fatalf("snapshot data: got %q want %q", got.Data, replaced.Data)
	}

	// A lower index never displaces the latest snapshot.
	older := raft.Snapshot{Index: 40, Term: 1, Data: []byte("snap-40")}
	if err := w.SaveSnapshot(older); err != nil {
		t.Fatalf("save older snapshot: %v", err)
	}
	got, ok, err = w.LatestSnapshot()
	if err != nil || !ok || got.Index != 50 {
		t.Fatalf("latest snapshot after older save: got {index %d} ok=%v err=%v", got.Index, ok, err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// The snapshot survives reopen and is derived from the file scan.
	w2 := openForTest(t, dir, Options{})
	defer w2.Close()
	got, ok, err = w2.LatestSnapshot()
	if err != nil || !ok {
		t.Fatalf("replayed latest snapshot: got ok=%v err=%v", ok, err)
	}
	if got.Index != 50 || got.Term != 2 || !bytes.Equal(got.Data, replaced.Data) {
		t.Fatalf("replayed snapshot: got {index %d term %d data %q}", got.Index, got.Term, got.Data)
	}
	if _, _, entries, err := w2.InitialState(); err != nil {
		t.Fatalf("initial state: %v", err)
	} else {
		// Entries 1..100 are still on disk, but the snapshot supersedes
		// everything at or below its index during replay, so the retained
		// log handed out is exactly 51..100.
		requireEntriesEqual(t, entries, makeEntries(51, 50, 2))
	}
}

func TestTornTailRecovery(t *testing.T) {
	cases := []struct {
		name string
		junk func(t *testing.T, path string)
	}{
		{
			name: "partial header",
			junk: func(t *testing.T, path string) {
				// Half a record header.
				appendBytes(t, path, []byte{0x10, 0x00, 0x00})
			},
		},
		{
			name: "partial payload",
			junk: func(t *testing.T, path string) {
				// A full header claiming more payload than follows.
				appendBytes(t, path, []byte{0xFF, 0x00, 0x00, 0x00, 0xAA, 0xBB, 0xCC, 0xDD, 0x01})
			},
		},
		{
			name: "invalid final record",
			junk: func(t *testing.T, path string) {
				// A complete record with an unknown type and a bogus CRC.
				appendBytes(t, path, []byte{0x01, 0x00, 0x00, 0x00, 0xDE, 0xAD, 0xBE, 0xEF, 0x09, 0x00})
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			want := makeEntries(1, 5, 1)
			w := openForTest(t, dir, Options{})
			if err := w.AppendEntries(want); err != nil {
				t.Fatalf("append: %v", err)
			}
			if err := w.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}

			tc.junk(t, filepath.Join(dir, "seg-000001.wal"))

			w2, err := Open(dir, Options{})
			if err != nil {
				t.Fatalf("open with torn tail: %v", err)
			}
			defer w2.Close()
			if got := w2.LastIndex(); got != 5 {
				t.Fatalf("last index: got %d want 5", got)
			}
			_, _, entries, err := w2.InitialState()
			if err != nil {
				t.Fatalf("replay: %v", err)
			}
			requireEntriesEqual(t, entries, want)

			// The torn bytes are removed so the segment stays appendable:
			// new entries must land cleanly and replay again.
			more := makeEntries(6, 3, 1)
			if err := w2.AppendEntries(more); err != nil {
				t.Fatalf("append after recovery: %v", err)
			}
			if err := w2.Close(); err != nil {
				t.Fatalf("close after recovery: %v", err)
			}
			w3 := openForTest(t, dir, Options{})
			defer w3.Close()
			_, _, entries, err = w3.InitialState()
			if err != nil {
				t.Fatalf("replay after recovery: %v", err)
			}
			requireEntriesEqual(t, entries, append(append([]raft.Entry{}, want...), more...))
			if got := w3.LastIndex(); got != 8 {
				t.Fatalf("last index after recovery: got %d want 8", got)
			}
		})
	}
}

func TestMidFileCorruptionDetected(t *testing.T) {
	dir := t.TempDir()
	w := openForTest(t, dir, Options{})
	if err := w.AppendEntries(makeEntries(1, 10, 1)); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	path := filepath.Join(dir, "seg-000001.wal")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read segment: %v", err)
	}
	// Offset 31 lands inside the data bytes of the first entry record
	// (9 byte header + 21 byte fixed entry prefix + payload), with valid
	// records following: mid-file corruption.
	if len(data) <= 31 {
		t.Fatalf("segment too small: %d bytes", len(data))
	}
	data[31] ^= 0xFF
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatalf("write corrupted segment: %v", err)
	}

	_, err = Open(dir, Options{})
	if err == nil {
		t.Fatal("open corrupt log: got nil error")
	}
	if !errors.Is(err, errCorrupt) {
		t.Fatalf("error wraps errCorrupt: got %v", err)
	}
	msg := err.Error()
	if !bytes.Contains([]byte(msg), []byte("crc")) && !bytes.Contains([]byte(msg), []byte("corrupt")) {
		t.Fatalf("error mentions crc or corrupt: got %q", msg)
	}
}

func TestSegmentRollover(t *testing.T) {
	dir := t.TempDir()
	want := makeEntries(1, 20, 1)
	w := openForTest(t, dir, Options{MaxSegmentBytes: 512})
	if err := w.AppendEntries(want); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	n := segmentCount(t, dir)
	if n < 2 {
		t.Fatalf("segment files: got %d want at least 2", n)
	}
	// Names must be zero padded and numbered consecutively.
	files, err := listSegments(dir)
	if err != nil {
		t.Fatalf("list segments: %v", err)
	}
	for i, sf := range files {
		if sf.num != uint64(i+1) {
			t.Fatalf("segment %d number: got %d want %d", i, sf.num, i+1)
		}
		if sf.name != fmt.Sprintf("seg-%06d.wal", sf.num) {
			t.Fatalf("segment name: got %q", sf.name)
		}
	}

	w2 := openForTest(t, dir, Options{})
	defer w2.Close()
	_, _, entries, err := w2.InitialState()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	requireEntriesEqual(t, entries, want)
	if got := w2.LastIndex(); got != 20 {
		t.Fatalf("last index: got %d want 20", got)
	}
	if got := w2.FirstIndex(); got != 1 {
		t.Fatalf("first index: got %d want 1", got)
	}
}

func TestConcurrentReadersDuringAppend(t *testing.T) {
	dir := t.TempDir()
	w := openForTest(t, dir, Options{Sync: false})
	defer w.Close()

	const total = 500
	done := make(chan struct{})
	var wg sync.WaitGroup
	for reader := 0; reader < 4; reader++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				if _, _, err := w.LatestSnapshot(); err != nil {
					t.Errorf("latest snapshot: %v", err)
					return
				}
				_ = w.LastIndex()
				_ = w.FirstIndex()
			}
		}()
	}

	for i := uint64(1); i <= total; i++ {
		if err := w.AppendEntries(makeEntries(i, 1, 1)); err != nil {
			t.Fatalf("append %d: %v", i, err)
		}
		if i == 250 {
			if err := w.SaveSnapshot(raft.Snapshot{Index: 125, Term: 1, Data: []byte("mid")}); err != nil {
				t.Fatalf("save snapshot: %v", err)
			}
		}
	}
	close(done)
	wg.Wait()

	if got := w.LastIndex(); got != total {
		t.Fatalf("last index: got %d want %d", got, total)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	w2 := openForTest(t, dir, Options{})
	defer w2.Close()
	_, snap, entries, err := w2.InitialState()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if snap.Index != 125 {
		t.Fatalf("snapshot index: got %d want 125", snap.Index)
	}
	// Entries up to 125 are superseded by the snapshot during replay.
	requireEntriesEqual(t, entries, makeEntries(126, total-125, 1))
}

func TestCloseSemantics(t *testing.T) {
	dir := t.TempDir()
	w := openForTest(t, dir, Options{})
	if err := w.AppendEntries(makeEntries(1, 3, 1)); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := w.SaveHardState(raft.HardState{Term: 1, Commit: 3}); err != nil {
		t.Fatalf("save hard state: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("second close: got %v want nil", err)
	}

	// Every error-returning operation reports ErrClosed after Close.
	if _, _, _, err := w.InitialState(); !errors.Is(err, ErrClosed) {
		t.Fatalf("initial state after close: got %v want ErrClosed", err)
	}
	if err := w.SaveHardState(raft.HardState{Term: 2}); !errors.Is(err, ErrClosed) {
		t.Fatalf("save hard state after close: got %v want ErrClosed", err)
	}
	if err := w.AppendEntries(makeEntries(4, 1, 1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("append after close: got %v want ErrClosed", err)
	}
	if err := w.Compact(1); !errors.Is(err, ErrClosed) {
		t.Fatalf("compact after close: got %v want ErrClosed", err)
	}
	if err := w.SaveSnapshot(raft.Snapshot{Index: 2, Term: 1}); !errors.Is(err, ErrClosed) {
		t.Fatalf("save snapshot after close: got %v want ErrClosed", err)
	}
	if _, _, err := w.LatestSnapshot(); !errors.Is(err, ErrClosed) {
		t.Fatalf("latest snapshot after close: got %v want ErrClosed", err)
	}

	// In-memory reads stay valid after Close.
	if got := w.LastIndex(); got != 3 {
		t.Fatalf("last index after close: got %d want 3", got)
	}
	if got := w.FirstIndex(); got != 1 {
		t.Fatalf("first index after close: got %d want 1", got)
	}
}

func TestLargeBatchAppend(t *testing.T) {
	dir := t.TempDir()
	want := makeEntries(1, 5000, 3)
	// A small segment limit forces rolls in the middle of the batch.
	w := openForTest(t, dir, Options{Sync: false, MaxSegmentBytes: 64 << 10})
	if err := w.AppendEntries(want); err != nil {
		t.Fatalf("append 5000 entries: %v", err)
	}
	if got := w.LastIndex(); got != 5000 {
		t.Fatalf("last index: got %d want 5000", got)
	}
	if n := segmentCount(t, dir); n < 2 {
		t.Fatalf("segment files: got %d want at least 2", n)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	w2 := openForTest(t, dir, Options{})
	defer w2.Close()
	_, _, entries, err := w2.InitialState()
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	requireEntriesEqual(t, entries, want)
	if got := w2.FirstIndex(); got != 1 {
		t.Fatalf("first index: got %d want 1", got)
	}
	if got := w2.LastIndex(); got != 5000 {
		t.Fatalf("replayed last index: got %d want 5000", got)
	}
}

// appendBytes appends raw bytes to a file, simulating torn writes and
// corruption in the tests above.
func appendBytes(t *testing.T, path string, data []byte) {
	t.Helper()
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatalf("open %s: %v", path, err)
	}
	defer f.Close()
	if _, err := f.Write(data); err != nil {
		t.Fatalf("append to %s: %v", path, err)
	}
}

// copySegments copies segment files with a number of at least minNum
// from srcDir to dstDir, used to resurrect pre-compaction segments.
func copySegments(t *testing.T, srcDir, dstDir string, minNum uint64) {
	t.Helper()
	files, err := listSegments(srcDir)
	if err != nil {
		t.Fatalf("list segments in %s: %v", srcDir, err)
	}
	for _, sf := range files {
		if sf.num < minNum {
			continue
		}
		data, err := os.ReadFile(filepath.Join(srcDir, sf.name))
		if err != nil {
			t.Fatalf("read %s: %v", sf.name, err)
		}
		if err := os.WriteFile(filepath.Join(dstDir, sf.name), data, 0o644); err != nil {
			t.Fatalf("write %s: %v", sf.name, err)
		}
	}
}

func TestOpenRecoversInterruptedCompaction(t *testing.T) {
	dir := t.TempDir()
	backup := t.TempDir()

	w := openForTest(t, dir, Options{Sync: false, MaxSegmentBytes: 512})
	if err := w.AppendEntries(makeEntries(1, 100, 1)); err != nil {
		t.Fatalf("append: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	before := segmentCount(t, dir)
	copySegments(t, dir, backup, 0)

	// Compact the log: seg-000001 is atomically replaced with the
	// retained entries and every older segment is removed.
	w2 := openForTest(t, dir, Options{Sync: false, MaxSegmentBytes: 512})
	if err := w2.SaveSnapshot(raft.Snapshot{Index: 50, Term: 1, Data: []byte("snap-50")}); err != nil {
		t.Fatalf("save snapshot: %v", err)
	}
	if err := w2.Compact(50); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := w2.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	// Reproduce the crash window where the rename landed but the stale
	// pre-compaction segments were not removed yet.
	copySegments(t, backup, dir, 2)

	w3 := openForTest(t, dir, Options{})
	defer w3.Close()
	_, gotSnap, entries, err := w3.InitialState()
	if err != nil {
		t.Fatalf("replay after interrupted compaction: %v", err)
	}
	if gotSnap.Index != 50 || gotSnap.Term != 1 {
		t.Fatalf("snapshot: got {index %d term %d}", gotSnap.Index, gotSnap.Term)
	}
	requireEntriesEqual(t, entries, makeEntries(51, 50, 1))
	if got := w3.LastIndex(); got != 100 {
		t.Fatalf("last index: got %d want 100", got)
	}
	if got := w3.FirstIndex(); got != 51 {
		t.Fatalf("first index: got %d want 51", got)
	}
	// The stale remnants are gone and the directory stays replayable.
	if n := segmentCount(t, dir); n >= before {
		t.Fatalf("segment files: got %d want fewer than %d", n, before)
	}
}

func BenchmarkAppendEntries(b *testing.B) {
	dir := b.TempDir()
	w, err := Open(dir, Options{Sync: false})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	defer w.Close()

	batch := makeEntries(1, 64, 1)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := range batch {
			batch[j].Index = uint64(i)*64 + uint64(j) + 1
		}
		if err := w.AppendEntries(batch); err != nil {
			b.Fatalf("append: %v", err)
		}
	}
}

func BenchmarkReplay(b *testing.B) {
	dir := b.TempDir()
	w, err := Open(dir, Options{Sync: false})
	if err != nil {
		b.Fatalf("open: %v", err)
	}
	if err := w.AppendEntries(makeEntries(1, 50000, 1)); err != nil {
		b.Fatalf("append: %v", err)
	}
	if err := w.Close(); err != nil {
		b.Fatalf("close: %v", err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r, err := Open(dir, Options{Sync: false})
		if err != nil {
			b.Fatalf("replay: %v", err)
		}
		if err := r.Close(); err != nil {
			b.Fatalf("close: %v", err)
		}
	}
}
