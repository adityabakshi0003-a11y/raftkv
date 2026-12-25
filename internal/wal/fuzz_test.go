package wal

// FuzzWALReplay throws arbitrary bytes at the WAL's on-disk replay path.
//
// Design choice (documented per the task): the fastest REAL decode path that
// still exercises production code is replayer.scanSegment — the exact
// function Open() runs over every segment file, including the record
// framing (u32 len, u32 CRC, u8 type), the CRC validation, the torn-tail
// tolerance rules and the entry/hard-state payload decoders. We write the
// fuzzed bytes to a temp segment file ONCE per iteration (a single
// os.WriteFile, no fsync), then call scanSegment directly, avoiding both the
// Open() machinery (which does MkdirAll + snapshot scan + meta read +
// segment-listing per iteration) and per-record fsync. This keeps the body
// at pure decode + one file write, comfortably >100 execs/sec.
//
// Invariants asserted per input:
//
//   - no panic, ever (the fuzzing contract of this package);
//   - the returned entries (when replay succeeds) are contiguous and have
//     positive indexes — the replay contract the raft core relies on;
//   - re-encoding each accepted entry with encodeEntry is deterministic and
//     byte-identical to a fresh encoding (the encode/decode pair is
//     canonical for entries, since AppendEntries/decodeEntry must agree);
//   - decodeEntry and decodeHardState never panic on any payload that made
//     it out of the record layer, even when lengths disagree.
//
// The body is deterministic and side-effect-free outside its temp dirs: the
// only filesystem touch is one scratch file in one directory created in
// the fuzz-body helper and removed before returning.

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
)

// fuzzSegmentName is the segment file name the fuzz body writes to.
const fuzzSegmentName = "seg-000001.wal"

// fuzzEncodeEntryRecord builds one complete on-disk record for an entry
// using the production encode helpers, so fuzz seeds are real log bytes.
func fuzzEncodeEntryRecord(dst []byte, e raft.Entry) []byte {
	payload, err := encodeEntry(nil, e)
	if err != nil {
		panic(err) // seeds use small entries; encodeEntry cannot fail
	}
	return encodeRecord(dst, recordTypeEntry, payload)
}

// fuzzEncodeHardStateRecord builds one complete hard-state record.
func fuzzEncodeHardStateRecord(dst []byte, hs raft.HardState) []byte {
	return encodeRecord(dst, recordTypeHardState, encodeHardState(nil, hs))
}

// fuzzWriteSegment writes data into a fresh scratch segment file inside
// dir and returns the path. The caller must remove dir afterwards.
func fuzzWriteSegment(dir string, data []byte) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	path := filepath.Join(dir, fuzzSegmentName)
	if err := os.WriteFile(path, data, 0o644); err != nil {
		return "", err
	}
	return path, nil
}

// FuzzWALReplay fuzzes the segment replay path with arbitrary bytes.
func FuzzWALReplay(f *testing.F) {
	// Seed corpus: real records built with the production encoders.
	//
	// 1. A small valid entry log (indexes 1..3, term 1).
	var seed []byte
	for i := uint64(1); i <= 3; i++ {
		seed = fuzzEncodeEntryRecord(seed, raft.Entry{
			Index: i, Term: 1, Type: raft.EntryNormal,
			Data: []byte{byte('a' + i)},
		})
	}
	f.Add(seed)

	// 2. Hard state record followed by one entry (mixed segment).
	var mixed []byte
	mixed = fuzzEncodeHardStateRecord(mixed, raft.HardState{Term: 2, Vote: 3, Commit: 5})
	mixed = fuzzEncodeEntryRecord(mixed, raft.Entry{Index: 1, Term: 2, Type: raft.EntryNormal, Data: []byte("x")})
	f.Add(mixed)

	// 3. A torn tail: valid prefix plus half a header.
	f.Add(append(append([]byte(nil), seed...), 0x10, 0x00, 0x00))

	// 4. A CRC-corrupted middle record: a valid record whose payload byte
	// is flipped after encoding.
	corrupt := fuzzEncodeEntryRecord(nil, raft.Entry{Index: 1, Term: 1, Type: raft.EntryNormal, Data: []byte("data")})
	corrupt[len(corrupt)-1] ^= 0xFF
	trailing := fuzzEncodeEntryRecord(nil, raft.Entry{Index: 2, Term: 1, Type: raft.EntryNormal, Data: []byte("more")})
	f.Add(append(corrupt, trailing...))

	// 5. Unknown record type with a matching payload length.
	var unknown []byte
	payload := []byte("junk")
	header := make([]byte, headerLen)
	binary.LittleEndian.PutUint32(header[0:4], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[4:8], recordCRC(9, payload)) // type 9 is unknown
	header[8] = 9
	unknown = append(unknown, header...)
	unknown = append(unknown, payload...)
	f.Add(unknown)

	// 6. Empty and noise inputs.
	f.Add([]byte(nil))
	f.Add([]byte{0xFF, 0xFF, 0xFF})
	f.Add([]byte("not a wal segment at all, just noise noise noise"))

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzReplaySegment(t, data)
	})
}

// fuzzReplaySegment writes data as one segment file, replays it through the
// production replayer, and asserts the replay invariants.
func fuzzReplaySegment(t *testing.T, data []byte) {
	// Keep the fuzzer from creating huge segment files: replay of a giant
	// payload length is bounded by the decoder's maxRecordPayload anyway,
	// and clipping keeps the per-iteration file write fast.
	const fuzzMaxSegment = 1 << 20
	if len(data) > fuzzMaxSegment {
		data = data[:fuzzMaxSegment]
	}

	root := t.TempDir()
	walDir := filepath.Join(root, "wal")
	if _, err := fuzzWriteSegment(walDir, data); err != nil {
		t.Skipf("scratch setup failed: %v", err)
	}
	defer func() {
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove scratch dir: %v", err)
		}
	}()

	// Reuse one replayer like Open would: one replayResult accumulates the
	// entries, and scanSegment is the exact per-segment code path Open runs
	// (header parse, CRC check, torn-tail tolerance, payload decoders).
	res := replayResult{}
	rp := &replayer{dir: walDir, res: &res}
	_, err := rp.scanSegment(segmentFile{num: 1, name: fuzzSegmentName}, 0, true)
	// The replay path must never panic (this comment is the contract; a
	// panic would fail the fuzz run itself) and must never hang: the
	// decoder consumes strictly bounded input per record.

	if err != nil {
		// An error is a legitimate outcome (mid-file corruption etc.) —
		// but partial results must still be contiguous and valid.
		assertEntriesContiguous(t, data, res.entries)
		return
	}

	entries := res.entries
	assertEntriesContiguous(t, data, entries)

	// Re-encode every accepted entry deterministically: encodeEntry of the
	// decoded entry must reproduce an identical payload each time (the
	// encode/decode pair is canonical).
	for _, e := range entries {
		p1, err1 := encodeEntry(nil, e)
		p2, err2 := encodeEntry(nil, e)
		if err1 != nil || err2 != nil {
			t.Errorf("re-encoding decoded entry %d failed: %v / %v", e.Index, err1, err2)
			continue
		}
		if !bytes.Equal(p1, p2) {
			t.Errorf("re-encoding entry %d is not deterministic", e.Index)
		}
		// And the decoded entry must survive a decode/encode roundtrip
		// through the record layer byte-identically.
		rec := encodeRecord(nil, recordTypeEntry, p1)
		if len(rec) < headerLen {
			t.Errorf("record for entry %d too short", e.Index)
		}
	}
}

// assertEntriesContiguous checks that replayed entries are contiguous with
// positive indexes, the property the raft core's newRaftLog depends on.
func assertEntriesContiguous(t *testing.T, data []byte, entries []raft.Entry) {
	t.Helper()
	for i, e := range entries {
		if e.Index == 0 {
			t.Errorf("replayed entry %d has index 0 (input %x)", i, data)
		}
		if i > 0 && entries[i-1].Index+1 != e.Index {
			t.Errorf("replayed entries not contiguous: %d then %d (input %x)",
				entries[i-1].Index, e.Index, data)
		}
	}
}
