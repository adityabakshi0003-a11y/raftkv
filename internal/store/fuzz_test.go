package store

// Fuzz targets for the command codec and the snapshot codec. Both decoders
// are hand-rolled and parse untrusted bytes, so the panic-safety contract is
// what the fuzzer must prove: any byte string either decodes or returns an
// error, never a panic. Beyond panic safety, the fuzz bodies assert the
// round-trip invariants of the two codecs:
//
//   - a command that DecodeCommand accepts must re-encode through
//     EncodeCommand to EXACTLY the input bytes (the encoding is canonical,
//     so there is no second valid byte string for the same command);
//   - a snapshot that Restore accepts must be re-emittable through
//     SnapshotData and re-restorable into a fresh store of equal length.
//
// The CI fuzz-smoke job runs the single target FuzzDecodeCommand for 20s,
// so its body must exercise both codecs and stay free of I/O: both bodies
// below are pure in-memory work per iteration.

import (
	"bytes"
	"encoding/hex"
	"testing"
)

// fuzzCorpusCommand builds one fuzz seed frame: a fully valid command
// produced by the canonical encoder, then mutated in one controlled way.
func fuzzCorpusCommand(t *testing.F, op Op, key, value string) {
	t.Helper()
	frame, err := EncodeCommand(op, key, value)
	if err != nil {
		t.Fatalf("EncodeCommand(%v, %q, %q): %v", op, key, value, err)
	}
	t.Add(frame)
}

// fuzzCorruptFrame derives extra seeds from a valid frame by truncating and
// corrupting it at a few interesting positions, so the fuzzer starts from
// decodable, partially decodable and undecodable neighbors of the real
// format instead of pure noise.
func fuzzCorruptFrame(t *testing.F, frame []byte) {
	t.Helper()
	t.Add(frame[:len(frame)/2])
	t.Add(frame[:1])
	corrupt := append([]byte(nil), frame...)
	if len(corrupt) > 3 {
		corrupt[3] ^= 0xFF
		t.Add(corrupt)
	}
}

// FuzzDecodeCommand throws arbitrary bytes at both decoders of the store.
//
// For DecodeCommand: the decode must never panic; on success the op is one
// of the two known ops, the key and value lengths respect the documented
// limits, and re-encoding the decoded command reproduces the input bytes
// exactly (canonical encoding). Any mismatch is a real codec bug.
//
// For Restore: the decode must never panic; on success SnapshotData of the
// restored store must itself be a valid snapshot (restores cleanly into a
// fresh store) with the same number of entries, which pins the snapshot
// invariants end to end.
func FuzzDecodeCommand(f *testing.F) {
	// Valid command frames: both ops, short and boundary-sized payloads,
	// multi-byte UTF-8, and the empty value edge.
	fuzzCorpusCommand(f, OpSet, "k", "v")
	fuzzCorpusCommand(f, OpSet, "k", "")
	fuzzCorpusCommand(f, OpDelete, "k", "")
	fuzzCorpusCommand(f, OpSet, "key", "value")
	fuzzCorpusCommand(f, OpSet, "temperature", "hot outside")
	fuzzCorpusCommand(f, OpSet, "right", "x")
	fuzzCorpusCommand(f, OpDelete, "gone", "")
	// A maximal key and a near-maximal value from the valid encoder.
	fuzzCorpusCommand(f, OpSet, string(bytes.Repeat([]byte("K"), MaxKeySize)), "v")
	fuzzCorpusCommand(f, OpSet, "big", string(bytes.Repeat([]byte("V"), 4096)))

	// Corrupt neighbors of a valid frame: truncations and a flipped
	// header byte, plus the raw empty input.
	frame, _ := EncodeCommand(OpSet, "k", "v")
	fuzzCorruptFrame(f, frame)
	f.Add([]byte{byte(OpSet), 0x00})
	f.Add([]byte(nil))

	// Valid snapshot bytes: a two-key snapshot in the canonical layout.
	snap := New()
	_ = snap.Apply(mustFuzzCommand(f, OpSet, "alpha", "one"))
	_ = snap.Apply(mustFuzzCommand(f, OpSet, "beta", "two"))
	data, err := snap.SnapshotData()
	if err != nil {
		f.Fatalf("SnapshotData: %v", err)
	}
	f.Add(data)
	// Truncated snapshot and a bogus count field.
	f.Add(data[:len(data)/2])
	badCount := append([]byte(nil), data[:4]...)
	badCount[0] = 0xFF
	f.Add(badCount)

	f.Fuzz(func(t *testing.T, data []byte) {
		fuzzDecodeCommand(t, data)
		fuzzRestore(t, data)
	})
}

// fuzzDecodeCommand checks the command decoder contract for one input.
func fuzzDecodeCommand(t *testing.T, data []byte) {
	op, key, value, err := DecodeCommand(data)
	if err != nil {
		// Rejected inputs must leave nothing half-decoded behind: the
		// decoder's error returns are all zero values.
		if op != 0 || key != "" || value != "" {
			t.Errorf("DecodeCommand(%q) err = %v but returned partial values op=%d key=%q value=%q",
				data, err, op, key, value)
		}
		return
	}

	// Accepted commands must respect the codec invariants.
	if op != OpSet && op != OpDelete {
		t.Errorf("DecodeCommand(%q) accepted unknown op %d", data, op)
	}
	if l := len(key); l < 1 || l > MaxKeySize {
		t.Errorf("DecodeCommand(%q) accepted key length %d outside [1, %d]", data, l, MaxKeySize)
	}
	if op == OpSet && len(value) > MaxValueSize {
		t.Errorf("DecodeCommand(%q) accepted value length %d above %d", data, len(value), MaxValueSize)
	}

	// The encoding is canonical: re-encoding the decoded command must
	// reproduce the input byte for byte.
	reenc, err := EncodeCommand(op, key, value)
	if err != nil {
		t.Errorf("DecodeCommand(%q) succeeded but EncodeCommand(%d, %q, %q) failed: %v",
			data, op, key, value, err)
		return
	}
	if !bytes.Equal(reenc, data) {
		t.Errorf("command frame is not canonical:\ninput:    %s\nreencoded:%s",
			hex.Dump(data), hex.Dump(reenc))
	}
}

// fuzzRestore checks the snapshot codec contract for one input.
func fuzzRestore(t *testing.T, data []byte) {
	s := New()
	if err := s.Restore(data); err != nil {
		// A rejected restore must leave the store untouched.
		if s.Len() != 0 {
			t.Errorf("Restore(%q) failed (%v) but store holds %d entries", data, err, s.Len())
		}
		return
	}

	// The restored store must emit a snapshot that is itself valid and
	// restores into a fresh store with the same number of entries.
	out, err := s.SnapshotData()
	if err != nil {
		t.Errorf("SnapshotData after Restore(%q) failed: %v", data, err)
		return
	}
	fresh := New()
	if err := fresh.Restore(out); err != nil {
		t.Errorf("restored store emits an invalid snapshot: Restore(SnapshotData()) = %v (input %q)", err, data)
		return
	}
	if got, want := fresh.Len(), s.Len(); got != want {
		t.Errorf("snapshot roundtrip length mismatch: restored %d entries, re-restored %d (input %q)", want, got, data)
	}
}

// mustFuzzCommand encodes a valid command for seeding or fails the test.
func mustFuzzCommand(t testing.TB, op Op, key, value string) []byte {
	t.Helper()
	cmd, err := EncodeCommand(op, key, value)
	if err != nil {
		t.Fatalf("EncodeCommand(%v, %q, %q): %v", op, key, value, err)
	}
	return cmd
}

// FuzzStoreSnapshotRoundtrip is a second, focused target: arbitrary command
// streams applied to a store, then snapshotted and restored. It covers Apply
// on arbitrary bytes (decode errors surface as errors) and the
// SnapshotData/Restore pair on state built from fuzzed commands, which is
// how a real node's snapshot gets produced. Not referenced by CI, but it
// deepens coverage of the same codecs at near-zero cost.
func FuzzStoreSnapshotRoundtrip(f *testing.F) {
	// Seeds: a handful of valid command frames the fuzzer can splice.
	for _, kv := range [][3]string{
		{"set", "a", "1"}, {"set", "b", "2"}, {"delete", "a", ""},
	} {
		var op Op
		if kv[0] == "set" {
			op = OpSet
		} else {
			op = OpDelete
		}
		cmd, err := EncodeCommand(op, kv[1], kv[2])
		if err != nil {
			f.Fatalf("EncodeCommand: %v", err)
		}
		f.Add(cmd)
	}
	f.Add([]byte("garbage command bytes"))
	f.Add([]byte{})

	f.Fuzz(func(t *testing.T, cmd []byte) {
		s := New()
		if err := s.Apply(cmd); err != nil {
			return // rejected command: nothing to roundtrip
		}
		data, err := s.SnapshotData()
		if err != nil {
			t.Fatalf("SnapshotData: %v", err)
		}
		fresh := New()
		if err := fresh.Restore(data); err != nil {
			t.Fatalf("Restore(SnapshotData()) = %v after applying %q", err, cmd)
		}
		if fresh.Len() != s.Len() {
			t.Fatalf("snapshot roundtrip lost entries: %d -> %d", s.Len(), fresh.Len())
		}
		// The two stores must expose identical key/value pairs.
		for k, v := range s.Copy() {
			if got, ok := fresh.Get(k); !ok || got != v {
				t.Fatalf("snapshot roundtrip: key %q = %q, fresh has (%q, %v)", k, v, got, ok)
			}
		}
	})
}
