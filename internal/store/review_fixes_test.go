package store

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"testing"
)

// TestDecodeCommandRejectsEmptyKey verifies that the decoder is exactly as
// strict as the encoder: a zero-length key is rejected, matching
// EncodeCommand's contract. A decoder that accepted them would let
// malformed or corrupted commands reach Apply.
func TestDecodeCommandRejectsEmptyKey(t *testing.T) {
	// Frame: op=set, keyLen=0, valLen=5, "value" — decodable length-wise
	// but carrying an empty key.
	frame := []byte{byte(OpSet), 0, 0}
	frame = append(frame, 5, 0, 0, 0)
	frame = append(frame, "value"...)

	if _, _, _, err := DecodeCommand(frame); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("DecodeCommand(empty key) err = %v, want ErrInvalidCommand", err)
	}

	// Delete with empty key must also be rejected.
	delFrame := []byte{byte(OpDelete), 0, 0}
	if _, _, _, err := DecodeCommand(delFrame); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("DecodeCommand(delete, empty key) err = %v, want ErrInvalidCommand", err)
	}

	// The direct encoder path must keep rejecting empty keys too.
	if _, err := EncodeCommand(OpSet, "", "v"); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("EncodeCommand(empty key) err = %v, want ErrInvalidCommand", err)
	}
}

// TestRestoreRejectsEmptyKey checks that snapshot restoration refuses an
// empty key, consistent with the command codec.
func TestRestoreRejectsEmptyKey(t *testing.T) {
	var buf bytes.Buffer
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], 1) // one entry
	buf.Write(hdr[:])
	// keyLen=0, valLen=1, value "x"
	buf.Write([]byte{0, 0, 1, 0, 0, 0, 'x'})

	s := New()
	if err := s.Restore(buf.Bytes()); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("Restore(empty key) err = %v, want ErrInvalidCommand", err)
	}
}

// TestRestoreRejectsInvalidUTF8Key verifies snapshot keys are validated for
// UTF-8, same as DecodeCommand does for command keys.
func TestRestoreRejectsInvalidUTF8Key(t *testing.T) {
	var buf bytes.Buffer
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], 1)
	buf.Write(hdr[:])
	// keyLen=1, key 0xFF (invalid UTF-8), valLen=0
	buf.Write([]byte{1, 0, 0xFF, 0, 0, 0, 0})

	s := New()
	if err := s.Restore(buf.Bytes()); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("Restore(invalid UTF-8 key) err = %v, want ErrInvalidCommand", err)
	}
}

// TestRestoreRejectsInvalidUTF8Value verifies snapshot values are validated
// for UTF-8 as well.
func TestRestoreRejectsInvalidUTF8Value(t *testing.T) {
	var buf bytes.Buffer
	var hdr [4]byte
	binary.LittleEndian.PutUint32(hdr[:], 1)
	buf.Write(hdr[:])
	// key "k" (len 1), valLen 1, value 0xFF (invalid UTF-8)
	buf.Write([]byte{1, 0, 'k', 1, 0, 0, 0, 0xFF})

	s := New()
	if err := s.Restore(buf.Bytes()); !errors.Is(err, ErrInvalidCommand) {
		t.Fatalf("Restore(invalid UTF-8 value) err = %v, want ErrInvalidCommand", err)
	}
}

// TestRestoreRejectsOversizedCount guards against allocation bombs: a
// snapshot header claiming a huge entry count must be rejected up front
// based on the remaining input size, never driving a huge map allocation.
func TestRestoreRejectsOversizedCount(t *testing.T) {
	for _, n := range []uint32{math.MaxUint32, 1 << 30, 1000000} {
		data := make([]byte, 4)
		binary.LittleEndian.PutUint32(data, n)
		// Deliberately no entry bytes following the header.

		s := New()
		if err := s.Restore(data); !errors.Is(err, ErrInvalidCommand) {
			t.Fatalf("Restore(count=%d, no entries) err = %v, want ErrInvalidCommand", n, err)
		}
		// The store must be untouched after a rejected restore.
		if s.Len() != 0 {
			t.Fatalf("Restore(count=%d) mutated the store: len=%d", n, s.Len())
		}
	}
}

// TestRestoreRoundTripAfterFixes proves the stricter validation did not
// break the legitimate snapshot path: encode, restore, compare.
func TestRestoreRoundTripAfterFixes(t *testing.T) {
	s := New()
	if err := s.Apply(mustCommand(t, OpSet, "alpha", "one")); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(mustCommand(t, OpSet, "beta", "two")); err != nil {
		t.Fatal(err)
	}
	if err := s.Apply(mustCommand(t, OpDelete, "alpha", "")); err != nil {
		t.Fatal(err)
	}

	data, err := s.SnapshotData()
	if err != nil {
		t.Fatal(err)
	}
	r := New()
	if err := r.Restore(data); err != nil {
		t.Fatal(err)
	}
	if r.Len() != 1 {
		t.Fatalf("restored len = %d, want 1", r.Len())
	}
	if v, ok := r.Get("beta"); !ok || v != "two" {
		t.Fatalf("restored beta = %q, %v; want \"two\", true", v, ok)
	}
}

func mustCommand(t *testing.T, op Op, key, value string) []byte {
	t.Helper()
	cmd, err := EncodeCommand(op, key, value)
	if err != nil {
		t.Fatalf("EncodeCommand(%v, %q, %q): %v", op, key, value, err)
	}
	return cmd
}
