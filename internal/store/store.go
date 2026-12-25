// Package store implements the raftkv replicated state machine: an
// in-memory key/value map with a deterministic, hand-rolled command codec
// so that every replica applies identical bytes to identical state.
package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"sort"
	"sync"
	"unicode/utf8"
)

// ErrInvalidCommand is returned when command bytes are truncated, carry an
// unknown op, exceed size limits, or are not valid UTF-8.
var ErrInvalidCommand = errors.New("store: invalid command")

// Op is the operation carried by a command.
type Op uint8

// The supported operations.
const (
	OpSet Op = iota + 1
	OpDelete
)

// String implements fmt.Stringer.
func (op Op) String() string {
	switch op {
	case OpSet:
		return "set"
	case OpDelete:
		return "delete"
	default:
		return "unknown"
	}
}

// Limits enforced by EncodeCommand and by the HTTP server.
const (
	MaxKeySize   = 512
	MaxValueSize = 1 << 20 // 1 MiB
)

// Command frame layout (little-endian):
//
//	[op:u8][keyLen:u16][key][valLen:u32][value]   OpSet
//	[op:u8][keyLen:u16][key]                     OpDelete
const (
	len8  = 1
	len16 = 2
	len32 = 4
)

// EncodeCommand serializes a command into the canonical byte frame.
func EncodeCommand(op Op, key, value string) ([]byte, error) {
	if len(key) == 0 {
		return nil, fmt.Errorf("%w: empty key", ErrInvalidCommand)
	}
	if len(key) > MaxKeySize {
		return nil, fmt.Errorf("%w: key exceeds %d bytes", ErrInvalidCommand, MaxKeySize)
	}
	if !utf8.ValidString(key) || !utf8.ValidString(value) {
		return nil, fmt.Errorf("%w: key or value is not valid UTF-8", ErrInvalidCommand)
	}

	switch op {
	case OpSet:
		if len(value) > MaxValueSize {
			return nil, fmt.Errorf("%w: value exceeds %d bytes", ErrInvalidCommand, MaxValueSize)
		}
		buf := make([]byte, len8+len16+len(key)+len32+len(value))
		buf[0] = byte(op)
		binary.LittleEndian.PutUint16(buf[len8:len8+len16], uint16(len(key)))
		copy(buf[len8+len16:], key)
		binary.LittleEndian.PutUint32(buf[len8+len16+len(key):], uint32(len(value)))
		copy(buf[len8+len16+len(key)+len32:], value)
		return buf, nil
	case OpDelete:
		buf := make([]byte, len8+len16+len(key))
		buf[0] = byte(op)
		binary.LittleEndian.PutUint16(buf[len8:len8+len16], uint16(len(key)))
		copy(buf[len8+len16:], key)
		return buf, nil
	default:
		return nil, fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, op)
	}
}

// DecodeCommand parses a command frame produced by EncodeCommand.
func DecodeCommand(data []byte) (op Op, key, value string, err error) {
	if len(data) < len8+len16 {
		return 0, "", "", fmt.Errorf("%w: frame too short", ErrInvalidCommand)
	}
	switch o := Op(data[0]); o {
	case OpSet, OpDelete:
		op = o
	default:
		return 0, "", "", fmt.Errorf("%w: unknown op %d", ErrInvalidCommand, data[0])
	}

	kl := int(binary.LittleEndian.Uint16(data[len8 : len8+len16]))
	rest := data[len8+len16:]
	if kl == 0 {
		return 0, "", "", fmt.Errorf("%w: empty key", ErrInvalidCommand)
	}
	if kl > MaxKeySize || len(rest) < kl {
		return 0, "", "", fmt.Errorf("%w: key length out of range", ErrInvalidCommand)
	}
	key = string(rest[:kl])
	rest = rest[kl:]
	if !utf8.ValidString(key) {
		return 0, "", "", fmt.Errorf("%w: key is not valid UTF-8", ErrInvalidCommand)
	}

	if op == OpDelete {
		if len(rest) != 0 {
			return 0, "", "", fmt.Errorf("%w: trailing bytes after delete", ErrInvalidCommand)
		}
		return op, key, "", nil
	}

	if len(rest) < len32 {
		return 0, "", "", fmt.Errorf("%w: missing value length", ErrInvalidCommand)
	}
	vl := int(binary.LittleEndian.Uint32(rest[:len32]))
	rest = rest[len32:]
	if vl > MaxValueSize || len(rest) != vl {
		return 0, "", "", fmt.Errorf("%w: value length out of range", ErrInvalidCommand)
	}
	value = string(rest)
	if !utf8.ValidString(value) {
		return 0, "", "", fmt.Errorf("%w: value is not valid UTF-8", ErrInvalidCommand)
	}
	return op, key, value, nil
}

// Store is the replicated in-memory key/value state machine. It is safe for
// concurrent use: the HTTP server reads it while the raft host loop applies
// committed entries.
type Store struct {
	mu    sync.RWMutex
	items map[string]string
}

// New returns an empty Store.
func New() *Store {
	return &Store{items: make(map[string]string)}
}

// Apply decodes and applies a committed command. An empty command (a quorum
// read barrier) is a no-op that succeeds.
func (s *Store) Apply(data []byte) error {
	if len(data) == 0 {
		return nil // barrier entry
	}
	op, key, value, err := DecodeCommand(data)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	switch op {
	case OpSet:
		s.items[key] = value
	case OpDelete:
		delete(s.items, key)
	}
	return nil
}

// Get returns the value for key and whether it exists.
func (s *Store) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	v, ok := s.items[key]
	return v, ok
}

// Delete removes key and reports whether it existed.
func (s *Store) Delete(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.items[key]
	delete(s.items, key)
	return ok
}

// Len returns the number of keys.
func (s *Store) Len() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.items)
}

// Copy returns a shallow copy of the map for status/debug endpoints.
func (s *Store) Copy() map[string]string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]string, len(s.items))
	for k, v := range s.items {
		out[k] = v
	}
	return out
}

// SnapshotData encodes the full state deterministically:
//
//	[u32 count]{ [u16 keyLen][key][u32 valLen][value] }*  keys sorted ascending
func (s *Store) SnapshotData() ([]byte, error) {
	s.mu.RLock()
	keys := make([]string, 0, len(s.items))
	for k := range s.items {
		keys = append(keys, k)
	}
	values := make(map[string]string, len(s.items))
	for k, v := range s.items {
		values[k] = v
	}
	s.mu.RUnlock()

	sort.Strings(keys)

	total := len32
	for _, k := range keys {
		total += len16 + len(k) + len32 + len(values[k])
	}
	buf := make([]byte, total)
	binary.LittleEndian.PutUint32(buf[:len32], uint32(len(keys)))

	off := len32
	for _, k := range keys {
		v := values[k]
		binary.LittleEndian.PutUint16(buf[off:off+len16], uint16(len(k)))
		off += len16
		copy(buf[off:], k)
		off += len(k)
		binary.LittleEndian.PutUint32(buf[off:off+len32], uint32(len(v)))
		off += len32
		copy(buf[off:], v)
		off += len(v)
	}
	return buf, nil
}

// Restore replaces the store contents with a snapshot produced by
// SnapshotData.
func (s *Store) Restore(data []byte) error {
	if len(data) < len32 {
		return fmt.Errorf("%w: snapshot too short", ErrInvalidCommand)
	}
	n := binary.LittleEndian.Uint32(data[:len32])
	rest := data[len32:]

	// Allocation guard: a corrupted count field must not drive a huge
	// speculative allocation. Each entry needs at least 6 header bytes
	// (u16 key length + u32 value length), so the count cannot exceed the
	// remaining input size.
	maxCount := uint64(len(rest)) / (len16 + len32)
	if uint64(n) > maxCount {
		return fmt.Errorf("%w: snapshot entry count %d exceeds input capacity", ErrInvalidCommand, n)
	}

	items := make(map[string]string, int(n))
	for i := 0; uint32(i) < n; i++ {
		if len(rest) < len16 {
			return fmt.Errorf("%w: snapshot key length truncated", ErrInvalidCommand)
		}
		kl := int(binary.LittleEndian.Uint16(rest[:len16]))
		rest = rest[len16:]
		if kl == 0 {
			return fmt.Errorf("%w: snapshot contains empty key", ErrInvalidCommand)
		}
		if kl > MaxKeySize || len(rest) < kl {
			return fmt.Errorf("%w: snapshot key out of range", ErrInvalidCommand)
		}
		key := string(rest[:kl])
		rest = rest[kl:]
		if !utf8.ValidString(key) {
			return fmt.Errorf("%w: snapshot key is not valid UTF-8", ErrInvalidCommand)
		}
		if len(rest) < len32 {
			return fmt.Errorf("%w: snapshot value length truncated", ErrInvalidCommand)
		}
		vl := int(binary.LittleEndian.Uint32(rest[:len32]))
		rest = rest[len32:]
		if vl > MaxValueSize || len(rest) < vl {
			return fmt.Errorf("%w: snapshot value out of range", ErrInvalidCommand)
		}
		value := string(rest[:vl])
		if !utf8.ValidString(value) {
			return fmt.Errorf("%w: snapshot value is not valid UTF-8", ErrInvalidCommand)
		}
		items[key] = value
		rest = rest[vl:]
	}
	if len(rest) != 0 {
		return fmt.Errorf("%w: trailing bytes after snapshot", ErrInvalidCommand)
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.items = items
	return nil
}
