package wal

// This file implements the on-disk record encoding. All integers are
// little-endian and fixed-width, and every decoder validates lengths
// exactly, so arbitrary bytes fed to the decoders can never cause a
// panic: they can only produce values or errors.
//
// Record layout inside a segment:
//
//	[u32 payloadLen][u32 crc][u8 recordType][payload]
//
//   - payloadLen is the byte length of payload.
//   - crc is the CRC-32 (Castagnoli) of recordType followed by payload.
//   - recordType is one of the constants below.
//
// Entry payload (recordTypeEntry):
//
//	[u64 index][u64 term][u8 type][u32 dataLen][data]
//
// HardState payload (recordTypeHardState) — the same layout as
// state.meta:
//
//	[u64 term][u64 vote][u64 commit]

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"strconv"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
)

// Record types stored in segment files.
const (
	recordTypeEntry     uint8 = 1
	recordTypeHardState uint8 = 2
)

// Fixed widths of the encoded primitives, in bytes.
const (
	widthU32 = 4
	widthU64 = 8
)

// headerLen is the size of the per-record fixed header: payload length,
// CRC, and record type.
const headerLen = widthU32 + widthU32 + 1

// entryFixedLen is the fixed part of an entry payload: index, term,
// type, and data length. The data bytes follow.
const entryFixedLen = widthU64 + widthU64 + 1 + widthU32

// hardStateLen is the exact payload length of a hard state record.
const hardStateLen = widthU64 * 3

// maxRecordPayload caps the payload length accepted by the decoders so
// that a corrupt length field cannot trigger a huge allocation.
const maxRecordPayload = 64 << 20 // 64 MiB

// castagnoli is the CRC-32 table used for all record checksums. It is
// safe for concurrent use.
var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// recordCRC computes the checksum stored in a record: the CRC-32
// (Castagnoli) of the record type byte followed by the payload.
func recordCRC(recordType uint8, payload []byte) uint32 {
	var typeByte [1]byte
	typeByte[0] = recordType
	crc := crc32.Update(0, castagnoli, typeByte[:])
	return crc32.Update(crc, castagnoli, payload)
}

// encodeRecord appends a complete record (header and payload) to dst and
// returns the extended slice.
func encodeRecord(dst []byte, recordType uint8, payload []byte) []byte {
	var header [headerLen]byte
	binary.LittleEndian.PutUint32(header[0:widthU32], uint32(len(payload)))
	binary.LittleEndian.PutUint32(header[widthU32:widthU32+widthU32], recordCRC(recordType, payload))
	header[widthU32+widthU32] = recordType

	dst = append(dst, header[:]...)
	dst = append(dst, payload...)
	return dst
}

// encodeEntry appends the payload of one entry to dst and returns the
// extended slice. The returned length always fits in a u32 for entries
// produced by the raft core, but an oversized Data field yields an error
// rather than a silent truncation.
func encodeEntry(dst []byte, e raft.Entry) ([]byte, error) {
	if uint64(len(e.Data)) > maxRecordPayload {
		return nil, fmt.Errorf("entry data exceeds %d bytes", maxRecordPayload)
	}
	dst = binary.LittleEndian.AppendUint64(dst, e.Index)
	dst = binary.LittleEndian.AppendUint64(dst, e.Term)
	dst = append(dst, byte(e.Type))
	dst = binary.LittleEndian.AppendUint32(dst, uint32(len(e.Data)))
	dst = append(dst, e.Data...)
	return dst, nil
}

// decodeEntry parses an entry payload. The payload must be exactly
// entryFixedLen plus the declared data length; trailing bytes are an
// error. The returned entry aliases the data slice (the caller's replay
// buffer) only for the Data field, which is copied by the caller.
func decodeEntry(payload []byte) (raft.Entry, error) {
	if len(payload) < entryFixedLen {
		return raft.Entry{}, errors.New("entry payload truncated")
	}
	dataLen := binary.LittleEndian.Uint32(payload[entryFixedLen-widthU32 : entryFixedLen])
	if uint64(dataLen) != uint64(len(payload)-entryFixedLen) {
		return raft.Entry{}, errors.New("entry data length mismatch")
	}
	return raft.Entry{
		Index: binary.LittleEndian.Uint64(payload[0:widthU64]),
		Term:  binary.LittleEndian.Uint64(payload[widthU64 : widthU64+widthU64]),
		Type:  raft.EntryType(payload[widthU64+widthU64]),
		Data:  payload[entryFixedLen:],
	}, nil
}

// encodeHardState appends the payload of a hard state record to dst and
// returns the extended slice. The layout is identical to state.meta.
func encodeHardState(dst []byte, hs raft.HardState) []byte {
	dst = binary.LittleEndian.AppendUint64(dst, hs.Term)
	dst = binary.LittleEndian.AppendUint64(dst, hs.Vote)
	dst = binary.LittleEndian.AppendUint64(dst, hs.Commit)
	return dst
}

// decodeHardState parses a hard state payload, which must be exactly
// hardStateLen bytes.
func decodeHardState(payload []byte) (raft.HardState, error) {
	if len(payload) != hardStateLen {
		return raft.HardState{}, errors.New("hard state payload length mismatch")
	}
	return raft.HardState{
		Term:   binary.LittleEndian.Uint64(payload[0:widthU64]),
		Vote:   binary.LittleEndian.Uint64(payload[widthU64 : widthU64+widthU64]),
		Commit: binary.LittleEndian.Uint64(payload[widthU64+widthU64 : widthU64*3]),
	}, nil
}

// decodeMeta parses the contents of state.meta, which uses the same
// layout as a hard state record payload.
func decodeMeta(data []byte) (raft.HardState, error) {
	return decodeHardState(data)
}

// snapshotFileName returns the on-disk name for a snapshot: the index
// and term in decimal, separated by dashes.
func snapshotFileName(s raft.Snapshot) string {
	return "snap-" + strconv.FormatUint(s.Index, 10) + "-" + strconv.FormatUint(s.Term, 10) + ".bin"
}
