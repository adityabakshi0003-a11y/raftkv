// Package wal implements the durable write-ahead log and snapshot store
// that backs the raft.Storage interface.
//
// On-disk layout:
//
//	<dir>/seg-000001.wal ...   segmented append-only log files
//	<dir>/state.meta           hard state (term, vote, commit), atomic replace
//	<dir>/snapshots/snap-<index>-<term>.bin
//
// Each segment file is a sequence of framed records:
//
//	[u32 payloadLen][u32 crc32-castagnoli][u8 recordType][payload]
//
// where the CRC covers the record type byte followed by the payload.
// Record type 1 is a raft entry ([u64 index][u64 term][u8 type]
// [u32 dataLen][data]), record type 2 is a hard state ([u64 term]
// [u64 vote][u64 commit]). All integers are little-endian and every
// decoder validates lengths exactly, so arbitrary bytes thrown at the
// decoders can produce errors but never panics.
//
// Replay guarantees: a record truncated by a crash (partial header or
// payload, or a final record that fails validation and ends exactly at
// end of file) is treated as end of log and the torn bytes are removed
// from the final segment on Open. An invalid record that is followed by
// more data is mid-file corruption and Open returns an error.
//
// Hard state lives in state.meta, written atomically via tmp+rename.
// Hard state records inside segments are parsed during replay and used
// only as a fallback when state.meta is absent or undecodable; state.meta
// is the source of truth.
//
// Crash safety of rewrites: conflicting-tail truncation and compaction
// never modify an existing segment in place before its replacement is
// fsynced, and stale segments are only removed when every remaining
// crash state replays to either the old or the new log. If an interrupted
// compaction leaves pre-compaction segments behind, replay detects them
// (a later segment whose first retained entry does not continue the
// sequence) and Open removes them.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
)

// ErrClosed is returned by WAL operations once the WAL has been closed.
var ErrClosed = errors.New("wal: closed")

// errCorrupt marks unrecoverable on-disk corruption. It is wrapped by
// every corruption error so callers can test with errors.Is, and the
// wrapped message always names the file and offset.
var errCorrupt = errors.New("wal: corrupt log")

// Configuration and on-disk naming constants.
const (
	defaultMaxSegmentBytes = 4 << 20 // 4 MiB
	writeBufferSize        = 64 << 10
	replayBufferSize       = 64 << 10

	metaFileName = "state.meta"
	snapshotsDir = "snapshots"
	tmpSuffix    = ".tmp"
)

// Options configures a WAL. Pass Options explicitly; a zero
// MaxSegmentBytes selects the 4 MiB default.
type Options struct {
	// Sync fsyncs data files after each append, hard state save and
	// snapshot save. Disabling it trades durability for speed and is
	// meant for benchmarks and tests; atomic renames still happen.
	Sync bool
	// MaxSegmentBytes rolls the log to a new segment once the current
	// one would exceed this size. Zero or negative selects the default.
	MaxSegmentBytes int64
}

// segRange records which entry index span a segment file holds. Ranges
// only cover retained entries; segments that hold nothing but entries
// already skipped by a snapshot contribute no range.
type segRange struct {
	num   uint64 // segment file number
	first uint64 // first entry index in the segment
	last  uint64 // last entry index in the segment
}

// segmentFile is one segment file discovered on disk.
type segmentFile struct {
	num  uint64
	name string
}

// WAL is a segmented write-ahead log implementing raft.Storage. It is
// safe for concurrent use: the raft host loop is the only writer while
// other goroutines may read snapshots and indexes.
type WAL struct {
	mu      sync.RWMutex
	dir     string
	snapDir string
	opts    Options

	out     *os.File      // current segment file, opened for append
	outNum  uint64        // its segment number
	outSize int64         // bytes written to it (including buffered)
	buf     *bufio.Writer // wraps out
	segSeq  uint64        // highest segment number in use
	ranges  []segRange    // index span per segment, ascending, contiguous

	hardState raft.HardState
	snap      raft.Snapshot // latest snapshot; Index 0 means none
	entries   []raft.Entry  // retained entries, contiguous

	scratch []byte // reused record framing buffer
	payload []byte // reused entry payload encoding buffer
	closed  bool
}

// WAL satisfies the raft.Storage contract.
var _ raft.Storage = (*WAL)(nil)

// Open replays the write-ahead log in dir, creating the directory and an
// empty first segment when they do not exist, and returns a WAL ready to
// serve raft.Storage. Open is O(total log bytes). A torn final record is
// tolerated and removed; mid-file corruption, entry index gaps and
// non-contiguous entries are reported as errors, never panics.
func Open(dir string, opts Options) (*WAL, error) {
	if dir == "" {
		return nil, errors.New("wal: directory is required")
	}
	if opts.MaxSegmentBytes <= 0 {
		opts.MaxSegmentBytes = defaultMaxSegmentBytes
	}
	snapDir := filepath.Join(dir, snapshotsDir)
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		return nil, fmt.Errorf("create wal directory: %w", err)
	}

	removeTempFiles(dir)
	removeTempFiles(snapDir)

	snap, err := loadLatestSnapshot(snapDir)
	if err != nil {
		return nil, err
	}
	metaHS, metaSet, err := readMetaFile(dir)
	if err != nil {
		return nil, err
	}

	segFiles, err := listSegments(dir)
	if err != nil {
		return nil, err
	}
	if len(segFiles) == 0 {
		if err := createFirstSegment(dir); err != nil {
			return nil, err
		}
		if segFiles, err = listSegments(dir); err != nil {
			return nil, err
		}
	}

	res, staleFrom, err := replaySegments(dir, segFiles, snap)
	if err != nil {
		return nil, err
	}
	if staleFrom >= 0 {
		// An interrupted compaction left pre-compaction segments behind.
		// Their entries are duplicates covered by the retained log, so
		// removing them restores a replayable directory.
		for _, sf := range segFiles[staleFrom:] {
			if err := os.Remove(filepath.Join(dir, sf.name)); err != nil {
				return nil, fmt.Errorf("remove stale segment %s: %w", sf.name, err)
			}
		}
		segFiles = segFiles[:staleFrom]
		if opts.Sync {
			syncDir(dir)
		}
	}

	hs := res.hs
	if metaSet {
		hs = metaHS
	}

	last := segFiles[len(segFiles)-1]
	out, err := os.OpenFile(filepath.Join(dir, last.name), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open segment %s: %w", last.name, err)
	}
	info, err := out.Stat()
	if err != nil {
		out.Close()
		return nil, fmt.Errorf("stat segment %s: %w", last.name, err)
	}

	return &WAL{
		dir:       dir,
		snapDir:   snapDir,
		opts:      opts,
		out:       out,
		outNum:    last.num,
		outSize:   info.Size(),
		buf:       bufio.NewWriterSize(out, writeBufferSize),
		segSeq:    last.num,
		ranges:    res.ranges,
		hardState: hs,
		snap:      snap,
		entries:   res.entries,
	}, nil
}

// InitialState returns the persisted hard state, the latest snapshot if
// one exists, and all retained log entries following that snapshot. The
// returned entry data is copied, so the caller may keep or modify it.
func (w *WAL) InitialState() (raft.HardState, raft.Snapshot, []raft.Entry, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return raft.HardState{}, raft.Snapshot{}, nil, ErrClosed
	}
	entries := make([]raft.Entry, len(w.entries))
	for i, e := range w.entries {
		e.Data = append([]byte(nil), e.Data...)
		entries[i] = e
	}
	return w.hardState, w.snap, entries, nil
}

// SaveHardState durably stores the hard state in state.meta using a
// tmp+rename replace, followed by a directory fsync when Sync is set.
func (w *WAL) SaveHardState(hs raft.HardState) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	data := encodeHardState(w.scratch[:0], hs)
	tmp := filepath.Join(w.dir, metaFileName+tmpSuffix)
	if err := writeFileSync(tmp, data, w.opts.Sync); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(w.dir, metaFileName)); err != nil {
		return fmt.Errorf("replace %s: %w", metaFileName, err)
	}
	if w.opts.Sync {
		syncDir(w.dir)
	}
	w.hardState = hs
	return nil
}

// AppendEntries stores entries contiguous from entries[0].Index. Any
// conflicting local tail at or after that index is first truncated from
// the log, then the entries are appended. Appending entries at or below
// the snapshot index, leaving an index gap, or passing a non-contiguous
// batch is an error.
func (w *WAL) AppendEntries(entries []raft.Entry) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if len(entries) == 0 {
		return nil
	}
	first := entries[0].Index
	if first == 0 {
		return errors.New("wal: entry index must be positive")
	}
	for i, e := range entries {
		if e.Index != first+uint64(i) {
			return errors.New("wal: entries are not contiguous")
		}
	}
	if w.snap.Index > 0 && first <= w.snap.Index {
		return fmt.Errorf("wal: entry index %d is at or below the snapshot index %d", first, w.snap.Index)
	}
	if first > w.lastIndexLocked() {
		if first != w.nextIndexLocked() {
			return fmt.Errorf("wal: entries would leave a gap after index %d", w.lastIndexLocked())
		}
		return w.appendLocked(entries)
	}
	return w.truncateAndAppendLocked(first, entries)
}

// Compact drops persisted entries at or before index. The caller must
// already have saved a snapshot covering index. Compaction rewrites the
// retained entries into seg-000001.wal and removes all other segments,
// restarting segment numbering. Dropping an index below the log floor is
// a no-op.
func (w *WAL) Compact(index uint64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if len(w.entries) == 0 || index < w.entries[0].Index {
		return nil // nothing to drop
	}
	if w.snap.Index < index {
		return fmt.Errorf("wal: compaction index %d exceeds the snapshot index %d", index, w.snap.Index)
	}

	retained := w.entries[index-w.entries[0].Index+1:]
	content, err := encodeEntries(nil, retained)
	if err != nil {
		return err
	}
	tmp := filepath.Join(w.dir, segmentFileName(1)+".wal"+tmpSuffix)
	if err := writeFileSync(tmp, content, w.opts.Sync); err != nil {
		return err
	}
	if err := w.out.Close(); err != nil {
		return fmt.Errorf("close segment: %w", err)
	}
	if err := os.Rename(tmp, filepath.Join(w.dir, segmentFileName(1)+".wal")); err != nil {
		return fmt.Errorf("replace segment 1: %w", err)
	}
	// Every segment except the new seg-000001 is fully superseded now.
	old, err := listSegments(w.dir)
	if err != nil {
		return err
	}
	for _, sf := range old {
		if sf.num == 1 {
			continue
		}
		if err := os.Remove(filepath.Join(w.dir, sf.name)); err != nil {
			return fmt.Errorf("remove segment %s: %w", sf.name, err)
		}
	}
	if w.opts.Sync {
		syncDir(w.dir)
	}

	kept := make([]raft.Entry, len(retained))
	copy(kept, retained)
	w.entries = kept
	w.ranges = nil
	if len(kept) > 0 {
		w.ranges = []segRange{{num: 1, first: kept[0].Index, last: kept[len(kept)-1].Index}}
	}
	w.segSeq = 1
	if err := w.reopenSegmentLocked(1, int64(len(content))); err != nil {
		return err
	}
	return nil
}

// SaveSnapshot durably stores a snapshot as
// snapshots/snap-<index>-<term>.bin via tmp+rename. Saving the same
// index and term again replaces the file atomically; saving a snapshot
// whose index is lower than the current latest keeps the existing one
// as the latest (ties on index are broken by the higher term).
func (w *WAL) SaveSnapshot(s raft.Snapshot) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return ErrClosed
	}
	if s.Index == 0 {
		return errors.New("wal: snapshot index must be positive")
	}
	name := snapshotFileName(s)
	tmp := filepath.Join(w.snapDir, name+tmpSuffix)
	if err := writeFileSync(tmp, s.Data, w.opts.Sync); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(w.snapDir, name)); err != nil {
		return fmt.Errorf("replace %s: %w", name, err)
	}
	if w.opts.Sync {
		syncDir(w.snapDir)
	}
	if s.Index > w.snap.Index || (s.Index == w.snap.Index && s.Term >= w.snap.Term) {
		w.snap = s
	}
	return nil
}

// LatestSnapshot returns the newest stored snapshot, or ok=false when
// none exists. The returned Data must not be modified.
func (w *WAL) LatestSnapshot() (raft.Snapshot, bool, error) {
	w.mu.RLock()
	defer w.mu.RUnlock()
	if w.closed {
		return raft.Snapshot{}, false, ErrClosed
	}
	if w.snap.Index == 0 {
		return raft.Snapshot{}, false, nil
	}
	return w.snap, true, nil
}

// LastIndex returns the index of the last persisted entry, or 0 when the
// log is empty. It reflects replayed and in-memory state and remains a
// valid in-memory read after Close.
func (w *WAL) LastIndex() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.lastIndexLocked()
}

// FirstIndex returns the index of the first retained entry: the snapshot
// index plus one when a snapshot exists, the first log entry otherwise,
// and 1 for an empty log without a snapshot.
func (w *WAL) FirstIndex() uint64 {
	w.mu.RLock()
	defer w.mu.RUnlock()
	return w.firstIndexLocked()
}

// Close flushes and closes the current segment. Close is idempotent;
// further data-mutating operations return ErrClosed while LastIndex and
// FirstIndex keep serving their in-memory values.
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil
	}
	w.closed = true
	if w.out == nil {
		return nil
	}
	if err := w.buf.Flush(); err != nil {
		w.out.Close()
		return fmt.Errorf("flush wal: %w", err)
	}
	if w.opts.Sync {
		if err := w.out.Sync(); err != nil {
			w.out.Close()
			return fmt.Errorf("fsync wal: %w", err)
		}
	}
	if err := w.out.Close(); err != nil {
		return fmt.Errorf("close wal: %w", err)
	}
	w.out = nil
	return nil
}

// lastIndexLocked returns the last retained entry index, 0 when empty.
// It must be called with w.mu held.
func (w *WAL) lastIndexLocked() uint64 {
	if len(w.entries) == 0 {
		return 0
	}
	return w.entries[len(w.entries)-1].Index
}

// firstIndexLocked returns the index the raft core treats as the log
// floor. It must be called with w.mu held.
func (w *WAL) firstIndexLocked() uint64 {
	if w.snap.Index > 0 {
		return w.snap.Index + 1
	}
	if len(w.entries) > 0 {
		return w.entries[0].Index
	}
	return 1
}

// nextIndexLocked returns the index the next pure append must start at.
func (w *WAL) nextIndexLocked() uint64 {
	if len(w.entries) > 0 {
		return w.entries[len(w.entries)-1].Index + 1
	}
	return w.firstIndexLocked()
}

// appendLocked appends an already validated contiguous batch to the log.
// It must be called with w.mu held.
func (w *WAL) appendLocked(entries []raft.Entry) error {
	for _, e := range entries {
		if err := w.appendEntryLocked(e); err != nil {
			return err
		}
	}
	return w.flushLocked()
}

// appendEntryLocked encodes one entry, rolls the segment when the batch
// record would exceed MaxSegmentBytes, writes it to the current segment,
// and extends the in-memory log with a private copy of the entry.
func (w *WAL) appendEntryLocked(e raft.Entry) error {
	e.Data = append([]byte(nil), e.Data...)
	payload, err := encodeEntry(w.payload[:0], e)
	if err != nil {
		return err
	}
	w.scratch = encodeRecord(w.scratch[:0], recordTypeEntry, payload)
	if w.outSize > 0 && w.outSize+int64(len(w.scratch)) > w.opts.MaxSegmentBytes {
		if err := w.rollLocked(); err != nil {
			return err
		}
	}
	if _, err := w.buf.Write(w.scratch); err != nil {
		return fmt.Errorf("write wal record: %w", err)
	}
	w.outSize += int64(len(w.scratch))
	w.entries = append(w.entries, e)
	if n := len(w.ranges); n > 0 && w.ranges[n-1].num == w.outNum {
		w.ranges[n-1].last = e.Index
	} else {
		w.ranges = append(w.ranges, segRange{num: w.outNum, first: e.Index, last: e.Index})
	}
	return nil
}

// flushLocked flushes the buffered writer and fsyncs the segment when
// Sync is set.
func (w *WAL) flushLocked() error {
	if err := w.buf.Flush(); err != nil {
		return fmt.Errorf("flush wal: %w", err)
	}
	if w.opts.Sync {
		if err := w.out.Sync(); err != nil {
			return fmt.Errorf("fsync wal: %w", err)
		}
	}
	return nil
}

// rollLocked seals the current segment and creates the next one. Empty
// trailing segments are harmless and replay is unaffected.
func (w *WAL) rollLocked() error {
	if err := w.buf.Flush(); err != nil {
		return fmt.Errorf("flush wal: %w", err)
	}
	if w.opts.Sync {
		if err := w.out.Sync(); err != nil {
			return fmt.Errorf("fsync wal: %w", err)
		}
	}
	if err := w.out.Close(); err != nil {
		return fmt.Errorf("close segment: %w", err)
	}
	num := w.segSeq + 1
	f, err := os.OpenFile(filepath.Join(w.dir, segmentFileName(num)+".wal"),
		os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("create segment %d: %w", num, err)
	}
	w.segSeq = num
	w.out = f
	w.outNum = num
	w.outSize = 0
	w.buf = bufio.NewWriterSize(f, writeBufferSize)
	if w.opts.Sync {
		syncDir(w.dir)
	}
	return nil
}

// reopenSegmentLocked adopts an existing segment file as the write
// target, used after compaction. It must be called with w.mu held.
func (w *WAL) reopenSegmentLocked(num uint64, size int64) error {
	f, err := os.OpenFile(filepath.Join(w.dir, segmentFileName(num)+".wal"),
		os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		return fmt.Errorf("open segment %d: %w", num, err)
	}
	w.out = f
	w.outNum = num
	w.outSize = size
	w.buf = bufio.NewWriterSize(f, writeBufferSize)
	return nil
}

// truncateAndAppendLocked rewrites the segment containing first with its
// kept records followed by the new batch, removes the now-stale segments
// after it, and rolls. The ordering keeps every crash state replayable:
// the replacement file is fsynced before anything is removed, removals
// leave the old log prefix intact, and the atomic rename then completes
// the new log. It must be called with w.mu held.
func (w *WAL) truncateAndAppendLocked(first uint64, entries []raft.Entry) error {
	floor := w.entries[0].Index
	cut := int(first - floor)

	ri := sort.Search(len(w.ranges), func(i int) bool { return w.ranges[i].last >= first })
	if ri == len(w.ranges) || w.ranges[ri].first > first {
		return fmt.Errorf("%w: no segment holds entry index %d", errCorrupt, first)
	}
	rng := w.ranges[ri]

	// Build the replacement content: this segment's kept records, then
	// the new entries. Kept records come from the in-memory log, which
	// always mirrors the segments' entry content.
	keptStart := int(rng.first - floor)
	kept := w.entries[keptStart:cut]
	content := make([]byte, 0, len(kept)*24+len(entries)*24)
	for _, e := range kept {
		var err error
		if content, err = appendEntryRecord(content, e); err != nil {
			return err
		}
	}
	for _, e := range entries {
		var err error
		if content, err = appendEntryRecord(content, e); err != nil {
			return err
		}
	}

	tmp := filepath.Join(w.dir, segmentFileName(rng.num)+".wal"+tmpSuffix)
	if err := writeFileSync(tmp, content, w.opts.Sync); err != nil {
		return err
	}
	if err := w.out.Close(); err != nil {
		return fmt.Errorf("close segment: %w", err)
	}
	// Segments after the affected one hold only entries at or after
	// first, so they are stale in both the old and the new log. Removing
	// them first leaves a valid old prefix on disk.
	stale, err := listSegments(w.dir)
	if err != nil {
		return err
	}
	for _, sf := range stale {
		if sf.num > rng.num {
			if err := os.Remove(filepath.Join(w.dir, sf.name)); err != nil {
				return fmt.Errorf("remove segment %s: %w", sf.name, err)
			}
		}
	}
	if err := os.Rename(tmp, filepath.Join(w.dir, segmentFileName(rng.num)+".wal")); err != nil {
		return fmt.Errorf("replace segment %d: %w", rng.num, err)
	}
	if w.opts.Sync {
		syncDir(w.dir)
	}

	newEntries := make([]raft.Entry, 0, cut+len(entries))
	newEntries = append(newEntries, w.entries[:cut]...)
	for _, e := range entries {
		e.Data = append([]byte(nil), e.Data...)
		newEntries = append(newEntries, e)
	}
	w.entries = newEntries

	w.ranges = w.ranges[:ri+1]
	newFirst := first
	if keptStart < cut {
		newFirst = rng.first
	}
	w.ranges[ri] = segRange{num: rng.num, first: newFirst, last: entries[len(entries)-1].Index}
	w.segSeq = rng.num

	if err := w.reopenSegmentLocked(rng.num, int64(len(content))); err != nil {
		return err
	}
	// The rewritten segment is sealed; continue in a fresh segment.
	return w.rollLocked()
}

// appendEntryRecord encodes one entry as a full record and appends it to
// dst.
func appendEntryRecord(dst []byte, e raft.Entry) ([]byte, error) {
	payload, err := encodeEntry(nil, e)
	if err != nil {
		return nil, err
	}
	return encodeRecord(dst, recordTypeEntry, payload), nil
}

// encodeEntries encodes a run of entries as full records.
func encodeEntries(dst []byte, entries []raft.Entry) ([]byte, error) {
	for _, e := range entries {
		var err error
		if dst, err = appendEntryRecord(dst, e); err != nil {
			return nil, err
		}
	}
	return dst, nil
}

// segmentFileName formats the canonical 6-digit zero padded segment name
// without the .wal suffix.
func segmentFileName(num uint64) string {
	return fmt.Sprintf("seg-%06d", num)
}

// createFirstSegment creates an empty seg-000001.wal in dir.
func createFirstSegment(dir string) error {
	f, err := os.OpenFile(filepath.Join(dir, segmentFileName(1)+".wal"),
		os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return fmt.Errorf("create segment 1: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close segment 1: %w", err)
	}
	syncDir(dir)
	return nil
}

// writeFileSync writes data to path through a tmp+rename replace. When
// sync is set the tmp file is fsynced and, after the rename, the
// directory is fsynced best-effort.
func writeFileSync(path string, data []byte, sync bool) error {
	tmp := path + tmpSuffix
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return fmt.Errorf("create %s: %w", filepath.Base(tmp), err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("write %s: %w", filepath.Base(tmp), err)
	}
	if sync {
		if err := f.Sync(); err != nil {
			f.Close()
			os.Remove(tmp)
			return fmt.Errorf("fsync %s: %w", filepath.Base(tmp), err)
		}
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("close %s: %w", filepath.Base(tmp), err)
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("replace %s: %w", filepath.Base(path), err)
	}
	if sync {
		syncDir(filepath.Dir(path))
	}
	return nil
}

// syncDir fsyncs a directory so file creations, renames and removals are
// durable. Directory fsync is unsupported on some platforms, so errors
// are ignored: this is a best-effort durability aid.
func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

// replayResult is the state reconstructed by replaying the segments.
type replayResult struct {
	hs      raft.HardState // last hard state record seen in the log
	hsSet   bool
	entries []raft.Entry // retained entries, contiguous
	ranges  []segRange   // per-segment index spans of retained entries
}

// replaySegments scans the segment files in order and returns the
// replayed state plus, when pre-compaction remnants were detected, the
// index within segFiles at which they start. Remnant segments and every
// later segment are left unscanned for the caller to remove.
func replaySegments(dir string, segFiles []segmentFile, snap raft.Snapshot) (res replayResult, staleFrom int, err error) {
	staleFrom = -1
	rp := &replayer{dir: dir, snap: snap, res: &res}
	for si := range segFiles {
		stale, err := rp.scanSegment(segFiles[si], si, si == len(segFiles)-1)
		if err != nil {
			return res, -1, err
		}
		if stale {
			return res, si, nil
		}
	}
	return res, -1, nil
}

// replayer carries state shared by the per-segment scans of one Open.
type replayer struct {
	dir     string
	snap    raft.Snapshot
	payload []byte // reused record payload buffer
	res     *replayResult
}

// scanSegment replays one segment file. si is its position in the sorted
// segment list and isLast marks the highest-numbered segment, the only
// one where a torn or end-of-file-terminating invalid record is tolerated
// as end of log (and truncated away so the segment stays appendable).
// It returns stale=true when the segment is a pre-compaction remnant: its
// first retained entry does not continue the replayed sequence, so this
// and every later segment must be ignored and removed.
func (rp *replayer) scanSegment(sf segmentFile, si int, isLast bool) (stale bool, err error) {
	f, err := os.OpenFile(filepath.Join(rp.dir, sf.name), os.O_RDWR, 0o644)
	if err != nil {
		return false, fmt.Errorf("open segment %s: %w", sf.name, err)
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return false, fmt.Errorf("stat segment %s: %w", sf.name, err)
	}
	size := info.Size()

	r := bufio.NewReaderSize(f, replayBufferSize)
	var hdr [headerLen]byte
	off := int64(0)
	lastValid := int64(0)
	sawCandidate := false // retained entry seen in this segment

	// corrupt builds the error for an invalid record with more bytes
	// following it: that is mid-file corruption, not a torn tail.
	corrupt := func(reason string) error {
		return fmt.Errorf("%w: %s in %s at offset %d followed by more data", errCorrupt, reason, sf.name, off)
	}
	// tornTail treats the record at off as end of log. In the final
	// segment the torn bytes are removed so the file stays appendable;
	// anywhere else a torn record means lost data and is an error.
	tornTail := func(reason string) (bool, error) {
		if !isLast {
			return false, fmt.Errorf("%w: %s in non-final segment %s at offset %d", errCorrupt, reason, sf.name, off)
		}
		if err := f.Truncate(lastValid); err != nil {
			return false, fmt.Errorf("truncate torn tail of %s: %w", sf.name, err)
		}
		if err := f.Sync(); err != nil {
			return false, fmt.Errorf("fsync %s after truncating torn tail: %w", sf.name, err)
		}
		return false, nil
	}

	for {
		n, rerr := io.ReadFull(r, hdr[:])
		if rerr != nil {
			if rerr != io.EOF && rerr != io.ErrUnexpectedEOF {
				return false, fmt.Errorf("read segment %s: %w", sf.name, rerr)
			}
			if n == 0 && rerr == io.EOF {
				return false, nil // clean end of segment
			}
			return tornTail("torn record header")
		}
		payloadLen := binary.LittleEndian.Uint32(hdr[0:widthU32])
		wantCRC := binary.LittleEndian.Uint32(hdr[widthU32 : widthU32+widthU32])
		rtype := hdr[widthU32+widthU32]
		recEnd := off + headerLen + int64(payloadLen)

		invalid := ""
		switch {
		case rtype != recordTypeEntry && rtype != recordTypeHardState:
			invalid = "unknown record type"
		case payloadLen > maxRecordPayload:
			invalid = "record length exceeds limit"
		default:
			if int(payloadLen) > cap(rp.payload) {
				rp.payload = make([]byte, payloadLen)
			} else {
				rp.payload = rp.payload[:payloadLen]
			}
			if _, perr := io.ReadFull(r, rp.payload); perr != nil {
				if perr != io.EOF && perr != io.ErrUnexpectedEOF {
					return false, fmt.Errorf("read segment %s: %w", sf.name, perr)
				}
				return tornTail("torn record payload")
			}
			if recordCRC(rtype, rp.payload) != wantCRC {
				invalid = "crc mismatch"
			}
		}
		if invalid != "" {
			// A record that ends exactly at end of file is indistinguishable
			// from a write torn before its content ever made sense, so it is
			// tolerated as end of log. One followed by more bytes proves the
			// damage sits before live data and is reported.
			if recEnd >= size {
				return tornTail(invalid + " in final record")
			}
			return false, corrupt(invalid)
		}

		switch rtype {
		case recordTypeHardState:
			hs, derr := decodeHardState(rp.payload)
			if derr != nil {
				if recEnd == size {
					return tornTail("malformed hard state record")
				}
				return false, corrupt("malformed hard state record")
			}
			rp.res.hs = hs
			rp.res.hsSet = true
		case recordTypeEntry:
			e, derr := decodeEntry(rp.payload)
			if derr != nil {
				if recEnd == size {
					return tornTail("malformed entry record")
				}
				return false, corrupt("malformed entry record")
			}
			stale, err := rp.acceptEntry(sf, si, e, &sawCandidate)
			if stale || err != nil {
				return stale, err
			}
		}
		lastValid = recEnd
		off = recEnd
	}
}

// acceptEntry validates one decoded entry against the snapshot, the
// replayed sequence and the pre-compaction remnant rule, and appends it
// to the replayed state. See scanSegment for the stale return value.
func (rp *replayer) acceptEntry(sf segmentFile, si int, e raft.Entry, sawCandidate *bool) (bool, error) {
	if e.Index == 0 {
		return false, fmt.Errorf("%w: entry index zero in %s", errCorrupt, sf.name)
	}
	if rp.snap.Index > 0 && e.Index <= rp.snap.Index {
		return false, nil // superseded by the snapshot; skipped
	}
	if len(rp.res.entries) == 0 {
		want := uint64(1)
		if rp.snap.Index > 0 {
			want = rp.snap.Index + 1
		}
		if e.Index != want {
			return false, fmt.Errorf("%w: first retained entry has index %d but %d is expected in %s",
				errCorrupt, e.Index, want, sf.name)
		}
	} else {
		want := rp.res.entries[len(rp.res.entries)-1].Index + 1
		switch {
		case e.Index < want:
			// A later segment restarting below the replayed sequence is the
			// signature of an interrupted compaction whose old segments were
			// never removed. Only segment boundaries can produce it.
			if si > 0 && !*sawCandidate {
				return true, nil
			}
			return false, fmt.Errorf("%w: entry index %d goes backward in %s", errCorrupt, e.Index, sf.name)
		case e.Index > want:
			return false, fmt.Errorf("%w: entry index gap before %d in %s", errCorrupt, e.Index, sf.name)
		}
	}
	*sawCandidate = true
	rp.res.entries = append(rp.res.entries, raft.Entry{
		Index: e.Index,
		Term:  e.Term,
		Type:  e.Type,
		Data:  append([]byte(nil), e.Data...),
	})
	if n := len(rp.res.ranges); n > 0 && rp.res.ranges[n-1].num == sf.num {
		rp.res.ranges[n-1].last = e.Index
	} else {
		rp.res.ranges = append(rp.res.ranges, segRange{num: sf.num, first: e.Index, last: e.Index})
	}
	return false, nil
}

// listSegments returns the segment files in dir ordered by number.
func listSegments(dir string) ([]segmentFile, error) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("read wal directory: %w", err)
	}
	var files []segmentFile
	for _, de := range des {
		if de.IsDir() {
			continue
		}
		if num, ok := parseSegmentName(de.Name()); ok {
			files = append(files, segmentFile{num: num, name: de.Name()})
		}
	}
	sort.Slice(files, func(i, j int) bool { return files[i].num < files[j].num })
	return files, nil
}

// parseSegmentName recognizes seg-<number>.wal names with at least six
// digits; numbers beyond 999999 render wider and remain parseable.
func parseSegmentName(name string) (uint64, bool) {
	const prefix = "seg-"
	const suffix = ".wal"
	if !strings.HasPrefix(name, prefix) || !strings.HasSuffix(name, suffix) {
		return 0, false
	}
	mid := name[len(prefix) : len(name)-len(suffix)]
	if len(mid) < 6 {
		return 0, false
	}
	for i := 0; i < len(mid); i++ {
		if mid[i] < '0' || mid[i] > '9' {
			return 0, false
		}
	}
	num, err := strconv.ParseUint(mid, 10, 64)
	if err != nil {
		return 0, false
	}
	return num, true
}

// parseSnapshotName recognizes snap-<index>-<term>.bin names. Files not
// matching the pattern are ignored by the snapshot scan.
func parseSnapshotName(name string) (index, term uint64, ok bool) {
	if !strings.HasPrefix(name, "snap-") || !strings.HasSuffix(name, ".bin") {
		return 0, 0, false
	}
	mid := name[len("snap-") : len(name)-len(".bin")]
	dash := strings.IndexByte(mid, '-')
	if dash < 0 {
		return 0, 0, false
	}
	index, err := strconv.ParseUint(mid[:dash], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	term, err = strconv.ParseUint(mid[dash+1:], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	return index, term, true
}

// removeTempFiles deletes leftover tmp files from interrupted rewrites.
// Tmp files are never authoritative, so removing them at Open is safe.
func removeTempFiles(dir string) {
	des, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, de := range des {
		if !de.IsDir() && strings.HasSuffix(de.Name(), tmpSuffix) {
			_ = os.Remove(filepath.Join(dir, de.Name()))
		}
	}
}

// loadLatestSnapshot scans the snapshots directory and reads the newest
// snapshot file (highest index, ties broken by higher term).
func loadLatestSnapshot(snapDir string) (raft.Snapshot, error) {
	des, err := os.ReadDir(snapDir)
	if err != nil {
		return raft.Snapshot{}, fmt.Errorf("read snapshots directory: %w", err)
	}
	best := raft.Snapshot{}
	name := ""
	for _, de := range des {
		if de.IsDir() {
			continue
		}
		index, term, ok := parseSnapshotName(de.Name())
		if !ok {
			continue
		}
		if index > best.Index || (index == best.Index && term > best.Term) {
			best = raft.Snapshot{Index: index, Term: term}
			name = de.Name()
		}
	}
	if best.Index == 0 {
		return raft.Snapshot{}, nil
	}
	data, err := os.ReadFile(filepath.Join(snapDir, name))
	if err != nil {
		return raft.Snapshot{}, fmt.Errorf("read snapshot %s: %w", name, err)
	}
	best.Data = data
	return best, nil
}

// readMetaFile reads state.meta. A missing or damaged file yields
// ok=false, letting replay fall back to hard state records in the log.
func readMetaFile(dir string) (raft.HardState, bool, error) {
	data, err := os.ReadFile(filepath.Join(dir, metaFileName))
	if errors.Is(err, os.ErrNotExist) {
		return raft.HardState{}, false, nil
	}
	if err != nil {
		return raft.HardState{}, false, fmt.Errorf("read %s: %w", metaFileName, err)
	}
	hs, err := decodeMeta(data)
	if err != nil {
		return raft.HardState{}, false, nil
	}
	return hs, true, nil
}
