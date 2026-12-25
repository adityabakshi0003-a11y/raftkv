package raft

import "fmt"

// raftLog is the in-memory view of the Raft log that the Node operates on.
//
// It is authoritative while the node is running; Storage is the durable
// mirror updated through Ready.Entries. The log keeps a floor (the newest
// snapshot, see compactTo) and the retained entries above that floor:
//
//	entries[i].Index == snapshot.Index + 1 + i
//
// Index 0 is special-cased as the "empty log" position: it matches any
// zero-term MsgApp prefix, which is how the first entry of an empty cluster
// is appended (Raft §5.3 prevLogIndex = 0).
type raftLog struct {
	snapshot  Snapshot // log floor; zero value means the log starts at index 1
	entries   []Entry  // retained entries strictly above the floor
	stable    uint64   // highest index known to be persisted in Storage
	committed uint64   // highest index known committed (memory only until persisted via Ready.HardState)
	applied   uint64   // highest index applied to the state machine by the host
}

// newRaftLog builds a log from replayed durable state. committed is the
// replayed commit index; applied starts at the snapshot floor so the host
// re-applies everything above the floor through Ready.CommittedEntries.
func newRaftLog(snap Snapshot, entries []Entry, committed uint64) (*raftLog, error) {
	for i, e := range entries {
		want := snap.Index + 1 + uint64(i)
		if e.Index != want {
			return nil, fmt.Errorf("raft: replayed entry at index %d, want %d", e.Index, want)
		}
	}
	last := snap.Index
	if len(entries) > 0 {
		last = entries[len(entries)-1].Index
	}
	if committed < snap.Index {
		committed = snap.Index // a snapshot always covers committed state
	}
	if committed > last {
		// The durable commit index may reference entries lost to a torn WAL
		// tail (HardState is persisted before Entries per the host contract).
		// Clamp instead of failing: the leader re-syncs the log, and clamping
		// keeps replay safe because we never apply entries we do not have.
		committed = last
	}
	return &raftLog{
		snapshot:  snap,
		entries:   entries,
		stable:    last,
		committed: committed,
		applied:   snap.Index,
	}, nil
}

// firstIndex is the index of the first retained (non-snapshot) entry.
func (l *raftLog) firstIndex() uint64 { return l.snapshot.Index + 1 }

// lastIndex is the index of the newest entry; the snapshot floor when the
// retained tail is empty, and 0 for a completely empty log.
func (l *raftLog) lastIndex() uint64 {
	if len(l.entries) == 0 {
		return l.snapshot.Index
	}
	return l.entries[len(l.entries)-1].Index
}

// lastTerm is the term of the newest entry (0 when the log is empty).
func (l *raftLog) lastTerm() uint64 {
	if len(l.entries) == 0 {
		return l.snapshot.Term
	}
	return l.entries[len(l.entries)-1].Term
}

// term returns the term of the entry at index i. ok is false when the entry
// is compacted into the snapshot floor or beyond the end of the log.
func (l *raftLog) term(i uint64) (uint64, bool) {
	if i == 0 {
		return 0, true
	}
	if i == l.snapshot.Index {
		return l.snapshot.Term, true
	}
	if i > l.snapshot.Index && i <= l.lastIndex() {
		return l.entries[i-l.snapshot.Index-1].Term, true
	}
	return 0, false
}

// matchTerm reports whether the entry at index i exists and carries term t.
func (l *raftLog) matchTerm(i, t uint64) bool {
	got, ok := l.term(i)
	return ok && got == t
}

// append validates the prefix at after, truncates any conflicting local
// suffix, and appends ents contiguously. It returns the index of the last
// entry after the call (after + len(ents)).
//
// Entries with (index, term) equal to a local entry are considered identical
// (a leader only appends at a given index once per term, Raft §5.3), so
// duplicate delivery is a no-op.
func (l *raftLog) append(after uint64, ents ...Entry) uint64 {
	if len(ents) == 0 {
		return after
	}
	if after < l.snapshot.Index {
		// Cannot happen: callers only append behind a matched prefix, and a
		// prefix below the floor cannot be matched. Guard defensively.
		after = l.snapshot.Index
	}
	for i := range ents {
		idx := after + 1 + uint64(i)
		t, ok := l.term(idx)
		if ok && t == ents[i].Term {
			continue // identical entry already present
		}
		// Everything from idx on is replaced by ents[i:].
		l.truncateFrom(idx)
		l.entries = append(l.entries, ents[i:]...)
		return after + uint64(len(ents))
	}
	return after + uint64(len(ents))
}

// truncateFrom drops every retained entry with an index >= i and rewinds
// the stable marker so the removed entries are treated as unpersisted.
func (l *raftLog) truncateFrom(i uint64) {
	if i <= l.snapshot.Index || i > l.lastIndex() {
		return
	}
	l.entries = l.entries[:i-l.snapshot.Index-1]
	if l.stable >= i {
		l.stable = i - 1
	}
}

// unstableEntries returns a copy of all entries that have not been reported
// as persisted through Ready.Entries yet, in index order.
func (l *raftLog) unstableEntries() []Entry {
	if l.stable >= l.lastIndex() {
		return nil
	}
	start := int(l.stable - l.snapshot.Index) // position of index stable+1
	ents := make([]Entry, len(l.entries)-start)
	copy(ents, l.entries[start:])
	return ents
}

// stableTo records that entries up to i are persisted. It never exceeds the
// current end of the log, so a stale Advance (e.g. racing a snapshot
// restore that rewound the log) cannot mark phantom entries as durable.
func (l *raftLog) stableTo(i uint64) {
	if i > l.lastIndex() {
		i = l.lastIndex()
	}
	if i > l.stable {
		l.stable = i
	}
}

// entriesFrom returns copies of the retained entries in [lo, hi]. Both
// bounds must lie inside the retained log; callers guarantee that.
func (l *raftLog) entriesFrom(lo, hi uint64) []Entry {
	ents := make([]Entry, 0, hi-lo+1)
	for i := lo; i <= hi; i++ {
		e := l.entries[i-l.snapshot.Index-1]
		if len(e.Data) > 0 {
			e.Data = append([]byte(nil), e.Data...)
		}
		ents = append(ents, e)
	}
	return ents
}

// committedSince returns a copy of the entries in (applied, committed].
func (l *raftLog) committedSince(applied uint64) []Entry {
	if applied >= l.committed {
		return nil
	}
	lo := int(applied - l.snapshot.Index)     // position of index applied+1
	hi := int(l.committed - l.snapshot.Index) // one past position of committed
	ents := make([]Entry, hi-lo)
	copy(ents, l.entries[lo:hi])
	return ents
}

// commitTo advances the commit index monotonically.
func (l *raftLog) commitTo(i uint64) {
	if i > l.committed {
		l.committed = i
	}
}

// appliedTo advances the applied index monotonically, never past committed.
func (l *raftLog) appliedTo(i uint64) {
	if i > l.committed {
		i = l.committed
	}
	if i > l.applied {
		l.applied = i
	}
}

// compactTo raises the snapshot floor to index, dropping retained entries at
// or before it. The host calls Node.Compacted after Storage.Compact; the
// floor is the newest snapshot the host saved, so the term of the entry at
// index stays answerable through term().
//
// Compaction is clamped to the applied index: entries the state machine has
// not yet applied must never be discarded from memory, otherwise a restart
// (or any later apply) would skip them.
func (l *raftLog) compactTo(index uint64) {
	if index <= l.snapshot.Index || index > l.applied {
		return
	}
	t, ok := l.term(index)
	if !ok {
		return // impossible for index <= applied; defensive
	}
	old := l.snapshot.Index
	l.snapshot = Snapshot{Index: index, Term: t}
	// Drop entries at or before index: positions 0..(index-old-1).
	l.entries = l.entries[index-old:]
}

// restore replaces the whole log with a snapshot received from the leader.
// The local retained tail is discarded regardless of overlap: the leader
// resends anything still needed, and commit/applied are pinned to the
// snapshot index so no pre-snapshot entry is ever applied again.
func (l *raftLog) restore(snap Snapshot) {
	l.snapshot = snap
	l.entries = nil
	l.stable = snap.Index
	l.committed = snap.Index
	l.applied = snap.Index
}
