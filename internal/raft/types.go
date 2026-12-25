// Package raft implements the Raft consensus algorithm as a tick-driven,
// testable core. The core performs no I/O: persistence goes through the
// Storage interface, and message delivery through the Transport interface.
// The host (internal/server) drives the node with Tick, Ready and Advance
// following the etcd/raft architecture.
package raft

import "errors"

// Sentinel errors returned by Node methods.
var (
	// ErrNotLeader is returned by Propose and Campaign when the node is not
	// the current leader.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrStopped is returned once the node has been stopped.
	ErrStopped = errors.New("raft: node stopped")
	// ErrDropped is returned by Propose when the proposal could not be
	// appended to the leader's log (e.g. leader stepped down mid-proposal).
	ErrDropped = errors.New("raft: proposal dropped")
	// ErrCompacted is reported when a required log entry has been compacted
	// into a snapshot.
	ErrCompacted = errors.New("raft: required log entry compacted")
	// ErrIgnored is returned by Step when the message carries a stale or
	// otherwise invalid term and was intentionally not applied.
	ErrIgnored = errors.New("raft: message ignored")
)

// State is the role of a node in the cluster.
type State int8

// The three Raft roles.
const (
	StateFollower State = iota
	StateCandidate
	StateLeader
)

// String implements fmt.Stringer.
func (s State) String() string {
	switch s {
	case StateFollower:
		return "Follower"
	case StateCandidate:
		return "Candidate"
	case StateLeader:
		return "Leader"
	default:
		return "Unknown"
	}
}

// EntryType distinguishes normal log entries from special-purpose ones.
type EntryType uint8

// EntryNormal is a replicated state-machine command. An EntryNormal with
// empty Data is a barrier entry used by quorum reads.
const EntryNormal EntryType = iota

// Entry is a single Raft log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte
}

// HardState is the metadata that must be persisted before the log entries
// it describes are considered durable.
type HardState struct {
	Term   uint64 // current term
	Vote   uint64 // candidate voted for in the current term (0 = none)
	Commit uint64 // index of the highest committed entry
}

// IsZero reports whether hs holds no meaningful state.
func (hs HardState) IsZero() bool { return hs == HardState{} }

// Snapshot is an opaque point-in-time image of the state machine together
// with the Raft index and term it corresponds to.
type Snapshot struct {
	Index uint64
	Term  uint64
	Data  []byte
}

// IsZero reports whether the snapshot carries no data.
func (s Snapshot) IsZero() bool { return s.Index == 0 && s.Term == 0 && len(s.Data) == 0 }

// MessageType enumerates the Raft wire messages exchanged between nodes.
type MessageType uint8

// The Raft message types.
const (
	MsgVote MessageType = iota
	MsgVoteResp
	MsgApp
	MsgAppResp
	MsgHeartbeat
	MsgHeartbeatResp
	MsgSnapshot
)

// String implements fmt.Stringer.
func (m MessageType) String() string {
	switch m {
	case MsgVote:
		return "MsgVote"
	case MsgVoteResp:
		return "MsgVoteResp"
	case MsgApp:
		return "MsgApp"
	case MsgAppResp:
		return "MsgAppResp"
	case MsgHeartbeat:
		return "MsgHeartbeat"
	case MsgHeartbeatResp:
		return "MsgHeartbeatResp"
	case MsgSnapshot:
		return "MsgSnapshot"
	default:
		return "Unknown"
	}
}

// Message is one Raft protocol message. Field usage depends on Type:
//
//   - MsgVote/MsgVoteResp: Term, From, To, LogTerm, Index, Reject.
//   - MsgApp: Term, From, To, LogTerm, Index, Commit, Entries.
//   - MsgAppResp: Term, From, To, Index (last matching index) or Reject with
//     RejectHint (follower's last index).
//   - MsgHeartbeat/MsgHeartbeatResp: Term, From, To, Commit, Index.
//   - MsgSnapshot: Term, From, To, Snapshot.
type Message struct {
	Type       MessageType
	From       uint64
	To         uint64
	Term       uint64
	LogTerm    uint64
	Index      uint64
	Commit     uint64
	Entries    []Entry
	Reject     bool
	RejectHint uint64
	Snapshot   Snapshot
}

// Status is a point-in-time summary of a node's Raft state, returned by
// Node.Status for health endpoints and tests.
type Status struct {
	ID     uint64
	Term   uint64
	State  State
	Leader uint64 // 0 = unknown
}

// Storage is the durability contract implemented by internal/wal. The raft
// core calls it to load initial state at boot and mirrors every Ready to it.
type Storage interface {
	// InitialState returns the persisted hard state, the latest snapshot if
	// any, and all retained log entries following that snapshot.
	InitialState() (HardState, Snapshot, []Entry, error)
	// SaveHardState durably stores the hard state.
	SaveHardState(hs HardState) error
	// AppendEntries stores entries contiguous from Entries[0].Index, first
	// truncating any conflicting local tail at or after that index.
	AppendEntries(entries []Entry) error
	// Compact drops persisted entries at or before index; the caller has
	// already saved a snapshot covering index.
	Compact(index uint64) error
	// SaveSnapshot durably stores a snapshot.
	SaveSnapshot(s Snapshot) error
	// LatestSnapshot returns the newest stored snapshot, or ok=false when
	// none exists.
	LatestSnapshot() (Snapshot, bool, error)
	// LastIndex is the index of the last persisted entry (0 when empty).
	LastIndex() uint64
	// FirstIndex is the index of the first retained entry; the snapshot
	// index plus one when a snapshot exists, otherwise 1.
	FirstIndex() uint64
}

// Transport delivers one message to one peer. Implementations must not
// block indefinitely; raft tolerates delivery failures via heartbeats.
type Transport interface {
	Send(msg Message) error
}

// Config configures a Node. Storage is required; Transport may be nil in
// tests, in which case outbound messages only surface through Ready.
type Config struct {
	ID             uint64
	Peers          []uint64 // all voter IDs, including self
	ElectionTicks  int      // election timeout range is [ElectionTicks, 2*ElectionTicks)
	HeartbeatTicks int      // leader emits a heartbeat every N ticks
	Storage        Storage
	Transport      Transport
}
