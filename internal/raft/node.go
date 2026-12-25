package raft

import (
	"fmt"
	"math/rand"
	"sort"
	"sync"
)

// Ready is the batch of work a Node hands to the host for the interval
// between Ready and the matching Advance call.
//
// The host must process a Ready in this order (SPEC §3.2):
//
//  1. If Snapshot is non-zero: restore the state machine from Snapshot.Data,
//     Storage.SaveSnapshot, Storage.Compact(Snapshot.Index - trailing), then
//     Node.Compacted with the same index.
//  2. If HardState is non-zero: Storage.SaveHardState.
//  3. If Entries is non-empty: Storage.AppendEntries.
//  4. Send every Message (never before steps 2-3 made their payloads durable).
//  5. Apply CommittedEntries to the state machine, in order.
//  6. Node.Advance.
//
// Entries and CommittedEntries may overlap (an entry can be appended and
// committed before it is stable); the ordering above keeps that safe.
type Ready struct {
	HardState        HardState // zero value = nothing new to persist
	Entries          []Entry   // entries to append to Storage
	Messages         []Message // outbound messages, send after persisting
	CommittedEntries []Entry   // entries to apply to the state machine
	Snapshot         Snapshot  // non-zero: restore state machine and Storage
}

// empty reports whether the Ready carries no work for the host.
func (rd Ready) empty() bool {
	return rd.HardState.IsZero() &&
		len(rd.Entries) == 0 &&
		len(rd.Messages) == 0 &&
		len(rd.CommittedEntries) == 0 &&
		rd.Snapshot.IsZero()
}

// msgAppBatch is the maximum number of entries a leader packs into one
// MsgApp. Larger catch-ups are split across consecutive messages so no
// single RPC dominates the wire.
const msgAppBatch = 64

// maxMsgAppBytes caps the entry payload bytes packed into one MsgApp. The
// HTTP transport decodes /raft/msg bodies up to 16 MiB; a catch-up batch
// of large entries (values up to 1 MiB) must stay under that limit or the
// follower would reject the decode and stall on the same oversized batch
// forever. 12 MiB leaves headroom for JSON framing.
const maxMsgAppBytes = 12 << 20

// Node is a single Raft participant. It is a tick-driven, lock-protected
// core: it never reads the wall clock and performs no I/O. The host drives
// it with Tick (logical time), Step (inbound messages), and the
// Ready/Advance loop (persistence, delivery, state-machine apply).
//
// All Node methods are safe for concurrent use.
type Node struct {
	mu sync.Mutex

	// Fixed configuration, set once by NewNode.
	id             uint64
	peers          []uint64
	electionTicks  int
	heartbeatTicks int
	storage        Storage
	// transport is retained from the config but intentionally never called
	// by the core. The SPEC host contract (§3.2) requires every outbound
	// message to be sent only after the entries it carries are durable,
	// which only the host can guarantee, so messages surface exclusively
	// through Ready.Messages and the host delivers them over its transport.
	transport Transport

	stopped bool
	readyCh chan struct{}

	// Durable-ish state: mirrored to Storage through Ready.HardState.
	state  State
	term   uint64
	vote   uint64 // candidate voted for in term (0 = none); changed only on term bump or grant
	leader uint64 // current leader known to this node (0 = unknown)

	raftLog *raftLog

	// Election state.
	electionElapsed  int
	electionTimeout  int // randomized per reset, in [electionTicks, 2*electionTicks)
	heartbeatElapsed int
	votes            map[uint64]bool // candidate: peer -> vote granted
	grants           int             // candidate: number of granted votes incl. self

	// Leader volatile state (reset in becomeLeader).
	nextIndex    map[uint64]uint64 // next entry to send per follower
	matchIndex   map[uint64]uint64 // highest entry known replicated per voter, incl. self
	snapInFlight map[uint64]bool   // a MsgSnapshot to the follower is outstanding

	// leaderMatch is the follower-side counterpart of matchIndex: the
	// highest index whose entries are known to agree with the current
	// leader's log (via MsgApp prefix match or snapshot restore). Commit
	// updates piggybacked on MsgHeartbeat are clamped to it; committing
	// past it could apply conflicting local entries the leader never
	// confirmed (Raft §5.3 log matching).
	leaderMatch uint64

	// Ready pipeline: work accumulated since the last Ready.
	emittedHS       HardState // hard state already handed out in a Ready
	msgs            []Message // outbound messages not yet handed out
	snapshotPending bool
	pendingSnapshot Snapshot

	// In-flight Ready bookkeeping: set by Ready, consumed by Advance.
	inflight          bool
	inflightEntries   []Entry
	inflightCommitted []Entry
	inflightSelfMatch uint64
}

// NewNode creates a node and restores it from cfg.Storage: the replayed
// hard state (term, vote, commit), the latest snapshot, and the retained
// log entries become the starting in-memory state.
//
// NewNode panics on an invalid configuration: nil Storage, empty Peers, an
// ID absent from Peers, or non-positive tick settings, and also when
// Storage.InitialState fails or returns a non-contiguous log — a node
// cannot start safely from a broken durable state.
func NewNode(cfg Config) *Node {
	switch {
	case cfg.Storage == nil:
		panic("raft: config storage must not be nil")
	case len(cfg.Peers) == 0:
		panic("raft: config peers must not be empty")
	case cfg.ElectionTicks <= 0:
		panic("raft: config election ticks must be positive")
	case cfg.HeartbeatTicks <= 0:
		panic("raft: config heartbeat ticks must be positive")
	}
	inPeers := false
	for _, p := range cfg.Peers {
		if p == cfg.ID {
			inPeers = true
			break
		}
	}
	if !inPeers {
		panic(fmt.Sprintf("raft: node id %d is missing from config peers", cfg.ID))
	}

	hs, snap, entries, err := cfg.Storage.InitialState()
	if err != nil {
		panic(fmt.Sprintf("raft: load initial state: %v", err))
	}
	l, err := newRaftLog(snap, entries, hs.Commit)
	if err != nil {
		panic(fmt.Sprintf("raft: replay log: %v", err))
	}

	peers := make([]uint64, len(cfg.Peers))
	copy(peers, cfg.Peers)

	n := &Node{
		id:             cfg.ID,
		peers:          peers,
		electionTicks:  cfg.ElectionTicks,
		heartbeatTicks: cfg.HeartbeatTicks,
		storage:        cfg.Storage,
		transport:      cfg.Transport,
		readyCh:        make(chan struct{}, 1),
		state:          StateFollower,
		term:           hs.Term,
		vote:           hs.Vote,
		raftLog:        l,
		nextIndex:      make(map[uint64]uint64),
		matchIndex:     make(map[uint64]uint64),
		snapInFlight:   make(map[uint64]bool),
	}
	n.emittedHS = HardState{Term: n.term, Vote: n.vote, Commit: l.committed}
	n.resetElectionTimer()
	return n
}

// ReadyChan returns a channel that is signaled (non-blocking send, capacity
// 1) whenever new Ready work exists. The signal is coalescing: several state
// changes may produce one signal, so a host that drains with Ready/Advance
// until Ready is empty cannot miss work.
//
// Stop closes the channel. A receive on a closed channel returns
// immediately, which unblocks a host loop parked on the channel; the host
// should then observe Stop via an empty Ready / ErrStopped from Propose and
// exit its loop.
func (n *Node) ReadyChan() <-chan struct{} {
	return n.readyCh
}

// Tick advances the logical clock by one tick. Followers and candidates
// count toward their (randomized) election timeout and start an election
// when it elapses; leaders emit heartbeats every HeartbeatTicks. It is the
// only notion of time in the core.
func (n *Node) Tick() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	if n.state == StateLeader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.heartbeatTicks {
			n.heartbeatElapsed = 0
			n.bcastHeartbeat()
			n.signal() // heartbeats are queued: wake the host loop
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.startElection()
	}
}

// Campaign forces the start of a new election, e.g. to elect the sole node
// of a single-node cluster immediately at boot. It returns ErrStopped after
// Stop and ErrNotLeader if the node is already the leader; a follower or
// candidate simply starts a new term.
func (n *Node) Campaign() error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	if n.state == StateLeader {
		return ErrNotLeader
	}
	n.startElection()
	return nil
}

// Propose appends data as a new EntryNormal to the leader's log and starts
// replicating it. data may be empty: an empty entry is the barrier entry
// used for quorum reads and is committed and applied like any other entry.
//
// It returns ErrStopped after Stop, ErrNotLeader when the node is not the
// leader, and ErrDropped if the proposal could not enter the log. With a
// lock-protected synchronous core the drop window is the leader stepping
// down between checks, which the state check already covers, so ErrDropped
// is reserved for future flow-control limits.
func (n *Node) Propose(data []byte) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	if n.state != StateLeader {
		return ErrNotLeader
	}
	idx := n.raftLog.lastIndex() + 1
	e := Entry{Index: idx, Term: n.term, Type: EntryNormal}
	if len(data) > 0 {
		// Copy: the caller may mutate or reuse the buffer, and the entry is
		// handed out through Ready and replicated onward.
		e.Data = append([]byte(nil), data...)
	}
	n.raftLog.append(n.raftLog.lastIndex(), e)
	n.bcastAppend()
	n.signal()
	return nil
}

// Step feeds one inbound message into the node.
//
// It returns ErrStopped after Stop and ErrIgnored when the message is
// misrouted (To is not this node) or carries a term lower than the current
// one (Raft §5.1: stale messages are dropped; no reply is generated so two
// nodes cannot ping-pong each other into term inflation).
// A higher term makes the receiver step down to follower first (Raft §5.1
// and §5.2). Step never blocks and treats duplicates idempotently.
func (n *Node) Step(m Message) error {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return ErrStopped
	}
	if m.To != n.id {
		return ErrIgnored
	}
	if m.Term < n.term {
		return ErrIgnored
	}
	if m.Term > n.term {
		// Any higher-term message wins over our local state (§5.1). Vote
		// resets because the vote belongs to the old term. The receiver of
		// a leader message adopts the sender as leader below.
		n.becomeFollower(m.Term)
	}
	if m.From == n.id && (m.Type == MsgAppResp || m.Type == MsgHeartbeatResp) {
		// Self-addressed responses are internal bookkeeping, not protocol:
		// the leader matches its own entries only via Advance (SPEC §3.3),
		// so a hand-crafted self-ack must not shortcut commit accounting.
		return nil
	}

	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		n.handleVoteResp(m)
	case MsgApp:
		n.handleAppend(m)
	case MsgAppResp:
		n.handleAppResp(m)
	case MsgHeartbeat:
		n.handleHeartbeat(m)
	case MsgHeartbeatResp:
		n.handleHeartbeatResp(m)
	case MsgSnapshot:
		n.handleSnapshot(m)
	default:
		// Unknown message types are ignored for forward compatibility.
	}
	n.signal()
	return nil
}

// Ready returns the current batch of pending work. An empty Ready (no new
// hard state, entries, messages, committed entries or snapshot) is possible.
//
// The host MUST pair every Ready with an Advance after it has persisted the
// Ready's pieces; calling Ready again before Advance re-reports the same
// unstable entries. HardState/Entries are marked as handed out immediately,
// messages and committed entries are tracked until Advance.
func (n *Node) Ready() Ready {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return Ready{}
	}
	rd := Ready{}
	if n.snapshotPending {
		n.snapshotPending = false
		rd.Snapshot = n.pendingSnapshot
	}
	cur := HardState{Term: n.term, Vote: n.vote, Commit: n.raftLog.committed}
	if cur != n.emittedHS {
		rd.HardState = cur
		n.emittedHS = cur
	}
	if ents := n.raftLog.unstableEntries(); len(ents) > 0 {
		rd.Entries = ents
	}
	if len(n.msgs) > 0 {
		rd.Messages = n.msgs
		n.msgs = nil
	}
	if ce := n.raftLog.committedSince(n.raftLog.applied); len(ce) > 0 {
		rd.CommittedEntries = ce
	}
	if !rd.empty() {
		n.inflight = true
		n.inflightEntries = rd.Entries
		n.inflightCommitted = rd.CommittedEntries
		if len(rd.Entries) > 0 {
			n.inflightSelfMatch = rd.Entries[len(rd.Entries)-1].Index
		}
	}
	return rd
}

// Advance releases the Ready returned by the last Ready call, after the
// host has persisted its pieces. It marks the handed-out entries stable in
// the in-memory log, records the applied index, and — when this node is the
// leader — counts the entries it just persisted as matched by itself (SPEC
// §3.3 local commit accounting), which can advance the commit index.
func (n *Node) Advance() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.inflight {
		return
	}
	n.inflight = false
	if last := n.lastOf(n.inflightEntries); last > 0 {
		n.raftLog.stableTo(last)
	}
	if last := n.lastOf(n.inflightCommitted); last > 0 {
		n.raftLog.appliedTo(last)
	}
	if n.state == StateLeader && n.inflightSelfMatch > n.matchIndex[n.id] {
		n.matchIndex[n.id] = n.inflightSelfMatch
		n.maybeCommit()
	}
	n.inflightEntries = nil
	n.inflightCommitted = nil
	n.inflightSelfMatch = 0
}

// lastOf returns the index of the final entry of a slice, or 0 when empty.
func (n *Node) lastOf(ents []Entry) uint64 {
	if len(ents) == 0 {
		return 0
	}
	return ents[len(ents)-1].Index
}

// Compacted informs the node that all log entries at or before index have
// been compacted: the host saved a snapshot covering index and called
// Storage.Compact(index). The in-memory log raises its floor to index.
// Requests to compact unapplied entries are clamped to the applied index so
// the core never forgets entries the state machine still needs.
func (n *Node) Compacted(index uint64) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.raftLog.compactTo(index)
}

// Status returns a point-in-time summary of the node's role, term and
// known leader.
func (n *Node) Status() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{ID: n.id, Term: n.term, State: n.state, Leader: n.leader}
}

// Stop makes the node inert: idempotent, safe to call more than once.
// Afterwards Propose and Step return ErrStopped, Tick and Advance are
// no-ops, Ready returns an empty Ready, and ReadyChan stays closed so a
// host loop parked on it wakes up and can exit.
func (n *Node) Stop() {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.stopped {
		return
	}
	n.stopped = true
	close(n.readyCh)
}

// --- internal machinery (called with n.mu held) ---

// resetElectionTimer clears the election elapsed counter and draws a fresh
// randomized timeout in [electionTicks, 2*electionTicks) ticks. Raft §5.2:
// randomness breaks symmetry so concurrent candidates do not deadlock the
// election. A new draw per reset avoids correlated retries.
func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.electionTicks + rand.Intn(n.electionTicks)
}

// startElection moves the node to candidate state for a new term: it votes
// for itself (persisted via Ready.HardState), then asks every other peer
// for its vote.
func (n *Node) startElection() {
	n.state = StateCandidate
	n.term++
	n.vote = n.id
	n.leader = 0
	n.leaderMatch = 0
	n.votes = map[uint64]bool{n.id: true}
	n.grants = 1
	n.resetElectionTimer()
	last := n.raftLog.lastIndex()
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		n.send(Message{Type: MsgVote, Term: n.term, From: n.id, To: p, LogTerm: n.raftLog.lastTerm(), Index: last})
	}
	// A single-node cluster reaches majority with its own vote alone, so
	// startElection transitions it straight to leader (grants > len/2).
	if n.grants > len(n.peers)/2 {
		n.becomeLeader()
	}
}

// becomeFollower demotes the node to follower. Only a term increase resets
// the vote: within a term a node must keep the vote it cast (and a
// candidate stepping down to a same-term leader keeps its self-vote).
func (n *Node) becomeFollower(term uint64) {
	if term > n.term {
		n.term = term
		n.vote = 0
	}
	n.state = StateFollower
	n.leader = 0
	n.leaderMatch = 0
	n.votes = nil
	n.grants = 0
	n.resetElectionTimer()
}

// becomeLeader initializes leader-volatile state and announces leadership
// with an immediate round of append messages so followers converge or
// reject and the leader learns their log positions fast.
func (n *Node) becomeLeader() {
	n.state = StateLeader
	n.leader = n.id
	n.heartbeatElapsed = 0
	n.votes = nil
	n.grants = 0
	last := n.raftLog.lastIndex()
	for _, p := range n.peers {
		if p == n.id {
			// Self-match is granted only by Advance after the host has
			// persisted the entries (SPEC §3.3 local commit accounting).
			n.matchIndex[p] = 0
			continue
		}
		n.nextIndex[p] = last + 1
		n.matchIndex[p] = 0
		n.snapInFlight[p] = false
	}
	n.bcastAppend()
}

// handleVote processes a vote request. A vote is granted when this node has
// not voted for a different peer in this term and the candidate's log is at
// least as up to date as ours (Raft §5.4.1: compare last term first, then
// last index). Granting resets the election timer so a candidate with a
// viable log gets a full timeout to collect its majority.
func (n *Node) handleVote(m Message) {
	upToDate := m.LogTerm > n.raftLog.lastTerm() ||
		(m.LogTerm == n.raftLog.lastTerm() && m.Index >= n.raftLog.lastIndex())
	granted := upToDate && (n.vote == 0 || n.vote == m.From)
	if granted {
		if n.vote != m.From {
			// First vote cast in this term; flows to durability through
			// Ready.HardState before the reply may leave the node.
			n.vote = m.From
		}
		n.resetElectionTimer()
	}
	n.send(Message{Type: MsgVoteResp, Term: n.term, From: n.id, To: m.From, Reject: !granted})
}

// handleVoteResp processes a vote response on a candidate. Only grants are
// counted; a majority (over len(Peers), self included) wins the term.
func (n *Node) handleVoteResp(m Message) {
	if n.state != StateCandidate || m.Term != n.term || m.Reject {
		return
	}
	if n.votes == nil {
		n.votes = make(map[uint64]bool)
	}
	if !n.votes[m.From] {
		n.votes[m.From] = true
		n.grants++
		if n.grants > len(n.peers)/2 {
			n.becomeLeader()
		}
	}
}

// handleAppend processes a MsgApp (entries or heartbeat-style prefix check)
// on a follower. It verifies the prefix (Raft §5.3), truncates any
// conflicting local suffix, appends, advances the commit index clamped to
// what the log actually agrees on, and acks the matched extent.
func (n *Node) handleAppend(m Message) {
	if n.state == StateCandidate && m.Term == n.term {
		// A candidate recognizes the same-term leader and steps down while
		// keeping its vote for the term.
		n.becomeFollower(m.Term)
	}
	if n.state != StateFollower {
		// Same-term MsgApp addressed to a leader is a protocol violation;
		// drop it without disturbing the leader's state.
		return
	}
	n.leader = m.From
	n.resetElectionTimer()

	if m.Index > n.raftLog.lastIndex() {
		// Out of range: the prefix index is beyond our log. The reject hint
		// is our last index so the leader can jump straight to the append
		// point instead of walking back one entry at a time.
		n.send(Message{
			Type: MsgAppResp, Term: n.term, From: n.id, To: m.From,
			Index: m.Index, Reject: true, RejectHint: n.raftLog.lastIndex(),
		})
		return
	}
	if !n.raftLog.matchTerm(m.Index, m.LogTerm) {
		// Conflicting prefix (including an index inside our compacted
		// region, which cannot be verified): reject with our last index.
		n.send(Message{
			Type: MsgAppResp, Term: n.term, From: n.id, To: m.From,
			Index: m.Index, Reject: true, RejectHint: n.raftLog.lastIndex(),
		})
		return
	}
	lastNew := n.raftLog.append(m.Index, m.Entries...)
	n.leaderMatch = lastNew
	// Commit only up to the matched extent: m.Commit may refer to entries
	// our log does not (yet) agree with; committing them would apply local
	// entries the leader never confirmed. min(m.Commit, matched extent)
	// keeps the follower's applied state consistent with the leader's.
	n.raftLog.commitTo(minU64(m.Commit, lastNew))
	n.send(Message{Type: MsgAppResp, Term: n.term, From: n.id, To: m.From, Index: lastNew})
}

// handleAppResp processes an append response on the leader: on success it
// advances match/next and re-checks the commit rule; on rejection it steps
// nextIndex back using the reject hint and probes again immediately.
func (n *Node) handleAppResp(m Message) {
	if n.state != StateLeader || m.Term != n.term {
		return
	}
	p := m.From
	n.snapInFlight[p] = false
	if m.Reject {
		// The follower rejected a probe prefix. Stale rejects (for a prefix
		// at or below the matched extent) are dropped, and the backtrack is
		// never allowed to move the cursor forward.
		next := m.RejectHint + 1
		if next < 1 {
			next = 1
		}
		if li := n.raftLog.lastIndex() + 1; next > li {
			next = li
		}
		if next < n.nextIndex[p] {
			n.nextIndex[p] = next
			n.sendAppend(p)
		}
		return
	}
	if m.Index > n.raftLog.lastIndex() {
		return // stale or duplicate ack
	}
	if m.Index < n.matchIndex[p] {
		// The follower regressed below the extent we believed matched (it
		// restarted or lost its disk): re-anchor the send cursor at its
		// reported end and stream the log from there.
		n.nextIndex[p] = m.Index + 1
		n.sendAppend(p)
		return
	}
	if m.Index == n.matchIndex[p] {
		return // duplicate ack
	}
	n.matchIndex[p] = m.Index
	n.nextIndex[p] = m.Index + 1
	n.maybeCommit()
	// Keep streaming when more entries await this follower; the next
	// heartbeat covers the case where there is nothing new to send.
	if m.Index < n.raftLog.lastIndex() {
		n.sendAppend(p)
	}
}

// handleHeartbeat processes a MsgHeartbeat on a follower: liveness proof,
// commit propagation clamped to the leader-matched extent, and an ack the
// leader uses to resume probing.
func (n *Node) handleHeartbeat(m Message) {
	if n.state == StateCandidate && m.Term == n.term {
		n.becomeFollower(m.Term)
	}
	if n.state != StateFollower {
		return
	}
	n.leader = m.From
	n.resetElectionTimer()
	n.raftLog.commitTo(minU64(m.Commit, n.leaderMatch))
	n.send(Message{Type: MsgHeartbeatResp, Term: n.term, From: n.id, To: m.From, Index: n.raftLog.lastIndex()})
}

// handleHeartbeatResp marks the follower alive and resumes append traffic
// (a probe, a catch-up batch, or a snapshot when it is below our floor).
// The Index field doubles as the follower's log end: when it is BELOW our
// last matched index for that follower, the follower truncated (or lost its
// disk) and its volatile state must be treated as unknown again before any
// nextIndex arithmetic can be trusted.
func (n *Node) handleHeartbeatResp(m Message) {
	if n.state != StateLeader || m.Term != n.term {
		return
	}
	p := m.From
	n.snapInFlight[p] = false
	if m.Index < n.matchIndex[p] {
		// The follower's reported log end is behind what we believed it
		// matched: it restarted or was partitioned and lost the tail. Force
		// a probe at its true end (its reported last index) to re-establish
		// agreement from a verified prefix.
		probe := m.Index
		if probe > n.raftLog.lastIndex() {
			probe = n.raftLog.lastIndex()
		}
		n.nextIndex[p] = probe + 1
		if probe > 0 {
			t, _ := n.raftLog.term(probe)
			n.send(Message{
				Type: MsgApp, Term: n.term, From: n.id, To: p,
				LogTerm: t, Index: probe, Commit: n.raftLog.committed,
			})
			return
		}
		n.sendAppend(p) // follower log empty: send from index 1
		return
	}
	n.sendAppend(p)
}

// handleSnapshot processes a MsgSnapshot on a follower that is behind the
// leader's log floor (Raft §7). The local log is replaced by the snapshot;
// the state machine and Storage are restored by the host through
// Ready.Snapshot, and the ack lets the leader resume normal appends.
func (n *Node) handleSnapshot(m Message) {
	if n.state == StateCandidate && m.Term == n.term {
		n.becomeFollower(m.Term)
	}
	if n.state != StateFollower || m.Snapshot.IsZero() {
		return
	}
	n.leader = m.From
	n.resetElectionTimer()
	n.raftLog.restore(m.Snapshot)
	n.leaderMatch = m.Snapshot.Index
	n.snapshotPending = true
	n.pendingSnapshot = m.Snapshot
	n.send(Message{Type: MsgAppResp, Term: n.term, From: n.id, To: m.From, Index: m.Snapshot.Index})
}

// sendAppend sends the follower the next useful piece of the leader's log:
// a snapshot when the follower's next index is at or below the local log
// floor, a capped batch of entries otherwise, or an empty probe when the
// follower's agreement with our log tail is not yet established.
func (n *Node) sendAppend(to uint64) {
	if n.snapInFlight[to] {
		return // wait for the follower's response before resending
	}
	next := n.nextIndex[to]
	if next <= n.raftLog.snapshot.Index {
		// The follower needs entries that are compacted locally: ship the
		// newest snapshot (SPEC §3.3). The host saved it before compacting,
		// so it covers at least the floor and therefore nextIndex-1.
		snap, ok, err := n.storage.LatestSnapshot()
		if err != nil || !ok || snap.Index < n.raftLog.snapshot.Index {
			// No usable snapshot (host compaction lag): stay silent; the
			// heartbeat/resend cycle retries once the host catches up.
			return
		}
		n.snapInFlight[to] = true
		n.send(Message{Type: MsgSnapshot, Term: n.term, From: n.id, To: to, Snapshot: snap})
		return
	}
	if next <= n.raftLog.lastIndex() {
		prevTerm, _ := n.raftLog.term(next - 1) // exists: next-1 >= floor
		hi := n.raftLog.lastIndex()
		if hi > next+msgAppBatch-1 {
			hi = next + msgAppBatch - 1
		}
		ents := n.raftLog.entriesFrom(next, hi)
		// Trim the batch to the byte budget: at least one entry always
		// ships so progress is guaranteed; the rest follow in the next
		// batch.
		total := 0
		for i := range ents {
			total += len(ents[i].Data)
			if total > maxMsgAppBytes && i > 0 {
				ents = ents[:i]
				break
			}
		}
		n.send(Message{
			Type: MsgApp, Term: n.term, From: n.id, To: to,
			LogTerm: prevTerm, Index: next - 1, Commit: n.raftLog.committed, Entries: ents,
		})
		return
	}
	// next is past our log end: probe the follower at our last index to
	// establish agreement without risking an over-reporting ack. The probe
	// is unconditional (when not suppressed by snapInFlight) so a follower
	// holding a foreign suffix learns about our last index even when its
	// reported extent equals ours.
	if n.matchIndex[to] < n.raftLog.lastIndex() || nextIndexUnknown(n.nextIndex, to) {
		n.send(Message{
			Type: MsgApp, Term: n.term, From: n.id, To: to,
			LogTerm: n.raftLog.lastTerm(), Index: n.raftLog.lastIndex(), Commit: n.raftLog.committed,
		})
	}
}

// nextIndexUnknown reports whether no nextIndex has been recorded for the
// peer yet; used by sendAppend to decide whether a probe is needed.
func nextIndexUnknown(next map[uint64]uint64, to uint64) bool {
	_, ok := next[to]
	return !ok
}

// bcastAppend sends an append to every follower.
func (n *Node) bcastAppend() {
	for _, p := range n.peers {
		if p != n.id {
			n.sendAppend(p)
		}
	}
}

// bcastHeartbeat sends a heartbeat to every follower. Commit rides along
// (clamped follower-side to the leader-matched extent) so committed entries
// reach quiet followers without waiting for the next append.
func (n *Node) bcastHeartbeat() {
	for _, p := range n.peers {
		if p == n.id {
			continue
		}
		n.send(Message{
			Type: MsgHeartbeat, Term: n.term, From: n.id, To: p,
			Index: n.raftLog.lastIndex(), Commit: n.raftLog.committed,
		})
	}
}

// maybeCommit applies the commit rule (Raft §5.4.2): the commit index may
// advance to the highest index replicated on a majority of voters (self
// included, counted via Advance), and only when that entry belongs to the
// CURRENT term. An old-term entry replicated on a majority becomes
// committed implicitly as soon as the leader commits any current-term entry
// at or above it.
func (n *Node) maybeCommit() {
	matches := make([]uint64, 0, len(n.peers))
	for _, p := range n.peers {
		matches = append(matches, n.matchIndex[p])
	}
	sort.Slice(matches, func(i, j int) bool { return matches[i] > matches[j] })
	maj := matches[len(matches)/2]
	if maj <= n.raftLog.committed {
		return
	}
	if t, ok := n.raftLog.term(maj); ok && t == n.term {
		n.raftLog.commitTo(maj)
	}
}

// send records an outbound message for the next Ready. The host persists
// the Ready's entries first, then delivers the messages (SPEC §3.2 rule 1).
func (n *Node) send(m Message) {
	n.msgs = append(n.msgs, m)
}

// signal pokes the host loop with a non-blocking send on the buffered
// ready channel; multiple pokes coalesce into one pending signal.
func (n *Node) signal() {
	select {
	case n.readyCh <- struct{}{}:
	default:
	}
}

// minU64 returns the smaller of a and b.
func minU64(a, b uint64) uint64 {
	if a < b {
		return a
	}
	return b
}
