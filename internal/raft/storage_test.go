package raft

import (
	"errors"
	"testing"
)

// TestInitialStateReplayRestoresState covers SPEC 3.4: a node built from a
// Storage that already holds a hard state, log entries and a snapshot boots
// with the persisted term/vote/commit and the retained log above the
// snapshot floor.
func TestInitialStateReplayRestoresState(t *testing.T) {
	st := newTestStorage()
	st.hs = HardState{Term: 7, Vote: 3, Commit: 4}
	st.snap = Snapshot{Index: 2, Term: 1, Data: []byte("image")}
	st.entries = []Entry{
		{Index: 3, Term: 5, Data: []byte("a")},
		{Index: 4, Term: 6, Data: []byte("b")},
		{Index: 5, Term: 7, Data: []byte("c")},
	}

	n := NewNode(Config{ID: 1, Peers: []uint64{1, 2, 3}, ElectionTicks: 10, HeartbeatTicks: 1, Storage: st})
	if got := n.Status(); got.Term != 7 {
		t.Fatalf("replayed term = %d, want 7", got.Term)
	}
	// A higher-term vote from peer 2 must be granted and the new hard state
	// (term 8, vote 2) must flow out through Ready so the host persists
	// it before the reply leaves.
	if err := n.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 8, LogTerm: 7, Index: 5}); err != nil {
		t.Fatalf("step higher-term vote: %v", err)
	}
	rd := n.Ready()
	if rd.HardState.Term != 8 || rd.HardState.Vote != 2 {
		t.Fatalf("hard state = %+v, want term 8 vote 2", rd.HardState)
	}
	if rd.HardState.Commit != 4 {
		t.Fatalf("replayed commit = %d, want 4", rd.HardState.Commit)
	}

	// The commit index replays too: entries 3 and 4 (2 is in the snapshot
	// floor) must be handed to the host for apply.
	if len(rd.CommittedEntries) != 2 {
		t.Fatalf("committed entries on replay = %d, want 2", len(rd.CommittedEntries))
	}
	if rd.CommittedEntries[0].Index != 3 || rd.CommittedEntries[1].Index != 4 {
		t.Fatalf("replayed committed entries = %+v, want 3,4", rd.CommittedEntries)
	}
}

// TestInitialStateReplayAfterRestart covers the restart path end to end: a
// running cluster commits entries, one node is rebuilt from its durable
// storage, and it resumes with the same term, vote and commit index without
// re-electing.
func TestInitialStateReplayAfterRestart(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	for i := 0; i < 4; i++ {
		if err := c.host(leader).node.Propose([]byte{byte('a' + i)}); err != nil {
			t.Fatalf("propose: %v", err)
		}
	}
	c.tickAll(4)
	target := oneOther(c, leader)
	before := c.host(target).storage.hs
	beforeTerm := c.host(target).node.Status().Term

	// Rebuild the node from its own storage: NewNode replays InitialState.
	st := c.host(target).storage
	c.host(target).node = NewNode(Config{
		ID:             target,
		Peers:          c.host(target).peers,
		ElectionTicks:  10,
		HeartbeatTicks: 1,
		Storage:        st,
	})
	c.inbox[target] = nil
	// The replayed node re-applies its committed entries through
	// Ready.CommittedEntries, so the host's applied list gains them once.
	c.host(target).applied = nil
	after := c.host(target).node.Status()
	if after.Term != beforeTerm {
		t.Fatalf("term after replay = %d, want %d", after.Term, beforeTerm)
	}
	if after.State != StateFollower {
		t.Fatalf("state after replay = %v, want Follower", after.State)
	}
	if c.host(target).storage.hs != before {
		t.Fatalf("hard state changed on replay: %+v vs %+v", c.host(target).storage.hs, before)
	}
	// The replayed node keeps participating: entries already applied before
	// the rebuild (kept in `applied`) plus post-restart re-applies must
	// together amount to exactly the four committed entries.
	c.tickAll(6)
	if got := c.host(target).appliedData(); len(got) != 4 {
		t.Fatalf("replayed node applied = %v, want 4 entries", got)
	}
}

// TestProposeNonLeaderAndStopped covers the Propose error contract: a
// follower or candidate returns ErrNotLeader, and after Stop every Propose
// returns ErrStopped.
func TestProposeNonLeaderAndStopped(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	follower := oneOther(c, leaderOf(t, c))
	if err := c.host(follower).node.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("propose on follower = %v, want ErrNotLeader", err)
	}
	// A candidate also refuses proposals.
	if err := c.host(follower).node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	if err := c.host(follower).node.Propose([]byte("x")); !errors.Is(err, ErrNotLeader) {
		t.Fatalf("propose on candidate = %v, want ErrNotLeader", err)
	}

	leader := leaderOf(t, c)
	n := c.host(leader).node
	n.Stop()
	if err := n.Propose([]byte("x")); !errors.Is(err, ErrStopped) {
		t.Fatalf("propose after stop = %v, want ErrStopped", err)
	}
	if err := n.Step(Message{Type: MsgHeartbeat, From: 2, To: leader, Term: 99}); !errors.Is(err, ErrStopped) {
		t.Fatalf("step after stop = %v, want ErrStopped", err)
	}
	n.Stop() // idempotent
	if err := n.Propose([]byte("x")); !errors.Is(err, ErrStopped) {
		t.Fatalf("propose after double stop = %v, want ErrStopped", err)
	}
}

// TestStopClosesReadyChan covers the documented Stop semantics: ReadyChan
// is closed once, so a host loop parked on it wakes immediately, and the
// channel stays closed (repeated receives yield immediately).
func TestStopClosesReadyChan(t *testing.T) {
	c := newTestCluster(t, 1)
	h := c.host(1)
	if err := h.node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	h.pump()
	// Queue real work (a proposal) so a signal is pending on the channel
	// before Stop; ReadyChan is signaled, not closed, for ordinary work.
	if err := h.node.Propose([]byte("x")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	h.pump()
	ch := h.node.ReadyChan()
	if _, ok := <-ch; !ok {
		t.Fatal("expected a pending signal before Stop")
	}
	h.node.Stop()
	if _, ok := <-ch; ok {
		t.Fatal("ReadyChan not closed after Stop")
	}
	if _, ok := <-ch; ok {
		t.Fatal("ReadyChan receive after close not immediate")
	}
	if rd := h.node.Ready(); !rd.empty() {
		t.Fatalf("Ready after Stop = %+v, want empty", rd)
	}
}

// leaderOf elects a leader deterministically and returns its ID.
func leaderOf(t *testing.T, c *testCluster) uint64 {
	t.Helper()
	return c.requireLeader(40)
}
