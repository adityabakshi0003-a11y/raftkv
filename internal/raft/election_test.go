package raft

import (
	"errors"
	"testing"
)

// TestNewNodePanicsOnInvalidConfig verifies the documented panic cases:
// nil storage, empty peers, an ID missing from peers, and non-positive tick
// settings.
func TestNewNodePanicsOnInvalidConfig(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
	}{
		{"nil storage", Config{ID: 1, Peers: []uint64{1}, ElectionTicks: 10, HeartbeatTicks: 1}},
		{"empty peers", Config{ID: 1, ElectionTicks: 10, HeartbeatTicks: 1, Storage: newTestStorage()}},
		{"id not in peers", Config{ID: 9, Peers: []uint64{1, 2}, ElectionTicks: 10, HeartbeatTicks: 1, Storage: newTestStorage()}},
		{"zero election ticks", Config{ID: 1, Peers: []uint64{1}, HeartbeatTicks: 1, Storage: newTestStorage()}},
		{"negative election ticks", Config{ID: 1, Peers: []uint64{1}, ElectionTicks: -1, HeartbeatTicks: 1, Storage: newTestStorage()}},
		{"zero heartbeat ticks", Config{ID: 1, Peers: []uint64{1}, ElectionTicks: 10, Storage: newTestStorage()}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			defer func() {
				if recover() == nil {
					t.Fatalf("expected panic for %s", tc.name)
				}
			}()
			NewNode(tc.cfg)
		})
	}
}

// TestSingleNodeElectsOnCampaign covers SPEC 3.4: the sole node of a
// single-node cluster elects itself immediately on Campaign, proposes and
// commits its own entries (its Advance self-match forms the majority).
func TestSingleNodeElectsOnCampaign(t *testing.T) {
	c := newTestCluster(t, 1)
	h := c.host(1)

	if err := h.node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	h.pump()
	if st := h.node.Status(); st.State != StateLeader {
		t.Fatalf("state after campaign = %v, want Leader", st.State)
	}
	if st := h.node.Status(); st.Leader != 1 {
		t.Fatalf("leader = %d, want 1", st.Leader)
	}
	if err := h.node.Propose([]byte("hello")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	h.pump()
	if got := h.appliedData(); len(got) != 1 || got[0] != "hello" {
		t.Fatalf("applied = %v, want [hello]", got)
	}
	if h.storage.hs.Commit != 1 {
		t.Fatalf("durable commit = %d, want 1", h.storage.hs.Commit)
	}
}

// TestSingleNodeElectsOnTickTimeout makes sure election timeouts fire without
// Campaign; the timeout is random in [10, 20) ticks, so 3*10 ticks must
// always suffice and no randomness is required to pass.
func TestSingleNodeElectsOnTickTimeout(t *testing.T) {
	c := newTestCluster(t, 1)
	h := c.host(1)
	h.tick(3 * 10)
	if st := h.node.Status(); st.State != StateLeader {
		t.Fatalf("state after 30 ticks = %v, want Leader", st.State)
	}
}

// TestElectionRandomTimeoutInRange checks that the randomized election
// timeout honors the [ElectionTicks, 2*ElectionTicks) contract: fewer than
// ElectionTicks ticks can never fire an election, and any draw fires within
// 2*ElectionTicks-1 ticks — deterministically, regardless of the draw.
func TestElectionRandomTimeoutInRange(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	h1 := c.host(1)
	if err := h1.node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	if st := h1.node.Status(); st.Term != 1 {
		t.Fatalf("campaign term = %d, want 1", st.Term)
	}
	// The other nodes never answer (their traffic is discarded below), so
	// node 1 stays candidate and only its own timeout can bump its term.
	h1.tick(9)
	if st := h1.node.Status(); st.Term != 1 {
		t.Fatalf("election fired after 9 ticks (term %d), want timeout >= ElectionTicks", st.Term)
	}
	h1.tick(10) // 19 ticks in total, strictly below 2*ElectionTicks
	if st := h1.node.Status(); st.Term == 1 {
		t.Fatalf("no re-election after 19 ticks, want timeout < 2*ElectionTicks")
	}
}

// TestThreeNodeElection covers SPEC 3.4: a 3-node cluster elects exactly one
// leader within a bounded number of ticks, and followers learn who it is.
func TestThreeNodeElection(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	st := c.host(leader).node.Status()
	if st.Term == 0 {
		t.Fatal("leader term is zero")
	}
	// Give the leader a few heartbeats so every follower learns who won.
	c.tickAll(3)
	for id := uint64(1); id <= 3; id++ {
		if id == leader {
			continue
		}
		f := c.host(id).node.Status()
		if f.Leader != leader {
			t.Fatalf("node %d reports leader %d, want %d", id, f.Leader, leader)
		}
		if f.Term != st.Term {
			t.Fatalf("node %d term = %d, leader term = %d", id, f.Term, st.Term)
		}
	}
}

// TestSplitVoteResolves covers SPEC 3.4: two candidates campaign in the same
// term, split the vote, and the cluster still converges to one leader. The
// loser recognizes the winner via its same-term append traffic and steps
// down rather than perpetually re-campaigning.
func TestSplitVoteResolves(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	// Make nodes 1 and 2 campaign in the same term without delivering any
	// messages in between, so they split node 3's vote 1-1-1 at first.
	if err := c.host(1).node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	if err := c.host(2).node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	if st := c.host(1).node.Status(); st.State != StateCandidate {
		t.Fatalf("node 1 state = %v, want Candidate", st.State)
	}
	if st := c.host(2).node.Status(); st.State != StateCandidate {
		t.Fatalf("node 2 state = %v, want Candidate", st.State)
	}
	// Hand the campaign traffic to the transport, then deliver it: exactly
	// one candidate can win the term.
	c.pumpAll()
	c.drainAll()
	if ids := c.leaders(); len(ids) != 1 {
		t.Fatalf("after resolving a split vote, leaders = %v, want exactly one", ids)
	}
	leader := c.leaders()[0]
	// Ticking further must not produce a second leader.
	c.tickAll(60)
	if ids := c.leaders(); len(ids) != 1 || ids[0] != leader {
		t.Fatalf("leaders after settling = %v, want [%d]", ids, leader)
	}
}

// TestStaleCandidateStepsDownOnHigherTerm covers SPEC 3.4: a candidate
// receiving a message carrying a higher term abandons its candidacy; a
// message with a stale term is rejected with ErrIgnored.
func TestStaleCandidateStepsDownOnHigherTerm(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	if err := c.host(1).node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	if st := c.host(1).node.Status(); st.Term != 1 {
		t.Fatalf("candidate term = %d, want 1", st.Term)
	}
	// Stale term: strictly lower than the candidate's term.
	err := c.host(1).node.Step(Message{Type: MsgHeartbeat, From: 2, To: 1, Term: 0})
	if !errors.Is(err, ErrIgnored) {
		t.Fatalf("step stale heartbeat = %v, want ErrIgnored", err)
	}
	if st := c.host(1).node.Status(); st.State != StateCandidate {
		t.Fatalf("state after stale message = %v, want Candidate", st.State)
	}
	// Higher term: step down and adopt the sender as leader.
	err = c.host(1).node.Step(Message{Type: MsgHeartbeat, From: 2, To: 1, Term: 5})
	if err != nil {
		t.Fatalf("step higher-term heartbeat: %v", err)
	}
	st := c.host(1).node.Status()
	if st.State != StateFollower {
		t.Fatalf("state after higher-term message = %v, want Follower", st.State)
	}
	if st.Term != 5 || st.Leader != 2 {
		t.Fatalf("term/leader after step-down = %d/%d, want 5/2", st.Term, st.Leader)
	}
}

// TestHigherTermMessageDemotesLeader verifies the step-down rule on a
// leader: any valid higher-term message makes it a follower of that term
// (Raft §5.1).
func TestHigherTermMessageDemotesLeader(t *testing.T) {
	c := newTestCluster(t, 1)
	h := c.host(1)
	if err := h.node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	h.pump()
	if st := h.node.Status(); st.State != StateLeader {
		t.Fatalf("state = %v, want Leader", st.State)
	}
	if err := h.node.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 9, LogTerm: 0, Index: 0}); err != nil {
		t.Fatalf("step vote: %v", err)
	}
	st := h.node.Status()
	if st.State != StateFollower || st.Term != 9 {
		t.Fatalf("state/term after higher-term vote = %v/%d, want Follower/9", st.State, st.Term)
	}
	// The vote is answered because our log (empty) cannot beat the
	// candidate's (empty): grant.
	h.pump()
	if !granted(c, 1, 2, 9) {
		t.Fatal("vote rejected, want granted for an equally up-to-date log")
	}
}

// TestVoteOncePerTerm covers SPEC 3.3: the first vote in a term is granted
// and persisted; a different candidate in the same term is rejected even
// with an equally up-to-date log.
func TestVoteOncePerTerm(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	h2 := c.host(2)
	// Node 2 grants node 1's vote request in term 3.
	if err := h2.node.Step(Message{Type: MsgVote, From: 1, To: 2, Term: 3, LogTerm: 0, Index: 0}); err != nil {
		t.Fatalf("step vote from 1: %v", err)
	}
	h2.pump()
	// Same term, different candidate: rejected.
	if err := h2.node.Step(Message{Type: MsgVote, From: 3, To: 2, Term: 3, LogTerm: 0, Index: 0}); err != nil {
		t.Fatalf("step vote from 3: %v", err)
	}
	h2.pump()
	if !hasRejectResp(c, 2, 3) {
		t.Fatal("second candidate in the same term was not rejected")
	}
	// The granted vote must have been persisted before anything else is
	// served from it.
	if h2.storage.hs.Term != 3 || h2.storage.hs.Vote != 1 {
		t.Fatalf("durable hard state = %+v, want term 3 vote 1", h2.storage.hs)
	}
}

// TestVoteRequiresUpToDateLog covers Raft §5.4.1: a candidate whose last log
// entry is behind ours is refused, an equal-or-newer one is granted.
func TestVoteRequiresUpToDateLog(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	if err := c.host(leader).node.Propose([]byte("a")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.tickAll(3) // replicate everywhere so every node's log holds entry 1
	if len(c.host(1).appliedData()) != 1 {
		t.Fatal("entry not committed on node 1")
	}
	// Node 2 now has a log with one entry; a candidate with an empty log is
	// rejected regardless of term.
	h2 := c.host(2)
	if err := h2.node.Step(Message{Type: MsgVote, From: 3, To: 2, Term: h2.node.Status().Term + 1, LogTerm: 0, Index: 0}); err != nil {
		t.Fatalf("step vote: %v", err)
	}
	h2.pump()
	if !hasRejectResp(c, 2, 3) {
		t.Fatal("candidate with a shorter log was not rejected")
	}
	// A candidate at least as up to date is granted (vote resets on term
	// bump). The candidate mirrors node 2's real last entry: with randomized
	// election timeouts the winning term is not always 1, so the committed
	// entry's term must be read from the log, not assumed.
	vt := h2.node.Status().Term + 1
	candTerm := h2.node.raftLog.lastTerm()
	candIndex := h2.node.raftLog.lastIndex()
	if err := h2.node.Step(Message{Type: MsgVote, From: 3, To: 2, Term: vt, LogTerm: candTerm, Index: candIndex}); err != nil {
		t.Fatalf("step vote: %v", err)
	}
	h2.pump()
	if !granted(c, 2, 3, vt) {
		t.Fatal("candidate with an equal log was rejected")
	}
}

// hasRejectResp reports whether a rejecting MsgVoteResp was delivered from
// voter to candidate.
func hasRejectResp(c *testCluster, voter, candidate uint64) bool {
	for _, m := range c.inbox[candidate] {
		if m.Type == MsgVoteResp && m.From == voter && m.Reject {
			return true
		}
	}
	return false
}

// granted reports whether a granting MsgVoteResp of the given term was
// delivered from voter to candidate.
func granted(c *testCluster, voter, candidate uint64, term uint64) bool {
	for _, m := range c.inbox[candidate] {
		if m.Type == MsgVoteResp && m.From == voter && !m.Reject && m.Term == term {
			return true
		}
	}
	return false
}
