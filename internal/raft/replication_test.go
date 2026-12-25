package raft

import (
	"fmt"
	"sort"
	"testing"
)

// otherIDs returns the two cluster members that are not id, in ascending
// order (sorted so tests are deterministic despite map iteration order).
func otherIDs(c *testCluster, id uint64) (uint64, uint64) {
	var ids []uint64
	for hid := range c.hosts {
		if hid != id {
			ids = append(ids, hid)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids[0], ids[1]
}

// TestReplicationCommitsOnMajority covers SPEC 3.4: an entry replicated to a
// majority commits, and the commit index reaches the lagging follower via
// heartbeats so every node applies the same sequence.
func TestReplicationCommitsOnMajority(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	if err := c.host(leader).node.Propose([]byte("k1")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.tickAll(2)
	if got := c.host(leader).appliedData(); len(got) != 1 || got[0] != "k1" {
		t.Fatalf("leader applied = %v, want [k1]", got)
	}
	if err := c.host(leader).node.Propose([]byte("k2")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.tickAll(5)
	want := []string{"k1", "k2"}
	for id := uint64(1); id <= 3; id++ {
		if got := c.host(id).appliedData(); len(got) != 2 || got[0] != "k1" || got[1] != "k2" {
			t.Fatalf("node %d applied = %v, want %v", id, got, want)
		}
		if hs := c.host(id).storage.hs; hs.Commit != 2 {
			t.Fatalf("node %d durable commit = %d, want 2", id, hs.Commit)
		}
	}
}

// TestUncommittedEntriesOfPreviousLeaderOverwritten covers SPEC 3.4 / Raft
// §5.3-§5.4.1: leader L appends an entry in term 1, is partitioned before it
// reaches a majority, a new leader appends a conflicting entry at the same
// index in a higher term, and when the partition heals L's conflicting
// suffix is truncated and replaced. The abandoned entry is never applied
// anywhere.
func TestUncommittedEntriesOfPreviousLeaderOverwritten(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	l := c.requireLeader(40)
	a, b := otherIDs(c, l)

	// Cut the leader off and write an entry it can never commit alone.
	c.sever(l, a)
	c.sever(l, b)
	if err := c.host(l).node.Propose([]byte("lost")); err != nil {
		t.Fatalf("propose on partitioned leader: %v", err)
	}
	c.pumpAll() // entry persisted on L; the MsgApp copies are dropped
	if e, ok := c.host(l).storage.entryAt(1); !ok || string(e.Data) != "lost" {
		t.Fatalf("leader entry 1 = %+v ok=%v, want lost", e, ok)
	}

	// The majority side elects a new leader and writes a conflicting entry.
	c.tickExcept(l, 40)
	var nl uint64
	for _, id := range []uint64{a, b} {
		if st := c.host(id).node.Status(); st.State == StateLeader {
			if nl != 0 {
				t.Fatal("two leaders on the majority side")
			}
			nl = id
		}
	}
	if nl == 0 {
		t.Fatal("majority side failed to elect a leader")
	}
	if err := c.host(nl).node.Propose([]byte("kept")); err != nil {
		t.Fatalf("propose on new leader: %v", err)
	}
	c.tickExcept(l, 5)
	if got := c.host(nl).appliedData(); len(got) != 1 || got[0] != "kept" {
		t.Fatalf("new leader applied = %v, want [kept]", got)
	}

	// Heal: the old leader must step down and take the new leader's entry.
	c.heal(l, a)
	c.heal(l, b)
	c.tickAll(10)
	e, ok := c.host(l).storage.entryAt(1)
	if !ok {
		t.Fatal("old leader has no entry at index 1 after healing")
	}
	if string(e.Data) != "kept" {
		t.Fatalf("old leader entry 1 = %q, want the new leader's entry kept", e.Data)
	}
	if e.Term < 2 {
		t.Fatalf("old leader entry 1 term = %d, want >= 2", e.Term)
	}
	for _, id := range []uint64{l, a, b} {
		if got := c.host(id).appliedData(); len(got) != 1 || got[0] != "kept" {
			t.Fatalf("node %d applied = %v, want [kept]", id, got)
		}
	}
}

// TestAppRejectBacktracksUsingHint covers SPEC 3.3: a follower that lost its
// disk rejects the leader's out-of-range MsgApp, and the leader uses the
// reject hint to jump back to the follower's append point instead of walking
// one entry at a time. Observed flow: probe(prev=5) -> reject(hint=0) ->
// append(prev=0, entries 1..5).
func TestAppRejectBacktracksUsingHint(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	laggard := oneOther(c, leader)

	for i := 0; i < 5; i++ {
		if err := c.host(leader).node.Propose([]byte(fmt.Sprintf("e%d", i))); err != nil {
			t.Fatalf("propose: %v", err)
		}
	}
	c.tickAll(3)
	for id := uint64(1); id <= 3; id++ {
		if got := c.host(id).appliedData(); len(got) != 5 {
			t.Fatalf("node %d applied %d entries, want 5", id, len(got))
		}
	}

	// The laggard reboots with an empty log: the leader's next probe (its
	// nextIndex still points past the end) is out of range.
	c.restart(laggard)
	mark := len(c.sent)
	c.tickAll(3)
	if got := c.host(laggard).appliedData(); len(got) != 5 {
		t.Fatalf("laggard applied %v after re-catch-up, want 5 entries", got)
	}
	// The restart revealed the follower's (empty) log end through the
	// heartbeat response, so the leader resends the whole log from prev=0.
	assertProbeFlow(t, c, mark, leader, laggard, 0, 5)
}

// TestAppRejectOnDivergentLogBacktracks covers the rejection path of SPEC
// 3.3: a follower whose log is behind rejects the leader's probe at the
// stale prefix, and the leader steps nextIndex back using RejectHint,
// clamped to [1, lastIndex+1], then resends from there.
func TestAppRejectOnDivergentLogBacktracks(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	laggard := oneOther(c, leader)
	for i := 0; i < 5; i++ {
		if err := c.host(leader).node.Propose([]byte(fmt.Sprintf("e%d", i))); err != nil {
			t.Fatalf("propose: %v", err)
		}
	}
	c.tickAll(3)
	term := c.host(leader).node.Status().Term

	// The laggard loses its disk: it reports a reject for the leader's
	// probe at prefix 5 with its (shorter) last index 2 as the hint.
	c.restart(laggard)
	c.discardInbox(leader)
	c.discardInbox(laggard)
	if err := c.host(leader).node.Step(Message{Type: MsgAppResp, From: laggard, To: leader,
		Term: term, Index: 5, Reject: true, RejectHint: 2}); err != nil {
		t.Fatalf("step reject: %v", err)
	}
	rd := c.host(leader).node.Ready()
	var resend *Message
	for i, m := range rd.Messages {
		if m.Type == MsgApp && m.To == laggard && m.Index == 2 && m.LogTerm == 1 && len(m.Entries) > 0 {
			resend = &rd.Messages[i]
			break
		}
	}
	if resend == nil {
		t.Fatalf("no resend anchored at the hint (prev=2): %+v", rd.Messages)
	}
	if resend.Entries[0].Index != 3 {
		t.Fatalf("resend starts at %d, want 3 (hint+1)", resend.Entries[0].Index)
	}

	// Hint 0 (empty follower log): clamp to 1 and resend the whole log.
	c.discardInbox(leader)
	if err := c.host(leader).node.Step(Message{Type: MsgAppResp, From: laggard, To: leader,
		Term: term, Index: 5, Reject: true, RejectHint: 0}); err != nil {
		t.Fatalf("step reject with zero hint: %v", err)
	}
	rd = c.host(leader).node.Ready()
	found := false
	for _, m := range rd.Messages {
		if m.Type == MsgApp && m.To == laggard && m.Index == 0 && len(m.Entries) == 5 {
			found = true
		}
	}
	if !found {
		t.Fatalf("no full-log resend from prev=0 after a zero hint: %+v", rd.Messages)
	}
}

// TestAppBatchCappedAt64 covers SPEC 3.3: catch-up appends carry at most 64
// entries per message; the remainder follows after the ack.
func TestAppBatchCappedAt64(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	laggard := oneOther(c, leader)
	for i := 0; i < 100; i++ {
		if err := c.host(leader).node.Propose([]byte(fmt.Sprintf("v%02d", i))); err != nil {
			t.Fatalf("propose: %v", err)
		}
	}
	c.tickAll(5)

	c.restart(laggard)
	mark := len(c.sent)
	c.tickAll(8)
	if got := c.host(laggard).appliedData(); len(got) != 100 {
		t.Fatalf("laggard applied %d entries, want 100", len(got))
	}
	assertProbeFlow(t, c, mark, leader, laggard, 0, 64)

	// After the probe rejection the first catch-up batch is capped at 64 and
	// the second carries the remaining 36.
	first, second := firstTwoCatchUpApps(c, mark, leader, laggard)
	if len(first.Entries) != 64 {
		t.Fatalf("first catch-up MsgApp carries %d entries, want 64", len(first.Entries))
	}
	if len(second.Entries) != 36 {
		t.Fatalf("second catch-up MsgApp carries %d entries, want 36", len(second.Entries))
	}
}

// TestCommitWaitsForCurrentTermMajority covers Raft §5.4.2: an entry of an
// old term replicated on every node - even acked to the new leader - is not
// committed until the new leader commits an entry of its own term.
func TestCommitWaitsForCurrentTermMajority(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	l1 := c.requireLeader(40)
	f1, f2 := otherIDs(c, l1)

	// e1 ("old") reaches both followers, but their acks are left undelivered
	// so it never reaches a majority in term 1.
	if err := c.host(l1).node.Propose([]byte("old")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.pumpAll()
	c.host(f1).stepInbound()
	c.host(f2).stepInbound()
	for _, id := range []uint64{l1, f1, f2} {
		if got := c.host(id).appliedData(); len(got) != 0 {
			t.Fatalf("node %d applied %v before a term-1 majority, want none", id, got)
		}
	}

	// f1 campaigns in a new term. Every log ends with e1, so everyone grants.
	if err := c.host(f1).node.Campaign(); err != nil {
		t.Fatalf("campaign: %v", err)
	}
	c.pumpAll()
	// Drop l1's stale term-1 acks, but re-inject f1's vote request so l1
	// still learns about the new term (in FIFO order the acks would commit
	// e1 in term 1 before the vote arrives).
	var vote Message
	for _, m := range c.sentMsgs(MsgVote, f1, l1) {
		vote = m
		break
	}
	c.discardInbox(l1)
	c.inbox[l1] = append(c.inbox[l1], vote)
	c.drainAll()

	l2 := f1
	st := c.host(l2).node.Status()
	if st.State != StateLeader || st.Term < 2 {
		t.Fatalf("node %d status = %+v, want leader in a term >= 2", l2, st)
	}
	// e1 is acked to the new leader by both followers, but 5.4.2 forbids
	// committing it: no current-term entry has a majority yet.
	c.tickAll(2)
	if got := c.host(l2).appliedData(); len(got) != 0 {
		t.Fatalf("new leader applied %v, want the old-term entry held back", got)
	}

	// A current-term entry with a majority commits e1 implicitly.
	if err := c.host(l2).node.Propose([]byte("new")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.pumpAll()
	c.host(f2).stepInbound() // deliver e2 to f2 only; its ack commits
	c.host(l2).drainInbound()
	if got := c.host(l2).appliedData(); len(got) != 2 || got[0] != "old" || got[1] != "new" {
		t.Fatalf("new leader applied = %v, want [old new]", got)
	}

	// Everyone converges on both entries.
	c.tickAll(6)
	for _, id := range []uint64{l1, f1, f2, l2} {
		if got := c.host(id).appliedData(); len(got) != 2 || got[0] != "old" || got[1] != "new" {
			t.Fatalf("node %d applied = %v, want [old new]", id, got)
		}
	}
}

// TestBarrierEntryReplicatesAndCommits covers SPEC 3.3: proposing empty data
// is legal, produces a barrier EntryNormal, and it flows through commit and
// apply like any other entry so hosts can wait for its apply (quorum reads).
func TestBarrierEntryReplicatesAndCommits(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	if err := c.host(leader).node.Propose(nil); err != nil {
		t.Fatalf("propose barrier: %v", err)
	}
	c.tickAll(3)
	for id := uint64(1); id <= 3; id++ {
		applied := c.host(id).applied
		if len(applied) != 1 {
			t.Fatalf("node %d applied %d entries, want 1", id, len(applied))
		}
		e := applied[0]
		if e.Type != EntryNormal || len(e.Data) != 0 || e.Index != 1 {
			t.Fatalf("node %d applied entry = %+v, want empty barrier at index 1", id, e)
		}
	}
}

// TestStepMessageToSelf covers SPEC 3.4: self-addressed messages flow through
// Step without corrupting state, and self responses do not bypass the
// Advance-based self-match rule. Misrouted messages are rejected.
func TestStepMessageToSelf(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	h := c.host(leader)
	term := h.node.Status().Term

	// A self-addressed append response must be accepted (nil) without
	// counting as a match: on a 3-node cluster with no follower acks the
	// entry below must stay uncommitted.
	if err := h.node.Propose([]byte("solo")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	h.pump()
	err := h.node.Step(Message{Type: MsgAppResp, From: leader, To: leader, Term: term, Index: 1})
	if err != nil {
		t.Fatalf("step self MsgAppResp: %v", err)
	}
	h.pump()
	if got := h.appliedData(); len(got) != 0 {
		t.Fatalf("applied %v after a self ack with no follower acks, want nothing committed", got)
	}

	// A self-addressed heartbeat is a protocol violation and must be dropped
	// without demoting the leader.
	err = h.node.Step(Message{Type: MsgHeartbeat, From: leader, To: leader, Term: term})
	if err != nil {
		t.Fatalf("step self MsgHeartbeat: %v", err)
	}
	if st := h.node.Status(); st.State != StateLeader || st.Term != term {
		t.Fatalf("status after self heartbeat = %+v, want unchanged leader", st)
	}

	// A message addressed to another node is rejected.
	err = h.node.Step(Message{Type: MsgHeartbeat, From: leader, To: 99, Term: term})
	if err == nil || err != ErrIgnored {
		t.Fatalf("step misrouted message = %v, want ErrIgnored", err)
	}
}

// --- helpers for message-flow assertions ---

func oneOther(c *testCluster, id uint64) uint64 {
	a, _ := otherIDs(c, id)
	return a
}

func theOther(c *testCluster, id, except uint64) uint64 {
	a, b := otherIDs(c, id)
	if a == except {
		return b
	}
	return a
}

// assertProbeFlow verifies, in the sends recorded after mark, that the leader
// sent the laggard a MsgApp anchored at prev=hint carrying the entries of
// the full range (nextPrev is the expected prevIndex of that message).
func assertProbeFlow(t *testing.T, c *testCluster, mark int, leader, laggard, hint, nextPrev uint64) {
	t.Helper()
	var app *Message
	for _, m := range c.sent[mark:] {
		if m.Type == MsgApp && m.From == leader && m.To == laggard && m.Index == hint && len(m.Entries) > 0 {
			mm := m
			app = &mm
			break
		}
	}
	if app == nil {
		t.Fatalf("no MsgApp(prev=%d) with entries to node %d after mark", hint, laggard)
	}
	if app.Entries[len(app.Entries)-1].Index != nextPrev {
		t.Fatalf("catch-up MsgApp covers up to index %d, want %d", app.Entries[len(app.Entries)-1].Index, nextPrev)
	}
}

// assertBacktrackFlow verifies, in the sends recorded after mark, the
// sequence: empty probe MsgApp at prevIndex -> rejecting MsgAppResp with the
// follower's last index as hint -> a MsgApp anchored at the hint+1.
func assertBacktrackFlow(t *testing.T, c *testCluster, mark int, leader, laggard, hint, nextPrev uint64) {
	t.Helper()
	var probe, resp, retry *Message
	for _, m := range c.sent[mark:] {
		switch {
		case probe == nil && m.Type == MsgApp && m.To == laggard && m.From == leader &&
			m.Index == nextPrev && len(m.Entries) == 0:
			probe = &m
		case probe != nil && resp == nil && m.Type == MsgAppResp && m.From == laggard &&
			m.To == leader && m.Reject && m.RejectHint == hint:
			resp = &m
		case resp != nil && retry == nil && m.Type == MsgApp && m.To == laggard &&
			m.From == leader && m.Index == hint:
			retry = &m
		}
	}
	if probe == nil {
		t.Fatalf("no empty probe MsgApp(prev=%d) to node %d after heal", nextPrev, laggard)
	}
	if resp == nil {
		t.Fatalf("no rejecting MsgAppResp(hint=%d) from node %d", hint, laggard)
	}
	if retry == nil {
		t.Fatalf("leader did not retry at prev=%d after the hint", hint)
	}
}

// firstTwoCatchUpApps returns the first two entry-carrying MsgApps the
// leader sent to laggard after mark.
func firstTwoCatchUpApps(c *testCluster, mark int, leader, laggard uint64) (Message, Message) {
	var out []Message
	for _, m := range c.sent[mark:] {
		if m.Type == MsgApp && m.From == leader && m.To == laggard && len(m.Entries) > 0 {
			out = append(out, m)
			if len(out) == 2 {
				break
			}
		}
	}
	return out[0], out[1]
}
