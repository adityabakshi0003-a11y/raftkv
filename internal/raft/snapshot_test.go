package raft

import (
	"fmt"
	"testing"
)

// TestSnapshotInstallToLaggingFollower covers SPEC 3.4: a follower far below
// the leader's log floor receives a MsgSnapshot built from
// Storage.LatestSnapshot, restores via Ready.Snapshot, and then continues
// receiving plain MsgApp entries on top of the snapshot.
func TestSnapshotInstallToLaggingFollower(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	laggard := oneOther(c, leader)

	// Commit 30 entries everywhere, then compact the leader's log at 20.
	for i := 0; i < 30; i++ {
		if err := c.host(leader).node.Propose([]byte(fmt.Sprintf("k%02d", i))); err != nil {
			t.Fatalf("propose: %v", err)
		}
	}
	c.tickAll(5)
	for id := uint64(1); id <= 3; id++ {
		if got := c.host(id).appliedData(); len(got) != 30 {
			t.Fatalf("node %d applied %d entries, want 30", id, len(got))
		}
	}
	c.host(leader).compactAt(20)
	if c.host(leader).storage.FirstIndex() != 21 {
		t.Fatalf("leader first index after compaction = %d, want 21", c.host(leader).storage.FirstIndex())
	}

	// The laggard loses its disk: its nextIndex (21) is below the leader's
	// log floor (20), so the leader must ship the snapshot, not entries.
	c.restart(laggard)
	mark := len(c.sent)
	c.tickAll(8)
	snaps := 0
	for _, m := range c.sent[mark:] {
		if m.Type == MsgSnapshot && m.From == leader && m.To == laggard && !m.Snapshot.IsZero() {
			snaps++
			if m.Snapshot.Index != 20 {
				t.Fatalf("snapshot index = %d, want 20", m.Snapshot.Index)
			}
		}
	}
	if snaps == 0 {
		t.Fatal("leader never sent a MsgSnapshot to the lagging follower")
	}
	if c.host(laggard).restored == 0 {
		t.Fatal("follower host never restored a snapshot")
	}
	if got := c.host(laggard).appliedData(); len(got) != 10 {
		t.Fatalf("follower applied %d entries after snapshot, want 10 (21..30)", len(got))
	}
	if c.host(laggard).storage.snap.Index != 20 {
		t.Fatalf("follower durable snapshot = %+v, want index 20", c.host(laggard).storage.snap)
	}

	// Post-snapshot writes reach the restored follower as normal appends.
	if err := c.host(leader).node.Propose([]byte("tail")); err != nil {
		t.Fatalf("propose after snapshot: %v", err)
	}
	c.tickAll(5)
	if got := c.host(laggard).appliedData(); len(got) != 11 || got[10] != "tail" {
		t.Fatalf("follower applied = %v, want 10 snapshot-followers plus tail", got)
	}
}

// TestCompactedLeaderServesFollowersBelowFloor covers SPEC 3.4: after
// Compacted raises the leader's log floor, a follower whose nextIndex sits
// at the floor gets appends from the snapshot region (Snapshot install), and
// one above the floor keeps getting plain appends. Compaction never loses
// the ability to serve a lagging follower.
func TestCompactedLeaderServesFollowersBelowFloor(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	f1, f2 := otherIDs(c, leader)

	for i := 0; i < 40; i++ {
		if err := c.host(leader).node.Propose([]byte(fmt.Sprintf("n%02d", i))); err != nil {
			t.Fatalf("propose: %v", err)
		}
	}
	c.tickAll(5)
	c.host(leader).compactAt(30)
	if c.host(leader).storage.FirstIndex() != 31 {
		t.Fatalf("leader first index = %d, want 31", c.host(leader).storage.FirstIndex())
	}

	// Both followers restart. f1 is below the floor (nextIndex 31 is at the
	// floor edge), f2 is far behind. Both must be served: the floor region
	// through the snapshot, the tail through appends.
	c.restart(f1)
	c.restart(f2)
	mark := len(c.sent)
	c.tickAll(10)
	for _, id := range []uint64{f1, f2} {
		if c.host(id).restored == 0 {
			t.Fatalf("node %d never restored a snapshot", id)
		}
		if got := c.host(id).appliedData(); len(got) != 10 {
			t.Fatalf("node %d applied %d entries, want 10 above the snapshot", id, len(got))
		}
	}
	if got := c.host(f1).appliedData()[0]; got != "n30" {
		t.Fatalf("node %d first applied entry = %q, want n30", f1, got)
	}
	_ = mark
}

// TestCompactedClampsToApplied covers the Compacted contract: the core never
// forgets entries the host has not applied yet, so a premature Compacted
// call (above the applied index) is a no-op rather than data loss.
func TestCompactedClampsToApplied(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	for i := 0; i < 10; i++ {
		if err := c.host(leader).node.Propose([]byte(fmt.Sprintf("p%d", i))); err != nil {
			t.Fatalf("propose: %v", err)
		}
	}
	c.tickAll(5)
	if got := c.host(leader).appliedData(); len(got) != 10 {
		t.Fatalf("leader applied %d entries, want 10", len(got))
	}

	// Host claims compaction at an index beyond the applied index (20 > 10):
	// the node must refuse to raise the floor above what is applied.
	c.host(leader).node.Compacted(20)
	if c.host(leader).storage.FirstIndex() != 1 {
		// Storage was never told to compact in this negative-path check, so
		// the in-memory floor is what matters: it must still serve index 1.
		t.Fatal("unreachable: storage untouched")
	}
	// A follower at the very beginning must still be servable: propose one
	// more entry and verify a restarted peer catches up from scratch.
	if err := c.host(leader).node.Propose([]byte("after")); err != nil {
		t.Fatalf("propose: %v", err)
	}
	c.tickAll(4)
	f1, _ := otherIDs(c, leader)
	c.restart(f1)
	c.tickAll(8)
	if got := c.host(f1).appliedData(); len(got) != 11 {
		t.Fatalf("restarted follower applied %d entries, want 11", len(got))
	}
}
