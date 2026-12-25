package raft

import "testing"

// TestMsgAppBundleByteCapped verifies a catch-up batch of large entries is
// trimmed to the byte budget so no MsgApp can exceed the transport's 16 MiB
// decode limit (review blocker: oversized batches stalled follower catch-up
// forever). At least one entry always ships.
func TestMsgAppBundleByteCapped(t *testing.T) {
	c := newTestCluster(t, 1, 2, 3)
	leader := c.requireLeader(40)
	h := c.host(leader)
	big := make([]byte, 300<<10) // 300 KiB x 40 = 12 MiB: over the budget in one batch
	for i := 0; i < 40; i++ {
		if err := h.node.Propose(big); err != nil {
			t.Fatalf("propose: %v", err)
		}
		h.pump()
	}
	// Deliver a stale-term MsgApp to a follower so the leader re-sends a
	// full catch-up batch to it (heartbeats alone would probe empty).
	lag := otherFollower(c, leader)
	hl := c.host(lag)
	if err := hl.node.Step(Message{Type: MsgAppResp, Term: h.node.Status().Term, From: leader, To: lag, Index: 0, Reject: true, RejectHint: 1}); err != nil {
		t.Fatalf("step reject: %v", err)
	}
	hl.pump()
	mark := len(c.sent)
	if err := c.host(leader).node.Step(Message{Type: MsgHeartbeatResp, Term: h.node.Status().Term, From: lag, To: leader}); err != nil {
		t.Fatalf("step heartbeat resp: %v", err)
	}
	c.host(leader).pump()

	worst, n := 0, 0
	for _, m := range c.sent[mark:] {
		if m.Type != MsgApp || m.To != lag || len(m.Entries) < 2 {
			continue
		}
		n++
		total := 0
		for _, e := range m.Entries {
			total += len(e.Data)
		}
		if total > worst {
			worst = total
		}
	}
	if n == 0 {
		t.Fatal("no multi-entry MsgApp observed to exercise the byte cap")
	}
	if worst > maxMsgAppBytes {
		t.Fatalf("MsgApp carried %d entry bytes, want <= %d", worst, maxMsgAppBytes)
	}
}

// otherFollower returns a cluster member that is neither id.
func otherFollower(c *testCluster, id uint64) uint64 {
	for hid := range c.hosts {
		if hid != id {
			return hid
		}
	}
	return 0
}
