package raft

// Benchmarks for the consensus core. They reuse the testStorage /
// testTransport / testCluster helpers from raft_test.go and drive everything
// with logical ticks: no wall-clock time, no sleeps, no real network, so
// they measure pure core throughput and remain meaningful under -benchtime
// 10x in CI.

import (
	"fmt"
	"testing"
)

// newBenchCluster builds a test cluster whose nodes use the same tick
// settings as the unit tests (election timeout in [10,20) ticks, heartbeat
// every tick). b.Fatalf is used so a setup failure aborts only the bench.
func newBenchCluster(b *testing.B, ids ...uint64) *testCluster {
	b.Helper()
	t := &testing.T{}
	c := &testCluster{
		t:     t,
		hosts: make(map[uint64]*testHost, len(ids)),
		inbox: make(map[uint64][]Message, len(ids)),
		cut:   make(map[[2]uint64]bool),
	}
	for _, id := range ids {
		st := newTestStorage()
		tr := &testTransport{c: c, id: id}
		peers := make([]uint64, len(ids))
		copy(peers, ids)
		node := NewNode(Config{
			ID:             id,
			Peers:          peers,
			ElectionTicks:  10,
			HeartbeatTicks: 1,
			Storage:        st,
			Transport:      tr,
		})
		c.hosts[id] = &testHost{t: t, cluster: c, id: id, node: node, storage: st, transport: tr, peers: peers}
	}
	return c
}

// benchPropose builds payload data of n bytes.
func benchProposeData(i int) []byte {
	return []byte(fmt.Sprintf("bench-entry-%08d", i))
}

// BenchmarkProposeCommit measures the single-node fast path: propose one
// entry, drain the Ready (hard state + entries + committed), Advance, repeat.
// It is the closest analogue of what a single-node raftkv server does per
// client write, minus the WAL fsync.
func BenchmarkProposeCommit(b *testing.B) {
	c := newBenchCluster(b, 1)
	h := c.host(1)
	if err := h.node.Campaign(); err != nil {
		b.Fatalf("campaign: %v", err)
	}
	h.pump()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := h.node.Propose(benchProposeData(i)); err != nil {
			b.Fatalf("propose %d: %v", i, err)
		}
		// Drive the full Ready/Advance cycle like the host loop does.
		for j := 0; j < 100; j++ {
			rd := h.node.Ready()
			if rd.empty() {
				break
			}
			if err := h.storage.AppendEntries(rd.Entries); err != nil {
				b.Fatalf("append: %v", err)
			}
			if err := h.storage.SaveHardState(rd.HardState); err != nil {
				b.Fatalf("save hard state: %v", err)
			}
			h.node.Advance()
		}
	}
	b.StopTimer()
}

// BenchmarkProposeCommitBatch3Node measures a 3-node cluster where the
// leader proposes entries in batches of 64 and the cluster runs to full
// commit (vote traffic, replication, acks) per batch, all through logical
// ticks. This is the consensus overhead per 64 client writes.
func BenchmarkProposeCommitBatch3Node(b *testing.B) {
	c := newBenchCluster(b, 1, 2, 3)
	leader := 0
	for i := 0; i < 200; i++ {
		c.tickAll(1)
		if ids := c.leaders(); len(ids) == 1 {
			leader = int(ids[0])
			break
		}
	}
	h := c.host(uint64(leader))
	if h.node.Status().State != StateLeader {
		b.Fatalf("no leader elected")
	}

	const batch = 64

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		for j := 0; j < batch; j++ {
			if err := h.node.Propose(benchProposeData(j)); err != nil {
				b.Fatalf("propose %d: %v", j, err)
			}
		}
		// Drain to full commit: leader appends, followers ack, commit lands.
		for round := 0; round < 1000; round++ {
			c.pumpAll()
			c.drainAll()
			if len(h.applied) >= (i+1)*batch {
				break
			}
		}
		if len(h.applied) < (i+1)*batch {
			b.Fatalf("batch %d did not commit: applied %d", i, len(h.applied))
		}
	}
	b.StopTimer()
}

// BenchmarkStepMsgApp measures pure inbound Step throughput on a follower
// node with a growing log: batches of 64-entry MsgApp messages are built by
// a leader and handed to the follower through Step + Ready/Advance, without
// any election or heartbeat traffic in the loop.
func BenchmarkStepMsgApp(b *testing.B) {
	c := newBenchCluster(b, 1, 2)
	leader := c.host(1)
	follower := c.host(2)

	// Elect node 1 quickly via Campaign (single peer votes in).
	if err := leader.node.Campaign(); err != nil {
		b.Fatalf("campaign: %v", err)
	}
	c.pumpAll()
	c.drainAll()
	if leader.node.Status().State != StateLeader {
		b.Fatalf("node 1 not leader after campaign")
	}

	b.ReportAllocs()
	b.ResetTimer()
	const perMsg = 64
	for i := 0; i < b.N; i++ {
		// Build one 64-entry MsgApp addressed to the follower.
		base := uint64(i)*perMsg + 1
		ents := make([]Entry, perMsg)
		for j := range ents {
			ents[j] = Entry{
				Index: base + uint64(j), Term: 1, Type: EntryNormal,
				Data: benchProposeData(j),
			}
		}
		msg := Message{
			Type: MsgApp, From: 1, To: 2, Term: 1,
			LogTerm: 0, Index: base - 1, Commit: base - 1, Entries: ents,
		}
		if err := follower.node.Step(msg); err != nil {
			b.Fatalf("step: %v", err)
		}
		// Follower persists and acks through its Ready.
		for j := 0; j < 10; j++ {
			rd := follower.node.Ready()
			if rd.empty() {
				break
			}
			if err := follower.storage.AppendEntries(rd.Entries); err != nil {
				b.Fatalf("append: %v", err)
			}
			for _, m := range rd.Messages {
				_ = m // ack not looped back: measurement is Step cost only
			}
			follower.node.Advance()
		}
	}
	b.StopTimer()
}

// BenchmarkReady measures the Ready/Advance cycle cost on a leader holding
// a 1000-entry log: each iteration proposes one entry and drains exactly one
// Ready batch, the way the server host loop consumes the node.
func BenchmarkReady(b *testing.B) {
	c := newBenchCluster(b, 1)
	h := c.host(1)
	if err := h.node.Campaign(); err != nil {
		b.Fatalf("campaign: %v", err)
	}
	h.pump()

	// Grow the log to 1000 committed entries first.
	for i := 0; i < 1000; i++ {
		if err := h.node.Propose(benchProposeData(i)); err != nil {
			b.Fatalf("propose %d: %v", i, err)
		}
	}
	for j := 0; j < 1000; j++ {
		rd := h.node.Ready()
		if rd.empty() {
			break
		}
		if err := h.storage.AppendEntries(rd.Entries); err != nil {
			b.Fatalf("append: %v", err)
		}
		if err := h.storage.SaveHardState(rd.HardState); err != nil {
			b.Fatalf("save hard state: %v", err)
		}
		h.node.Advance()
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := h.node.Propose(benchProposeData(i)); err != nil {
			b.Fatalf("propose: %v", err)
		}
		rd := h.node.Ready()
		if err := h.storage.AppendEntries(rd.Entries); err != nil {
			b.Fatalf("append: %v", err)
		}
		if err := h.storage.SaveHardState(rd.HardState); err != nil {
			b.Fatalf("save hard state: %v", err)
		}
		h.node.Advance()
	}
	b.StopTimer()
}
