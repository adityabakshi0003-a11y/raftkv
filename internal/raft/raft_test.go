package raft

import (
	"fmt"
	"sort"
	"testing"
)

// ---------------------------------------------------------------------------
// In-memory Storage implementation (raft.Storage) for tests.
// ---------------------------------------------------------------------------

// testStorage is an in-memory Storage whose fields double as a durable image
// that a "restarted" node can replay from.
type testStorage struct {
	hs      HardState
	snap    Snapshot
	entries []Entry
}

func newTestStorage() *testStorage { return &testStorage{} }

func (s *testStorage) InitialState() (HardState, Snapshot, []Entry, error) {
	ents := make([]Entry, len(s.entries))
	copy(ents, s.entries)
	return s.hs, s.snap, ents, nil
}

func (s *testStorage) SaveHardState(hs HardState) error {
	s.hs = hs
	return nil
}

func (s *testStorage) AppendEntries(ents []Entry) error {
	if len(ents) == 0 {
		return nil
	}
	first := ents[0].Index
	kept := make([]Entry, 0, len(s.entries)+len(ents))
	for _, e := range s.entries {
		if e.Index < first {
			kept = append(kept, e)
		}
	}
	s.entries = append(kept, ents...)
	return nil
}

func (s *testStorage) Compact(index uint64) error {
	kept := make([]Entry, 0, len(s.entries))
	for _, e := range s.entries {
		if e.Index > index {
			kept = append(kept, e)
		}
	}
	s.entries = kept
	return nil
}

func (s *testStorage) SaveSnapshot(snap Snapshot) error {
	s.snap = snap
	return nil
}

func (s *testStorage) LatestSnapshot() (Snapshot, bool, error) {
	if s.snap.Index == 0 {
		return Snapshot{}, false, nil
	}
	return s.snap, true, nil
}

func (s *testStorage) LastIndex() uint64 {
	if len(s.entries) > 0 {
		return s.entries[len(s.entries)-1].Index
	}
	return s.snap.Index
}

func (s *testStorage) FirstIndex() uint64 {
	if s.snap.Index > 0 {
		return s.snap.Index + 1
	}
	if len(s.entries) > 0 {
		return s.entries[0].Index
	}
	return 1
}

// durableEntries returns a copy of the retained durable entries (for assertions).
func (s *testStorage) durableEntries() []Entry {
	out := make([]Entry, len(s.entries))
	copy(out, s.entries)
	return out
}

// entryAt returns the durable entry at index, or ok=false when absent.
func (s *testStorage) entryAt(index uint64) (Entry, bool) {
	for _, e := range s.entries {
		if e.Index == index {
			return e, true
		}
	}
	return Entry{}, false
}

// ---------------------------------------------------------------------------
// In-memory transport (raft.Transport) with per-peer queues and partitions.
// ---------------------------------------------------------------------------

// testCluster wires a set of testHosts together over in-memory queues.
// Delivery is fully test-controlled: nothing reaches a node until the test
// calls stepInbound / drainInbound on it, and sever() simulates a network
// partition by silently dropping messages in both directions.
type testCluster struct {
	t       *testing.T
	hosts   map[uint64]*testHost
	inbox   map[uint64][]Message
	cut     map[[2]uint64]bool // severed peer pairs, both directions
	sent    []Message          // every send, including dropped ones
	dropped []Message          // sends removed by a partition
}

type testTransport struct {
	c  *testCluster
	id uint64
}

func (tt *testTransport) Send(m Message) error {
	tt.c.sent = append(tt.c.sent, m)
	pair := [2]uint64{m.From, m.To}
	if pair[0] > pair[1] {
		pair = [2]uint64{m.To, m.From}
	}
	if tt.c.cut[pair] {
		tt.c.dropped = append(tt.c.dropped, m)
		return nil
	}
	tt.c.inbox[m.To] = append(tt.c.inbox[m.To], m)
	return nil
}

// newTestCluster builds a cluster of the given peer IDs with deterministic
// tick settings: election timeouts in [10, 20) ticks, heartbeat every tick.
func newTestCluster(t *testing.T, ids ...uint64) *testCluster {
	t.Helper()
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

func (c *testCluster) host(id uint64) *testHost {
	h, ok := c.hosts[id]
	if !ok {
		c.t.Fatalf("no test host for node %d", id)
	}
	return h
}

func (c *testCluster) sever(a, b uint64) {
	c.cut[[2]uint64{a, b}] = true
	c.cut[[2]uint64{b, a}] = true
}

func (c *testCluster) heal(a, b uint64) {
	delete(c.cut, [2]uint64{a, b})
	delete(c.cut, [2]uint64{b, a})
}

func (c *testCluster) tickAll(k int) {
	for i := 0; i < k; i++ {
		for _, h := range c.hosts {
			h.node.Tick()
		}
		c.pumpAll()
		c.drainAll()
	}
}

// tickExcept ticks every node except exclude (used to keep a partitioned
// node's election timer frozen so it does not start its own campaign).
func (c *testCluster) tickExcept(exclude uint64, k int) {
	for i := 0; i < k; i++ {
		for _, h := range c.hosts {
			if h.id != exclude {
				h.node.Tick()
			}
		}
		c.pumpAll()
		c.drainAll()
	}
}

func (c *testCluster) pumpAll() {
	for _, h := range c.hosts {
		h.pump()
	}
}

// drainAll delivers every queued message (in queue order per node), pumping
// Ready work as it goes, until all inboxes are empty.
func (c *testCluster) drainAll() {
	for round := 0; round < 10000; round++ {
		busy := false
		for _, h := range c.hosts {
			for h.stepInbound() {
				busy = true
			}
		}
		if !busy {
			return
		}
	}
	c.t.Fatal("test cluster failed to drain inboxes")
}

// discardInbox drops every queued message for id, simulating total loss of
// the in-flight traffic towards that node.
func (c *testCluster) discardInbox(id uint64) {
	c.inbox[id] = nil
}

// restart simulates a node rebooting with a fresh disk: its Storage is
// replaced and a new Node built from it, while the host stays in the
// cluster. The node re-enters as a follower with an empty log; its
// previously applied entries are gone with the disk.
func (c *testCluster) restart(id uint64) {
	h := c.host(id)
	st := newTestStorage()
	h.storage = st
	h.node = NewNode(Config{
		ID:             id,
		Peers:          h.peers,
		ElectionTicks:  10,
		HeartbeatTicks: 1,
		Storage:        st,
		Transport:      h.transport,
	})
	h.applied = nil
	h.restored = 0
	c.inbox[id] = nil
}

// leaders returns the sorted IDs of all nodes currently reporting leader.
func (c *testCluster) leaders() []uint64 {
	var ids []uint64
	for _, h := range c.hosts {
		if st := h.node.Status(); st.State == StateLeader {
			ids = append(ids, st.ID)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// requireLeader fails the test unless exactly one leader exists in the
// cluster after maxTicks ticks.
func (c *testCluster) requireLeader(maxTicks int) uint64 {
	c.t.Helper()
	for i := 0; i < maxTicks; i++ {
		c.tickAll(1)
		if ids := c.leaders(); len(ids) == 1 {
			return ids[0]
		}
	}
	c.t.Fatalf("no unique leader after %d ticks; leaders=%v", maxTicks, c.leaders())
	return 0
}

// ---------------------------------------------------------------------------
// testHost: a miniature host loop implementing the SPEC §3.2 contract.
// ---------------------------------------------------------------------------

// testHost drives one Node the way internal/server will: it drains Ready
// batches (restore snapshot, persist hard state and entries, send messages,
// apply committed entries) and calls Advance, without any wall-clock waits.
type testHost struct {
	t         *testing.T
	cluster   *testCluster
	id        uint64
	node      *Node
	storage   *testStorage
	transport *testTransport
	peers     []uint64
	applied   []Entry // entries applied to the test state machine, in order
	restored  int     // number of snapshot restores performed
}

// pump drains the node until Ready reports no pending work. Bounded so a
// protocol livelock fails the test instead of hanging it.
func (h *testHost) pump() {
	for i := 0; i < 10000; i++ {
		rd := h.node.Ready()
		if rd.empty() {
			return
		}
		h.process(rd)
	}
	h.t.Fatalf("node %d: Ready did not settle", h.id)
}

// process executes the host-loop contract for one Ready batch.
func (h *testHost) process(rd Ready) {
	h.t.Helper()
	if !rd.Snapshot.IsZero() {
		h.restored++
		if err := h.storage.SaveSnapshot(rd.Snapshot); err != nil {
			h.t.Fatalf("node %d: save snapshot: %v", h.id, err)
		}
		if err := h.storage.Compact(rd.Snapshot.Index); err != nil {
			h.t.Fatalf("node %d: compact: %v", h.id, err)
		}
		h.node.Compacted(rd.Snapshot.Index)
	}
	if !rd.HardState.IsZero() {
		if err := h.storage.SaveHardState(rd.HardState); err != nil {
			h.t.Fatalf("node %d: save hard state: %v", h.id, err)
		}
	}
	if len(rd.Entries) > 0 {
		if err := h.storage.AppendEntries(rd.Entries); err != nil {
			h.t.Fatalf("node %d: append entries: %v", h.id, err)
		}
	}
	// Messages leave only after the entries and hard state above are durable.
	for _, m := range rd.Messages {
		if err := h.transport.Send(m); err != nil {
			h.t.Fatalf("node %d: send %v: %v", h.id, m.Type, err)
		}
	}
	for _, e := range rd.CommittedEntries {
		h.applied = append(h.applied, e)
	}
	h.node.Advance()
}

// stepInbound delivers one queued message to the node and pumps. It reports
// whether a message was available. ErrIgnored is tolerated: a queued message
// can legitimately become stale while it waits in the inbox.
func (h *testHost) stepInbound() bool {
	q := h.cluster.inbox[h.id]
	if len(q) == 0 {
		return false
	}
	m := q[0]
	h.cluster.inbox[h.id] = q[1:]
	if err := h.node.Step(m); err != nil && err != ErrIgnored {
		h.t.Fatalf("node %d: step %v from %d: %v", h.id, m.Type, m.From, err)
	}
	h.pump()
	return true
}

func (h *testHost) drainInbound() {
	for h.stepInbound() {
	}
}

// tick advances only this node's logical clock (without delivering other
// nodes' traffic) and pumps its Ready.
func (h *testHost) tick(k int) {
	for i := 0; i < k; i++ {
		h.node.Tick()
		h.pump()
	}
}

// appliedData returns the Data payloads of applied non-barrier entries.
func (h *testHost) appliedData() []string {
	out := make([]string, 0, len(h.applied))
	for _, e := range h.applied {
		if len(e.Data) > 0 {
			out = append(out, string(e.Data))
		}
	}
	return out
}

// compactAt simulates the host's automatic snapshot: build a snapshot image
// covering idx, save it durably, compact the WAL up to idx, then inform the
// node via Compacted. Requires idx to be applied and present in Storage.
func (h *testHost) compactAt(idx uint64) {
	h.t.Helper()
	e, ok := h.storage.entryAt(idx)
	if !ok {
		h.t.Fatalf("node %d: compactAt(%d): entry not durable", h.id, idx)
	}
	snap := Snapshot{Index: idx, Term: e.Term, Data: []byte(fmt.Sprintf("snap-%d", idx))}
	if err := h.storage.SaveSnapshot(snap); err != nil {
		h.t.Fatalf("node %d: save snapshot: %v", h.id, err)
	}
	if err := h.storage.Compact(idx); err != nil {
		h.t.Fatalf("node %d: compact: %v", h.id, err)
	}
	h.node.Compacted(idx)
}

// sentMsgs returns every message of the given type the cluster recorded,
// optionally filtered by sender and receiver (0 = wildcard).
func (c *testCluster) sentMsgs(typ MessageType, from, to uint64) []Message {
	var out []Message
	for _, m := range c.sent {
		if m.Type != typ {
			continue
		}
		if from != 0 && m.From != from {
			continue
		}
		if to != 0 && m.To != to {
			continue
		}
		out = append(out, m)
	}
	return out
}
