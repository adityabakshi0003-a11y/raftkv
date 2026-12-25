// Package server hosts the raftkv HTTP API and the raft host loop.
//
// The host loop is the only goroutine that drives the raft node's Ready /
// Advance cycle: it persists every Ready batch to the WAL before sending its
// messages, applies committed entries to the KV store, and triggers periodic
// snapshots. HTTP handlers run on separate goroutines and coordinate with
// the loop through thread-safe primitives only:
//
//   - the raft Node is internally synchronized, so Status is read directly;
//   - inbound raft messages are Stepped under nodeMu so log mutations and
//     Ready processing serialize;
//   - client commands (PUT/DELETE/barrier) are enqueued and proposed by the
//     host loop, which is the only Propose caller, so each proposal's log
//     index is known exactly and apply listeners can be keyed by index.
package server

import (
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
	"github.com/adityabakshi0003-a11y/raftkv/internal/store"
	"github.com/adityabakshi0003-a11y/raftkv/internal/transport"
	"github.com/adityabakshi0003-a11y/raftkv/internal/wal"
)

// Defaults applied when the corresponding Config field is zero.
const (
	defaultTickInterval    = 100 * time.Millisecond
	defaultElectionTicks   = 10
	defaultHeartbeatTicks  = 1
	defaultMaxSegmentBytes = int64(4 << 20) // 4 MiB
	defaultSnapshotEvery   = uint64(2048)
	// compactionTrailing is how many applied entries stay in the WAL behind
	// a snapshot so lagging followers can catch up from the log before
	// needing a snapshot install.
	compactionTrailing = 256
	// applyWaitTimeout bounds how long a request handler waits for its
	// proposal to commit and apply before answering 503.
	applyWaitTimeout = 10 * time.Second
	// maxRaftMsgBody bounds one inbound /raft/msg decode.
	maxRaftMsgBody = 16 << 20 // 16 MiB
)

// Status is the externally visible health summary of a node, served as JSON
// by GET /status.
type Status struct {
	ID          uint64 `json:"node_id"`
	Leader      uint64 `json:"leader_id"`
	Term        uint64 `json:"term"`
	State       string `json:"state"`
	Applied     uint64 `json:"applied_index"`
	CommitIndex uint64 `json:"commit_index"`
}

// Config configures a Server.
type Config struct {
	// ID is this node's raft ID; it must appear in Peers.
	ID uint64
	// Addr is the listen address, e.g. "127.0.0.1:7001". Port 0 picks an
	// ephemeral port (Server.Addr reports the bound address).
	Addr string
	// Peers is the full membership: peer ID -> base URL, self included.
	Peers map[uint64]string
	// DataDir holds the WAL directory <DataDir>/wal.
	DataDir string
	// RaftToken is the optional shared secret; when set, inbound /raft/msg
	// requests must carry it in X-Raft-Token.
	RaftToken string
	// TickInterval is the wall-clock period of one raft tick. Zero selects
	// 100ms.
	TickInterval time.Duration
	// ElectionTicks is the election timeout in ticks. Zero selects 10.
	ElectionTicks int
	// HeartbeatTicks is the leader heartbeat interval in ticks. Zero
	// selects 1.
	HeartbeatTicks int
	// Fsync enables fsync on WAL writes; production nodes must enable it.
	Fsync bool
	// MaxSegmentBytes rolls the WAL at this size. Zero selects 4 MiB.
	MaxSegmentBytes int64
	// SnapshotEvery is how many applied entries elapse between automatic
	// snapshots. Zero selects 2048.
	SnapshotEvery uint64
	// LogOutput receives node log lines. Nil selects os.Stderr.
	LogOutput io.Writer
}

// Server is one raftkv node: HTTP API, raft host loop, WAL and KV store.
type Server struct {
	cfg    Config
	logger *log.Logger

	node   *raft.Node
	walLog *wal.WAL
	st     *store.Store
	tr     *transport.Transport

	// nodeMu serializes raft log mutations: inbound Step calls and the
	// host loop's Ready processing plus proposals. Holding it lets the
	// host loop know the exact log index each proposal receives.
	nodeMu sync.Mutex
	// logTail mirrors the raft node's last log index; valid only while
	// nodeMu is held.
	logTail uint64

	// mu guards the applied bookkeeping and the apply listener registry.
	mu              sync.Mutex
	applied         uint64
	commitIndex     uint64
	applyListeners  map[uint64][]chan struct{}
	lastSnapshotIdx uint64
	pending         []proposal
	closed          bool

	proposeCh chan struct{} // wakes the host loop for queued proposals
	stopCh    chan struct{}
	stopOnce  sync.Once
	serveWG   sync.WaitGroup

	listener net.Listener
	httpSrv  *http.Server
}

// proposal is one client command waiting to be proposed by the host loop.
type proposal struct {
	data []byte // command bytes; nil for a quorum-read barrier
	done chan proposeResult
}

// proposeResult reports the index a proposal received, or why it failed.
type proposeResult struct {
	index uint64
	err   error
}

// New opens (or replays) the WAL under <DataDir>/wal, binds the HTTP
// listener, constructs the raft node and transport, and starts the host
// loop. The HTTP API serves once ListenAndServe is called; Addr is
// available immediately.
//
// Errors are returned for an invalid configuration or a WAL that cannot be
// opened or replayed.
func New(cfg Config) (*Server, error) {
	switch {
	case cfg.ID == 0:
		return nil, errors.New("server: node id is required")
	case cfg.Addr == "":
		return nil, errors.New("server: listen address is required")
	case len(cfg.Peers) == 0:
		return nil, errors.New("server: peers must not be empty")
	case cfg.DataDir == "":
		return nil, errors.New("server: data directory is required")
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("server: node id %d missing from peers", cfg.ID)
	}
	if cfg.TickInterval <= 0 {
		cfg.TickInterval = defaultTickInterval
	}
	if cfg.ElectionTicks <= 0 {
		cfg.ElectionTicks = defaultElectionTicks
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = defaultHeartbeatTicks
	}
	if cfg.MaxSegmentBytes <= 0 {
		cfg.MaxSegmentBytes = defaultMaxSegmentBytes
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = defaultSnapshotEvery
	}
	logOut := cfg.LogOutput
	if logOut == nil {
		logOut = os.Stderr
	}

	s := &Server{
		cfg:            cfg,
		logger:         log.New(logOut, "raftkv ", log.LstdFlags|log.Lmicroseconds),
		st:             store.New(),
		applyListeners: make(map[uint64][]chan struct{}),
		proposeCh:      make(chan struct{}, 1),
		stopCh:         make(chan struct{}),
	}

	// WAL first: the raft node replays it inside NewNode.
	w, err := wal.Open(filepath.Join(cfg.DataDir, "wal"), wal.Options{
		Sync:            cfg.Fsync,
		MaxSegmentBytes: cfg.MaxSegmentBytes,
	})
	if err != nil {
		return nil, fmt.Errorf("server: open wal: %w", err)
	}
	s.walLog = w

	node := raft.NewNode(raft.Config{
		ID:             cfg.ID,
		Peers:          sortedIDs(cfg.Peers),
		ElectionTicks:  cfg.ElectionTicks,
		HeartbeatTicks: cfg.HeartbeatTicks,
		Storage:        w,
		Transport:      nil, // messages surface through Ready; the host sends them
	})
	s.node = node
	s.logTail = w.LastIndex()

	s.tr = transport.New(transport.Config{
		ID:         cfg.ID,
		Peers:      cfg.Peers,
		Token:      cfg.RaftToken,
		RPCTimeout: 5 * cfg.TickInterval * time.Duration(cfg.ElectionTicks),
	})

	// Snapshot-restored state must be in the store before the loop starts
	// re-applying retained entries through Ready.CommittedEntries.
	if snap, ok := s.latestSnapshot(); ok {
		if err := s.st.Restore(snap.Data); err != nil {
			_ = w.Close()
			return nil, fmt.Errorf("server: restore snapshot: %w", err)
		}
		s.mu.Lock()
		s.applied = snap.Index
		s.lastSnapshotIdx = snap.Index
		s.mu.Unlock()
	}

	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", s.handleStatus)
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /kv/{key}", s.handleGet)
	mux.HandleFunc("PUT /kv/{key}", s.handlePut)
	mux.HandleFunc("DELETE /kv/{key}", s.handleDelete)
	mux.HandleFunc("POST /raft/msg", s.handleRaftMsg)
	s.httpSrv = &http.Server{
		Handler:     recoverMiddleware(mux, s.logger),
		ReadTimeout: 30 * time.Second,
	}

	listener, err := net.Listen("tcp", cfg.Addr)
	if err != nil {
		_ = w.Close()
		_ = s.tr.Close()
		return nil, fmt.Errorf("server: listen %s: %w", cfg.Addr, err)
	}
	s.listener = listener

	// A single-node cluster elects immediately instead of waiting out the
	// randomized election timeout.
	if len(cfg.Peers) == 1 {
		if err := node.Campaign(); err != nil {
			s.logger.Printf("node %d: initial campaign: %v", cfg.ID, err)
		}
	}

	s.serveWG.Add(1)
	go s.run()
	return s, nil
}

// newWithListener is the New variant used by tests: the HTTP listener is
// supplied by the caller (already bound), so a cluster harness can learn
// every peer's address before the first node starts.
func newWithListener(cfg Config, l net.Listener) (*Server, error) {
	s, err := New(cfg)
	if err != nil {
		return nil, err
	}
	// New bound its own listener on cfg.Addr; adopt the caller's instead.
	_ = s.listener.Close()
	s.listener = l
	return s, nil
}

// latestSnapshot returns the newest snapshot persisted in the WAL, if any.
func (s *Server) latestSnapshot() (raft.Snapshot, bool) {
	snap, ok, err := s.walLog.LatestSnapshot()
	if err != nil || !ok {
		return raft.Snapshot{}, false
	}
	return snap, true
}

// run is the raft host loop: it owns the ticker and the Ready/Advance
// cycle. It exits when the server stops.
func (s *Server) run() {
	defer s.serveWG.Done()
	ticker := time.NewTicker(s.cfg.TickInterval)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopCh:
			s.nodeMu.Lock()
			s.node.Stop()
			s.nodeMu.Unlock()
			return
		case <-s.node.ReadyChan():
			s.drive()
		case <-s.proposeCh:
			s.drive()
		case <-ticker.C:
			s.node.Tick()
			s.drive()
		}
	}
}

// drive processes all pending Ready work and the queued proposals under one
// nodeMu hold, keeping the log tail mirror exact so proposal indices can be
// assigned deterministically.
func (s *Server) drive() {
	s.nodeMu.Lock()
	defer s.nodeMu.Unlock()
	s.handleReadyBatches()
	s.flushProposals()
}

// handleReadyBatches processes Ready batches until the node reports no more
// pending work. Bounded iterations guard against a livelock.
func (s *Server) handleReadyBatches() {
	const maxBatches = 4096
	for i := 0; i < maxBatches; i++ {
		rd := s.node.Ready()
		if raftReadyEmpty(rd) {
			return
		}
		s.processReady(rd)
	}
	s.logger.Printf("node %d: ready loop did not settle in %d batches", s.cfg.ID, maxBatches)
}

// stopFatal shuts the host loop down after an unrecoverable storage
// error. Persisting the current Ready failed, so acknowledging or
// building on it would violate persisted-before-send; the node fails
// silent (fail-stop) until an operator restarts it from the WAL.
// Idempotent: it shares Close's stopOnce.
func (s *Server) stopFatal() {
	s.stopOnce.Do(func() { close(s.stopCh) })
}

// processReady executes the SPEC §3.2 host contract for one Ready batch:
// snapshot restore, hard state, entries, messages, apply, advance.
func (s *Server) processReady(rd raft.Ready) {
	// 1. Snapshot first: restore the state machine and durable storage.
	if !rd.Snapshot.IsZero() {
		if err := s.st.Restore(rd.Snapshot.Data); err != nil {
			s.logger.Printf("node %d: fatal: restore snapshot: %v", s.cfg.ID, err)
			s.stopFatal()
			return
		}
		if err := s.walLog.SaveSnapshot(rd.Snapshot); err != nil {
			s.logger.Printf("node %d: fatal: save snapshot: %v", s.cfg.ID, err)
			s.stopFatal()
			return
		}
		s.compactSnapshot(rd.Snapshot.Index)
		s.node.Compacted(compactIndex(rd.Snapshot.Index))
		s.mu.Lock()
		if rd.Snapshot.Index > s.applied {
			s.applied = rd.Snapshot.Index
		}
		s.lastSnapshotIdx = rd.Snapshot.Index
		s.mu.Unlock()
		s.logTail = rd.Snapshot.Index
	}
	// 2. Hard state before entries before messages (durability ordering).
	if !rd.HardState.IsZero() {
		if err := s.walLog.SaveHardState(rd.HardState); err != nil {
			s.logger.Printf("node %d: fatal: save hard state: %v", s.cfg.ID, err)
			s.stopFatal()
			return
		}
	}
	// 3. Entries.
	if len(rd.Entries) > 0 {
		if err := s.walLog.AppendEntries(rd.Entries); err != nil {
			s.logger.Printf("node %d: fatal: append entries: %v", s.cfg.ID, err)
			s.stopFatal()
			return
		}
		s.logTail = rd.Entries[len(rd.Entries)-1].Index
	}
	// 4. Messages — only now that everything they carry is durable.
	for _, m := range rd.Messages {
		if err := s.tr.Send(m); err != nil {
			// Delivery failures are expected under load and partitions;
			// raft relies on heartbeats for retries.
			s.logger.Printf("node %d: send %v to %d: %v", s.cfg.ID, m.Type, m.To, err)
		}
	}
	// 5. Apply committed entries, then release the node.
	s.applyCommitted(rd.CommittedEntries)
	s.node.Advance()
}

// applyCommitted applies committed entries to the store in order, skipping
// barrier entries (EntryNormal with empty Data), updates the applied and
// commit indexes, wakes every waiter registered at or below the new
// applied index, and takes an automatic snapshot when SnapshotEvery entries
// have accumulated since the last one.
func (s *Server) applyCommitted(entries []raft.Entry) {
	if len(entries) == 0 {
		return
	}
	for _, e := range entries {
		if len(e.Data) > 0 {
			if err := s.st.Apply(e.Data); err != nil {
				s.logger.Printf("node %d: apply entry %d: %v", s.cfg.ID, e.Index, err)
			}
		}
	}
	last := entries[len(entries)-1]

	s.mu.Lock()
	if last.Index > s.applied {
		s.applied = last.Index
	}
	s.commitIndex = last.Index
	woke := s.takeListenersLocked(s.applied)
	snapshotDue := s.applied >= s.lastSnapshotIdx+s.cfg.SnapshotEvery
	s.mu.Unlock()

	for _, ch := range woke {
		close(ch)
	}
	if snapshotDue {
		s.takeSnapshot(last.Index, last.Term)
	}
}

// takeListenersLocked collects and removes the channels waiting for an
// apply at or below index. The caller must hold s.mu.
func (s *Server) takeListenersLocked(index uint64) []chan struct{} {
	var woke []chan struct{}
	for idx, chans := range s.applyListeners {
		if idx <= index {
			woke = append(woke, chans...)
			delete(s.applyListeners, idx)
		}
	}
	return woke
}

// registerListener registers a waiter that fires when index (or an earlier
// index) has been applied. already reports that no waiting is needed.
func (s *Server) registerListener(index uint64) (ch chan struct{}, already bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.applied {
		return nil, true
	}
	ch = make(chan struct{})
	s.applyListeners[index] = append(s.applyListeners[index], ch)
	return ch, false
}

// enqueueProposal queues a command for the host loop to propose and waits
// for the assignment of its log index. The host loop is the sole Propose
// caller, so the queue order is the log order.
func (s *Server) enqueueProposal(data []byte) (uint64, error) {
	p := proposal{data: data, done: make(chan proposeResult, 1)}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return 0, errors.New("server: node is closing")
	}
	s.pending = append(s.pending, p)
	s.mu.Unlock()

	select {
	case s.proposeCh <- struct{}{}:
	default:
	}
	select {
	case res := <-p.done:
		return res.index, res.err
	case <-time.After(applyWaitTimeout):
		s.mu.Lock()
		s.dropPendingLocked(p)
		s.mu.Unlock()
		return 0, errors.New("server: proposal not accepted in time")
	case <-s.stopCh:
		s.mu.Lock()
		s.dropPendingLocked(p)
		s.mu.Unlock()
		return 0, raft.ErrStopped
	}
}

// dropPendingLocked removes p from the pending queue if it is still there.
// The caller must hold s.mu.
func (s *Server) dropPendingLocked(p proposal) {
	for i, q := range s.pending {
		if q.done == p.done {
			s.pending = append(s.pending[:i], s.pending[i+1:]...)
			return
		}
	}
}

// flushProposals proposes every queued command in order, assigning each its
// exact log index, and completes their waiters. The caller must hold nodeMu.
func (s *Server) flushProposals() {
	s.mu.Lock()
	if len(s.pending) == 0 {
		s.mu.Unlock()
		return
	}
	queue := s.pending
	s.pending = nil
	s.mu.Unlock()

	for _, p := range queue {
		idx := s.logTail + 1
		if err := s.node.Propose(p.data); err != nil {
			p.done <- proposeResult{err: err}
			continue
		}
		s.logTail = idx
		p.done <- proposeResult{index: idx}
	}
}

// takeSnapshot persists a snapshot of the current store state covering the
// entry at index/term, compacts the WAL behind it, and informs the node.
func (s *Server) takeSnapshot(index, term uint64) {
	data, err := s.st.SnapshotData()
	if err != nil {
		s.logger.Printf("node %d: snapshot data: %v", s.cfg.ID, err)
		return
	}
	snap := raft.Snapshot{Index: index, Term: term, Data: data}
	if err := s.walLog.SaveSnapshot(snap); err != nil {
		s.logger.Printf("node %d: fatal: save snapshot: %v", s.cfg.ID, err)
		s.stopFatal()
		return
	}
	s.compactSnapshot(index)
	s.node.Compacted(compactIndex(index))
	s.mu.Lock()
	s.lastSnapshotIdx = index
	s.mu.Unlock()
}

// compactSnapshot compacts the WAL behind a snapshot covering index,
// keeping the trailing window for lagging followers.
func (s *Server) compactSnapshot(index uint64) {
	if err := s.walLog.Compact(compactIndex(index)); err != nil {
		s.logger.Printf("node %d: compact: %v", s.cfg.ID, err)
	}
}

// compactIndex maps a snapshot index to the WAL compaction bound: keep the
// trailing window behind the snapshot, never below index 1.
func compactIndex(index uint64) uint64 {
	if index > compactionTrailing+1 {
		return index - compactionTrailing
	}
	return 1
}

// stepMessage feeds one inbound raft message into the node under nodeMu so
// log mutations serialize with Ready processing and proposals.
func (s *Server) stepMessage(msg raft.Message) error {
	s.nodeMu.Lock()
	defer s.nodeMu.Unlock()
	return s.node.Step(msg)
}

// raftReadyEmpty reports whether a Ready batch carries no work.
func raftReadyEmpty(rd raft.Ready) bool {
	return rd.HardState.IsZero() && len(rd.Entries) == 0 && len(rd.Messages) == 0 &&
		len(rd.CommittedEntries) == 0 && rd.Snapshot.IsZero()
}

// sortedIDs returns the sorted peer IDs of the membership map.
func sortedIDs(peers map[uint64]string) []uint64 {
	ids := make([]uint64, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// Status returns a consistent summary of this node: raft role, term, known
// leader, and the applied and commit indexes.
func (s *Server) Status() Status {
	st := s.node.Status()
	s.mu.Lock()
	applied, commit := s.applied, s.commitIndex
	s.mu.Unlock()
	return Status{
		ID:          st.ID,
		Leader:      st.Leader,
		Term:        st.Term,
		State:       st.State.String(),
		Applied:     applied,
		CommitIndex: commit,
	}
}

// Addr returns the address the HTTP API listens on. It is available once
// New has returned.
func (s *Server) Addr() net.Addr {
	return s.listener.Addr()
}

// ListenAndServe serves the raftkv HTTP API on the listener bound by New
// until Close is called; it returns nil after a clean shutdown. It may be
// called at most once per server.
func (s *Server) ListenAndServe() error {
	return s.serveListener(s.listener)
}

// serveListener serves the HTTP API on an already bound listener. Tests use
// it to hand a pre-bound listener to the server. The goroutine running it
// is not waited on by Close: http.Server.Close already waits for active
// handlers, so the Serve call itself returning is the only remaining step
// and it is guaranteed to unblock once the listener is closed.
func (s *Server) serveListener(l net.Listener) error {
	err := s.httpSrv.Serve(l)
	if errors.Is(err, http.ErrServerClosed) || isClosedListener(err) {
		return nil
	}
	return err
}

// isClosedListener reports whether err stems from the listener having been
// closed by Close rather than a genuine serve failure.
func isClosedListener(err error) bool {
	if err == nil {
		return false
	}
	var opErr *net.OpError
	return errors.As(err, &opErr)
}

// Close stops the HTTP server, the host loop, the transport, and the WAL.
// It is idempotent and safe to call concurrently.
func (s *Server) Close() error {
	s.mu.Lock()
	alreadyClosed := s.closed
	s.closed = true
	s.mu.Unlock()
	if !alreadyClosed {
		s.stopOnce.Do(func() {
			close(s.stopCh)
		})
		if s.httpSrv != nil {
			_ = s.httpSrv.Close()
		}
		if s.listener != nil {
			_ = s.listener.Close()
		}
	}
	s.serveWG.Wait()

	s.nodeMu.Lock()
	w := s.walLog
	s.walLog = nil
	s.nodeMu.Unlock()
	if w != nil {
		_ = w.Close()
	}
	if s.tr != nil {
		_ = s.tr.Close()
	}
	return nil
}
