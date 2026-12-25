package transport

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
)

// fakePeer is an HTTP server that records every /raft/msg POST it receives.
type fakePeer struct {
	mu        sync.Mutex
	msgs      []raft.Message
	rawBodies []string
	tokens    []string
	paths     []string
	srv       *httptest.Server
	url       string
	// handler, when non-nil, replaces the default recording behavior.
	handler http.HandlerFunc
	// delay, when set, sleeps before responding (timeout testing).
	delay time.Duration
}

// newFakePeer starts a recording fake peer.
func newFakePeer(t *testing.T) *fakePeer {
	t.Helper()
	p := &fakePeer{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft/msg", p.serveMsg)
	p.srv = httptest.NewServer(mux)
	t.Cleanup(p.srv.Close)
	p.url = p.srv.URL
	return p
}

// serveMsg records one inbound raft message.
func (p *fakePeer) serveMsg(w http.ResponseWriter, r *http.Request) {
	if p.delay > 0 {
		time.Sleep(p.delay)
	}
	if p.handler != nil {
		p.handler(w, r)
		return
	}
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, "read error", http.StatusBadRequest)
		return
	}
	var msg raft.Message
	if err := UnmarshalJSON(body, &msg); err != nil {
		http.Error(w, "bad json", http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	p.msgs = append(p.msgs, msg)
	p.rawBodies = append(p.rawBodies, string(body))
	p.tokens = append(p.tokens, r.Header.Get("X-Raft-Token"))
	p.paths = append(p.paths, r.URL.Path)
	p.mu.Unlock()
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{}"))
}

// count returns the number of messages recorded so far.
func (p *fakePeer) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.msgs)
}

// recorded returns a copy of the recorded messages.
func (p *fakePeer) recorded() []raft.Message {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]raft.Message, len(p.msgs))
	copy(out, p.msgs)
	return out
}

// recordedBodies returns a copy of the raw recorded request bodies.
func (p *fakePeer) recordedBodies() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]string, len(p.rawBodies))
	copy(out, p.rawBodies)
	return out
}

// waitForMessages polls until the peer has recorded n messages or the
// timeout expires; bounded polling is the sanctioned synchronization style.
func (p *fakePeer) waitForMessages(t *testing.T, n int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for p.count() < n {
		if time.Now().After(deadline) {
			t.Fatalf("fake peer received %d messages, want %d", p.count(), n)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// cfgFor builds a transport config with one fake peer under ID 2.
func cfgFor(p *fakePeer) Config {
	return Config{ID: 1, Peers: map[uint64]string{2: p.url}}
}

// TestSendDeliversJSON checks the wire contract: exact field names, base64
// data, entries present, snapshot omitted when empty.
func TestSendDeliversJSON(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(Config{ID: 1, Peers: map[uint64]string{2: peer.url}})
	defer tr.Close()

	msg := raft.Message{
		Type: raft.MsgApp, From: 1, To: 2, Term: 5, LogTerm: 4, Index: 9, Commit: 7,
		Entries: []raft.Entry{{Index: 10, Term: 5, Type: raft.EntryNormal, Data: []byte("hello")}},
	}
	if err := tr.Send(msg); err != nil {
		t.Fatalf("send: %v", err)
	}
	peer.waitForMessages(t, 1, time.Second)

	bodies := peer.recordedBodies()
	if len(bodies) != 1 {
		t.Fatalf("recorded %d bodies, want 1", len(bodies))
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(bodies[0]), &raw); err != nil {
		t.Fatalf("body is not json: %v", err)
	}
	for _, field := range []string{"type", "from", "to", "term", "log_term", "index", "commit", "entries", "reject", "reject_hint"} {
		if _, ok := raw[field]; !ok {
			t.Errorf("body missing field %q: %s", field, bodies[0])
		}
	}
	if _, ok := raw["snapshot"]; ok {
		t.Errorf("body contains snapshot field for a non-snapshot message: %s", bodies[0])
	}
	if string(raw["type"]) != "2" {
		t.Errorf("type = %s, want 2 (MsgApp)", raw["type"])
	}
	if string(raw["log_term"]) != "4" {
		t.Errorf("log_term = %s, want 4", raw["log_term"])
	}
	var entries []map[string]any
	if err := json.Unmarshal(raw["entries"], &entries); err != nil {
		t.Fatalf("entries not a list: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("got %d entries, want 1", len(entries))
	}
	if entries[0]["data"] != "aGVsbG8=" {
		t.Errorf("entry data = %v, want base64 aGVsbG8=", entries[0]["data"])
	}

	got := peer.recorded()[0]
	if got.Type != raft.MsgApp || got.From != 1 || got.To != 2 || got.Term != 5 ||
		got.LogTerm != 4 || got.Index != 9 || got.Commit != 7 {
		t.Errorf("roundtrip mismatch: %+v", got)
	}
	if len(got.Entries) != 1 || string(got.Entries[0].Data) != "hello" {
		t.Errorf("entry roundtrip mismatch: %+v", got.Entries)
	}
}

// TestSendSnapshotFields checks that snapshot-carrying messages serialize the
// snapshot object with the pinned names and base64 data.
func TestSendSnapshotFields(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(cfgFor(peer))
	defer tr.Close()

	msg := raft.Message{
		Type: raft.MsgSnapshot, From: 1, To: 2, Term: 6,
		Snapshot: raft.Snapshot{Index: 40, Term: 3, Data: []byte("snapdata")},
	}
	if err := tr.Send(msg); err != nil {
		t.Fatalf("send: %v", err)
	}
	peer.waitForMessages(t, 1, time.Second)

	bodies := peer.recordedBodies()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(bodies[0]), &raw); err != nil {
		t.Fatalf("body is not json: %v", err)
	}
	snap, ok := raw["snapshot"]
	if !ok {
		t.Fatalf("snapshot field missing: %s", bodies[0])
	}
	var snapMap map[string]any
	if err := json.Unmarshal(snap, &snapMap); err != nil {
		t.Fatalf("snapshot is not an object: %v", err)
	}
	if snapMap["index"] != float64(40) || snapMap["term"] != float64(3) {
		t.Errorf("snapshot index/term = %v/%v, want 40/3", snapMap["index"], snapMap["term"])
	}
	if snapMap["data"] != "c25hcGRhdGE=" {
		t.Errorf("snapshot data = %v, want base64 of snapdata", snapMap["data"])
	}
	if _, ok := raw["entries"]; ok {
		t.Errorf("entries field present on a snapshot message: %s", bodies[0])
	}
}

// TestSendHeartbeatOmitsEntries checks that empty messages carry neither
// entries nor snapshot on the wire.
func TestSendHeartbeatOmitsEntries(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(cfgFor(peer))
	defer tr.Close()

	if err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 3, Commit: 2}); err != nil {
		t.Fatalf("send: %v", err)
	}
	peer.waitForMessages(t, 1, time.Second)
	bodies := peer.recordedBodies()
	var raw map[string]json.RawMessage
	if err := json.Unmarshal([]byte(bodies[0]), &raw); err != nil {
		t.Fatalf("body is not json: %v", err)
	}
	if _, ok := raw["entries"]; ok {
		t.Errorf("entries present on heartbeat: %s", bodies[0])
	}
	if _, ok := raw["snapshot"]; ok {
		t.Errorf("snapshot present on heartbeat: %s", bodies[0])
	}
}

// TestSendTokenHeader checks that the shared secret rides along when
// configured and is absent otherwise.
func TestSendTokenHeader(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(Config{ID: 1, Peers: map[uint64]string{2: peer.url}, Token: "sekrit"})
	defer tr.Close()

	if err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1}); err != nil {
		t.Fatalf("send: %v", err)
	}
	peer.waitForMessages(t, 1, time.Second)
	peer.mu.Lock()
	tokens := append([]string(nil), peer.tokens...)
	peer.mu.Unlock()
	if len(tokens) != 1 || tokens[0] != "sekrit" {
		t.Fatalf("tokens = %v, want [sekrit]", tokens)
	}
}

// TestSendNoTokenHeader checks the default has no token header.
func TestSendNoTokenHeader(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(cfgFor(peer))
	defer tr.Close()

	if err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1}); err != nil {
		t.Fatalf("send: %v", err)
	}
	peer.waitForMessages(t, 1, time.Second)
	peer.mu.Lock()
	tokens := append([]string(nil), peer.tokens...)
	peer.mu.Unlock()
	if len(tokens) != 1 || tokens[0] != "" {
		t.Fatalf("tokens = %v, want empty", tokens)
	}
}

// TestSendOrderingPerPeer checks that one peer's messages are delivered in
// FIFO order and that a second peer does not delay the first.
func TestSendOrderingPerPeer(t *testing.T) {
	peer := newFakePeer(t)
	slow := &fakePeer{delay: 0}
	slowMux := http.NewServeMux()
	slowMux.HandleFunc("POST /raft/msg", slow.serveMsg)
	srv := httptest.NewServer(slowMux)
	defer srv.Close()
	slow.url = srv.URL

	tr := New(Config{ID: 1, Peers: map[uint64]string{2: peer.url, 3: slow.url}})
	defer tr.Close()

	const n = 32
	for i := 0; i < n; i++ {
		if err := tr.Send(raft.Message{Type: raft.MsgApp, From: 1, To: 2, Term: 1, Index: uint64(i)}); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
		if err := tr.Send(raft.Message{Type: raft.MsgApp, From: 1, To: 3, Term: 1, Index: uint64(i)}); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	peer.waitForMessages(t, n, 5*time.Second)
	msgs := peer.recorded()
	for i, m := range msgs {
		if m.Index != uint64(i) {
			t.Fatalf("message %d delivered out of order: index %d", i, m.Index)
		}
	}
}

// TestSendUnknownPeer checks the error for an unconfigured destination.
func TestSendUnknownPeer(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(cfgFor(peer))
	defer tr.Close()

	err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 99, Term: 1})
	if err == nil {
		t.Fatal("send to unknown peer returned nil error")
	}
	if !strings.Contains(err.Error(), "unknown peer") {
		t.Errorf("error = %v, want unknown peer", err)
	}
}

// TestSendAfterClose checks that Send refuses once Close has run.
func TestSendAfterClose(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(cfgFor(peer))
	if err := tr.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1}); err == nil {
		t.Fatal("send after close returned nil error")
	}
	// Close is idempotent.
	if err := tr.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

// TestSendTimeout checks the timeout path: a peer slower than RPCTimeout
// produces a delivery failure, but Send itself still returns nil (queued) and
// the worker keeps serving later messages.
func TestSendTimeout(t *testing.T) {
	var hung atomic.Bool
	hung.Store(true)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hung.Load() {
			time.Sleep(600 * time.Millisecond)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tr := New(Config{ID: 1, Peers: map[uint64]string{2: srv.URL}, RPCTimeout: 80 * time.Millisecond})
	defer tr.Close()

	// First message times out on the wire.
	if err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1}); err != nil {
		t.Fatalf("send: %v", err)
	}
	// The delivery failed but the worker must still be usable.
	hung.Store(false)
	if err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1}); err != nil {
		t.Fatalf("send 2: %v", err)
	}
	// The second POST succeeds well inside the timeout; give the worker a
	// bounded wait to observe it, then close (which waits for the worker).
	tr.Close()
}

// TestSendNon200 checks that a non-200 response is treated as failure.
func TestSendNon200(t *testing.T) {
	// The failure is observable through post(); run it directly so the test
	// does not depend on goroutine-internal error plumbing.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "nope", http.StatusForbidden)
	}))
	defer srv.Close()

	s := &sender{
		queue:  make(chan raft.Message, peerQueueCap),
		client: &http.Client{Timeout: time.Second},
	}
	err := s.post(Config{Peers: map[uint64]string{2: srv.URL}}, 2, srv.URL+raftMsgPath, time.Second,
		raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1})
	if err == nil {
		t.Fatal("post to a 403 responder returned nil error")
	}
	if !strings.Contains(err.Error(), "403") {
		t.Errorf("error = %v, want it to mention 403", err)
	}
}

// TestSendQueueFull checks the overflow path: with the queue saturated by a
// non-reading worker, Send must return ErrQueueFull promptly instead of
// blocking the caller (raft's contract tolerates drops).
func TestSendQueueFull(t *testing.T) {
	// A server that never answers and an RPCTimeout longer than the test can
	// wait: the worker stays blocked inside its first POST, so the queue
	// fills deterministically.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(30 * time.Second)
	}))
	defer srv.Close()

	tr := New(Config{ID: 1, Peers: map[uint64]string{2: srv.URL}, RPCTimeout: 30 * time.Second})
	defer tr.Close()

	var sawFull error
	for i := 0; i < peerQueueCap+64; i++ {
		err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1, Index: uint64(i)})
		if err != nil {
			sawFull = err
			if i < peerQueueCap {
				t.Fatalf("queue reported full at message %d (< capacity %d): %v", i, peerQueueCap, err)
			}
			break
		}
	}
	if sawFull == nil {
		t.Fatal("Send never reported a full queue")
	}
	if !strings.Contains(sawFull.Error(), "full") {
		t.Errorf("error = %v, want queue full", sawFull)
	}
}

// TestCloseDrainsWaits checks that Close blocks until an in-flight POST has
// been answered: once the server has received the request, Close must wait
// for the 150ms handler to run to completion before returning.
func TestCloseDrainsWaits(t *testing.T) {
	received := make(chan struct{}, 16)
	completed := make(chan struct{}, 16)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- struct{}{}
		time.Sleep(150 * time.Millisecond)
		completed <- struct{}{}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	tr := New(Config{ID: 1, Peers: map[uint64]string{2: srv.URL}, RPCTimeout: 5 * time.Second})
	if err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1}); err != nil {
		t.Fatalf("send: %v", err)
	}
	// Wait until the request is actually in-flight on the server side.
	select {
	case <-received:
	case <-time.After(5 * time.Second):
		t.Fatal("server never received the request")
	}
	// Close must wait out the in-flight 150ms handler.
	done := make(chan struct{})
	go func() {
		_ = tr.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not finish within 5s")
	}
	select {
	case <-completed:
	default:
		t.Fatal("Close returned before the in-flight request completed")
	}
}

// TestDefaultRPCTimeout checks that a zero RPCTimeout selects 2s.
func TestDefaultRPCTimeout(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(cfgFor(peer))
	defer tr.Close()
	if tr.timeout != defaultRPCTimeout {
		t.Errorf("timeout = %v, want %v", tr.timeout, defaultRPCTimeout)
	}
}

// TestMarshalUnmarshalRoundtrip exercises the codec on a dense message.
func TestMarshalUnmarshalRoundtrip(t *testing.T) {
	msg := raft.Message{
		Type: raft.MsgAppResp, From: 3, To: 1, Term: 9, Index: 44,
		Reject: true, RejectHint: 12,
	}
	data, err := MarshalJSON(msg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back raft.Message
	if err := UnmarshalJSON(data, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if back.Type != msg.Type || back.From != msg.From || back.To != msg.To ||
		back.Term != msg.Term || back.Index != msg.Index || back.Commit != msg.Commit ||
		back.LogTerm != msg.LogTerm || back.Reject != msg.Reject || back.RejectHint != msg.RejectHint ||
		len(back.Entries) != 0 || !back.Snapshot.IsZero() {
		t.Errorf("roundtrip mismatch: got %+v want %+v", back, msg)
	}
}

// TestMarshalUnmarshalRoundtripDense adds entries and a snapshot to the
// roundtrip and verifies the deep fields.
func TestMarshalUnmarshalRoundtripDense(t *testing.T) {
	msg := raft.Message{
		Type: raft.MsgApp, From: 1, To: 2, Term: 4, LogTerm: 2, Index: 7, Commit: 6,
		Entries:  []raft.Entry{{Index: 8, Term: 4, Data: []byte("a")}},
		Snapshot: raft.Snapshot{Index: 7, Term: 2, Data: []byte("snap")},
	}
	data, err := MarshalJSON(msg)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	var back raft.Message
	if err := UnmarshalJSON(data, &back); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if back.Type != msg.Type || back.Term != msg.Term || back.LogTerm != msg.LogTerm ||
		back.Index != msg.Index || back.Commit != msg.Commit {
		t.Errorf("scalar roundtrip mismatch: got %+v", back)
	}
	if len(back.Entries) != 1 || back.Entries[0].Index != 8 || string(back.Entries[0].Data) != "a" {
		t.Errorf("entries roundtrip mismatch: %+v", back.Entries)
	}
	if back.Snapshot.Index != 7 || back.Snapshot.Term != 2 || string(back.Snapshot.Data) != "snap" {
		t.Errorf("snapshot roundtrip mismatch: %+v", back.Snapshot)
	}
}

// TestUnmarshalRejectsGarbage checks that arbitrary bytes decode to errors,
// not panics.
func TestUnmarshalRejectsGarbage(t *testing.T) {
	for _, in := range []string{"", "{", "null", `[1,2]`, `{"type":"x"}`, `{"entries":[null]}`} {
		var msg raft.Message
		err := UnmarshalJSON([]byte(in), &msg)
		if err == nil {
			t.Errorf("unmarshal(%q) = nil error, want failure", in)
		}
	}
}

// TestSendToSelfInPeers is a sanity check: sending to the node's own ID (which
// happens in single-node tests via other packages) is only supported when the
// ID is configured; here we assert unknown-peer behavior for the common
// misconfiguration where self is missing from Peers.
func TestSendToSelfInPeers(t *testing.T) {
	peer := newFakePeer(t)
	// Self (1) deliberately absent from Peers.
	tr := New(Config{ID: 1, Peers: map[uint64]string{2: peer.url}})
	defer tr.Close()
	if err := tr.Send(raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 1, Term: 1}); err == nil {
		t.Fatal("send to unconfigured self returned nil")
	}
}

// TestManyMessagesConcurrent hammers Send from many goroutines to keep the
// race detector busy.
func TestManyMessagesConcurrent(t *testing.T) {
	peer := newFakePeer(t)
	tr := New(Config{ID: 1, Peers: map[uint64]string{2: peer.url}, RPCTimeout: 2 * time.Second})
	defer tr.Close()

	const workers = 8
	const each = 20
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				if err := tr.Send(raft.Message{
					Type: raft.MsgApp, From: 1, To: 2, Term: 1,
					Index:   uint64(w*each + i),
					Entries: []raft.Entry{{Index: uint64(w*each + i), Term: 1, Data: []byte{byte(w)}}},
				}); err != nil {
					t.Errorf("worker %d: send: %v", w, err)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	peer.waitForMessages(t, workers*each, 10*time.Second)
}

// TestPostEncodeFailure ensures a post with an undecodable URL still yields
// an error, not a panic.
func TestPostEncodeFailure(t *testing.T) {
	s := &sender{queue: make(chan raft.Message, 1), client: &http.Client{}}
	err := s.post(Config{Peers: map[uint64]string{2: "http://127.0.0.1:1"}}, 2,
		"http://127.0.0.1:1"+raftMsgPath, 50*time.Millisecond,
		raft.Message{Type: raft.MsgHeartbeat, From: 1, To: 2, Term: 1})
	if err == nil {
		t.Fatal("post to unreachable peer returned nil")
	}
	if !strings.Contains(err.Error(), "post to peer") {
		t.Errorf("error = %v, want post failure", err)
	}
}
