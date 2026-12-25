// Package transport delivers outbound Raft messages to peers over HTTP.
//
// Each peer gets a dedicated sender goroutine draining a bounded queue, so a
// slow or partitioned peer delays only its own traffic and never the raft
// host loop. Message payloads are posted as JSON to <peer>/raft/msg with the
// exact wire field names pinned by SPEC §6; byte fields are base64 by
// encoding/json's default handling of []byte. Entries and snapshot fields are
// omitted when empty so heartbeats stay small on the wire.
package transport

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
)

// peerQueueCap is the per-peer message queue capacity. Raft tolerates lost
// messages (heartbeats and retries carry the protocol forward), so a full
// queue returns an error to the caller instead of blocking the host loop.
const peerQueueCap = 256

// defaultRPCTimeout bounds one HTTP POST when RPCTimeout is unset.
const defaultRPCTimeout = 2 * time.Second

// ErrUnknownPeer is returned by Send when the destination ID has no entry in
// the configured peers map.
var ErrUnknownPeer = errors.New("transport: unknown peer")

// ErrQueueFull is returned by Send when the peer's queue is full; raft
// recovers via the next heartbeat.
var ErrQueueFull = errors.New("transport: peer queue is full")

// ErrClosed is returned by Send once Close has been called.
var ErrClosed = errors.New("transport: closed")

// Config configures a Transport.
type Config struct {
	// ID is this node's raft ID, used only for diagnostics.
	ID uint64
	// Peers maps peer ID -> base URL, e.g. 2 -> "http://127.0.0.1:7002".
	Peers map[uint64]string
	// Token is an optional shared secret sent as the X-Raft-Token header on
	// every request. Empty disables the header.
	Token string
	// RPCTimeout bounds one POST /raft/msg. Zero selects 2s.
	RPCTimeout time.Duration
}

// Transport implements raft.Transport by posting messages over HTTP.
type Transport struct {
	cfg     Config
	timeout time.Duration

	mu      sync.Mutex // guards senders map state and closed flag
	closed  bool
	senders map[uint64]*sender
	closeCh chan struct{}
	wg      sync.WaitGroup
}

// New creates a Transport for the peers in cfg. Construction never fails:
// a misconfigured peer (id 0 or an empty URL) simply fails delivery at
// Send time with an ErrUnknownPeer-style error.
func New(cfg Config) *Transport {
	if cfg.RPCTimeout <= 0 {
		cfg.RPCTimeout = defaultRPCTimeout
	}
	return &Transport{
		cfg:     cfg,
		timeout: cfg.RPCTimeout,
		senders: make(map[uint64]*sender, len(cfg.Peers)),
		closeCh: make(chan struct{}),
	}
}

// peerAddr returns the configured base URL for id, or an error when the
// peer is absent or misconfigured.
func (t *Transport) peerAddr(id uint64) (string, error) {
	url, ok := t.cfg.Peers[id]
	if !ok {
		return "", fmt.Errorf("%w: %d", ErrUnknownPeer, id)
	}
	if url == "" {
		return "", fmt.Errorf("transport: peer %d has no address", id)
	}
	return url, nil
}

// Send enqueues msg for delivery to its destination peer. It returns
// immediately: an error means the message was not queued (unknown peer, full
// queue, closed transport) and raft will rely on the next heartbeat.
func (t *Transport) Send(msg raft.Message) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return ErrClosed
	}
	s, ok := t.senders[msg.To]
	if !ok {
		if _, err := t.peerAddr(msg.To); err != nil {
			return err
		}
		s = newSender(t.cfg, msg.To, t.timeout, t.closeCh, &t.wg)
		t.senders[msg.To] = s
	}
	select {
	case s.queue <- msg:
		return nil
	default:
		return fmt.Errorf("%w: peer %d", ErrQueueFull, msg.To)
	}
}

// Close stops every sender goroutine, waits for them to drain in-flight
// requests, and releases pooled connections. Close is idempotent.
func (t *Transport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	senders := make([]*sender, 0, len(t.senders))
	for _, s := range t.senders {
		senders = append(senders, s)
	}
	t.mu.Unlock()

	close(t.closeCh) // unblocks every queue receive and POST context
	t.wg.Wait()      // in-flight requests finish or time out
	for _, s := range senders {
		s.client.CloseIdleConnections()
	}
	return nil
}

// sender is the per-peer delivery pipeline: a queue and one worker
// goroutine that POSTs messages one at a time, in order.
type sender struct {
	queue  chan raft.Message
	client *http.Client
}

// newSender starts a worker for peer id.
func newSender(cfg Config, id uint64, timeout time.Duration, closeCh <-chan struct{}, wg *sync.WaitGroup) *sender {
	s := &sender{
		queue: make(chan raft.Message, peerQueueCap),
		client: &http.Client{
			Transport: &http.Transport{
				MaxIdleConns:        1,
				MaxIdleConnsPerHost: 1,
				IdleConnTimeout:     90 * time.Second,
				DisableCompression:  true,
			},
			Timeout: timeout,
		},
	}
	wg.Add(1)
	go s.run(cfg, id, timeout, closeCh, wg)
	return s
}

// run is the worker loop. It exits when the transport closes: queued
// messages still in the queue after close are drained to nil receivers so
// the queue never leaks the producers blocked on it (Send never blocks, so
// this is purely defensive tidiness).
func (s *sender) run(cfg Config, id uint64, timeout time.Duration, closeCh <-chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	url := cfg.Peers[id] + raftMsgPath
	for {
		select {
		case <-closeCh:
			return
		case msg := <-s.queue:
			// Errors are intentionally unlogged: raft retries via heartbeats,
			// and a partitioned peer times out once per heartbeat at worst.
			_ = s.post(cfg, id, url, timeout, msg)
		}
	}
}

// post delivers one message, retrying nothing: raft retries via heartbeats.
// Failures are returned only for test observability; the worker logs nothing
// to keep hot paths quiet (a partitioned peer times out once per heartbeat
// at worst).
func (s *sender) post(cfg Config, id uint64, url string, timeout time.Duration, msg raft.Message) error {
	body, err := MarshalJSON(msg)
	if err != nil {
		return fmt.Errorf("transport: encode message: %w", err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("transport: build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if cfg.Token != "" {
		req.Header.Set(raftTokenHeader, cfg.Token)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return fmt.Errorf("transport: post to peer %d: %w", id, err)
	}
	defer drainClose(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("transport: peer %d responded %s", id, resp.Status)
	}
	return nil
}

// drainClose reads the remaining body bytes (keeps the connection reusable)
// and closes it.
func drainClose(body io.ReadCloser) {
	_, _ = io.Copy(io.Discard, io.LimitReader(body, 4096))
	_ = body.Close()
}

// raftMsgPath is the raft RPC endpoint on every node.
const raftMsgPath = "/raft/msg"

// raftTokenHeader is the header carrying the shared secret.
const raftTokenHeader = "X-Raft-Token"

// wireEntry mirrors raft.Entry with the SPEC §6 JSON field names.
type wireEntry struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Type  uint8  `json:"type"`
	Data  []byte `json:"data"`
}

// wireSnapshot mirrors raft.Snapshot. It is always emitted as an object so
// receivers can decode unconditionally, but the field is omitted from the
// message when no snapshot is present.
type wireSnapshot struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data"`
}

// wireMessage mirrors raft.Message with the SPEC §6 field names. entries and
// snapshot are pointers so omitempty can drop them when absent.
type wireMessage struct {
	Type       uint8         `json:"type"`
	From       uint64        `json:"from"`
	To         uint64        `json:"to"`
	Term       uint64        `json:"term"`
	LogTerm    uint64        `json:"log_term"`
	Index      uint64        `json:"index"`
	Commit     uint64        `json:"commit"`
	Entries    []*wireEntry  `json:"entries,omitempty"`
	Reject     bool          `json:"reject"`
	RejectHint uint64        `json:"reject_hint"`
	Snapshot   *wireSnapshot `json:"snapshot,omitempty"`
}

// MarshalJSON encodes msg with the SPEC §6 wire names, omitting entries and
// snapshot when they carry no payload.
func MarshalJSON(msg raft.Message) ([]byte, error) {
	w := wireMessage{
		Type:       uint8(msg.Type),
		From:       msg.From,
		To:         msg.To,
		Term:       msg.Term,
		LogTerm:    msg.LogTerm,
		Index:      msg.Index,
		Commit:     msg.Commit,
		Reject:     msg.Reject,
		RejectHint: msg.RejectHint,
	}
	if len(msg.Entries) > 0 {
		ents := make([]*wireEntry, len(msg.Entries))
		for i, e := range msg.Entries {
			ents[i] = &wireEntry{Index: e.Index, Term: e.Term, Type: uint8(e.Type), Data: e.Data}
		}
		w.Entries = ents
	}
	if !msg.Snapshot.IsZero() {
		w.Snapshot = &wireSnapshot{Index: msg.Snapshot.Index, Term: msg.Snapshot.Term, Data: msg.Snapshot.Data}
	}
	return json.Marshal(w)
}

// UnmarshalJSON decodes a SPEC §6 message into msg. Input that is not a JSON
// object carrying a type field (including "null") is rejected; it never
// panics.
func UnmarshalJSON(data []byte, msg *raft.Message) error {
	var probe map[string]json.RawMessage
	if err := json.Unmarshal(data, &probe); err != nil {
		return fmt.Errorf("transport: decode message: %w", err)
	}
	if _, ok := probe["type"]; !ok {
		return errors.New("transport: decode message: no type field")
	}
	var w wireMessage
	if err := json.Unmarshal(data, &w); err != nil {
		return fmt.Errorf("transport: decode message: %w", err)
	}
	msg.Type = raft.MessageType(w.Type)
	msg.From = w.From
	msg.To = w.To
	msg.Term = w.Term
	msg.LogTerm = w.LogTerm
	msg.Index = w.Index
	msg.Commit = w.Commit
	msg.Reject = w.Reject
	msg.RejectHint = w.RejectHint
	if len(w.Entries) > 0 {
		ents := make([]raft.Entry, len(w.Entries))
		for i, e := range w.Entries {
			if e == nil {
				return fmt.Errorf("transport: null entry at %d", i)
			}
			ents[i] = raft.Entry{Index: e.Index, Term: e.Term, Type: raft.EntryType(e.Type), Data: e.Data}
		}
		msg.Entries = ents
	}
	if w.Snapshot != nil {
		msg.Snapshot = raft.Snapshot{Index: w.Snapshot.Index, Term: w.Snapshot.Term, Data: w.Snapshot.Data}
	}
	return nil
}

// compile-time assertion that Transport implements raft.Transport.
var _ raft.Transport = (*Transport)(nil)
