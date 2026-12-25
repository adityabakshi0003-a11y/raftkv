package server

import (
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/adityabakshi0003-a11y/raftkv/internal/raft"
	"github.com/adityabakshi0003-a11y/raftkv/internal/store"
	"github.com/adityabakshi0003-a11y/raftkv/internal/transport"
)

// maxReadValueBytes is one byte above the store's value limit so oversized
// payloads can be detected and rejected with 413.
var maxReadValueBytes = int64(store.MaxValueSize) + 1

// errTimeout marks an apply-wait expiry (leadership lost mid-wait).
var errTimeout = errors.New("server: commit wait timed out")

// handleStatus serves GET /status.
func (s *Server) handleStatus(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.Status())
}

// handleHealthz serves GET /healthz: liveness only, no dependency checks.
func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok"))
}

// handleGet serves GET /kv/{key}. A leader-local read consults the store
// directly; quorum=true proposes the empty barrier entry, waits for its
// apply, then reads, so the read observes every write acknowledged before it.
func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		http.Error(w, "empty key", http.StatusBadRequest)
		return
	}
	if len(key) > store.MaxKeySize {
		http.Error(w, "key too large", http.StatusBadRequest)
		return
	}
	quorum := r.URL.Query().Get("quorum") == "true"

	st := s.node.Status()
	if st.State != raft.StateLeader {
		s.redirectToLeader(w, r, st.Leader)
		return
	}

	if quorum {
		idx, err := s.enqueueProposal(nil)
		if err != nil {
			s.proposalFailure(w, r, err)
			return
		}
		if !s.waitApplied(idx, applyWaitTimeout) {
			s.redirectToLeader(w, r, s.node.Status().Leader)
			return
		}
	}
	value, found := s.st.Get(key)
	if !found {
		http.Error(w, "key not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(value))
}

// handlePut serves PUT /kv/{key}: the body is the value. It validates size
// and UTF-8, proposes OpSet, and waits for the commit before answering 204.
func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		http.Error(w, "empty key", http.StatusBadRequest)
		return
	}
	if len(key) > store.MaxKeySize {
		http.Error(w, "key too large", http.StatusBadRequest)
		return
	}
	st := s.node.Status()
	if st.State != raft.StateLeader {
		s.redirectToLeader(w, r, st.Leader)
		return
	}

	value, err := readValue(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
		return
	}
	if !utf8.ValidString(value) {
		http.Error(w, "value is not valid utf-8", http.StatusBadRequest)
		return
	}

	cmd, err := store.EncodeCommand(store.OpSet, key, value)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !s.proposeApply(w, r, cmd) {
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// handleDelete serves DELETE /kv/{key}: proposes OpDelete and answers 204
// whether or not the key existed (an absent key deletes as a no-op).
func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	key := r.PathValue("key")
	if key == "" {
		http.Error(w, "empty key", http.StatusBadRequest)
		return
	}
	if len(key) > store.MaxKeySize {
		http.Error(w, "key too large", http.StatusBadRequest)
		return
	}
	st := s.node.Status()
	if st.State != raft.StateLeader {
		s.redirectToLeader(w, r, st.Leader)
		return
	}

	cmd, err := store.EncodeCommand(store.OpDelete, key, "")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !s.proposeApply(w, r, cmd) {
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// proposeApply proposes a command, waits for its apply, and writes the
// error response itself on failure. It reports whether the handler should
// answer 204.
func (s *Server) proposeApply(w http.ResponseWriter, r *http.Request, cmd []byte) bool {
	idx, err := s.enqueueProposal(cmd)
	if err != nil {
		s.proposalFailure(w, r, err)
		return false
	}
	if !s.waitApplied(idx, applyWaitTimeout) {
		s.proposalFailure(w, r, errTimeout)
		return false
	}
	return true
}

// handleRaftMsg serves POST /raft/msg: the inbound raft RPC. It validates
// the shared token, decodes one message and steps it into the node.
func (s *Server) handleRaftMsg(w http.ResponseWriter, r *http.Request) {
	if s.cfg.RaftToken != "" {
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Raft-Token")), []byte(s.cfg.RaftToken)) != 1 {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte("{}"))
			return
		}
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, maxRaftMsgBody))
	if err != nil {
		http.Error(w, "read body failed", http.StatusBadRequest)
		return
	}
	var msg raft.Message
	if err := transport.UnmarshalJSON(body, &msg); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if err := s.stepMessage(msg); err != nil {
		if errors.Is(err, raft.ErrStopped) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("{}"))
			return
		}
		// ErrIgnored (stale term or misrouted) is normal raft noise: the
		// message was delivered and consumed, so 200 is honest.
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("{}"))
}

// redirectToLeader answers 307 to the leader's copy of the current request,
// preserving the method, path and query string; a 307 preserves the method
// and body per RFC 7231. An unknown leader gets 503 with Retry-After so
// clients poll instead of erroring out.
func (s *Server) redirectToLeader(w http.ResponseWriter, r *http.Request, leader uint64) {
	if leader == 0 || leader == s.cfg.ID {
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("{}"))
		return
	}
	base, ok := s.cfg.Peers[leader]
	if !ok {
		w.Header().Set("Retry-After", "1")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("{}"))
		return
	}
	// EscapedPath keeps the key percent-encoded: the decoded r.URL.Path
	// would turn a/b into two segments (the leader mux then 404s) and put
	// raw reserved characters into the Location header.
	loc := strings.TrimSuffix(base, "/") + r.URL.EscapedPath()
	if r.URL.RawQuery != "" {
		loc += "?" + r.URL.RawQuery
	}
	http.Redirect(w, r, loc, http.StatusTemporaryRedirect)
}

// proposalFailure maps a proposal/wait failure to an HTTP response.
func (s *Server) proposalFailure(w http.ResponseWriter, r *http.Request, err error) {
	leader := s.node.Status().Leader
	switch {
	case errors.Is(err, raft.ErrNotLeader), errors.Is(err, errTimeout):
		s.redirectToLeader(w, r, leader)
	case errors.Is(err, raft.ErrStopped):
		http.Error(w, "node stopped", http.StatusServiceUnavailable)
	case errors.Is(err, raft.ErrDropped):
		http.Error(w, "proposal dropped", http.StatusConflict)
	default:
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// waitApplied blocks until index has been applied to the store, the timeout
// expires, or the server stops. It reports whether index was applied in
// time.
func (s *Server) waitApplied(idx uint64, timeout time.Duration) bool {
	ch, already := s.registerListener(idx)
	if already {
		return true
	}
	if ch == nil {
		return false
	}
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case <-ch:
		return true
	case <-timer.C:
		return false
	case <-s.stopCh:
		return false
	}
}

// recoverMiddleware wraps next so a handler panic cannot leak a stack
// trace; clients receive a plain 500 with an empty JSON object.
func recoverMiddleware(next http.Handler, logger interface{ Printf(format string, v ...any) }) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				logger.Printf("server: panic in %s %s: %v", r.Method, r.URL.Path, rec)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("{}"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// readValue reads the request body as the value for a PUT, rejecting bodies
// above the store's value limit so the 413 can be answered before
// proposing.
func readValue(r *http.Request) (string, error) {
	body, err := io.ReadAll(io.LimitReader(r.Body, maxReadValueBytes))
	if err != nil {
		return "", errors.New("read body failed")
	}
	if len(body) > store.MaxValueSize {
		return "", errors.New("value exceeds the 1 MiB limit")
	}
	return string(body), nil
}

// writeJSON writes v as a JSON response with the given status.
func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	_ = enc.Encode(v)
}
