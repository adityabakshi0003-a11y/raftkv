package client

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adityabakshi0003-a11y/raftkv/internal/server"
)

// nodeState is a mock raftkv node: it answers from fixed KV contents and
// leadership flags.
type nodeState struct {
	mu        sync.Mutex
	kv        map[string]string
	leader    bool
	leaderURL string       // where a leader node redirects followers
	fail503   atomic.Int64 // when >0, answer 503 instead
	hits      atomic.Int64
}

// newFollower creates a mock follower node with no data.
func newFollower(leaderURL string) *nodeState {
	return &nodeState{kv: map[string]string{}, leaderURL: leaderURL}
}

// newLeader creates a mock leader node with the given KV contents.
func newLeader(kv map[string]string) *nodeState {
	return &nodeState{kv: kv, leader: true, leaderURL: ""}
}

// serveHTTP implements the raftkv HTTP API subset the client uses.
func (n *nodeState) serveHTTP(w http.ResponseWriter, r *http.Request) {
	n.hits.Add(1)
	if remaining := n.fail503.Load(); remaining > 0 {
		n.fail503.Add(-1)
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = w.Write([]byte("{}"))
		return
	}
	n.mu.Lock()
	isLeader := n.leader
	leaderURL := n.leaderURL
	n.mu.Unlock()

	if !isLeader && strings.HasPrefix(r.URL.Path, "/kv/") {
		if leaderURL == "" {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("{}"))
			return
		}
		http.Redirect(w, r, leaderURL+r.URL.Path+"?"+r.URL.RawQuery, http.StatusTemporaryRedirect)
		return
	}

	switch {
	case r.Method == http.MethodGet && r.URL.Path == "/status":
		st := server.Status{ID: 1, Term: 3, Applied: 4, CommitIndex: 4}
		if isLeader {
			st.Leader = 1
			st.State = "Leader"
		} else {
			st.State = "Follower"
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/kv/"):
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		n.mu.Lock()
		v, ok := n.kv[key]
		n.mu.Unlock()
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte("key not found"))
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(v))
	case r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/kv/"):
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		body, _ := io.ReadAll(r.Body)
		n.mu.Lock()
		n.kv[key] = string(body)
		n.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.Method == http.MethodDelete && strings.HasPrefix(r.URL.Path, "/kv/"):
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		n.mu.Lock()
		delete(n.kv, key)
		n.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// startNode serves n over HTTP and returns its base URL.
func startNode(t *testing.T, n *nodeState) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(n.serveHTTP))
	t.Cleanup(srv.Close)
	return srv.URL
}

// TestLeaderDirectPaths exercises 200/404/204 against a leader.
func TestLeaderDirectPaths(t *testing.T) {
	url := startNode(t, newLeader(map[string]string{"a": "1"}))
	c := New(Options{Timeout: 2 * time.Second, DiscoverPeers: []string{url}})

	v, found, err := c.Get(context.Background(), "a", false)
	if err != nil || !found || v != "1" {
		t.Fatalf("get = (%q %v %v), want (1 true nil)", v, found, err)
	}
	v, found, err = c.Get(context.Background(), "missing", false)
	if err != nil || found || v != "" {
		t.Fatalf("get missing = (%q %v %v), want empty not-found", v, found, err)
	}
	if err := c.Put(context.Background(), "b", "2"); err != nil {
		t.Fatalf("put: %v", err)
	}
	v, _, err = c.Get(context.Background(), "b", false)
	if err != nil || v != "2" {
		t.Fatalf("get after put = %q %v", v, err)
	}
	if err := c.Delete(context.Background(), "a"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	_, found, _ = c.Get(context.Background(), "a", false)
	if found {
		t.Fatal("key still present after delete")
	}
	if err := c.Delete(context.Background(), "never-existed"); err != nil {
		t.Fatalf("delete missing: %v", err)
	}
	st, err := c.Status(context.Background())
	if err != nil {
		t.Fatalf("status: %v", err)
	}
	if st.State != "Leader" || st.Leader != 1 {
		t.Fatalf("status = %+v", st)
	}
}

// TestRedirectChain follows two 307 hops and lands on the leader.
func TestRedirectChain(t *testing.T) {
	leader := newLeader(map[string]string{"k": "leader-value"})
	leaderURL := startNode(t, leader)
	mid := newFollower(leaderURL) // hop 2: mid redirects to the leader
	midURL := startNode(t, mid)
	edge := newFollower(midURL) // hop 1: edge redirects to mid
	edgeURL := startNode(t, edge)

	c := New(Options{Timeout: 2 * time.Second, DiscoverPeers: []string{edgeURL}})
	v, found, err := c.Get(context.Background(), "k", false)
	if err != nil || !found || v != "leader-value" {
		t.Fatalf("get via chain = (%q %v %v)", v, found, err)
	}
	if err := c.Put(context.Background(), "k", "updated"); err != nil {
		t.Fatalf("put via chain: %v", err)
	}
	v, _, _ = c.Get(context.Background(), "k", false)
	if v != "updated" {
		t.Fatalf("value after chain put = %q", v)
	}
}

// TestRedirectLoopBailsOut verifies A->B->A->... hits the max-hops error.
func TestRedirectLoopBailsOut(t *testing.T) {
	var aURL, bURL string
	a := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, bURL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	b := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, aURL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	aURL, bURL = a.URL, b.URL
	defer a.Close()
	defer b.Close()

	c := New(Options{Timeout: 2 * time.Second, DiscoverPeers: []string{aURL}, BackoffStart: time.Millisecond})
	_, _, err := c.Get(context.Background(), "k", false)
	if !errors.Is(err, ErrTooManyRedirects) {
		t.Fatalf("get in loop = %v, want ErrTooManyRedirects", err)
	}
}

// TestRetryOn503ThenRecover checks that a 503-storm gives way to success.
func TestRetryOn503ThenRecover(t *testing.T) {
	n := newLeader(map[string]string{"k": "v"})
	n.fail503.Store(2) // first two attempts fail
	url := startNode(t, n)
	c := New(Options{
		Timeout:       2 * time.Second,
		MaxRetries:    5,
		BackoffStart:  5 * time.Millisecond,
		DiscoverPeers: []string{url},
	})
	if err := c.Put(context.Background(), "k", "v2"); err != nil {
		t.Fatalf("put after 503s: %v", err)
	}
	if got := n.hits.Load(); got < 3 {
		t.Fatalf("hits = %d, want >= 3 (two 503s then success)", got)
	}
}

// Test503WithNoRecovery verifies retries exhaust into ErrClusterUnavailable.
func Test503WithNoRecovery(t *testing.T) {
	n := newLeader(nil)
	n.fail503.Store(1 << 30) // effectively always 503
	url := startNode(t, n)
	c := New(Options{
		Timeout:       500 * time.Millisecond,
		MaxRetries:    2,
		BackoffStart:  5 * time.Millisecond,
		DiscoverPeers: []string{url},
	})
	err := c.Put(context.Background(), "k", "v")
	if !errors.Is(err, ErrClusterUnavailable) {
		t.Fatalf("put on dead cluster = %v, want ErrClusterUnavailable", err)
	}
}

// TestContextCancelledMidBackoff checks ctx cancellation during the wait.
func TestContextCancelledMidBackoff(t *testing.T) {
	n := newLeader(nil)
	n.fail503.Store(1 << 30)
	url := startNode(t, n)
	c := New(Options{
		Timeout:       500 * time.Millisecond,
		MaxRetries:    5,
		BackoffStart:  10 * time.Second, // long enough to be cancelled inside
		DiscoverPeers: []string{url},
	})
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	err := c.Put(ctx, "k", "v")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("put cancelled = %v, want context deadline exceeded", err)
	}
}

// TestContextCancelledBeforeRequest checks ctx already dead at entry.
func TestContextCancelledBeforeRequest(t *testing.T) {
	url := startNode(t, newLeader(nil))
	c := New(Options{DiscoverPeers: []string{url}})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := c.Put(ctx, "k", "v"); !errors.Is(err, context.Canceled) {
		t.Fatalf("put with dead ctx = %v, want context canceled", err)
	}
}

// TestQuorumGetPreserved checks the quorum flag rides along the redirect.
func TestQuorumGetPreserved(t *testing.T) {
	var seenQuery atomic.Value
	leader := newLeader(map[string]string{"k": "q"})
	leaderURL := startNode(t, leader)
	follower := &nodeState{kv: map[string]string{}, leaderURL: leaderURL}
	startNode(t, follower) // registered for cleanup

	// Wrap the follower to capture the query string on the first request.
	mux := http.NewServeMux()
	seenQuery.Store("")
	mux.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		seenQuery.Store(r.URL.RawQuery)
		follower.serveHTTP(w, r)
	})
	wrapped := httptest.NewServer(mux)
	defer wrapped.Close()

	c := New(Options{Timeout: 2 * time.Second, DiscoverPeers: []string{wrapped.URL}})
	v, found, err := c.Get(context.Background(), "k", true)
	if err != nil || !found || v != "q" {
		t.Fatalf("quorum get = (%q %v %v)", v, found, err)
	}
	if q := seenQuery.Load().(string); q != "quorum=true" {
		t.Fatalf("query = %q, want quorum=true", q)
	}
}

// TestNoTarget verifies the misconfiguration guard.
func TestNoTarget(t *testing.T) {
	c := New(Options{})
	if err := c.Put(context.Background(), "k", "v"); err == nil {
		t.Fatal("put without target succeeded")
	}
}

// TestUnexpectedStatus verifies non-success terminal codes error out.
func TestUnexpectedStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTeapot)
	}))
	defer srv.Close()
	c := New(Options{Timeout: time.Second, DiscoverPeers: []string{srv.URL}})
	if err := c.Put(context.Background(), "k", "v"); err == nil {
		t.Fatal("put to teapot succeeded")
	}
}

// TestRedirectWithoutLocation verifies a location-less 307 errors cleanly.
func TestRedirectWithoutLocation(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer srv.Close()
	c := New(Options{Timeout: time.Second, DiscoverPeers: []string{srv.URL}})
	if err := c.Put(context.Background(), "k", "v"); err == nil {
		t.Fatal("put with location-less 307 succeeded")
	}
}

// TestPutBodySurvivesRedirects checks the body is re-sent on every hop.
func TestPutBodySurvivesRedirects(t *testing.T) {
	var bodies []string
	var mu sync.Mutex
	leader := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		bodies = append(bodies, string(b))
		mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	}))
	follower := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, leader.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer leader.Close()
	defer follower.Close()

	c := New(Options{Timeout: 2 * time.Second, DiscoverPeers: []string{follower.URL}})
	if err := c.Put(context.Background(), "k", "payload"); err != nil {
		t.Fatalf("put: %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 1 || bodies[0] != "payload" {
		t.Fatalf("bodies = %v, want one payload", bodies)
	}
}

// TestEscapeKey checks reserved characters are percent-encoded.
func TestEscapeKey(t *testing.T) {
	if got := escapeKey("a b/c"); got != "a%20b%2Fc" {
		t.Fatalf("escapeKey = %q", got)
	}
	if got := escapeKey("plain-key_1.~"); got != "plain-key_1.~" {
		t.Fatalf("escapeKey = %q", got)
	}
}

// TestResolveURL checks relative and absolute redirect targets.
func TestResolveURL(t *testing.T) {
	cases := []struct{ from, loc, want string }{
		{"http://a/x/y", "http://b/z", "http://b/z"},
		{"http://a/x/y", "/kv/k", "http://a/kv/k"},
		{"http://a/x", "kv/k", "http://a/kv/k"},
	}
	for _, tc := range cases {
		if got := resolveURL(tc.from, tc.loc); got != tc.want {
			t.Errorf("resolveURL(%q, %q) = %q, want %q", tc.from, tc.loc, got, tc.want)
		}
	}
}

// TestBaseURL checks scheme and path stripping.
func TestBaseURL(t *testing.T) {
	if got := baseURL("http://h:1/kv/k?quorum=true"); got != "http://h:1" {
		t.Fatalf("baseURL = %q", got)
	}
	if got := baseURL("h:1/kv"); got != "h:1" {
		t.Fatalf("baseURL = %q", got)
	}
}

// TestDiscoveryFindsLeaderFromFollower verifies a 503 on a follower triggers
// discovery that lands the request on the leader.
func TestDiscoveryFindsLeaderFromFollower(t *testing.T) {
	leader := newLeader(map[string]string{"k": "v"})
	leaderURL := startNode(t, leader)
	follower := newFollower("") // no leader known -> 503
	followerURL := startNode(t, follower)

	c := New(Options{
		Timeout:       2 * time.Second,
		MaxRetries:    5,
		BackoffStart:  5 * time.Millisecond,
		DiscoverPeers: []string{followerURL, leaderURL},
	})
	// The follower answers 503; discovery polls both peers and finds the
	// leader; the retry then succeeds there.
	v, found, err := c.Get(context.Background(), "k", false)
	if err != nil || !found || v != "v" {
		t.Fatalf("get via discovery = (%q %v %v)", v, found, err)
	}
}

// TestDefaults verifies the documented default options.
func TestDefaults(t *testing.T) {
	c := New(Options{})
	if c.opts.Timeout != defaultTimeout {
		t.Errorf("timeout = %v", c.opts.Timeout)
	}
	if c.opts.MaxRetries != defaultMaxRetries {
		t.Errorf("retries = %d", c.opts.MaxRetries)
	}
	if c.opts.BackoffStart != defaultBackoff {
		t.Errorf("backoff = %v", c.opts.BackoffStart)
	}
}
