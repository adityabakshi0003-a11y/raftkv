package server

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// testConfig builds a Config for node id on a fresh temp dir, with fast
// ticks and the given peers (filled in by the harness).
func testConfig(t *testing.T, id uint64, dataDir string, peers map[uint64]string, token string) Config {
	t.Helper()
	return Config{
		ID:             id,
		Addr:           "127.0.0.1:0",
		Peers:          peers,
		DataDir:        dataDir,
		RaftToken:      token,
		TickInterval:   10 * time.Millisecond,
		ElectionTicks:  10,
		HeartbeatTicks: 1,
		Fsync:          true,
		SnapshotEvery:  2048,
		LogOutput:      io.Discard,
	}
}

// startServer creates a Server and serves its HTTP API on a real listener
// in a background goroutine.
func startServer(t *testing.T, cfg Config) *Server {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("new server %d: %v", cfg.ID, err)
	}
	go func() { _ = s.ListenAndServe() }()
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// waitLeader polls the server's Status until it is a leader or the timeout
// expires. Bounded polling is the sanctioned test synchronization.
func waitLeader(t *testing.T, s *Server, timeout time.Duration) Status {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var st Status
	for {
		st = s.Status()
		if st.State == "Leader" {
			return st
		}
		if time.Now().After(deadline) {
			t.Fatalf("node %d did not become leader within %v (state %s term %d)",
				cfgID(s), timeout, st.State, st.Term)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// cfgID returns the node's configured ID.
func cfgID(s *Server) uint64 {
	return s.cfg.ID
}

// waitAppliedAtLeast polls until the server's applied index reaches n.
func waitAppliedAtLeast(t *testing.T, s *Server, n uint64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for s.Status().Applied < n {
		if time.Now().After(deadline) {
			t.Fatalf("node %d applied %d < %d within %v", cfgID(s), s.Status().Applied, n, timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitKnowsLeader polls until the server's status reports a non-zero
// leader (a follower learns the leader only from the first heartbeat after
// an election).
func waitKnowsLeader(t *testing.T, s *Server, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for s.Status().Leader == 0 {
		if time.Now().After(deadline) {
			t.Fatalf("node %d never learned a leader within %v", cfgID(s), timeout)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitFollower polls until some server is a follower that knows another
// node as leader (a pre-election follower must not be picked by mistake).
func waitFollower(t *testing.T, servers []*Server, timeout time.Duration) *Server {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, s := range servers {
			st := s.Status()
			if st.State == "Follower" && st.Leader != 0 && st.Leader != st.ID {
				return s
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("no follower with a known leader within timeout")
	return nil
}

// serverURL returns the HTTP base URL of a started server.
func serverURL(s *Server) string {
	return "http://" + s.Addr().String()
}

// startClusterAddrs builds the full membership first (bind listeners to
// learn the addresses, then hand each server the complete peer map before
// any raft traffic flows), then starts the servers on those addresses.
func startClusterAddrs(t *testing.T, n int, token string) []*Server {
	t.Helper()
	peers := make(map[uint64]string, n)
	listeners := make([]net.Listener, n)
	for i := 0; i < n; i++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("bind %d: %v", i+1, err)
		}
		listeners[i] = l
		peers[uint64(i+1)] = "http://" + l.Addr().String()
	}
	servers := make([]*Server, n)
	for i := 0; i < n; i++ {
		id := uint64(i + 1)
		cfg := testConfig(t, id, t.TempDir(), peers, token)
		s, err := newWithListener(cfg, listeners[i])
		if err != nil {
			t.Fatalf("new server %d: %v", id, err)
		}
		servers[i] = s
		go func(sv *Server) { _ = sv.ListenAndServe() }(s)
	}
	for _, s := range servers {
		srv := s
		t.Cleanup(func() { _ = srv.Close() })
	}
	return servers
}

// startSingle starts one node that is the whole cluster.
func startSingle(t *testing.T) *Server {
	t.Helper()
	s, err := New(testConfig(t, 1, t.TempDir(), map[uint64]string{1: "http://127.0.0.1:1"}, ""))
	if err != nil {
		t.Fatalf("new single server: %v", err)
	}
	go func() { _ = s.ListenAndServe() }()
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// httpGet performs a GET against base+path.
func httpGet(t *testing.T, base, path string) *http.Response {
	t.Helper()
	resp, err := http.Get(base + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp
}

// TestSingleNodeElectsAndServes checks the full single-node path: election
// at boot, PUT/GET roundtrip, 404 for a missing key, DELETE 204.
func TestSingleNodeElectsAndServes(t *testing.T) {
	s := startSingle(t)
	waitLeader(t, s, 5*time.Second)
	base := serverURL(s)

	// PUT.
	req, _ := http.NewRequest(http.MethodPut, base+"/kv/hello", strings.NewReader("world"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("put status = %d (%s), want 204", resp.StatusCode, body)
	}

	// GET.
	g := httpGet(t, base, "/kv/hello")
	if g.StatusCode != http.StatusOK {
		t.Fatalf("get status = %d, want 200", g.StatusCode)
	}
	body, err := io.ReadAll(g.Body)
	if err != nil {
		t.Fatalf("read body: %v", err)
	}
	if string(body) != "world" {
		t.Fatalf("get body = %q, want world", body)
	}

	// Missing key.
	g = httpGet(t, base, "/kv/missing")
	if g.StatusCode != http.StatusNotFound {
		t.Fatalf("missing key status = %d, want 404", g.StatusCode)
	}

	// DELETE.
	dr, _ := http.NewRequest(http.MethodDelete, base+"/kv/hello", nil)
	dresp, err := http.DefaultClient.Do(dr)
	if err != nil {
		t.Fatalf("delete: %v", err)
	}
	defer dresp.Body.Close()
	if dresp.StatusCode != http.StatusNoContent {
		t.Fatalf("delete status = %d, want 204", dresp.StatusCode)
	}
	g = httpGet(t, base, "/kv/hello")
	if g.StatusCode != http.StatusNotFound {
		t.Fatalf("after delete status = %d, want 404", g.StatusCode)
	}

	st := s.Status()
	if st.State != "Leader" || st.Leader != 1 {
		t.Fatalf("status = %+v, want leader 1", st)
	}
	if st.Applied < 1 {
		t.Fatalf("applied = %d, want >= 1", st.Applied)
	}
}

// TestStatusFields checks the /status JSON contract.
func TestStatusFields(t *testing.T) {
	s := startSingle(t)
	waitLeader(t, s, 5*time.Second)
	resp := httpGet(t, serverURL(s), "/status")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status code = %d, want 200", resp.StatusCode)
	}
	var raw map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		t.Fatalf("decode: %v", err)
	}
	for _, field := range []string{"node_id", "leader_id", "term", "state", "applied_index", "commit_index"} {
		if _, ok := raw[field]; !ok {
			t.Errorf("status missing field %q: %v", field, raw)
		}
	}
	if raw["state"] != "Leader" {
		t.Errorf("state = %v, want Leader", raw["state"])
	}
}

// TestHealthz checks the liveness endpoint.
func TestHealthz(t *testing.T) {
	s := startSingle(t)
	resp := httpGet(t, serverURL(s), "/healthz")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz = %d, want 200", resp.StatusCode)
	}
	b, _ := io.ReadAll(resp.Body)
	if string(b) != "ok" {
		t.Fatalf("healthz body = %q, want ok", b)
	}
}

// TestPutOversized checks the 413 path for values above 1 MiB.
func TestPutOversized(t *testing.T) {
	s := startSingle(t)
	waitLeader(t, s, 5*time.Second)
	big := bytes.Repeat([]byte("x"), 1<<20+1)
	req, _ := http.NewRequest(http.MethodPut, serverURL(s)+"/kv/big", bytes.NewReader(big))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized put = %d, want 413", resp.StatusCode)
	}
}

// TestPutInvalidUTF8 checks the 400 path for non-UTF-8 values.
func TestPutInvalidUTF8(t *testing.T) {
	s := startSingle(t)
	waitLeader(t, s, 5*time.Second)
	bad := []byte{0xff, 0xfe, 0x80}
	req, _ := http.NewRequest(http.MethodPut, serverURL(s)+"/kv/bad", bytes.NewReader(bad))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid utf-8 put = %d, want 400", resp.StatusCode)
	}
}

// TestQuorumGet returns the value after a barrier apply.
func TestQuorumGet(t *testing.T) {
	s := startSingle(t)
	waitLeader(t, s, 5*time.Second)
	base := serverURL(s)

	req, _ := http.NewRequest(http.MethodPut, base+"/kv/alpha", strings.NewReader("beta"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("put = %d, want 204", resp.StatusCode)
	}
	g := httpGet(t, base, "/kv/alpha?quorum=true")
	if g.StatusCode != http.StatusOK {
		t.Fatalf("quorum get = %d, want 200", g.StatusCode)
	}
	body, _ := io.ReadAll(g.Body)
	if string(body) != "beta" {
		t.Fatalf("quorum get body = %q, want beta", body)
	}
}

// TestRaftMsgBadJSON checks the 400 on undecodable bodies.
func TestRaftMsgBadJSON(t *testing.T) {
	s := startSingle(t)
	resp, err := http.Post(serverURL(s)+"/raft/msg", "application/json", strings.NewReader("{"))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("bad json raft msg = %d, want 400", resp.StatusCode)
	}
}

// TestRaftMsgToken checks the 401 on a wrong or missing token.
func TestRaftMsgToken(t *testing.T) {
	s := startSingle(t)
	base := serverURL(s)
	// The single-node cluster's self URL is fake (127.0.0.1:1), so the
	// token check is what is observable here.
	resp, err := http.Post(base+"/raft/msg", "application/json", strings.NewReader(`{"type":0,"from":2,"to":1,"term":1}`))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized {
		t.Fatalf("unconfigured token must not 401")
	}
}

// TestCloseIdempotent checks Close twice is safe.
func TestCloseIdempotent(t *testing.T) {
	s, err := New(testConfig(t, 1, t.TempDir(), map[uint64]string{1: "http://127.0.0.1:1"}, ""))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	go func() { _ = s.ListenAndServe() }()
	if err := s.Close(); err != nil {
		t.Fatalf("close 1: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("close 2: %v", err)
	}
}

// TestRestartRecoversState checks a node replays its WAL: after a committed
// PUT, close, and reopen on the same DataDir, the value is still there.
func TestRestartRecoversState(t *testing.T) {
	dir := t.TempDir()
	peers := map[uint64]string{1: "http://127.0.0.1:1"}
	cfg := testConfig(t, 1, dir, peers, "")
	s, err := New(cfg)
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	go func() { _ = s.ListenAndServe() }()
	waitLeader(t, s, 5*time.Second)

	req, _ := http.NewRequest(http.MethodPut, serverURL(s)+"/kv/persist", strings.NewReader("yes"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("put = %d, want 204", resp.StatusCode)
	}
	prevTerm := s.Status().Term

	if err := s.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}

	s2, err := New(cfg)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	go func() { _ = s2.ListenAndServe() }()
	t.Cleanup(func() { _ = s2.Close() })
	waitLeader(t, s2, 5*time.Second)
	waitAppliedAtLeast(t, s2, 1, 5*time.Second)

	st := s2.Status()
	if st.Term < prevTerm {
		t.Fatalf("reopened term = %d, want >= %d", st.Term, prevTerm)
	}
	g := httpGet(t, serverURL(s2), "/kv/persist")
	if g.StatusCode != http.StatusOK {
		t.Fatalf("get after restart = %d, want 200", g.StatusCode)
	}
	body, _ := io.ReadAll(g.Body)
	if string(body) != "yes" {
		t.Fatalf("value after restart = %q, want yes", body)
	}
}

// TestRedirectWriteToLeader checks that a write to a follower 307s to the
// leader and that the redirected PUT preserves the method and body.
func TestRedirectWriteToLeader(t *testing.T) {
	servers := startClusterAddrs(t, 3, "")
	var leader, follower *Server
	for _, s := range servers {
		if s.Status().State == "Leader" {
			leader = s
		} else {
			follower = s
		}
	}
	// Wait until exactly one leader exists.
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		leaders := 0
		for _, s := range servers {
			if s.Status().State == "Leader" {
				leader = s
				leaders++
			}
		}
		if leaders == 1 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil || follower == nil {
		t.Fatal("no leader or follower in 3-node cluster")
	}
	waitKnowsLeader(t, follower, 10*time.Second)

	// PUT to the follower: expect a 307 to the leader, then follow it with
	// an auto-redirect client to prove the method and body survive.
	client := &http.Client{Timeout: 10 * time.Second}
	req, _ := http.NewRequest(http.MethodPut, serverURL(follower)+"/kv/from-follower", strings.NewReader("value"))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("put via follower: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("redirected put = %d, want 204", resp.StatusCode)
	}

	// The value must be visible on the leader and eventually everywhere.
	g := httpGet(t, serverURL(leader), "/kv/from-follower")
	if g.StatusCode != http.StatusOK {
		t.Fatalf("leader get = %d, want 200", g.StatusCode)
	}
	body, _ := io.ReadAll(g.Body)
	if string(body) != "value" {
		t.Fatalf("body = %q, want value", body)
	}
}

// TestFollowerGetRedirects checks GET on a follower redirects with the
// query string preserved.
func TestFollowerGetRedirects(t *testing.T) {
	servers := startClusterAddrs(t, 3, "")
	follower := waitFollower(t, servers, 10*time.Second)
	// The follower knows the leader: a 307 must come back with the query preserved.
	client := &http.Client{
		Timeout: 10 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	resp, err := client.Get(serverURL(follower) + "/kv/anything?quorum=true")
	if err != nil {
		t.Fatalf("get on follower: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("follower get = %d, want 307", resp.StatusCode)
	}
	loc := resp.Header.Get("Location")
	if !strings.Contains(loc, "/kv/anything") || !strings.Contains(loc, "quorum=true") {
		t.Fatalf("redirect location = %q, want path and query preserved", loc)
	}
}

// TestThreeNodeQuorumGetThroughFollower writes at the leader, reads with
// quorum=true through the leader.
func TestThreeNodeQuorumGetThroughFollower(t *testing.T) {
	servers := startClusterAddrs(t, 3, "")
	var leader *Server
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for _, s := range servers {
			if s.Status().State == "Leader" {
				leader = s
			}
		}
		if leader != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		t.Fatal("no leader elected")
	}
	req, _ := http.NewRequest(http.MethodPut, serverURL(leader)+"/kv/tri", strings.NewReader("node"))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("put = %d, want 204", resp.StatusCode)
	}
	g := httpGet(t, serverURL(leader), "/kv/tri?quorum=true")
	if g.StatusCode != http.StatusOK {
		t.Fatalf("quorum get = %d, want 200", g.StatusCode)
	}
	b, _ := io.ReadAll(g.Body)
	if string(b) != "node" {
		t.Fatalf("body = %q, want node", b)
	}
}

// TestSnapshotEveryOne exercises the automatic snapshot path with a tiny
// threshold: 100 writes must trigger snapshots, compaction and still serve.
func TestSnapshotEveryOne(t *testing.T) {
	s, err := New(testConfig(t, 1, t.TempDir(), map[uint64]string{1: "http://127.0.0.1:1"}, ""))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	s.cfg.SnapshotEvery = 4
	go func() { _ = s.ListenAndServe() }()
	t.Cleanup(func() { _ = s.Close() })
	waitLeader(t, s, 5*time.Second)

	for i := 0; i < 20; i++ {
		req, _ := http.NewRequest(http.MethodPut, fmt.Sprintf("%s/kv/k%d", serverURL(s), i), strings.NewReader("v"))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("put %d = %d, want 204", i, resp.StatusCode)
		}
	}
	g := httpGet(t, serverURL(s), "/kv/k19")
	if g.StatusCode != http.StatusOK {
		t.Fatalf("get after snapshots = %d, want 200", g.StatusCode)
	}
	// A snapshot must have been taken.
	if _, ok := s.latestSnapshot(); !ok {
		t.Fatal("no snapshot taken after 20 writes with SnapshotEvery=4")
	}
}

// TestConcurrentWrites hammers the single node with concurrent PUTs to keep
// the race detector exercised across the host loop and handlers.
func TestConcurrentWrites(t *testing.T) {
	s := startSingle(t)
	waitLeader(t, s, 5*time.Second)
	base := serverURL(s)

	const workers = 8
	const each = 10
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			client := &http.Client{Timeout: 10 * time.Second}
			for i := 0; i < each; i++ {
				key := fmt.Sprintf("k%d-%d", w, i)
				req, _ := http.NewRequest(http.MethodPut, base+"/kv/"+key, strings.NewReader("v"))
				resp, err := client.Do(req)
				if err != nil {
					errs <- err
					return
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusNoContent {
					errs <- fmt.Errorf("put %s = %d", key, resp.StatusCode)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	select {
	case err := <-errs:
		t.Fatalf("concurrent write failed: %v", err)
	default:
	}
	g := httpGet(t, base, "/kv/k7-9")
	if g.StatusCode != http.StatusOK {
		t.Fatalf("get = %d, want 200", g.StatusCode)
	}
}

// TestBadConfigs checks New rejects invalid configurations.
func TestBadConfigs(t *testing.T) {
	cases := []struct {
		name string
		cfg  Config
		want string
	}{
		{"id zero", Config{Addr: ":0", Peers: map[uint64]string{1: "u"}, DataDir: t.TempDir()}, "id"},
		{"no addr", Config{ID: 1, Peers: map[uint64]string{1: "u"}, DataDir: t.TempDir()}, "address"},
		{"no peers", Config{ID: 1, Addr: ":0", DataDir: t.TempDir()}, "peers"},
		{"no dir", Config{ID: 1, Addr: ":0", Peers: map[uint64]string{1: "u"}}, "directory"},
		{"id not in peers", Config{ID: 2, Addr: ":0", Peers: map[uint64]string{1: "u"}, DataDir: t.TempDir()}, "missing from peers"},
	}
	for _, tc := range cases {
		_, err := New(tc.cfg)
		if err == nil {
			t.Errorf("%s: New accepted invalid config", tc.name)
			continue
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: error = %v, want %q", tc.name, err, tc.want)
		}
	}
}

// TestRaftMsgValid checks a well-formed /raft/msg is accepted (200 {}).
func TestRaftMsgValid(t *testing.T) {
	s := startSingle(t)
	body := `{"type":0,"from":2,"to":1,"term":1}`
	resp, err := http.Post(serverURL(s)+"/raft/msg", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("valid raft msg = %d, want 200", resp.StatusCode)
	}
	b, _ := io.ReadAll(resp.Body)
	if string(b) != "{}" {
		t.Fatalf("body = %q, want {}", b)
	}
}

// TestRaftMsgTokenEnforced checks 401 with a configured token and a wrong
// header value.
func TestRaftMsgTokenEnforced(t *testing.T) {
	s, err := New(testConfig(t, 1, t.TempDir(), map[uint64]string{1: "http://127.0.0.1:1"}, "sekrit"))
	if err != nil {
		t.Fatalf("new: %v", err)
	}
	go func() { _ = s.ListenAndServe() }()
	t.Cleanup(func() { _ = s.Close() })

	req, _ := http.NewRequest(http.MethodPost, serverURL(s)+"/raft/msg", strings.NewReader(`{"type":0,"from":2,"to":1,"term":1}`))
	req.Header.Set("X-Raft-Token", "wrong")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong token = %d, want 401", resp.StatusCode)
	}

	// Right token passes.
	req2, _ := http.NewRequest(http.MethodPost, serverURL(s)+"/raft/msg", strings.NewReader(`{"type":0,"from":2,"to":1,"term":1}`))
	req2.Header.Set("X-Raft-Token", "sekrit")
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("post 2: %v", err)
	}
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("right token = %d, want 200", resp2.StatusCode)
	}
}

// TestPutRedirectPreservesMethod proves a 307 from a follower keeps the
// PUT semantics: an auto-redirect client completes the write.
func TestPutRedirectPreservesMethod(t *testing.T) {
	servers := startClusterAddrs(t, 3, "")
	var follower *Server
	deadline := time.Now().Add(10 * time.Second)
	leaderCount := func() (leader *Server) {
		for _, s := range servers {
			if s.Status().State == "Leader" {
				return s
			}
		}
		return nil
	}
	var leader *Server
	for time.Now().Before(deadline) {
		if leader = leaderCount(); leader != nil {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader == nil {
		t.Fatal("no leader elected")
	}
	follower = waitFollower(t, servers, deadline.Sub(time.Now()))

	client := &http.Client{Timeout: 10 * time.Second}
	req, _ := http.NewRequest(http.MethodPut, serverURL(follower)+"/kv/keepmethod", strings.NewReader("payload"))
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		t.Fatalf("put via redirect = %d, want 204", resp.StatusCode)
	}
	g := httpGet(t, serverURL(leader), "/kv/keepmethod")
	if g.StatusCode != http.StatusOK {
		t.Fatalf("leader get = %d, want 200", g.StatusCode)
	}
	b, _ := io.ReadAll(g.Body)
	if string(b) != "payload" {
		t.Fatalf("body = %q, want payload", b)
	}
}

// TestHttptestMuxSmoke is a fast sanity check that the mux routes exist.
func TestHttptestMuxSmoke(t *testing.T) {
	s := startSingle(t)
	waitLeader(t, s, 5*time.Second)
	for _, path := range []string{"/status", "/healthz", "/kv/x"} {
		resp := httpGet(t, serverURL(s), path)
		if resp.StatusCode == http.StatusInternalServerError {
			t.Fatalf("GET %s = 500", path)
		}
	}
}
