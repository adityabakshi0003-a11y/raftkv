//go:build integration

// Package integration runs the SPEC §10 end-to-end scenarios: three real
// raftkv servers on loopback HTTP with real WALs in temp data dirs, driven
// through the public server and client packages exactly like production.
//
// Harness notes:
//
//   - Addresses: the peers map is static, so every node's address must be
//     known before any server starts and must survive restarts. Each
//     address is reserved by briefly binding an ephemeral listener
//     (127.0.0.1:0), recording the address and releasing it, then handing
//     that exact address to server.New. The tiny race between release and
//     re-bind is absorbed by a retry loop in startNode (also used when a
//     node rebinds its own address after a Close in the restart scenarios).
//   - Synchronization: bounded polling helpers only (20ms poll interval
//     inside a deadline), no unbounded sleeps; every client call carries a
//     context deadline.
//   - Timing: TickInterval 10ms with ElectionTicks 5 gives election timeouts
//     of 50-100ms, so a 5s poll budget is generous.
package integration

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/adityabakshi0003-a11y/raftkv/internal/client"
	"github.com/adityabakshi0003-a11y/raftkv/internal/server"
)

// cluster timing and polling constants.
const (
	tickInterval  = 10 * time.Millisecond
	electionTicks = 5
	pollInterval  = 20 * time.Millisecond
	pollBudget    = 5 * time.Second  // election / leader-change budget
	drainBudget   = 10 * time.Second // catch-up / recovery budget
	requestBudget = 3 * time.Second  // per client call
)

// cluster bundles the servers of one 3-node cluster with the static peer
// map, per-node data directories and reserved raw addresses, so restart
// scenarios can rebuild a node on exactly the same address and disk.
type cluster struct {
	servers  []*server.Server // servers[i] has ID i+1
	peers    map[uint64]string
	addrs    []string // addrs[i] is node i+1's "host:port" (Addr, not URL)
	dataDirs []string // dataDirs[i] belongs to node i+1
}

// reserveAddr reserves one loopback address by binding and releasing an
// ephemeral listener. The released port is immediately claimed by the
// caller's server.New; the retry loop there absorbs the tiny race.
func reserveAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve addr: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("release reserved addr: %v", err)
	}
	return addr
}

// nodeConfig builds the server Config for node id at addr with the full
// static peers map and the given data dir.
func nodeConfig(id uint64, addr string, peers map[uint64]string, dataDir string) server.Config {
	return server.Config{
		ID:             id,
		Addr:           addr,
		Peers:          peers,
		DataDir:        dataDir,
		TickInterval:   tickInterval,
		ElectionTicks:  electionTicks,
		HeartbeatTicks: 1,
		Fsync:          true,
		LogOutput:      testLogOutput{},
	}
}

// testLogOutput discards node log lines; the tests assert on HTTP responses
// and Status instead of stderr chatter.
type testLogOutput struct{}

func (testLogOutput) Write(p []byte) (int, error) { return len(p), nil }

// startNode creates a server for node id on addr (retrying the bind for
// the reserve-and-release pattern), serves it in the background and
// registers cleanup. It returns the server.
func startNode(t *testing.T, id uint64, addr string, peers map[uint64]string, dataDir string) *server.Server {
	t.Helper()
	var (
		s   *server.Server
		err error
	)
	for attempt := 0; attempt < 100; attempt++ {
		s, err = server.New(nodeConfig(id, addr, peers, dataDir))
		if err == nil {
			break
		}
		time.Sleep(pollInterval)
	}
	if err != nil {
		t.Fatalf("start node %d at %s: %v", id, addr, err)
	}
	go func() { _ = s.ListenAndServe() }()
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// startCluster brings up a fresh 3-node cluster with reserved addresses
// and one temp data dir per node.
func startCluster(t *testing.T) *cluster {
	t.Helper()
	addrs := []string{reserveAddr(t), reserveAddr(t), reserveAddr(t)}
	peers := make(map[uint64]string, 3)
	for i, addr := range addrs {
		peers[uint64(i+1)] = "http://" + addr
	}
	c := &cluster{
		servers:  make([]*server.Server, 3),
		peers:    peers,
		addrs:    addrs,
		dataDirs: []string{t.TempDir(), t.TempDir(), t.TempDir()},
	}
	for i := range addrs {
		c.servers[i] = startNode(t, uint64(i+1), addrs[i], peers, c.dataDirs[i])
	}
	return c
}

// url returns the base URL of a server.
func url(s *server.Server) string {
	return "http://" + s.Addr().String()
}

// newClient builds a client over the given peer URLs.
func newClient(urls []string, timeout time.Duration, retries int) *client.Client {
	return client.New(client.Options{
		Timeout:       timeout,
		MaxRetries:    retries,
		BackoffStart:  50 * time.Millisecond,
		DiscoverPeers: urls,
	})
}

// callCtx returns a per-call context deadline.
func callCtx(t *testing.T) (context.Context, context.CancelFunc) {
	t.Helper()
	return context.WithTimeout(context.Background(), requestBudget)
}

// waitForLeader polls until exactly one of servers reports Leader and
// returns it. It fails the test on timeout.
func waitForLeader(t *testing.T, servers []*server.Server, budget time.Duration) *server.Server {
	t.Helper()
	deadline := time.Now().Add(budget)
	for time.Now().Before(deadline) {
		var leader *server.Server
		for _, s := range servers {
			if s.Status().State == "Leader" {
				if leader != nil {
					leader = nil // two leaders: keep polling
					break
				}
				leader = s
			}
		}
		if leader != nil {
			return leader
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("no unique leader within %v (states: %s / %s / %s)", budget,
		servers[0].Status().State, servers[1].Status().State, servers[2].Status().State)
	return nil
}

// waitForApplied polls until node's applied index reaches want.
func waitForApplied(t *testing.T, s *server.Server, want uint64, budget time.Duration) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for s.Status().Applied < want {
		if time.Now().After(deadline) {
			t.Fatalf("node %d applied %d < %d within %v", s.Status().ID, s.Status().Applied, want, budget)
		}
		time.Sleep(pollInterval)
	}
}

// putValue puts key=value through the cluster client and fails on error.
func putValue(t *testing.T, c *client.Client, key, value string) {
	t.Helper()
	ctx, cancel := callCtx(t)
	defer cancel()
	if err := c.Put(ctx, key, value); err != nil {
		t.Fatalf("put %q: %v", key, err)
	}
}

// getValue gets key through the cluster client and returns (value, found).
func getValue(t *testing.T, c *client.Client, key string, quorum bool) (string, bool) {
	t.Helper()
	ctx, cancel := callCtx(t)
	defer cancel()
	v, found, err := c.Get(ctx, key, quorum)
	if err != nil {
		t.Fatalf("get %q (quorum=%v): %v", key, quorum, err)
	}
	return v, found
}

// requireValue asserts the get result is (value, true).
func requireValue(t *testing.T, c *client.Client, key, want string, quorum bool) {
	t.Helper()
	v, found := getValue(t, c, key, quorum)
	if !found || v != want {
		t.Fatalf("get %q (quorum=%v) = (%q, %v), want (%q, true)", key, quorum, v, found, want)
	}
}

// requireMissing asserts the get result is not-found.
func requireMissing(t *testing.T, c *client.Client, key string) {
	t.Helper()
	v, found := getValue(t, c, key, false)
	if found {
		t.Fatalf("get %q = (%q, true), want not found", key, v)
	}
}

// requirePutErr asserts a bounded failing put: an error within maxElapsed.
func requirePutErr(t *testing.T, c *client.Client, key, value string, maxElapsed time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), maxElapsed)
	defer cancel()
	start := time.Now()
	err := c.Put(ctx, key, value)
	if err == nil {
		t.Fatalf("put %q during quorum loss: nil error, want failure", key)
	}
	if elapsed := time.Since(start); elapsed > maxElapsed {
		t.Fatalf("put during quorum loss took %v, want bounded by %v", elapsed, maxElapsed)
	}
	if !errors.Is(err, client.ErrClusterUnavailable) && !errors.Is(err, context.DeadlineExceeded) {
		t.Logf("put error (accepted shapes): %v", err)
	}
}

// waitForClusterServes polls until a put+get roundtrip through the cluster
// succeeds. Used after restarts to detect full recovery.
func waitForClusterServes(t *testing.T, urls []string, key, value string, budget time.Duration) {
	t.Helper()
	deadline := time.Now().Add(budget)
	for {
		if time.Now().After(deadline) {
			t.Fatalf("cluster did not serve writes within %v", budget)
		}
		c := newClient(urls, 2*time.Second, 2)
		ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
		err := c.Put(ctx, key, value)
		cancel()
		if err == nil {
			requireValue(t, newClient(urls, requestBudget, 3), key, value, false)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestIntegrationElectLeaderPutGet is SPEC §10 scenario 1: elect a leader,
// put/get through any node (the redirect path is exercised), the 404 path,
// and delete-then-404.
func TestIntegrationElectLeaderPutGet(t *testing.T) {
	c := startCluster(t)
	leader := waitForLeader(t, c.servers, pollBudget)

	// A follower distinct from the leader.
	var follower *server.Server
	for _, s := range c.servers {
		if s.Status().ID != leader.Status().ID {
			follower = s
			break
		}
	}
	if follower == nil {
		t.Fatal("no follower found in 3-node cluster")
	}

	// PUT through the FOLLOWER: the client targets it, receives the 307 to
	// the leader and completes the write there.
	followerOnly := newClient([]string{url(follower)}, requestBudget, 3)
	ctx, cancel := context.WithTimeout(context.Background(), requestBudget)
	defer cancel()
	if err := followerOnly.Put(ctx, "greeting", "hello"); err != nil {
		t.Fatalf("put through follower: %v", err)
	}

	// GET through any node (each redirects or serves).
	all := newClient(peerURLs(c.servers), requestBudget, 3)
	requireValue(t, all, "greeting", "hello", false)

	// GET 404 path.
	requireMissing(t, all, "no-such-key")

	// Delete then get 404.
	dctx, dcancel := callCtx(t)
	defer dcancel()
	if err := all.Delete(dctx, "greeting"); err != nil {
		t.Fatalf("delete: %v", err)
	}
	requireMissing(t, all, "greeting")
}

// peerURLs returns the URLs of every server in the list.
func peerURLs(servers []*server.Server) []string {
	out := make([]string, len(servers))
	for i, s := range servers {
		out[i] = url(s)
	}
	return out
}

// TestIntegrationLeaderFailoverKeepsCommittedData is SPEC §10 scenario 2:
// kill the leader, the cluster re-elects within 5s, and every value
// committed before the kill survives the re-election.
func TestIntegrationLeaderFailoverKeepsCommittedData(t *testing.T) {
	c := startCluster(t)
	leader := waitForLeader(t, c.servers, pollBudget)
	cl := newClient(peerURLs(c.servers), requestBudget, 3)

	const n = 10
	for i := 0; i < n; i++ {
		putValue(t, cl, fmt.Sprintf("failover-%02d", i), fmt.Sprintf("value-%02d", i))
	}
	leaderID := leader.Status().ID
	leaderCommit := leader.Status().CommitIndex
	if leaderCommit < n {
		t.Fatalf("leader commit index %d < %d writes", leaderCommit, n)
	}

	// Kill the leader.
	if err := leader.Close(); err != nil {
		t.Fatalf("close leader: %v", err)
	}

	// A new leader must be elected from the survivors within 5s.
	var survivors []*server.Server
	for _, s := range c.servers {
		if s.Status().ID != leaderID {
			survivors = append(survivors, s)
		}
	}
	newLeader := waitForLeader(t, survivors, pollBudget)
	if newLeader.Status().ID == leaderID {
		t.Fatalf("old leader %d re-elected after Close", leaderID)
	}

	// The killed node's address no longer accepts connections, so reads go
	// through a client built over the surviving peers only.
	alive := newClient(peerURLs(survivors), requestBudget, 3)

	// The new leader may still be applying the last committed batch, and
	// the pre-crash commit index only re-advances on this node once a
	// current-term entry is committed (Raft §5.4.2: commit advances through
	// a current-term entry; this core adds no leader no-op on election).
	// One post-election write seals the commit of everything beneath it.
	putValue(t, alive, "failover-seal", "post-election")
	waitForApplied(t, newLeader, leaderCommit+1, pollBudget)

	// All committed data survived the re-election.
	for i := 0; i < n; i++ {
		requireValue(t, alive, fmt.Sprintf("failover-%02d", i), fmt.Sprintf("value-%02d", i), false)
	}
	requireValue(t, alive, "failover-seal", "post-election", false)
}

// TestIntegrationNodeRestartCatchesUpFromWAL is SPEC §10 scenario 3: close
// one follower while the leader keeps committing; restart the follower on
// its own DataDir and address; it replays its WAL and catches up, then
// serves future writes.
//
// Restart-address solution: the address was reserved before the cluster
// started and belongs to this test only, so after Close the same address is
// re-bound by startNode's retry loop (up to 100 attempts, 20ms apart). The
// only competitor for the port is this process's own just-closed socket.
func TestIntegrationNodeRestartCatchesUpFromWAL(t *testing.T) {
	c := startCluster(t)
	leader := waitForLeader(t, c.servers, pollBudget)
	cl := newClient(peerURLs(c.servers), requestBudget, 3)

	// Pick the first follower (not the leader) by ID.
	var followerID uint64
	for _, s := range c.servers {
		if id := s.Status().ID; id != leader.Status().ID {
			followerID = id
			break
		}
	}
	if followerID == 0 {
		t.Fatal("no follower found")
	}

	// 5 values before the follower goes down.
	for i := 0; i < 5; i++ {
		putValue(t, cl, fmt.Sprintf("restart-%d", i), fmt.Sprintf("pre-%d", i))
	}

	// Close ONE follower.
	if err := c.servers[followerID-1].Close(); err != nil {
		t.Fatalf("close follower: %v", err)
	}

	// 5 more values while the follower is down.
	for i := 5; i < 10; i++ {
		putValue(t, cl, fmt.Sprintf("restart-%d", i), fmt.Sprintf("post-%d", i))
	}
	leader = waitForLeader(t, c.servers, pollBudget)
	targetCommit := leader.Status().CommitIndex
	if targetCommit < 10 {
		t.Fatalf("leader commit %d < 10 writes", targetCommit)
	}

	// Restart the follower on its own DataDir and the SAME address (the
	// peers map is static).
	restarted := startNode(t, followerID, c.addrs[followerID-1], c.peers, c.dataDirs[followerID-1])

	// The restarted node catches up from its WAL plus leader replication.
	waitForApplied(t, restarted, targetCommit, drainBudget)

	// It sees the values from before AND after its downtime, and the write
	// the client makes through it now commits and applies there too.
	requireValue(t, cl, "restart-0", "pre-0", false)
	requireValue(t, cl, "restart-9", "post-9", false)
	putValue(t, cl, "after-restart", "served")
	requireValue(t, cl, "after-restart", "served", false)
	waitForApplied(t, restarted, targetCommit+1, drainBudget)
}

// TestIntegrationQuorumLossAndRecovery is SPEC §10 scenario 4: close two of
// three nodes; writes fail with a clean, bounded error; restarting both
// nodes restores the cluster, the old value is intact and new writes serve.
func TestIntegrationQuorumLossAndRecovery(t *testing.T) {
	c := startCluster(t)
	leader := waitForLeader(t, c.servers, pollBudget)
	cl := newClient(peerURLs(c.servers), requestBudget, 3)

	putValue(t, cl, "survivor", "committed")
	leaderID := leader.Status().ID

	// Close both non-leader nodes: quorum is lost.
	for _, s := range c.servers {
		if s.Status().ID != leaderID {
			if err := s.Close(); err != nil {
				t.Fatalf("close node %d: %v", s.Status().ID, err)
			}
		}
	}

	// A write must fail cleanly within the client timeout (2s, 1 retry),
	// never hang: the surviving leader cannot commit.
	quorumLost := newClient([]string{url(leader)}, 2*time.Second, 1)
	requirePutErr(t, quorumLost, "doomed", "uncommitted", 6*time.Second)

	// Restart both closed nodes on their own dirs and addresses.
	for _, s := range c.servers {
		if s.Status().ID != leaderID {
			id := s.Status().ID
			c.servers[id-1] = startNode(t, id, c.addrs[id-1], c.peers, c.dataDirs[id-1])
		}
	}

	// The cluster serves writes again.
	waitForClusterServes(t, peerURLs(c.servers), "recovered", "alive", drainBudget)

	// The pre-loss committed value survived and new writes serve.
	requireValue(t, cl, "survivor", "committed", false)
	putValue(t, cl, "fresh", "post-recovery")
	requireValue(t, cl, "fresh", "post-recovery", false)
}

// TestIntegrationQuorumReadAfterLeaderChange is SPEC §10 scenario 5: the
// linearizable read (quorum=true) returns the committed value through a NEW
// leader after the old one dies, and keeps working for later writes.
func TestIntegrationQuorumReadAfterLeaderChange(t *testing.T) {
	c := startCluster(t)
	leader := waitForLeader(t, c.servers, pollBudget)
	cl := newClient(peerURLs(c.servers), requestBudget, 3)

	putValue(t, cl, "k", "v1")

	// Kill the leader; a new leader is elected from the survivors.
	leaderID := leader.Status().ID
	if err := leader.Close(); err != nil {
		t.Fatalf("close leader: %v", err)
	}
	var survivors []*server.Server
	for _, s := range c.servers {
		if s.Status().ID != leaderID {
			survivors = append(survivors, s)
		}
	}
	waitForLeader(t, survivors, pollBudget)

	// The dead node's address no longer accepts connections: rebuild the
	// client over the surviving peer list only, so every redirect target is
	// alive (a stale cached target would surface as connection refused).
	alive := newClient(peerURLs(survivors), requestBudget, 3)

	// Quorum GET through the new leader (the barrier entry commits and
	// applies before the read): returns v1 across the leader change.
	requireValue(t, alive, "k", "v1", true)

	// A later write is visible to the quorum read.
	putValue(t, alive, "k", "v2")
	requireValue(t, alive, "k", "v2", true)
}
