package server

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestRedirectKeepsEscapedKey verifies the 307 Location preserves the
// percent-encoded key path (review blocker: the decoded r.URL.Path turned
// /kv/a%2Fb into /kv/a/b, which the leader's mux 404s, breaking
// write-through-follower for keys with reserved characters).
func TestRedirectKeepsEscapedKey(t *testing.T) {
	servers := startClusterAddrs(t, 3, "")
	defer func() {
		for _, s := range servers {
			s.Close()
		}
	}()
	deadline := time.Now().Add(10 * time.Second)
	var leader *Server
	for time.Now().Before(deadline) {
		for _, s := range servers {
			if s.Status().State == "Leader" {
				leader = s
				break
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
	follower := waitFollower(t, servers, 10*time.Second)

	// Key "a/b" percent-encodes to a%2Fb; the redirect must keep it.
	noFollow := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	req, _ := http.NewRequest(http.MethodPut, serverURL(follower)+"/kv/a%2Fb", strings.NewReader("v"))
	resp, err := noFollow.Do(req)
	if err != nil {
		t.Fatalf("put via follower: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTemporaryRedirect {
		t.Fatalf("put via follower = %d, want 307", resp.StatusCode)
	}
	loc := resp.Header.Get("Location")
	if !strings.Contains(loc, "/kv/a%2Fb") {
		t.Fatalf("Location = %q, want escaped key a%%2Fb", loc)
	}

	// Follow the redirect to the leader manually: PUT must succeed (204),
	// not 404.
	req2, _ := http.NewRequest(http.MethodPut, loc, strings.NewReader("v"))
	final, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatalf("put after redirect: %v", err)
	}
	defer final.Body.Close()
	if final.StatusCode != http.StatusNoContent {
		t.Fatalf("put after redirect = %d, want 204", final.StatusCode)
	}

	// The key must read back on the leader through the same escaping path.
	g := httpGet(t, serverURL(leader), "/kv/a%2Fb")
	defer g.Body.Close()
	b, _ := io.ReadAll(g.Body)
	if g.StatusCode != http.StatusOK || string(b) != "v" {
		t.Fatalf("get = %d %q, want 200 v", g.StatusCode, string(b))
	}
}
