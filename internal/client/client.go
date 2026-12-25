// Package client is the raftkv client library: it follows leader
// redirects, retries on 503 with exponential backoff, and rediscovers the
// leader by polling peer /status endpoints when a cluster is unavailable.
//
// Read paths never mutate cluster state; writes are retried until the
// caller's context expires or the retry budget is spent.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/adityabakshi0003-a11y/raftkv/internal/server"
)

// Client defaults.
const (
	defaultTimeout      = 5 * time.Second
	defaultMaxRetries   = 5
	defaultBackoff      = 100 * time.Millisecond
	defaultMaxBackoff   = 2 * time.Second
	defaultMaxRedirects = 8
)

// ErrTooManyRedirects is returned when a leader redirect chain exceeds the
// hop limit (a sign of a misconfigured or thrashing cluster).
var ErrTooManyRedirects = errors.New("client: exceeded redirect limit")

// ErrClusterUnavailable is returned when every attempt failed and no
// leader could be found via discovery.
var ErrClusterUnavailable = errors.New("client: cluster unavailable")

// Options configures a Client. Zero values select the defaults noted per
// field.
type Options struct {
	// Timeout is the per-request timeout. Zero selects 5s.
	Timeout time.Duration
	// MaxRetries is the number of retries after the first attempt. Zero
	// selects 5. Negative disables retries.
	MaxRetries int
	// BackoffStart is the first backoff delay; each retry doubles it up to
	// 2s. Zero selects 100ms.
	BackoffStart time.Duration
	// DiscoverPeers are base URLs polled for /status when the current
	// target answers 503 or the leader is unknown.
	DiscoverPeers []string
}

// Client talks to a raftkv cluster.
type Client struct {
	opts Options
	http *http.Client
	// target is the current base URL; it is updated as redirects are
	// followed and by leader discovery.
	target string
	// lastStatus is the HTTP status of the last completed request; Get
	// uses it to distinguish 200 (found) from 404 (absent).
	lastStatus int
}

// New creates a Client. opts zero values select documented defaults; the
// first DiscoverPeers entry (when present) is the initial target.
func New(opts Options) *Client {
	if opts.Timeout <= 0 {
		opts.Timeout = defaultTimeout
	}
	if opts.MaxRetries == 0 {
		opts.MaxRetries = defaultMaxRetries
	}
	if opts.BackoffStart <= 0 {
		opts.BackoffStart = defaultBackoff
	}
	return &Client{
		opts: opts,
		http: &http.Client{
			// Redirects are followed manually so method and body survive.
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Timeout: opts.Timeout,
		},
	}
}

// Get returns the value for key and whether it exists. quorum selects the
// linearizable read. It never mutates cluster state.
func (c *Client) Get(ctx context.Context, key string, quorum bool) (string, bool, error) {
	path := "/kv/" + escapeKey(key)
	if quorum {
		path += "?quorum=true"
	}
	var body []byte
	err := c.do(ctx, http.MethodGet, path, nil, &body, okCodes(http.StatusOK, http.StatusNotFound))
	if err != nil {
		return "", false, err
	}
	if c.lastStatus != http.StatusOK {
		return "", false, nil
	}
	return string(body), true, nil
}

// Put stores value under key; it returns once the write is committed.
func (c *Client) Put(ctx context.Context, key, value string) error {
	return c.do(ctx, http.MethodPut, "/kv/"+escapeKey(key), []byte(value), nil,
		okCodes(http.StatusNoContent))
}

// Delete removes key; a missing key still succeeds (the delete is
// replicated as a no-op).
func (c *Client) Delete(ctx context.Context, key string) error {
	return c.do(ctx, http.MethodDelete, "/kv/"+escapeKey(key), nil, nil,
		okCodes(http.StatusNoContent))
}

// Status returns the cluster status of the current leader.
func (c *Client) Status(ctx context.Context) (server.Status, error) {
	var body []byte
	err := c.do(ctx, http.MethodGet, "/status", nil, &body, okCodes(http.StatusOK))
	if err != nil {
		return server.Status{}, err
	}
	var st server.Status
	if err := json.Unmarshal(body, &st); err != nil {
		return server.Status{}, fmt.Errorf("client: decode status: %w", err)
	}
	return st, nil
}

// escapeKey percent-escapes a key for a path segment. Keys are plain UTF-8
// in this API; escaping is limited to the reserved characters that would
// break routing.
func escapeKey(key string) string {
	var b strings.Builder
	for i := 0; i < len(key); i++ {
		ch := key[i]
		switch {
		case ch >= 'a' && ch <= 'z', ch >= 'A' && ch <= 'Z', ch >= '0' && ch <= '9',
			ch == '-', ch == '_', ch == '.', ch == '~':
			b.WriteByte(ch)
		default:
			b.WriteString(fmt.Sprintf("%%%02X", ch))
		}
	}
	return b.String()
}

// okCodes builds the set of terminal status codes for a request.
func okCodes(codes ...int) map[int]bool {
	m := make(map[int]bool, len(codes))
	for _, code := range codes {
		m[code] = true
	}
	return m
}

// do executes one logical request: it follows up to defaultMaxRedirects
// 307 hops manually (preserving method and body), retries 503s with
// exponential backoff (polling DiscoverPeers to find a live leader), and
// stops on the caller's context. Only codes in ok are terminal successes;
// 404 is a terminal answer (not an error) for Get.
func (c *Client) do(ctx context.Context, method, path string, body []byte, out *[]byte, ok map[int]bool) error {
	if len(c.opts.DiscoverPeers) > 0 && c.target == "" {
		c.target = c.opts.DiscoverPeers[0]
	}
	if c.target == "" {
		return errors.New("client: no target server configured")
	}

	retries := c.opts.MaxRetries
	if retries < 0 {
		retries = 0
	}
	backoff := c.opts.BackoffStart
	var lastErr error
	for attempt := 0; attempt <= retries; attempt++ {
		if attempt > 0 {
			if err := sleep(ctx, backoff); err != nil {
				return err
			}
			if backoff > defaultMaxBackoff {
				backoff = defaultMaxBackoff
			} else {
				backoff *= 2
			}
			if backoff > defaultMaxBackoff {
				backoff = defaultMaxBackoff
			}
		}
		resp, err := c.attempt(ctx, method, path, body, ok)
		if err == nil {
			if out != nil && resp.body != nil {
				*out = resp.body
			}
			c.lastStatus = resp.code
			return nil
		}
		lastErr = err
		var urlErr *url.Error
		if !errors.Is(err, errRetryable) && !errors.As(err, &urlErr) {
			return err
		}
		// A 503 (no leader known yet) or an unreachable target (peer
		// down, leader stopped): fail over via leader discovery.
		if len(c.opts.DiscoverPeers) > 0 {
			if leader := c.discoverLeader(ctx); leader != "" {
				c.target = leader
			}
		}
	}
	if lastErr == nil {
		lastErr = ErrClusterUnavailable
	}
	return fmt.Errorf("%w: %v", ErrClusterUnavailable, lastErr)
}

// attemptResult carries the outcome of one HTTP round.
type attemptResult struct {
	code int
	body []byte
}

// errRetryable marks a 503 answer as retryable inside do.
var errRetryable = errors.New("client: retryable response")

// attempt performs the request plus the manual redirect chain.
func (c *Client) attempt(ctx context.Context, method, path string, body []byte, ok map[int]bool) (*attemptResult, error) {
	url := strings.TrimSuffix(c.target, "/") + path
	hops := 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		req, err := newRequest(ctx, method, url, body)
		if err != nil {
			return nil, fmt.Errorf("client: build request: %w", err)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return nil, fmt.Errorf("client: request %s %s: %w", method, path, err)
		}
		respBody, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("client: read response: %w", readErr)
		}
		switch {
		case ok[resp.StatusCode]:
			return &attemptResult{code: resp.StatusCode, body: respBody}, nil
		case resp.StatusCode == http.StatusTemporaryRedirect:
			hops++
			if hops > defaultMaxRedirects {
				return nil, ErrTooManyRedirects
			}
			loc := resp.Header.Get("Location")
			if loc == "" {
				return nil, errors.New("client: redirect without location")
			}
			url = resolveURL(url, loc)
			c.target = strings.TrimSuffix(baseURL(url), "/")
			continue
		case resp.StatusCode == http.StatusServiceUnavailable:
			return nil, fmt.Errorf("%w: 503 from %s", errRetryable, c.target)
		default:
			return nil, fmt.Errorf("client: unexpected status %s for %s %s", resp.Status, method, path)
		}
	}
}

// newRequest builds a request whose body is re-readable across redirects:
// a fresh bytes.Reader is used per hop, so the payload survives the 307.
func newRequest(ctx context.Context, method, url string, body []byte) (*http.Request, error) {
	if body == nil {
		return http.NewRequestWithContext(ctx, method, url, nil)
	}
	return http.NewRequestWithContext(ctx, method, url, bytes.NewReader(body))
}

// discoverLeader polls every DiscoverPeers /status endpoint and returns the
// base URL of a node reporting itself as leader, or "".
func (c *Client) discoverLeader(ctx context.Context) string {
	for _, peer := range c.opts.DiscoverPeers {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			strings.TrimSuffix(peer, "/")+"/status", nil)
		if err != nil {
			continue
		}
		resp, err := c.http.Do(req)
		if err != nil {
			continue
		}
		var st server.Status
		decErr := json.NewDecoder(resp.Body).Decode(&st)
		_ = resp.Body.Close()
		if decErr != nil || st.State != "Leader" || st.Leader == 0 {
			continue
		}
		if st.ID != 0 && st.ID == st.Leader {
			return peer
		}
		// The leader is another node; poll only direct hits here and let
		// the next round of redirects find it.
	}
	return ""
}

// resolveURL resolves a redirect target against the request URL.
func resolveURL(from, loc string) string {
	if strings.HasPrefix(loc, "http://") || strings.HasPrefix(loc, "https://") {
		return loc
	}
	base := baseURL(from)
	if strings.HasPrefix(loc, "/") {
		return base + loc
	}
	return base + "/" + loc
}

// baseURL strips the path and query from an absolute URL.
func baseURL(url string) string {
	scheme := ""
	rest := url
	if i := strings.Index(url, "://"); i >= 0 {
		scheme = url[:i+3]
		rest = url[i+3:]
	}
	if i := strings.IndexAny(rest, "/?#"); i >= 0 {
		rest = rest[:i]
	}
	return scheme + rest
}

// sleep waits for d or until ctx is cancelled; the context error is
// returned unwrapped so callers see ctx.Err() directly.
func sleep(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
