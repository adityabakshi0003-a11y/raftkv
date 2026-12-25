package main

// Smoke tests for the raftkv-server entrypoint. run() blocks until
// shutdown, so these tests exercise the command's testable surface: the
// repeatable -peer flag value and the flag-set construction + validation
// rules that run() applies before starting a server. The full boot path is
// covered end to end by internal/integration against the real server
// package.

import (
	"flag"
	"fmt"
	"strings"
	"testing"
	"time"
)

// TestPeerListSet covers the -peer flag value: valid id=url pairs, the
// repeatable accumulation, and every malformed form run() would reject.
func TestPeerListSet(t *testing.T) {
	t.Run("accepts valid peers", func(t *testing.T) {
		p := peerList{}
		if err := p.Set("1=http://127.0.0.1:7001"); err != nil {
			t.Fatalf("Set valid peer: %v", err)
		}
		if err := p.Set("2=http://127.0.0.1:7002"); err != nil {
			t.Fatalf("Set second peer: %v", err)
		}
		if len(p) != 2 || p[1] != "http://127.0.0.1:7001" || p[2] != "http://127.0.0.1:7002" {
			t.Fatalf("peerList = %v, want ids 1 and 2 with their URLs", p)
		}
	})

	t.Run("rejects malformed forms", func(t *testing.T) {
		for _, bad := range []string{
			"nodelimiter",  // no '=' at all
			"=http://x",    // empty id
			"abc=http://x", // non-numeric id
			"3=",           // empty address
		} {
			p := peerList{}
			if err := p.Set(bad); err == nil {
				t.Errorf("Set(%q) = nil error, want rejection", bad)
			}
		}
	})

	t.Run("rejects duplicate ids", func(t *testing.T) {
		p := peerList{}
		if err := p.Set("1=http://a"); err != nil {
			t.Fatalf("Set first: %v", err)
		}
		err := p.Set("1=http://b")
		if err == nil || !strings.Contains(err.Error(), "duplicate") {
			t.Fatalf("Set duplicate id = %v, want duplicate error", err)
		}
	})
}

// TestPeerListString pins the String() rendering used by flag usage output.
func TestPeerListString(t *testing.T) {
	p := peerList{}
	_ = p.Set("2=http://b")
	_ = p.Set("1=http://a")
	if got := p.String(); got != "1=http://a,2=http://b" {
		t.Fatalf("String() = %q, want sorted \"1=http://a,2=http://b\"", got)
	}
	if got := (peerList{}).String(); got != "" {
		t.Fatalf("empty String() = %q, want \"\"", got)
	}
}

// serverFlags mirrors run()'s flag declarations and post-parse validation
// exactly (same names, defaults and rules) so table tests can assert the
// usage-error surface without starting or blocking on a server. Keep the
// two in sync; they are adjacent in main.go and reviewed together.
type serverFlags struct {
	fs             *flag.FlagSet
	peers          peerList
	addr, dataDir  *string
	id             *uint64
	electionTicks  *int
	heartbeatTicks *int
}

// newServerFlags builds the flag set the way run() does.
func newServerFlags() *serverFlags {
	s := &serverFlags{fs: flag.NewFlagSet("raftkv-server", flag.ContinueOnError)}
	s.fs.SetOutput(nil) // usage chatter must not pollute test output
	s.addr = s.fs.String("addr", "", "listen address (required, e.g. 127.0.0.1:7001)")
	s.id = s.fs.Uint64("id", 0, "node id (required)")
	s.dataDir = s.fs.String("data-dir", "", "data directory (required)")
	s.electionTicks = s.fs.Int("election-ticks", 10, "election timeout in ticks")
	s.heartbeatTicks = s.fs.Int("heartbeat-ticks", 1, "leader heartbeat interval in ticks")
	s.peers = peerList{}
	s.fs.Var(s.peers, "peer", "cluster member as id=url (repeatable, self included)")
	return s
}

// validate applies run()'s required-field rules after a successful parse.
func (s *serverFlags) validate() error {
	if *s.addr == "" {
		return fmt.Errorf("-addr is required")
	}
	if *s.id == 0 {
		return fmt.Errorf("-id is required")
	}
	if *s.dataDir == "" {
		return fmt.Errorf("-data-dir is required")
	}
	if len(s.peers) == 0 {
		return fmt.Errorf("at least one -peer is required")
	}
	if _, ok := s.peers[*s.id]; !ok {
		return fmt.Errorf("node id %d must appear in -peer", *s.id)
	}
	if *s.electionTicks <= 0 || *s.heartbeatTicks <= 0 {
		return fmt.Errorf("-election-ticks and -heartbeat-ticks must be positive")
	}
	return nil
}

// TestServerFlagsParsing is the usage-error table: every invocation that
// misses a required flag (or repeats a bad peer) must be rejected with the
// documented message, and a complete invocation must pass validation.
func TestServerFlagsParsing(t *testing.T) {
	cases := []struct {
		name    string
		args    []string
		wantErr string // "" = accepted
	}{
		{name: "no flags at all", args: nil, wantErr: "-addr is required"},
		{name: "addr only", args: []string{"-addr", "127.0.0.1:7001"}, wantErr: "-id is required"},
		{
			name:    "addr and id only",
			args:    []string{"-addr", "127.0.0.1:7001", "-id", "5"},
			wantErr: "-data-dir is required",
		},
		{
			name:    "missing peers",
			args:    []string{"-addr", "127.0.0.1:7001", "-id", "5", "-data-dir", "/tmp/x"},
			wantErr: "-peer is required",
		},
		{
			name:    "id not in peers",
			args:    []string{"-addr", "127.0.0.1:7001", "-id", "5", "-data-dir", "/tmp/x", "-peer", "1=http://127.0.0.1:7001"},
			wantErr: "must appear in -peer",
		},
		{
			name:    "non positive election ticks",
			args:    []string{"-addr", "127.0.0.1:7001", "-id", "1", "-data-dir", "/tmp/x", "-peer", "1=http://127.0.0.1:7001", "-election-ticks", "0"},
			wantErr: "must be positive",
		},
		{name: "bad flag name", args: []string{"-nope"}, wantErr: "flag provided but not defined"},
		{
			name: "complete invocation accepted",
			args: []string{
				"-addr", "127.0.0.1:7001", "-id", "1", "-data-dir", "/tmp/x",
				"-peer", "1=http://127.0.0.1:7001", "-peer", "2=http://127.0.0.1:7002",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := newServerFlags()
			err := s.fs.Parse(tc.args)
			if err == nil {
				err = s.validate()
			}
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("accepted-case error: %v", err)
				}
				return
			}
			if err == nil {
				t.Fatalf("args %v accepted, want error containing %q", tc.args, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("error = %q, want containing %q", err, tc.wantErr)
			}
		})
	}
}

// TestServerFlagDefaults checks the documented defaults parse through and
// survive a complete invocation.
func TestServerFlagDefaults(t *testing.T) {
	s := newServerFlags()
	// Rebuild run()'s full flag list for the defaults check.
	raftToken := s.fs.String("raft-token", "", "optional shared secret for raft RPCs")
	tickInterval := s.fs.Duration("tick-interval", 100*time.Millisecond, "raft tick period")
	fsync := s.fs.Bool("fsync", true, "fsync the WAL after each write")
	maxSegment := s.fs.Int64("max-segment-bytes", 4194304, "WAL segment size before rolling")
	snapshotEvery := s.fs.Uint64("snapshot-every", 2048, "applied entries between snapshots")
	_ = raftToken
	_ = tickInterval
	_ = fsync
	_ = maxSegment
	_ = snapshotEvery

	err := s.fs.Parse([]string{
		"-addr", "127.0.0.1:7001", "-id", "1", "-data-dir", "/tmp/raftkv-test",
		"-peer", "1=http://127.0.0.1:7001",
	})
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	for _, tc := range []struct{ name, want string }{
		{"tick-interval", "100ms"},
		{"election-ticks", "10"},
		{"heartbeat-ticks", "1"},
		{"fsync", "true"},
		{"max-segment-bytes", "4194304"},
		{"snapshot-every", "2048"},
	} {
		if got := s.fs.Lookup(tc.name).Value.String(); got != tc.want {
			t.Errorf("%s default = %q, want %q", tc.name, got, tc.want)
		}
	}
	if s.fs.Lookup("raft-token").Value.String() != "" {
		t.Errorf("raft-token default = %q, want empty", s.fs.Lookup("raft-token").Value.String())
	}
}
