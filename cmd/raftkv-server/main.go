// Command raftkv-server runs one raftkv node: flags configure the cluster
// membership, durability and raft timing; SIGINT/SIGTERM trigger a graceful
// shutdown (HTTP server drain, host loop stop, WAL close).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/adityabakshi0003-a11y/raftkv/internal/server"
)

// peerList is a repeatable -peer flag: each Set parses "id=url".
type peerList map[uint64]string

// String implements flag.Value.
func (p peerList) String() string {
	ids := make([]string, 0, len(p))
	for id, url := range p {
		ids = append(ids, strconv.FormatUint(id, 10)+"="+url)
	}
	sort.Strings(ids)
	return strings.Join(ids, ",")
}

// Set implements flag.Value: one id=url peer per invocation.
func (p peerList) Set(v string) error {
	eq := strings.Index(v, "=")
	if eq <= 0 {
		return errors.New("peer must be id=url")
	}
	id, err := strconv.ParseUint(v[:eq], 10, 64)
	if err != nil {
		return fmt.Errorf("peer id: %w", err)
	}
	url := v[eq+1:]
	if url == "" {
		return errors.New("peer address must not be empty")
	}
	if _, dup := p[id]; dup {
		return fmt.Errorf("duplicate peer id %d", id)
	}
	p[id] = url
	return nil
}

// main wires the flags, runs the node, and maps run's error to exit code 1.
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "raftkv-server:", err)
		os.Exit(1)
	}
}

// run parses flags, starts the server, prints the startup line, and blocks
// until SIGINT/SIGTERM or a serve error, then shuts down gracefully.
func run() error {
	fs := flag.NewFlagSet("raftkv-server", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)

	var (
		addr           = fs.String("addr", "", "listen address (required, e.g. 127.0.0.1:7001)")
		id             = fs.Uint64("id", 0, "node id (required)")
		dataDir        = fs.String("data-dir", "", "data directory (required)")
		raftToken      = fs.String("raft-token", "", "optional shared secret for raft RPCs")
		tickInterval   = fs.Duration("tick-interval", 100*time.Millisecond, "raft tick period")
		electionTicks  = fs.Int("election-ticks", 10, "election timeout in ticks")
		heartbeatTicks = fs.Int("heartbeat-ticks", 1, "leader heartbeat interval in ticks")
		fsync          = fs.Bool("fsync", true, "fsync the WAL after each write")
		maxSegment     = fs.Int64("max-segment-bytes", 4194304, "WAL segment size before rolling")
		snapshotEvery  = fs.Uint64("snapshot-every", 2048, "applied entries between snapshots")
	)
	peers := peerList{}
	fs.Var(peers, "peer", "cluster member as id=url (repeatable, self included)")

	if err := fs.Parse(os.Args[1:]); err != nil {
		return fmt.Errorf("parse flags: %w", err)
	}
	if *addr == "" {
		return errors.New("-addr is required")
	}
	if *id == 0 {
		return errors.New("-id is required")
	}
	if *dataDir == "" {
		return errors.New("-data-dir is required")
	}
	if len(peers) == 0 {
		return errors.New("at least one -peer is required")
	}
	if _, ok := peers[*id]; !ok {
		return fmt.Errorf("node id %d must appear in -peer", *id)
	}
	if *electionTicks <= 0 || *heartbeatTicks <= 0 {
		return errors.New("-election-ticks and -heartbeat-ticks must be positive")
	}

	srv, err := server.New(server.Config{
		ID:              *id,
		Addr:            *addr,
		Peers:           peers,
		DataDir:         *dataDir,
		RaftToken:       *raftToken,
		TickInterval:    *tickInterval,
		ElectionTicks:   *electionTicks,
		HeartbeatTicks:  *heartbeatTicks,
		Fsync:           *fsync,
		MaxSegmentBytes: *maxSegment,
		SnapshotEvery:   *snapshotEvery,
	})
	if err != nil {
		return fmt.Errorf("start server: %w", err)
	}

	// Startup line: exactly the format pinned by SPEC §9.
	peerIDs := make([]string, 0, len(peers))
	for pid := range peers {
		peerIDs = append(peerIDs, strconv.FormatUint(pid, 10))
	}
	sort.Strings(peerIDs)
	fmt.Printf("raftkv-server: node %d listening on %s with peers %s\n",
		*id, srv.Addr(), strings.Join(peerIDs, ","))

	serveErr := make(chan error, 1)
	go func() {
		if err := srv.ListenAndServe(); err != nil {
			select {
			case serveErr <- err:
			default:
			}
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	select {
	case <-ctx.Done():
	case err := <-serveErr:
		if err != nil {
			_ = srv.Close()
			return fmt.Errorf("serve: %w", err)
		}
	}
	if err := srv.Close(); err != nil {
		return fmt.Errorf("shutdown: %w", err)
	}
	return nil
}
