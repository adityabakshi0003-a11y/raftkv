// Command raftkv-client is the raftkv CLI: get, put, delete and status
// against a cluster, with leader-following, retries and discovery handled
// by the internal/client library.
//
// Exit codes: 0 success, 1 usage error, 2 key not found, 3 cluster
// unavailable.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/adityabakshi0003-a11y/raftkv/internal/client"
)

// Exit codes (SPEC §9).
const (
	exitOK       = 0
	exitUsage    = 1
	exitNotFound = 2
	exitDead     = 3
)

// main dispatches the subcommand and maps the result to the exit codes.
func main() {
	code, err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintln(os.Stderr, "raftkv-client:", err)
	}
	os.Exit(code)
}

// run parses the global flags plus the subcommand, executes it, and
// returns the exit code with any error.
func run(args []string) (int, error) {
	if len(args) == 0 {
		return exitUsage, errors.New("raftkv-client: usage: raftkv-client [flags] get|put|delete|status")
	}
	fs := flag.NewFlagSet("raftkv-client", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	var (
		peers   = fs.String("peers", "", "comma-separated base URLs (required)")
		timeout = fs.Duration("timeout", 5*time.Second, "per-request timeout")
		retries = fs.Int("retries", 5, "retry budget after the first attempt")
	)
	if err := fs.Parse(args); err != nil {
		return exitUsage, fmt.Errorf("parse flags: %w", err)
	}
	if *peers == "" {
		return exitUsage, errors.New("-peers is required")
	}
	rest := fs.Args()
	if len(rest) == 0 {
		return exitUsage, errors.New("missing command: get <key> [--quorum] | put <key> <value> | delete <key> | status")
	}

	c := client.New(client.Options{
		Timeout:       *timeout,
		MaxRetries:    *retries,
		DiscoverPeers: splitPeers(*peers),
	})
	ctx := context.Background()

	switch rest[0] {
	case "get":
		return cmdGet(ctx, c, rest[1:])
	case "put":
		return cmdPut(ctx, c, rest[1:])
	case "delete":
		return cmdDelete(ctx, c, rest[1:])
	case "status":
		return cmdStatus(ctx, c, rest[1:])
	default:
		return exitUsage, fmt.Errorf("unknown command %q", rest[0])
	}
}

// splitPeers splits a comma-separated peer list, dropping empties.
func splitPeers(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// cmdGet prints the value for the key; --quorum selects the linearizable
// read. The flag may appear before or after the key. A missing key exits 2.
func cmdGet(ctx context.Context, c *client.Client, args []string) (int, error) {
	fs := flag.NewFlagSet("get", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	quorum := fs.Bool("quorum", false, "linearizable read")
	// Flag parsing stops at the first positional argument, so filter the
	// --quorum flag out of any position first.
	var positional []string
	for _, a := range args {
		if a == "--quorum" || a == "-quorum" || a == "--quorum=true" || a == "--quorum=false" {
			if err := fs.Parse([]string{a}); err != nil {
				return exitUsage, fmt.Errorf("parse get flags: %w", err)
			}
			continue
		}
		positional = append(positional, a)
	}
	if len(positional) != 1 {
		return exitUsage, errors.New("get requires exactly one key")
	}
	value, found, err := c.Get(ctx, positional[0], *quorum)
	switch {
	case err == nil && found:
		fmt.Println(value)
		return exitOK, nil
	case err == nil && !found:
		return exitNotFound, fmt.Errorf("key %q not found", positional[0])
	default:
		return exitDead, err
	}
}

// cmdPut stores the value under the key.
func cmdPut(ctx context.Context, c *client.Client, args []string) (int, error) {
	if len(args) != 2 {
		return exitUsage, errors.New("put requires exactly a key and a value")
	}
	if err := c.Put(ctx, args[0], args[1]); err != nil {
		return exitDead, err
	}
	return exitOK, nil
}

// cmdDelete removes the key.
func cmdDelete(ctx context.Context, c *client.Client, args []string) (int, error) {
	if len(args) != 1 {
		return exitUsage, errors.New("delete requires exactly one key")
	}
	if err := c.Delete(ctx, args[0]); err != nil {
		return exitDead, err
	}
	return exitOK, nil
}

// cmdStatus prints the cluster leader's status as JSON.
func cmdStatus(ctx context.Context, c *client.Client, args []string) (int, error) {
	if len(args) != 0 {
		return exitUsage, errors.New("status takes no arguments")
	}
	st, err := c.Status(ctx)
	if err != nil {
		return exitDead, err
	}
	enc, jerr := json.Marshal(st)
	if jerr != nil {
		return exitDead, jerr
	}
	fmt.Println(string(enc))
	return exitOK, nil
}
