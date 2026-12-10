// Command wirecut proxies one long-lived stream.
// Exit codes:
//
//	0  SIGINT/SIGTERM handled, grace elapsed, every -expect matched, strict counters clear
//	1  expect mismatch, strict violation, forced second signal, or recovered panic
//	2  flags, YAML, a forbidden cleartext listen address, TLS configuration, MQTT without -upstream, or tui without a terminal
//	3  bind failed
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/SussyaPusya/wirecut/internal/cli"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	defer func() {
		if v := recover(); v != nil {
			fmt.Fprintf(stderr, "panic: %v\n", v)
			os.Exit(1)
		}
	}()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sig := make(chan os.Signal, 2)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sig)
	go func() {
		select {
		case <-sig:
			cancel()
		case <-ctx.Done():
			return
		}
		select {
		case <-sig:
			fmt.Fprintf(stderr, "signal: forced exit\n")
			os.Exit(1)
		case <-ctx.Done():
		}
	}()

	return cli.Execute(ctx, args, stdout, stderr)
}
