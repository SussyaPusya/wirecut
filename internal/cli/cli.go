// Package cli parses the wirecut command line.
// The rule engine, gRPC, MQTT, and TLS interception are not in this slice.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strings"
	"time"

	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/ws"
)

const Version = "0.0.0"

const (
	ExitOK      = 0
	ExitFailure = 1
	ExitUsage   = 2
	ExitBind    = 3
)

// Execute runs one command. proxy blocks until ctx is cancelled.
func Execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: wirecut proxy -listen host:port -protocol websocket [-upstream host:port]")
		return ExitUsage
	}
	switch args[0] {
	case "version":
		if len(args) != 1 {
			fmt.Fprintln(stderr, "usage: wirecut version")
			return ExitUsage
		}
		fmt.Fprintf(stdout, "wirecut %s\n", Version)
		return ExitOK
	case "proxy":
		return proxyCmd(ctx, args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		return ExitUsage
	}
}

func proxyCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("proxy", flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", "", "listen address host:port (required; no default)")
	upstream := fs.String("upstream", "", "upstream host:port; empty accepts and drops client data")
	protocol := fs.String("protocol", "", "protocol (required): websocket")
	upstreamPath := fs.String("upstream-path", "", "replace the WebSocket path; client query is kept when this has no query")
	maxMessage := fs.Int64("max-message-bytes", proxy.DefaultMaxMessageBytes, "maximum assembled message size")
	queueSlots := fs.Int("queue-slots", proxy.DefaultQueueSlots, "queue slots per direction")
	maxBuffer := fs.Int64("max-buffer-bytes", proxy.DefaultMaxBufferBytes, "global accounted payload buffer")
	maxStreams := fs.Int("max-streams", proxy.DefaultMaxStreams, "maximum open WebSocket streams")
	inspectSlots := fs.Int("inspect-slots", proxy.DefaultInspectSlots, "inspector ring slots")
	printMode := fs.String("print", "none", "none or messages")
	logFormat := fs.String("log-format", "", "text or json; default is text on a terminal, otherwise json")
	strict := fs.Bool("strict", true, "exit 1 when any message exceeded the size limit")
	grace := fs.Duration("grace", 5*time.Second, "time to wait for streams after shutdown")
	allowClear := fs.Bool("allow-cleartext-public", false, "allow -tls=off on a non-loopback listen address")
	tlsMode := fs.String("tls", "off", "off (tls interception is not in this slice)")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: wirecut proxy -listen host:port -protocol websocket [-upstream host:port]")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "unexpected argument %q\n", fs.Arg(0))
		return ExitUsage
	}
	if strings.TrimSpace(*listen) == "" {
		fmt.Fprintln(stderr, "listen address is required")
		return ExitUsage
	}
	if _, _, err := net.SplitHostPort(strings.TrimSpace(*listen)); err != nil {
		fmt.Fprintf(stderr, "listen: %v\n", err)
		return ExitUsage
	}
	if strings.TrimSpace(*protocol) == "" {
		fmt.Fprintln(stderr, "protocol is required")
		return ExitUsage
	}
	if *protocol != "websocket" {
		fmt.Fprintf(stderr, "protocol %q is not supported\n", *protocol)
		return ExitUsage
	}
	if *tlsMode != "off" {
		fmt.Fprintf(stderr, "tls %q is not supported\n", *tlsMode)
		return ExitUsage
	}
	switch *printMode {
	case "none", "messages":
	default:
		fmt.Fprintf(stderr, "print %q is not supported\n", *printMode)
		return ExitUsage
	}
	format := *logFormat
	if format == "" {
		if isTerminal(stderr) {
			format = "text"
		} else {
			format = "json"
		}
	}
	switch format {
	case "text", "json":
	default:
		fmt.Fprintf(stderr, "log-format %q is not supported\n", format)
		return ExitUsage
	}
	if *maxMessage <= 0 || *queueSlots <= 0 || *maxBuffer <= 0 || *maxStreams <= 0 || *inspectSlots < 0 || *grace < 0 {
		fmt.Fprintln(stderr, "limits must be positive")
		return ExitUsage
	}
	if *maxMessage > *maxBuffer {
		fmt.Fprintln(stderr, "max message size exceeds the buffer budget")
		return ExitUsage
	}
	if !*allowClear && !loopbackListen(*listen) {
		fmt.Fprintf(stderr, "refusing cleartext listen on %s without -allow-cleartext-public\n", *listen)
		return ExitUsage
	}

	var handler slog.Handler
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	if format == "json" {
		handler = slog.NewJSONHandler(stderr, opts)
	} else {
		handler = slog.NewTextHandler(stderr, opts)
	}
	logger := slog.New(handler)

	srv := &ws.Server{
		Listen:          strings.TrimSpace(*listen),
		Upstream:        strings.TrimSpace(*upstream),
		UpstreamPath:    *upstreamPath,
		MaxMessageBytes: *maxMessage,
		QueueSlots:      *queueSlots,
		MaxBufferBytes:  *maxBuffer,
		MaxStreams:      *maxStreams,
		InspectSlots:    *inspectSlots,
		Print:           *printMode == "messages",
		Grace:           *grace,
		Logger:          logger,
		Stdout:          stdout,
		Stderr:          stderr,
	}
	res, err := srv.Serve(ctx)
	if err != nil {
		if errors.Is(err, ws.ErrBind) {
			fmt.Fprintln(stderr, err.Error())
			return ExitBind
		}
		fmt.Fprintln(stderr, err.Error())
		return ExitFailure
	}
	if *strict && res.Oversize > 0 {
		return ExitFailure
	}
	return ExitOK
}

func loopbackListen(listen string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(listen))
	if err != nil {
		return false
	}
	host = strings.Trim(host, "[]")
	if host == "" {
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	ips, err := net.LookupIP(host)
	if err != nil || len(ips) == 0 {
		return false
	}
	for _, ip := range ips {
		if !ip.IsLoopback() {
			return false
		}
	}
	return true
}

func isTerminal(w io.Writer) bool {
	f, ok := w.(*os.File)
	if !ok {
		return false
	}
	fi, err := f.Stat()
	if err != nil {
		return false
	}
	return fi.Mode()&os.ModeCharDevice != 0
}
