// Package cli parses the wirecut command line.
// gRPC, MQTT, TLS interception, and the TUI are not in this slice.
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
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
	"github.com/SussyaPusya/wirecut/internal/ws"
)

const Version = "0.0.0"

const (
	// ExitOK is a clean shutdown: expectations matched and strict counters are clear.
	ExitOK = 0
	// ExitFailure is an expectation mismatch, a strict violation, or a forced second signal.
	ExitFailure = 1
	// ExitUsage is flags, YAML, or a forbidden cleartext listen address.
	ExitUsage = 2
	// ExitBind means the listen address could not be opened.
	ExitBind = 3
)

// Execute runs one command. proxy blocks until ctx is cancelled.
func Execute(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: wirecut <command>\ncommands: proxy, check, version")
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
	case "check":
		return checkCmd(args[1:], stderr)
	case "proxy":
		return proxyCmd(ctx, args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		return ExitUsage
	}
}

func checkCmd(args []string, stderr io.Writer) int {
	fs := flag.NewFlagSet("check", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var files stringList
	fs.Var(&files, "rules", "rules file; repeat to concatenate in order")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: wirecut check -rules file.yaml [-rules file2.yaml]")
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "unexpected argument %q\n", fs.Arg(0))
		return ExitUsage
	}
	if len(files) == 0 {
		fmt.Fprintln(stderr, "usage: wirecut check -rules file.yaml [-rules file2.yaml]")
		return ExitUsage
	}
	if _, err := rules.LoadFiles([]string(files)); err != nil {
		fmt.Fprintln(stderr, err.Error())
		return ExitUsage
	}
	return ExitOK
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
	var ruleFiles stringList
	fs.Var(&ruleFiles, "rules", "rules file; repeat to concatenate in order")
	var expect expectFlags
	fs.Var(&expect, "expect", "name=count checked on exit after SIGINT or SIGTERM; repeatable")
	fs.Usage = func() {
		fmt.Fprintln(stderr, "usage: wirecut proxy -listen host:port -protocol websocket [-upstream host:port] [-rules file.yaml] [-expect name=count]")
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
	var eng *rules.Engine
	if len(ruleFiles) > 0 {
		var lerr error
		eng, lerr = rules.LoadFiles([]string(ruleFiles))
		if lerr != nil {
			fmt.Fprintln(stderr, lerr.Error())
			return ExitUsage
		}
	}
	if err := expect.known(eng); err != nil {
		fmt.Fprintln(stderr, err.Error())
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
		Engine:          eng,
	}
	res, err := srv.Serve(ctx)
	if res.Started {
		if werr := writeCounts(stdout, res.Counts); werr != nil && err == nil {
			err = werr
		}
	}
	if err != nil {
		if errors.Is(err, ws.ErrBind) {
			fmt.Fprintln(stderr, err.Error())
			return ExitBind
		}
		fmt.Fprintln(stderr, err.Error())
		return ExitFailure
	}
	if eerr := eng.Expect(expect.m); eerr != nil {
		fmt.Fprintln(stderr, eerr.Error())
		return ExitFailure
	}
	if *strict && res.Oversize > 0 {
		return ExitFailure
	}
	return ExitOK
}

func writeCounts(w io.Writer, counts []rules.Count) error {
	for _, c := range counts {
		if _, err := fmt.Fprintf(w, "rule=%s fires=%d\n", c.Name, c.Fires); err != nil {
			return err
		}
	}
	if syncer, ok := w.(interface{ Sync() error }); ok {
		_ = syncer.Sync()
	}
	return nil
}

type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(v string) error {
	if strings.TrimSpace(v) == "" {
		return errors.New("empty path")
	}
	*s = append(*s, v)
	return nil
}

type expectFlags struct {
	m map[string]uint64
}

func (e *expectFlags) String() string {
	if e == nil || len(e.m) == 0 {
		return ""
	}
	names := make([]string, 0, len(e.m))
	for name := range e.m {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, len(names))
	for i, name := range names {
		parts[i] = fmt.Sprintf("%s=%d", name, e.m[name])
	}
	return strings.Join(parts, ",")
}

func (e *expectFlags) Set(v string) error {
	name, raw, ok := strings.Cut(v, "=")
	if !ok || !rules.ValidName(name) {
		return fmt.Errorf("expect must be name=count, got %q", v)
	}
	n, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return fmt.Errorf("expect count: %w", err)
	}
	if e.m == nil {
		e.m = map[string]uint64{}
	}
	if _, exists := e.m[name]; exists {
		return fmt.Errorf("duplicate expect %s", name)
	}
	e.m[name] = n
	return nil
}

func (e *expectFlags) known(eng *rules.Engine) error {
	if e == nil || len(e.m) == 0 {
		return nil
	}
	have := map[string]struct{}{}
	if eng != nil {
		for _, name := range eng.Names() {
			have[name] = struct{}{}
		}
	}
	var missing []string
	for name := range e.m {
		if _, ok := have[name]; !ok {
			missing = append(missing, name)
		}
	}
	if len(missing) == 0 {
		return nil
	}
	sort.Strings(missing)
	return fmt.Errorf("expect: unknown rule %s", strings.Join(missing, ", "))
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
