// Package cli parses the wirecut command line.
//
//	wirecut version
//	wirecut check -rules file.yaml [-rules file2.yaml]
//	wirecut ca init [-home dir]
//	wirecut ca path [-home dir]
//	wirecut proxy [flags]
//	wirecut tui [same flags as proxy]
//
// tui draws the stream list and the messages of the selected stream.
// It reads the inspector ring. The relay does not wait for a key, and the
// view cannot edit a payload. Mutations stay in the YAML rules.
// If stdout is not a terminal, tui exits 2 and prints "tui requires a terminal".
// proxy does not draw this view and does not need a terminal.
//
// Listener TLS is -tls=off|mitm|cert, default off.
// off is plaintext. A non-loopback address exits 2 unless -allow-cleartext-public is set.
// mitm keeps a CA in WIRECUT_HOME or ~/.wirecut (ca.pem and ca.key mode 0600).
// `ca init` creates it when missing; `proxy -tls=mitm` creates it lazily.
// `ca path` prints the ca.pem path and nothing else.
// The leaf lasts 24 hours and comes from SNI, or from -advertise-name when SNI is empty.
// The CA is not installed into the OS, Android, or iOS trust store.
// gRPC and WebSocket share that CA. gRPC clients often ignore the system store:
// set GRPC_DEFAULT_SSL_ROOTS_FILE_PATH and SSL_CERT_FILE to the PEM from `wirecut ca path`.
// cert uses the files from -tls-cert and -tls-key.
//
// Upstream TLS is a different switch, -upstream-tls, default false.
// Name checking uses -upstream-ca or the process roots. -upstream-insecure skips it
// and logs one warning. Upstream mTLS is -upstream-cert and -upstream-key together.
// The proxy does not obtain a device private key; the operator passes those files.
// The same two flags are what MQTT uses for upstream mTLS.
//
// MQTT (-protocol=mqtt) is an inline splice. The client connects to wirecut,
// and wirecut opens a second TCP connection to -upstream. There is no embedded
// broker. -upstream is required; without it the process exits 2.
// The codec is MQTT 3.1.1 and MQTT 5. A packet a rule does not change is written
// as the original bytes, so its properties are not re-encoded. A payload rewrite
// copies the original property block unchanged. Only PUBLISH is indexed.
// Delay, drop, and rewrite apply to QoS 0 and 1. Dropping QoS 1 sends a PUBACK
// to the sender. QoS 2 is forwarded unchanged, and a mutation that would have
// matched increments skipped_qos2. An explicit qos: 2 on a rule is a load error.
// close sends DISCONNECT to the broker first and then the client, so a Will is
// not provoked. On MQTT 5 that DISCONNECT carries a reason code (default 0x00).
// PINGREQ and QoS acknowledgements do not wait behind a delayed PUBLISH.
// Shared subscriptions and retained messages are forwarded as the original bytes.
//
// MQTT over WebSocket (-protocol=mqtt-ws) is that same splice. WebSocket is the
// transport: one binary message carries one MQTT control packet, and the packet
// uses the MQTT codec and rules. A text frame closes the connection. A message
// over the size limit closes it as well. -upstream is required. There is no
// second MQTT implementation for this transport.
//
// gRPC without -tls speaks HTTP/2 cleartext (h2c). With -tls the ALPN is h2.
// WebSocket stays HTTP/1.1 and does not offer h2. HTTP/3 is not used.
//
// Protobuf schemas are optional and are not on the forwarding path:
//
//	-descriptor-set file   FileDescriptorSet (protoc -o or buf build -o); repeatable
//	-proto file|dir        .proto file or directory, compiled with protocompile at startup; repeatable
//	-proto-path dir        import root for -proto; repeatable
//	-reflect               gRPC Server Reflection for methods missing from the files, 2s timeout
//
// A schema that fails to load is exit 2. Reflection being off or unavailable is not an error.
// rewrite.set is the only action that may replace forwarded protobuf bytes.
//
// Exit codes:
//
//	0  clean shutdown: expectations matched and strict counters are clear
//	1  expectation mismatch, strict violation, or a forced second signal
//	2  flags, YAML, a forbidden cleartext listen address, TLS configuration, MQTT without -upstream, or tui without a terminal
//	3  bind failed
//
// -print=messages writes one stderr line per message:
//
//	stream=1 dir=upstream_to_client index=3 route=/feed bytes=12 rule=ws-third-504 action=close preview="..." protocol=websocket
//
// MQTT lines also carry topic= and qos=. A protobuf body with a schema is one
// line of protojson. JSON is compacted. A body that cannot be decoded is hex,
// with decode_error=unmarshal or decode_error=no_schema. Forwarding is unchanged.
package cli

import (
	"bufio"
	"context"
	"crypto/tls"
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

	"github.com/SussyaPusya/wirecut/internal/grpcproxy"
	"github.com/SussyaPusya/wirecut/internal/mqtt"
	"github.com/SussyaPusya/wirecut/internal/proto"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
	"github.com/SussyaPusya/wirecut/internal/tlsx"
	"github.com/SussyaPusya/wirecut/internal/tui"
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
		fmt.Fprintln(stderr, "usage: wirecut <command>\ncommands: proxy, tui, check, ca, version")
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
	case "ca":
		return caCmd(args[1:], stdout, stderr)
	case "proxy":
		return proxyCmd(ctx, args[1:], stdout, stderr)
	case "tui":
		return tuiCmd(ctx, args[1:], stdout, stderr)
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
	cfg, code := prepareProxy(ctx, "proxy", args, stdout, stderr)
	if code != 0 {
		return code
	}
	return runProxy(ctx, cfg)
}

func tuiCmd(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cfg, code := prepareProxy(ctx, "tui", args, stdout, stderr)
	if code != 0 {
		return code
	}
	if !isTerminal(stdout) {
		fmt.Fprintln(stderr, "tui requires a terminal")
		return ExitUsage
	}
	return runTUI(ctx, cfg, stdout)
}

func prepareProxy(ctx context.Context, cmd string, args []string, stdout, stderr io.Writer) (runConfig, int) {
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	listen := fs.String("listen", "", "listen address host:port (required; no default)")
	upstream := fs.String("upstream", "", "upstream host:port; empty is stub mode for websocket and grpc")
	protocol := fs.String("protocol", "", "protocol (required): websocket, grpc, mqtt, or mqtt-ws")
	upstreamPath := fs.String("upstream-path", "", "replace the WebSocket path; client query is kept when this has no query")
	maxMessage := fs.Int64("max-message-bytes", proxy.DefaultMaxMessageBytes, "maximum assembled message size")
	queueSlots := fs.Int("queue-slots", proxy.DefaultQueueSlots, "queue slots per direction")
	maxBuffer := fs.Int64("max-buffer-bytes", proxy.DefaultMaxBufferBytes, "global accounted payload buffer")
	maxStreams := fs.Int("max-streams", proxy.DefaultMaxStreams, "maximum open streams (WebSocket connections or gRPC RPCs)")
	inspectSlots := fs.Int("inspect-slots", proxy.DefaultInspectSlots, "inspector ring slots")
	printMode := fs.String("print", "none", "none or messages")
	logFormat := fs.String("log-format", "", "text or json; default is text on a terminal, otherwise json")
	strict := fs.Bool("strict", true, "exit 1 when oversize or skipped_qos2 is non-zero")
	grace := fs.Duration("grace", 5*time.Second, "time to wait for streams after shutdown")
	allowClear := fs.Bool("allow-cleartext-public", false, "allow -tls=off on a non-loopback listen address")
	tlsMode := fs.String("tls", "off", "off, mitm, or cert (default off). mitm does not install the CA; gRPC clients often ignore the system store and need GRPC_DEFAULT_SSL_ROOTS_FILE_PATH or SSL_CERT_FILE")
	tlsCert := fs.String("tls-cert", "", "certificate PEM for -tls=cert")
	tlsKey := fs.String("tls-key", "", "private key PEM for -tls=cert")
	advertise := fs.String("advertise-name", "", "leaf name when the client sends no SNI; only with -tls=mitm")
	upstreamTLS := fs.Bool("upstream-tls", false, "dial upstream with TLS; default is plaintext so CI fixtures stay cleartext")
	upstreamCA := fs.String("upstream-ca", "", "PEM trust anchors for upstream TLS; default is the process trust store")
	upstreamInsecure := fs.Bool("upstream-insecure", false, "skip upstream TLS name verification")
	upstreamCert := fs.String("upstream-cert", "", "client certificate for upstream mTLS; the proxy does not obtain a device key")
	upstreamKey := fs.String("upstream-key", "", "client private key for upstream mTLS, paired with -upstream-cert")
	var ruleFiles stringList
	fs.Var(&ruleFiles, "rules", "rules file; repeat to concatenate in order")
	var descriptorSets stringList
	fs.Var(&descriptorSets, "descriptor-set", "FileDescriptorSet file; repeatable; compiled at startup")
	var protoFiles stringList
	fs.Var(&protoFiles, "proto", "proto file or directory; repeatable; compiled at startup, not with protoc")
	var protoPaths stringList
	fs.Var(&protoPaths, "proto-path", "import path for -proto files; repeatable")
	reflectSchema := fs.Bool("reflect", false, "fill missing gRPC methods from Server Reflection (2s timeout, cached for the process)")
	var expect expectFlags
	fs.Var(&expect, "expect", "name=count checked on exit after SIGINT or SIGTERM; repeatable")
	fs.Usage = func() {
		fmt.Fprintf(stderr, "usage: wirecut %s -listen host:port -protocol websocket|grpc|mqtt|mqtt-ws [-upstream host:port] [-tls off|mitm|cert] [-rules file.yaml] [-proto file|dir] [-descriptor-set file] [-reflect] [-expect name=count]\n", cmd)
		if cmd == "tui" {
			fmt.Fprintln(stderr, "stdout must be a terminal. The view lists streams while messages keep moving.")
		}
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return runConfig{}, ExitUsage
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "unexpected argument %q\n", fs.Arg(0))
		return runConfig{}, ExitUsage
	}
	if strings.TrimSpace(*listen) == "" {
		fmt.Fprintln(stderr, "listen address is required")
		return runConfig{}, ExitUsage
	}
	if _, _, err := net.SplitHostPort(strings.TrimSpace(*listen)); err != nil {
		fmt.Fprintf(stderr, "listen: %v\n", err)
		return runConfig{}, ExitUsage
	}
	if strings.TrimSpace(*protocol) == "" {
		fmt.Fprintln(stderr, "protocol is required")
		return runConfig{}, ExitUsage
	}
	switch *protocol {
	case "websocket", "grpc", "mqtt", "mqtt-ws":
	default:
		fmt.Fprintf(stderr, "protocol %q is not supported\n", *protocol)
		return runConfig{}, ExitUsage
	}
	if (*protocol == "mqtt" || *protocol == "mqtt-ws") && strings.TrimSpace(*upstream) == "" {
		fmt.Fprintln(stderr, "mqtt requires -upstream")
		return runConfig{}, ExitUsage
	}
	tlsCfg := tlsSettings{
		mode:             *tlsMode,
		certFile:         strings.TrimSpace(*tlsCert),
		keyFile:          strings.TrimSpace(*tlsKey),
		advertise:        strings.TrimSpace(*advertise),
		upstream:         *upstreamTLS,
		upstreamCA:       strings.TrimSpace(*upstreamCA),
		upstreamCert:     strings.TrimSpace(*upstreamCert),
		upstreamKey:      strings.TrimSpace(*upstreamKey),
		upstreamInsecure: *upstreamInsecure,
		allowClear:       *allowClear,
		listen:           strings.TrimSpace(*listen),
		upstreamAddr:     strings.TrimSpace(*upstream),
	}
	if err := tlsCfg.validate(); err != nil {
		fmt.Fprintln(stderr, err.Error())
		return runConfig{}, ExitUsage
	}
	switch *printMode {
	case "none", "messages":
	default:
		fmt.Fprintf(stderr, "print %q is not supported\n", *printMode)
		return runConfig{}, ExitUsage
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
		return runConfig{}, ExitUsage
	}
	if *maxMessage <= 0 || *queueSlots <= 0 || *maxBuffer <= 0 || *maxStreams <= 0 || *inspectSlots < 0 || *grace < 0 {
		fmt.Fprintln(stderr, "limits must be positive")
		return runConfig{}, ExitUsage
	}
	if *maxMessage > *maxBuffer {
		fmt.Fprintln(stderr, "max message size exceeds the buffer budget")
		return runConfig{}, ExitUsage
	}
	var eng *rules.Engine
	if len(ruleFiles) > 0 {
		var lerr error
		eng, lerr = rules.LoadFiles([]string(ruleFiles))
		if lerr != nil {
			fmt.Fprintln(stderr, lerr.Error())
			return runConfig{}, ExitUsage
		}
	}
	if err := expect.known(eng); err != nil {
		fmt.Fprintln(stderr, err.Error())
		return runConfig{}, ExitUsage
	}
	var schemas *proto.Registry
	if len(descriptorSets) > 0 || len(protoFiles) > 0 {
		var lerr error
		schemas, lerr = proto.Load(ctx, proto.Sources{
			DescriptorSets: []string(descriptorSets),
			ProtoFiles:     []string(protoFiles),
			ProtoPaths:     []string(protoPaths),
		})
		if lerr != nil {
			fmt.Fprintln(stderr, lerr.Error())
			return runConfig{}, ExitUsage
		}
	}

	var handler slog.Handler
	opts := &slog.HandlerOptions{Level: slog.LevelInfo}
	if format == "json" {
		handler = slog.NewJSONHandler(stderr, opts)
	} else {
		handler = slog.NewTextHandler(stderr, opts)
	}
	logger := slog.New(handler)
	if tlsCfg.upstream && tlsCfg.upstreamInsecure {
		logger.Warn("upstream TLS certificate verification is disabled")
	}
	listenerTLS, upstreamDialTLS, terr := tlsCfg.configs(*protocol, stderr, logger)
	if terr != nil {
		fmt.Fprintln(stderr, terr.Error())
		return runConfig{}, ExitUsage
	}

	return runConfig{
		protocol: *protocol,
		expect:   expect,
		strict:   *strict,
		opts: proxyOpts{
			listen:       strings.TrimSpace(*listen),
			upstream:     strings.TrimSpace(*upstream),
			upstreamPath: *upstreamPath,
			maxMessage:   *maxMessage,
			queueSlots:   *queueSlots,
			maxBuffer:    *maxBuffer,
			maxStreams:   *maxStreams,
			inspectSlots: *inspectSlots,
			print:        *printMode == "messages",
			grace:        *grace,
			logger:       logger,
			stdout:       stdout,
			stderr:       stderr,
			engine:       eng,
			schemas:      schemas,
			reflect:      *reflectSchema,
			listenerTLS:  listenerTLS,
			upstreamTLS:  upstreamDialTLS,
		},
	}, 0
}

type runConfig struct {
	protocol string
	opts     proxyOpts
	expect   expectFlags
	strict   bool
}

func runProxy(ctx context.Context, cfg runConfig) int {
	started, counts, oversize, skipped, err := serveProxy(ctx, cfg.protocol, cfg.opts)
	return finish(cfg.opts.stdout, cfg.opts.stderr, cfg, started, counts, oversize, skipped, err)
}

func runTUI(ctx context.Context, cfg runConfig, stdout io.Writer) int {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	ring := proxy.NewRing(cfg.opts.inspectSlots)
	cfg.opts.inspect = ring
	pr, pw := io.Pipe()
	cfg.opts.stdout = pw

	type result struct {
		started  bool
		counts   []rules.Count
		oversize int64
		skipped  int64
		err      error
	}
	resCh := make(chan result, 1)
	go func() {
		started, counts, oversize, skipped, err := serveProxy(ctx, cfg.protocol, cfg.opts)
		_ = pw.Close()
		resCh <- result{started, counts, oversize, skipped, err}
	}()
	lineCh := make(chan string, 1)
	go func() {
		line, err := bufio.NewReader(pr).ReadString('\n')
		if err == nil && strings.HasPrefix(line, "addr=") {
			lineCh <- line
		}
		_, _ = io.Copy(io.Discard, pr)
	}()

	var addrLine string
	select {
	case addrLine = <-lineCh:
	case res := <-resCh:
		select {
		case addrLine = <-lineCh:
		default:
		}
		return finishTUI(stdout, cfg, addrLine, res.started, res.counts, res.oversize, res.skipped, res.err)
	}

	addr := strings.TrimSpace(strings.TrimPrefix(addrLine, "addr="))
	runErr := tui.Run(ctx, ring, cfg.protocol, addr, stdout, os.Stdin, cancel)
	cancel()
	res := <-resCh
	code := finishTUI(stdout, cfg, addrLine, res.started, res.counts, res.oversize, res.skipped, res.err)
	if runErr != nil && code == ExitOK {
		fmt.Fprintln(cfg.opts.stderr, runErr.Error())
		return ExitFailure
	}
	if runErr != nil {
		fmt.Fprintln(cfg.opts.stderr, runErr.Error())
	}
	return code
}

func finishTUI(stdout io.Writer, cfg runConfig, addrLine string, started bool, counts []rules.Count, oversize, skipped int64, err error) int {
	if addrLine != "" {
		if _, werr := io.WriteString(stdout, addrLine); werr != nil && err == nil {
			err = werr
		}
	}
	return finish(stdout, cfg.opts.stderr, cfg, started, counts, oversize, skipped, err)
}

func finish(stdout, stderr io.Writer, cfg runConfig, started bool, counts []rules.Count, oversize, skipped int64, err error) int {
	if started {
		if werr := writeCounts(stdout, counts); werr != nil && err == nil {
			err = werr
		}
	}
	if err != nil {
		if errors.Is(err, ws.ErrBind) || errors.Is(err, grpcproxy.ErrBind) || errors.Is(err, mqtt.ErrBind) {
			fmt.Fprintln(stderr, err.Error())
			return ExitBind
		}
		fmt.Fprintln(stderr, err.Error())
		return ExitFailure
	}
	if eerr := cfg.opts.engine.Expect(cfg.expect.m); eerr != nil {
		fmt.Fprintln(stderr, eerr.Error())
		return ExitFailure
	}
	if cfg.strict && (oversize > 0 || skipped > 0) {
		return ExitFailure
	}
	return ExitOK
}

type proxyOpts struct {
	listen       string
	upstream     string
	upstreamPath string
	maxMessage   int64
	queueSlots   int
	maxBuffer    int64
	maxStreams   int
	inspectSlots int
	inspect      *proxy.Ring
	print        bool
	grace        time.Duration
	logger       *slog.Logger
	stdout       io.Writer
	stderr       io.Writer
	engine       *rules.Engine
	schemas      *proto.Registry
	reflect      bool
	listenerTLS  *tls.Config
	upstreamTLS  *tls.Config
}

func serveProxy(ctx context.Context, protocol string, o proxyOpts) (bool, []rules.Count, int64, int64, error) {
	switch protocol {
	case "mqtt", "mqtt-ws":
		res, err := (&mqtt.Server{
			Listen:          o.listen,
			Upstream:        o.upstream,
			UpstreamPath:    o.upstreamPath,
			MaxMessageBytes: o.maxMessage,
			QueueSlots:      o.queueSlots,
			MaxBufferBytes:  o.maxBuffer,
			MaxStreams:      o.maxStreams,
			InspectSlots:    o.inspectSlots,
			Inspect:         o.inspect,
			Print:           o.print,
			Grace:           o.grace,
			Logger:          o.logger,
			Stdout:          o.stdout,
			Stderr:          o.stderr,
			Engine:          o.engine,
			TLS:             o.listenerTLS,
			UpstreamTLS:     o.upstreamTLS,
			WebSocket:       protocol == "mqtt-ws",
		}).Serve(ctx)
		return res.Started, res.Counts, res.Oversize, res.SkippedQoS2, err
	case "grpc":
		res, err := (&grpcproxy.Server{
			Listen:          o.listen,
			Upstream:        o.upstream,
			MaxMessageBytes: o.maxMessage,
			QueueSlots:      o.queueSlots,
			MaxBufferBytes:  o.maxBuffer,
			MaxStreams:      o.maxStreams,
			InspectSlots:    o.inspectSlots,
			Inspect:         o.inspect,
			Print:           o.print,
			Grace:           o.grace,
			Logger:          o.logger,
			Stdout:          o.stdout,
			Stderr:          o.stderr,
			Engine:          o.engine,
			Schemas:         o.schemas,
			Reflect:         o.reflect,
			TLS:             o.listenerTLS,
			UpstreamTLS:     o.upstreamTLS,
		}).Serve(ctx)
		return res.Started, res.Counts, res.Oversize, 0, err
	default:
		res, err := (&ws.Server{
			Listen:          o.listen,
			Upstream:        o.upstream,
			UpstreamPath:    o.upstreamPath,
			MaxMessageBytes: o.maxMessage,
			QueueSlots:      o.queueSlots,
			MaxBufferBytes:  o.maxBuffer,
			MaxStreams:      o.maxStreams,
			InspectSlots:    o.inspectSlots,
			Inspect:         o.inspect,
			Print:           o.print,
			Grace:           o.grace,
			Logger:          o.logger,
			Stdout:          o.stdout,
			Stderr:          o.stderr,
			Engine:          o.engine,
			TLS:             o.listenerTLS,
			UpstreamTLS:     o.upstreamTLS,
		}).Serve(ctx)
		return res.Started, res.Counts, res.Oversize, 0, err
	}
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

func caCmd(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: wirecut ca init [-home dir]\n       wirecut ca path [-home dir]")
		return ExitUsage
	}
	switch args[0] {
	case "init":
		return caInit(args[1:], stdout, stderr)
	case "path":
		return caPath(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown ca command %q\nusage: wirecut ca init [-home dir]\n       wirecut ca path [-home dir]\n", args[0])
		return ExitUsage
	}
}

func caInit(args []string, stdout, stderr io.Writer) int {
	home, ok := caHomeFlag("init", args, stderr)
	if !ok {
		return ExitUsage
	}
	dir, err := tlsx.Dir(home)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return ExitUsage
	}
	if _, err := tlsx.Init(dir); err != nil {
		fmt.Fprintln(stderr, err.Error())
		return ExitUsage
	}
	// stdout stays empty. ca path is the command that prints the PEM path.
	fmt.Fprintf(stderr, "ca: %s\n%s\n", tlsx.PEMPath(dir), tlsx.TrustHint)
	return ExitOK
}

func caPath(args []string, stdout, stderr io.Writer) int {
	home, ok := caHomeFlag("path", args, stderr)
	if !ok {
		return ExitUsage
	}
	dir, err := tlsx.Dir(home)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return ExitUsage
	}
	fmt.Fprintln(stdout, tlsx.PEMPath(dir))
	return ExitOK
}

func caHomeFlag(cmd string, args []string, stderr io.Writer) (string, bool) {
	fs := flag.NewFlagSet("ca "+cmd, flag.ContinueOnError)
	fs.SetOutput(stderr)
	home := fs.String("home", "", "CA directory; default is WIRECUT_HOME or ~/.wirecut")
	fs.Usage = func() {
		fmt.Fprintf(stderr, "usage: wirecut ca %s [-home dir]\n", cmd)
		fmt.Fprintln(stderr, "The CA is not installed into the OS trust store.")
		fmt.Fprintln(stderr, tlsx.TrustHint)
		fs.PrintDefaults()
	}
	if err := fs.Parse(args); err != nil {
		return "", false
	}
	if fs.NArg() != 0 {
		fmt.Fprintf(stderr, "unexpected argument %q\n", fs.Arg(0))
		return "", false
	}
	return *home, true
}

type tlsSettings struct {
	mode             string
	certFile         string
	keyFile          string
	advertise        string
	upstream         bool
	upstreamCA       string
	upstreamCert     string
	upstreamKey      string
	upstreamInsecure bool
	allowClear       bool
	listen           string
	upstreamAddr     string
}

func (s tlsSettings) validate() error {
	switch s.mode {
	case "off", "mitm", "cert":
	default:
		return fmt.Errorf("tls %q is not supported", s.mode)
	}
	if s.mode == "cert" {
		if s.certFile == "" || s.keyFile == "" {
			return errors.New("-tls=cert requires -tls-cert and -tls-key")
		}
	} else if s.certFile != "" || s.keyFile != "" {
		return errors.New("-tls-cert and -tls-key require -tls=cert")
	}
	if s.advertise != "" && s.mode != "mitm" {
		return errors.New("-advertise-name requires -tls=mitm")
	}
	if (s.upstreamCert != "") != (s.upstreamKey != "") {
		return errors.New("-upstream-cert and -upstream-key must both be set")
	}
	if !s.upstream {
		if s.upstreamCA != "" || s.upstreamCert != "" || s.upstreamInsecure {
			return errors.New("upstream TLS flags require -upstream-tls")
		}
	} else if s.upstreamAddr == "" {
		return errors.New("-upstream-tls requires -upstream")
	}
	if s.mode == "off" && !s.allowClear && !loopbackListen(s.listen) {
		return fmt.Errorf("refusing cleartext listen on %s without -allow-cleartext-public", s.listen)
	}
	return nil
}

func (s tlsSettings) configs(protocol string, stderr io.Writer, log *slog.Logger) (listener, upstream *tls.Config, err error) {
	switch s.mode {
	case "off":
	case "mitm":
		dir, derr := tlsx.Dir("")
		if derr != nil {
			return nil, nil, derr
		}
		ca, derr := tlsx.Init(dir)
		if derr != nil {
			return nil, nil, derr
		}
		fmt.Fprintf(stderr, "ca: %s\n%s\n", tlsx.PEMPath(dir), tlsx.TrustHint)
		listener = ca.Listener(protocol, s.advertise, log)
	case "cert":
		listener, err = tlsx.StaticListener(s.certFile, s.keyFile, protocol, log)
		if err != nil {
			return nil, nil, err
		}
	}
	if s.upstream {
		upstream, err = tlsx.Upstream(s.upstreamCA, s.upstreamCert, s.upstreamKey, s.upstreamInsecure)
		if err != nil {
			return nil, nil, err
		}
		if upstream.ServerName == "" {
			upstream.ServerName = tlsx.Host(s.upstreamAddr)
		}
	}
	return listener, upstream, nil
}
