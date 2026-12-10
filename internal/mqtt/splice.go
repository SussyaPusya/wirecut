// Package mqtt splices one MQTT 3.1.1 or MQTT 5 client to an external broker.
// The client connects to wirecut. Wirecut opens a second connection and
// writes packets it does not change as the original bytes.
// TCP is -protocol=mqtt. WebSocket is -protocol=mqtt-ws: each binary message
// is one MQTT control packet, then this same codec and these same rules.
// A text frame or a message over the size limit closes that connection.
// There is no embedded broker. QoS 2 is forwarded only.
// PINGREQ and QoS acknowledgements do not wait behind a delayed PUBLISH.
// close sends DISCONNECT, with a reason code on MQTT 5, to the broker first.
package mqtt

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/inspect"
	"github.com/SussyaPusya/wirecut/internal/mqtt/packet"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

// ErrBind is returned when the listen address cannot be opened.
var ErrBind = errors.New("bind")

// Result is what remains accounted for after the listener stops.
type Result struct {
	Oversize    int64
	SkippedQoS2 int64
	BufferBytes int64
	Counts      []rules.Count
	Started     bool
}

// Server is the MQTT 3.1.1 and MQTT 5 inline splice.
// TLS terminates the listener when set. UpstreamTLS dials the broker with TLS,
// including a device certificate when the operator passed one.
// Nil on either side is plaintext.
type Server struct {
	Listen          string
	Upstream        string
	MaxMessageBytes int64
	QueueSlots      int
	MaxBufferBytes  int64
	MaxStreams      int
	InspectSlots    int
	// Inspect is the preview ring. Nil means Serve allocates one from InspectSlots.
	// The splice writes the ring and never waits for a reader.
	Inspect     *proxy.Ring
	Print       bool
	Grace       time.Duration
	Logger      *slog.Logger
	Stdout      io.Writer
	Stderr      io.Writer
	Engine      *rules.Engine
	Clock       clock.Clock
	TLS         *tls.Config
	UpstreamTLS *tls.Config
	// WebSocket carries each MQTT packet in one binary WebSocket message.
	// The listener and the upstream are both WebSocket. Text frames and
	// messages over MaxMessageBytes close the connection.
	WebSocket bool
	// UpstreamPath replaces the WebSocket path. The client query is kept
	// when this value has no query. Empty keeps the client path.
	UpstreamPath string

	log      *slog.Logger
	budget   *proxy.Budget
	ring     *proxy.Ring
	oversize atomic.Int64
	skipped  atomic.Int64
	streams  atomic.Uint64
	gate     streamGate
	outMu    sync.Mutex
	connMu   sync.Mutex
	conns    map[net.Conn]struct{}
}

type streamGate struct {
	mu  sync.Mutex
	n   int
	max int
}

func (g *streamGate) acquire() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.n >= g.max {
		return false
	}
	g.n++
	return true
}

func (g *streamGate) release() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.n > 0 {
		g.n--
	}
}

func (s *Server) normalize() error {
	if strings.TrimSpace(s.Upstream) == "" {
		return errors.New("mqtt requires -upstream")
	}
	if s.MaxMessageBytes <= 0 {
		return errors.New("max message size must be positive")
	}
	if s.QueueSlots <= 0 {
		return errors.New("queue slots must be positive")
	}
	if s.MaxBufferBytes <= 0 {
		return errors.New("max buffer size must be positive")
	}
	if s.MaxMessageBytes > s.MaxBufferBytes {
		return errors.New("max message size exceeds the buffer budget")
	}
	if s.MaxStreams <= 0 {
		return errors.New("max streams must be positive")
	}
	if s.InspectSlots < 0 {
		return errors.New("inspect slots must not be negative")
	}
	if s.Grace < 0 {
		return errors.New("grace must not be negative")
	}
	if s.Stdout == nil || s.Stderr == nil {
		return errors.New("stdout and stderr are required")
	}
	s.Upstream = strings.TrimSpace(s.Upstream)
	if s.Logger == nil {
		s.Logger = slog.New(slog.NewTextHandler(s.Stderr, nil))
	}
	s.log = s.Logger
	s.budget = proxy.NewBudget(s.MaxBufferBytes)
	if s.Inspect != nil {
		s.ring = s.Inspect
	} else {
		s.ring = proxy.NewRing(s.InspectSlots)
	}
	s.gate.max = s.MaxStreams
	s.conns = map[net.Conn]struct{}{}
	return nil
}

func (s *Server) clock() clock.Clock {
	if s.Clock != nil {
		return s.Clock
	}
	return clock.Real{}
}

func (s *Server) protocolName() string {
	if s.WebSocket {
		return "mqtt-ws"
	}
	return "mqtt"
}

// Serve listens, writes addr=<ip:port> as the first stdout line, and splices
// until ctx is cancelled. Shutdown waits at most Grace for open connections.
// -upstream is required. A missing broker address is an error before bind.
// WebSocket uses the WebSocket listener and then this same splice.
func (s *Server) Serve(ctx context.Context) (Result, error) {
	if err := s.normalize(); err != nil {
		return Result{}, err
	}
	if s.WebSocket {
		return s.serveWebSocket(ctx)
	}
	return s.serveTCP(ctx)
}

func (s *Server) serveTCP(ctx context.Context) (res Result, err error) {
	ln, listenErr := net.Listen("tcp", s.Listen)
	if listenErr != nil {
		return Result{}, fmt.Errorf("%w: %s: %v", ErrBind, s.Listen, listenErr)
	}
	var serveLn net.Listener = ln
	if s.TLS != nil {
		serveLn = tls.NewListener(ln, s.TLS)
	}
	if err = writeAddr(s.Stdout, ln.Addr().String()); err != nil {
		_ = ln.Close()
		return Result{}, err
	}
	res.Started = true
	defer func() {
		res.Oversize = s.oversize.Load()
		res.SkippedQoS2 = s.skipped.Load()
		res.BufferBytes = s.budget.Used()
		if s.Engine != nil {
			res.Counts = s.Engine.Counts()
		}
		s.logExit()
	}()

	var wg sync.WaitGroup
	errCh := make(chan error, 1)
	go func() {
		errCh <- s.accept(ctx, serveLn, &wg)
	}()

	select {
	case err = <-errCh:
	case <-ctx.Done():
		_ = ln.Close()
		err = <-errCh
	}
	if errors.Is(err, net.ErrClosed) {
		err = nil
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	timer := time.NewTimer(s.Grace)
	defer timer.Stop()
	select {
	case <-done:
	case <-timer.C:
		s.closeTracked()
		<-done
	}
	return res, err
}

func (s *Server) logExit() {
	var rewriteErrors int64
	if s.Engine != nil {
		rewriteErrors = s.Engine.RewriteErrors()
	}
	s.log.Info("exit",
		"oversize", s.oversize.Load(),
		"skipped_qos2", s.skipped.Load(),
		"buffer_bytes", s.budget.Used(),
		"rewrite_errors", rewriteErrors,
	)
}

func (s *Server) accept(ctx context.Context, ln net.Listener, wg *sync.WaitGroup) error {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		if ctx.Err() != nil {
			_ = conn.Close()
			return ctx.Err()
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.handle(ctx, conn)
		}()
	}
}

func (s *Server) handle(ctx context.Context, conn net.Conn) {
	if !s.gate.acquire() {
		s.log.Info("stream_limit")
		_ = conn.Close()
		return
	}
	defer s.gate.release()
	s.track(conn)
	defer s.untrack(conn)
	defer conn.Close()

	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	id := s.streams.Add(1)
	max := packetLimit(s.MaxMessageBytes)
	clientConn := &lockedConn{c: conn}
	pkt, err := clientConn.Next(max, packet.ProtocolLevel311)
	if err != nil {
		if errors.Is(err, packet.ErrOversize) {
			s.oversize.Add(1)
			s.log.Info("oversize", "stream", id, "dir", proxy.ClientToUpstream.String())
			_, _ = conn.Write(packet.EncodeDisconnect())
			return
		}
		if !quietRead(err, sessCtx) {
			s.log.Info("malformed_packet", "stream", id, "err", err.Error())
		}
		return
	}
	if pkt.Type != packet.TypeConnect || pkt.Connect == nil {
		s.log.Info("expected_connect", "stream", id, "type", pkt.Type)
		return
	}
	level := pkt.Connect.ProtocolLevel
	if pkt.Connect.ProtocolName != packet.ProtocolName311 || (level != packet.ProtocolLevel311 && level != packet.ProtocolLevel5) {
		s.log.Info("unsupported_version", "stream", id, "protocol", pkt.Connect.ProtocolName, "level", level)
		return
	}

	up, err := s.dial(sessCtx)
	if err != nil {
		s.log.Info("upstream_unavailable", "upstream", s.Upstream, "err", err.Error())
		return
	}
	s.track(up)
	defer s.untrack(up)
	defer up.Close()

	upstream := &lockedConn{c: up}
	if err := upstream.Write(pkt.Raw); err != nil {
		s.log.Info("upstream_unavailable", "upstream", s.Upstream, "err", err.Error())
		return
	}

	s.ring.Open(id, s.protocolName(), "")
	sess := &session{
		srv:    s,
		id:     id,
		ctx:    sessCtx,
		cancel: cancel,
		client: clientConn,
		up:     upstream,
		lanes:  newLanes(s.QueueSlots),
		clock:  s.clock(),
		engine: s.Engine,
		max:    max,
		level:  level,
		proto:  s.protocolName(),
	}
	sess.run()
}

func (s *Server) dial(ctx context.Context) (net.Conn, error) {
	d := &net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}
	if s.UpstreamTLS == nil {
		return d.DialContext(ctx, "tcp", s.Upstream)
	}
	td := &tls.Dialer{NetDialer: d, Config: s.UpstreamTLS.Clone()}
	return td.DialContext(ctx, "tcp", s.Upstream)
}

func (s *Server) track(c net.Conn) {
	s.connMu.Lock()
	s.conns[c] = struct{}{}
	s.connMu.Unlock()
}

func (s *Server) untrack(c net.Conn) {
	s.connMu.Lock()
	delete(s.conns, c)
	s.connMu.Unlock()
}

func (s *Server) closeTracked() {
	s.connMu.Lock()
	defer s.connMu.Unlock()
	for c := range s.conns {
		_ = c.Close()
	}
}

func (s *Server) observe(msg proxy.Message, rule, action, topic string, qos byte) {
	preview, decodeError := inspect.BodyPreview(msg.Payload)
	if s.ring != nil {
		s.ring.Add(proxy.Entry{
			StreamID:    msg.StreamID,
			Protocol:    s.protocolName(),
			Dir:         msg.Dir,
			Index:       msg.Index,
			Route:       msg.Route,
			Topic:       topic,
			QoS:         qos,
			HasQoS:      true,
			Bytes:       len(msg.Payload),
			Rule:        rule,
			Action:      action,
			Preview:     preview,
			DecodeError: decodeError,
		})
	}
	if !s.Print || s.Stderr == nil {
		return
	}
	line := inspect.LineMQTT(msg.StreamID, msg.Dir.String(), msg.Index, msg.Route, len(msg.Payload), rule, action, preview, topic, qos, s.protocolName(), decodeError)
	s.outMu.Lock()
	fmt.Fprintln(s.Stderr, line)
	s.outMu.Unlock()
}

func writeAddr(w io.Writer, addr string) error {
	if _, err := fmt.Fprintf(w, "addr=%s\n", addr); err != nil {
		return err
	}
	if syncer, ok := w.(interface{ Sync() error }); ok {
		_ = syncer.Sync()
	}
	return nil
}

func packetLimit(n int64) int {
	const maxInt = int64(^uint(0) >> 1)
	if n > maxInt {
		return int(maxInt)
	}
	return int(n)
}
