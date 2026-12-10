// Package grpcproxy proxies one gRPC RPC over HTTP/2.
// The listener is h2c when TLS is nil. With TLS the ALPN is h2.
// HTTP/3 is not used.
// A length-prefixed message is the only thing that receives an index.
// Response headers are already :status 200 by the time a later message can
// match, so a rule ends the RPC with grpc-status trailers, not an HTTP status.
package grpcproxy

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/inspect"
	"github.com/SussyaPusya/wirecut/internal/proto"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

// ErrBind is returned when the listen address cannot be opened.
var ErrBind = errors.New("bind")

// Result is what remains accounted for after the listener stops.
type Result struct {
	Oversize    int64
	BufferBytes int64
	Counts      []rules.Count
	Started     bool
}

// Server is the gRPC proxy. One bidi pump serves unary, client-stream,
// server-stream, and bidi RPCs. The codec name is proto and it forwards
// the original bytes. Schemas are used for the inspector and for rewrite.set.
type Server struct {
	Listen          string
	Upstream        string
	MaxMessageBytes int64
	QueueSlots      int
	MaxBufferBytes  int64
	MaxStreams      int
	InspectSlots    int
	// Inspect is the preview ring. Nil means Serve allocates one from InspectSlots.
	// The pump writes the ring and never waits for a reader.
	Inspect *proxy.Ring
	Print   bool
	Grace   time.Duration
	Logger  *slog.Logger
	Stdout  io.Writer
	Stderr  io.Writer
	Engine  *rules.Engine
	Clock   clock.Clock
	// Schemas are descriptor sets and .proto files compiled at startup.
	Schemas *proto.Registry
	// Reflect asks upstream Server Reflection for methods missing from Schemas.
	Reflect bool
	// TLS terminates the listener. Nil keeps h2c.
	TLS *tls.Config
	// UpstreamTLS dials upstream with TLS. Nil keeps plaintext.
	// The client certificate, when set, is the one the operator passed.
	// This proxy does not obtain a device private key from the client handshake.
	UpstreamTLS *tls.Config

	log      *slog.Logger
	budget   *proxy.Budget
	ring     *proxy.Ring
	oversize atomic.Int64
	streams  atomic.Uint64
	outMu    sync.Mutex
	conn     *grpc.ClientConn
	gs       *grpc.Server
	gate     streamGate
	schemas  *proto.Resolver
}

// streamGate rejects a new RPC once MaxStreams are open.
// The HTTP/2 setting is left unlimited: a client that honors
// SETTINGS_MAX_CONCURRENT_STREAMS waits for a slot instead of seeing UNAVAILABLE.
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
	if s.MaxMessageBytes <= 0 || s.MaxMessageBytes > int64(math.MaxInt) {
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
	if s.MaxStreams <= 0 || s.MaxStreams > math.MaxUint32 {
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
	return nil
}

// Serve listens, writes addr=<ip:port> as the first stdout line, and proxies
// until ctx is cancelled. Shutdown waits at most Grace for open RPCs.
func (s *Server) Serve(ctx context.Context) (res Result, err error) {
	if err = s.normalize(); err != nil {
		return Result{}, err
	}
	ln, listenErr := net.Listen("tcp", s.Listen)
	if listenErr != nil {
		return Result{}, fmt.Errorf("%w: %s: %v", ErrBind, s.Listen, listenErr)
	}

	if s.Upstream != "" {
		creds := insecure.NewCredentials()
		if s.UpstreamTLS != nil {
			creds = credentials.NewTLS(s.UpstreamTLS)
		}
		s.conn, err = grpc.NewClient(dialTarget(s.Upstream),
			grpc.WithTransportCredentials(creds),
			grpc.WithDisableServiceConfig(),
			grpc.WithDisableRetry(),
			grpc.WithStatsHandler(encodingStats{}),
			grpc.WithDefaultCallOptions(
				grpc.ForceCodec(rawCodec{}),
				grpc.MaxCallRecvMsgSize(int(s.MaxMessageBytes)),
				grpc.MaxCallSendMsgSize(int(s.MaxMessageBytes)),
			),
		)
		if err != nil {
			_ = ln.Close()
			return Result{}, err
		}
		defer s.conn.Close()
	}
	var reflectConn grpc.ClientConnInterface
	if s.Reflect && s.conn != nil {
		reflectConn = s.conn
	}
	if s.Schemas != nil || reflectConn != nil {
		s.schemas = proto.NewResolver(s.Schemas, reflectConn, s.Upstream, s.log)
	}

	if err = writeAddr(s.Stdout, ln.Addr().String()); err != nil {
		_ = ln.Close()
		return Result{}, err
	}
	res.Started = true
	defer func() {
		res.Oversize = s.oversize.Load()
		res.BufferBytes = s.budget.Used()
		if s.Engine != nil {
			res.Counts = s.Engine.Counts()
		}
		s.logExit()
	}()

	// ForceServerCodec keeps the name proto without replacing the process-wide
	// protobuf codec. UnknownServiceHandler is bidi for every method, which is
	// also how unary and the one-direction streams look on the wire.
	opts := []grpc.ServerOption{
		grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(s.handle),
		grpc.MaxRecvMsgSize(int(s.MaxMessageBytes)),
		grpc.MaxSendMsgSize(int(s.MaxMessageBytes)),
		grpc.StatsHandler(encodingStats{}),
	}
	if s.TLS != nil {
		opts = append(opts, grpc.Creds(credentials.NewTLS(s.TLS)))
	}
	s.gs = grpc.NewServer(opts...)

	errCh := make(chan error, 1)
	go func() {
		errCh <- s.gs.Serve(ln)
	}()

	select {
	case err = <-errCh:
		return res, err
	case <-ctx.Done():
	}

	stopped := make(chan struct{})
	go func() {
		s.gs.GracefulStop()
		close(stopped)
	}()
	timer := time.NewTimer(s.Grace)
	defer timer.Stop()
	select {
	case <-stopped:
	case <-timer.C:
		s.gs.Stop()
		<-stopped
	}
	serveErr := <-errCh
	if errors.Is(serveErr, grpc.ErrServerStopped) {
		serveErr = nil
	}
	return res, serveErr
}

func (s *Server) logExit() {
	var rewriteErrors int64
	if s.Engine != nil {
		rewriteErrors = s.Engine.RewriteErrors()
	}
	s.log.Info("exit", "oversize", s.oversize.Load(), "buffer_bytes", s.budget.Used(), "rewrite_errors", rewriteErrors)
}

func (s *Server) handle(_ any, ss grpc.ServerStream) error {
	// Refuse before RecvMsg so the body is not read.
	if !s.gate.acquire() {
		return status.Error(codes.Unavailable, "too many streams")
	}
	defer s.gate.release()

	route, ok := grpc.MethodFromServerStream(ss)
	if !ok || route == "" {
		return status.Error(codes.Internal, "missing method")
	}
	ctx, cancel := context.WithCancel(ss.Context())
	defer cancel()

	c := &call{
		srv:    s,
		id:     s.streams.Add(1),
		route:  route,
		down:   ss,
		ctx:    ctx,
		cancel: cancel,
		pair:   newPair(s.QueueSlots),
		clock:  s.clock(),
		engine: s.Engine,
		stub:   s.conn == nil,
		reqEnc: compressFrom(ss.Context()),
	}
	ct := requestContentType(ss.Context())
	c.allowProto = protoContent(ct)
	if ct != "" && !c.allowProto {
		s.log.Info("unexpected_content_type", "stream", c.id, "content_type", ct)
	} else {
		c.prepareSchema()
	}
	s.ring.Open(c.id, "grpc", route)
	if !c.stub {
		md, _ := metadata.FromIncomingContext(ss.Context())
		// The box is filled by the client stats handler when upstream headers arrive.
		box := &compressBox{}
		outCtx := context.WithValue(ctx, compressKey{}, box)
		outCtx = metadata.NewOutgoingContext(outCtx, filterMD(md))
		opts := []grpc.CallOption{grpc.ForceCodec(rawCodec{})}
		if c.reqEnc == gzip.Name {
			opts = append(opts, grpc.UseCompressor(gzip.Name))
		}
		up, err := s.conn.NewStream(outCtx, &grpc.StreamDesc{
			StreamName:    methodName(route),
			ServerStreams: true,
			ClientStreams: true,
		}, route, opts...)
		if err != nil {
			s.log.Info("upstream_unavailable", "upstream", s.Upstream, "route", route, "err", err.Error())
			return err
		}
		c.up = up
		c.upEnc = box
	}
	err := c.pump()
	if c.up != nil && c.trailersOK.Load() {
		if md := filterMD(c.up.Trailer()); len(md) > 0 {
			ss.SetTrailer(md)
		}
	}
	return err
}

func (s *Server) clock() clock.Clock {
	if s.Clock != nil {
		return s.Clock
	}
	return clock.Real{}
}

func (s *Server) observe(msg proxy.Message, rule, action string, preview []byte, decodeError string) {
	if preview == nil {
		preview = msg.Payload
	}
	if s.ring != nil {
		s.ring.Add(proxy.Entry{
			StreamID:    msg.StreamID,
			Protocol:    "grpc",
			Dir:         msg.Dir,
			Index:       msg.Index,
			Route:       msg.Route,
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
	line := inspect.LineDecoded(msg.StreamID, msg.Dir.String(), msg.Index, msg.Route, len(msg.Payload), rule, action, preview, decodeError, "grpc")
	s.outMu.Lock()
	fmt.Fprintln(s.Stderr, line)
	s.outMu.Unlock()
}

func requestContentType(ctx context.Context) string {
	md, ok := metadata.FromIncomingContext(ctx)
	if !ok {
		return ""
	}
	vals := md.Get("content-type")
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func protoContent(ct string) bool {
	ct = strings.ToLower(strings.TrimSpace(ct))
	if i := strings.IndexByte(ct, ';'); i >= 0 {
		ct = strings.TrimSpace(ct[:i])
	}
	if ct == "" {
		return true
	}
	return ct == "application/grpc" || ct == "application/grpc+proto"
}

func (c *call) prepareSchema() {
	if c.srv.schemas == nil {
		return
	}
	c.reqDesc, _ = c.srv.schemas.Message(c.ctx, c.route, proxy.ClientToUpstream)
	c.respDesc, _ = c.srv.schemas.Message(c.ctx, c.route, proxy.UpstreamToClient)
}

func (c *call) descFor(dir proxy.Direction) protoreflect.MessageDescriptor {
	if dir == proxy.ClientToUpstream {
		return c.reqDesc
	}
	return c.respDesc
}

func (c *call) previewOf(msg proxy.Message) (preview []byte, decodeError string) {
	if !c.allowProto {
		return msg.Payload, ""
	}
	desc := c.descFor(msg.Dir)
	if desc == nil {
		return inspect.HexPreview(msg.Payload), inspect.DecodeNoSchema
	}
	text, err := proto.Preview(desc, msg.Payload)
	if err != nil {
		return inspect.HexPreview(msg.Payload), inspect.DecodeUnmarshal
	}
	return []byte(text), ""
}

func (c *call) observe(msg proxy.Message, rule, action string) {
	preview, decodeError := c.previewOf(msg)
	c.srv.observe(msg, rule, action, preview, decodeError)
}

func dialTarget(addr string) string {
	if strings.Contains(addr, "://") {
		return addr
	}
	return "passthrough:///" + addr
}

func methodName(full string) string {
	if i := strings.LastIndex(full, "/"); i >= 0 && i+1 < len(full) {
		return full[i+1:]
	}
	return full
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

func statusErr(code int, msg string) error {
	st := status.New(codes.Code(code), msg)
	if st.Code() != codes.OK {
		return st.Err()
	}
	// status.New(OK).Err() is nil, which drops a non-empty message.
	// The transport still writes grpc-status 0 and grpc-message from GRPCStatus.
	if msg == "" {
		return nil
	}
	return okStatus{st}
}

type okStatus struct{ st *status.Status }

func (e okStatus) Error() string { return e.st.Message() }

func (e okStatus) GRPCStatus() *status.Status { return e.st }
