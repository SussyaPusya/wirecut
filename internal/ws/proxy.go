package ws

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

// ErrBind is returned when the listen address cannot be opened.
var ErrBind = errors.New("bind")

// AfterFunc handles one accepted WebSocket pair in place of the data relay.
// Ping and pong stay inside the WebSocket library.
type AfterFunc func(ctx context.Context, client, upstream *websocket.Conn, id uint64, route string)

// Result is what remains accounted for after the listener stops.
type Result struct {
	Oversize    int64
	BufferBytes int64
	Counts      []rules.Count
	Started     bool
}

// Server is the WebSocket relay.
// TLS terminates the listener when set. UpstreamTLS dials the upstream with TLS.
// Nil on either side is plaintext. WebSocket v1 stays HTTP/1.1 and does not offer h2.
type Server struct {
	Listen          string
	Upstream        string
	UpstreamPath    string
	MaxMessageBytes int64
	QueueSlots      int
	MaxBufferBytes  int64
	MaxStreams      int
	InspectSlots    int
	// Inspect is the preview ring. Nil means Serve allocates one from InspectSlots.
	// The relay writes the ring and never waits for a reader.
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
	// After, when set, handles the accepted pair instead of the data relay.
	// WebSocket stays the transport: ping and pong are not delivered here.
	// client and upstream are both set. The function returns when the pair ends.
	// The caller owns rule counters and the exit log; this server does not log
	// them again.
	After AfterFunc

	log            *slog.Logger
	upstreamClient *http.Client
	budget         *proxy.Budget
	ring           *proxy.Ring
	oversize       atomic.Int64
	streams        atomic.Uint64
	gate           streamGate
	outMu          sync.Mutex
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
	s.UpstreamPath = strings.TrimSpace(s.UpstreamPath)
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
	if s.UpstreamTLS != nil && s.Upstream != "" {
		cfg := s.UpstreamTLS.Clone()
		s.upstreamClient = &http.Client{
			Transport: &http.Transport{
				Proxy: nil,
				DialContext: (&net.Dialer{
					Timeout:   30 * time.Second,
					KeepAlive: 30 * time.Second,
				}).DialContext,
				ForceAttemptHTTP2:     false,
				TLSClientConfig:       cfg,
				TLSNextProto:          map[string]func(string, *tls.Conn) http.RoundTripper{},
				IdleConnTimeout:       90 * time.Second,
				ExpectContinueTimeout: time.Second,
			},
		}
	}
	return nil
}

// Serve listens, writes addr=<ip:port> as the first stdout line, and relays
// until ctx is cancelled. Shutdown waits at most Grace for open streams.
func (s *Server) Serve(ctx context.Context) (res Result, err error) {
	if err = s.normalize(); err != nil {
		return Result{}, err
	}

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
		if s.upstreamClient != nil {
			if tr, ok := s.upstreamClient.Transport.(*http.Transport); ok {
				tr.CloseIdleConnections()
			}
		}
		res.Oversize = s.oversize.Load()
		res.BufferBytes = s.budget.Used()
		if s.Engine != nil {
			res.Counts = s.Engine.Counts()
		}
		// A transport callback keeps its own counters. Logging the unused
		// relay budget here would report oversize as zero.
		if s.After == nil {
			s.logExit()
		}
	}()

	httpSrv := &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.handle(ctx, w, r)
		}),
		ReadHeaderTimeout: 30 * time.Second,
		ErrorLog:          log.New(s.Stderr, "", 0),
		// Empty map disables automatic HTTP/2. WebSocket v1 is HTTP/1.1 only,
		// including when the listener is TLS. Do not speak h2.
		TLSNextProto: make(map[string]func(*http.Server, *tls.Conn, http.Handler)),
	}

	errCh := make(chan error, 1)
	go func() {
		err := httpSrv.Serve(serveLn)
		if errors.Is(err, http.ErrServerClosed) {
			err = nil
		}
		errCh <- err
	}()

	select {
	case err = <-errCh:
		return res, err
	case <-ctx.Done():
	}

	// Shutdown waits for handlers, which release the buffer before returning.
	shCtx, cancel := context.WithTimeout(context.Background(), s.Grace)
	defer cancel()
	shutErr := httpSrv.Shutdown(shCtx)
	if shutErr != nil {
		_ = httpSrv.Close()
	}
	serveErr := <-errCh
	return res, serveErr
}

func (s *Server) logExit() {
	var rewriteErrors int64
	if s.Engine != nil {
		rewriteErrors = s.Engine.RewriteErrors()
	}
	s.log.Info("exit", "oversize", s.oversize.Load(), "buffer_bytes", s.budget.Used(), "rewrite_errors", rewriteErrors)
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

func (s *Server) handle(ctx context.Context, w http.ResponseWriter, r *http.Request) {
	if !s.gate.acquire() {
		http.Error(w, "too many streams", http.StatusServiceUnavailable)
		return
	}
	defer s.gate.release()

	connCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if ext := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Extensions")); ext != "" {
		s.log.Info("extension_rejected", "offered", ext)
	}

	route := r.URL.Path
	if route == "" {
		route = "/"
	}
	id := s.streams.Add(1)

	if s.Upstream == "" {
		client, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols:       offeredSubprotocols(r),
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
		})
		if err != nil {
			s.log.Info("client_accept_failed", "err", err.Error())
			return
		}
		defer client.CloseNow()
		relay(connCtx, client, nil, s, id, route)
		return
	}

	upURL := s.upstreamURL(r)
	upOpts := &websocket.DialOptions{
		HTTPHeader:      forwardHeaders(r.Header),
		Subprotocols:    offeredSubprotocols(r),
		CompressionMode: websocket.CompressionDisabled,
	}
	if s.upstreamClient != nil {
		upOpts.HTTPClient = s.upstreamClient
	}
	up, resp, err := websocket.Dial(connCtx, upURL, upOpts)
	if resp != nil && resp.Body != nil {
		_ = resp.Body.Close()
	}
	if err != nil {
		s.log.Info("upstream_unavailable", "upstream", upURL, "err", err.Error())
		http.Error(w, "bad gateway", http.StatusBadGateway)
		return
	}
	defer up.CloseNow()

	var selected []string
	if sp := up.Subprotocol(); sp != "" {
		selected = []string{sp}
	}
	client, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       selected,
		InsecureSkipVerify: true,
		CompressionMode:    websocket.CompressionDisabled,
	})
	if err != nil {
		s.log.Info("client_accept_failed", "err", err.Error())
		return
	}
	defer client.CloseNow()
	client.SetReadLimit(s.MaxMessageBytes)
	up.SetReadLimit(s.MaxMessageBytes)
	if s.After != nil {
		s.After(connCtx, client, up, id, route)
		return
	}
	relay(connCtx, client, up, s, id, route)
}

func (s *Server) upstreamURL(r *http.Request) string {
	scheme := "ws"
	if s.UpstreamTLS != nil {
		scheme = "wss"
	}
	u := url.URL{Scheme: scheme, Host: s.Upstream}
	if s.UpstreamPath != "" {
		path := s.UpstreamPath
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		if i := strings.Index(path, "?"); i >= 0 {
			u.Path = path[:i]
			u.RawQuery = path[i+1:]
		} else {
			u.Path = path
			u.RawQuery = r.URL.RawQuery
		}
	} else {
		u.Path = r.URL.Path
		u.RawQuery = r.URL.RawQuery
	}
	if u.Path == "" {
		u.Path = "/"
	}
	return u.String()
}
