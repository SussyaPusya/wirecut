package ws_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/SussyaPusya/wirecut/internal/cli"
)

func TestEchoUnchanged(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
		})
		if err != nil {
			return
		}
		defer c.CloseNow()
		c.SetReadLimit(2 << 20)
		ctx := r.Context()
		if err := c.Write(ctx, websocket.MessageText, []byte("welcome")); err != nil {
			return
		}
		for {
			typ, msg, err := c.Read(ctx)
			if err != nil {
				return
			}
			if err := c.Write(ctx, typ, msg); err != nil {
				return
			}
		}
	}))
	defer up.Close()

	proxy := startProxy(t, "-upstream", hostOf(t, up.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/feed", nil)
	defer c.CloseNow()

	expect := func(typ websocket.MessageType, payload []byte) {
		t.Helper()
		gotTyp, got, err := c.Read(ctx)
		if err != nil {
			t.Fatalf("read: %v", err)
		}
		if gotTyp != typ || !bytes.Equal(got, payload) {
			t.Fatalf("got type %v %q, want type %v %q", gotTyp, got, typ, payload)
		}
	}

	expect(websocket.MessageText, []byte("welcome"))
	if err := c.Write(ctx, websocket.MessageText, []byte("one")); err != nil {
		t.Fatal(err)
	}
	expect(websocket.MessageText, []byte("one"))
	if err := c.Write(ctx, websocket.MessageText, []byte("two")); err != nil {
		t.Fatal(err)
	}
	expect(websocket.MessageText, []byte("two"))

	binaryPayload := []byte{0x00, 0x01, 0xff, 0x80, 0x7f, '\n', '"', '\\'}
	if err := c.Write(ctx, websocket.MessageBinary, binaryPayload); err != nil {
		t.Fatal(err)
	}
	expect(websocket.MessageBinary, binaryPayload)

	if err := c.Write(ctx, websocket.MessageText, nil); err != nil {
		t.Fatal(err)
	}
	expect(websocket.MessageText, []byte{})

	large := bytes.Repeat([]byte("a"), 64<<10)
	if err := c.Write(ctx, websocket.MessageBinary, large); err != nil {
		t.Fatal(err)
	}
	expect(websocket.MessageBinary, large)

	c.CloseNow()
	code := proxy.stop(t)
	if code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, proxy.stderr.String())
	}
	if got := proxy.stdout.String(); !regexp.MustCompile(`^addr=127\.0\.0\.1:\d+\n$`).MatchString(got) {
		t.Fatalf("stdout = %q", got)
	}
	if !strings.Contains(proxy.stderr.String(), `"buffer_bytes":0`) {
		t.Fatalf("stderr = %s", proxy.stderr.String())
	}
}

func TestBudgetReleasesDuringStream(t *testing.T) {
	up := echoServer(t)
	defer up.Close()
	proxy := startProxy(t,
		"-upstream", hostOf(t, up.URL),
		"-max-message-bytes", "200",
		"-max-buffer-bytes", "500",
		"-queue-slots", "4",
	)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/feed", nil)
	defer c.CloseNow()

	payload := bytes.Repeat([]byte("m"), 200)
	for i := 0; i < 10; i++ {
		payload[0] = byte(i)
		if err := c.Write(ctx, websocket.MessageBinary, payload); err != nil {
			t.Fatal(err)
		}
		_, got, err := c.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("message %d mismatch", i)
		}
	}
	if code := proxy.stop(t); code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, proxy.stderr.String())
	}
}

func TestOrderedEchoUnderBackpressure(t *testing.T) {
	up := echoServer(t)
	defer up.Close()
	proxy := startProxy(t, "-upstream", hostOf(t, up.URL), "-queue-slots", "4")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/feed", nil)
	defer c.CloseNow()

	const n = 20
	errCh := make(chan error, 1)
	go func() {
		payload := make([]byte, 32<<10)
		for i := 0; i < n; i++ {
			for j := range payload {
				payload[j] = byte(i)
			}
			if err := c.Write(ctx, websocket.MessageBinary, payload); err != nil {
				errCh <- err
				return
			}
		}
		errCh <- nil
	}()
	for i := 0; i < n; i++ {
		typ, msg, err := c.Read(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if typ != websocket.MessageBinary || len(msg) != 32<<10 || msg[0] != byte(i) || msg[len(msg)-1] != byte(i) {
			t.Fatalf("message %d len=%d first=%d", i, len(msg), msg[0])
		}
	}
	if err := <-errCh; err != nil {
		t.Fatal(err)
	}
}

func TestFragmentsAssembled(t *testing.T) {
	up := echoServer(t)
	defer up.Close()
	stats := &frameStats{}
	bridge := startFrameBridge(t, hostOf(t, up.URL), stats)
	proxy := startProxy(t, "-upstream", bridge)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/feed", nil)
	defer c.CloseNow()

	w, err := c.Writer(ctx, websocket.MessageText)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("hel")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("lo")); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	typ, msg, err := c.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if typ != websocket.MessageText || string(msg) != "hello" {
		t.Fatalf("got type %v %q", typ, msg)
	}
	if err := c.Write(ctx, websocket.MessageText, []byte("world")); err != nil {
		t.Fatal(err)
	}
	_, msg, err = c.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg) != "world" {
		t.Fatalf("got %q", msg)
	}

	stats.mu.Lock()
	defer stats.mu.Unlock()
	if stats.cont != 0 || stats.ping != 0 {
		t.Fatalf("forwarded control or continuation frames: cont=%d ping=%d", stats.cont, stats.ping)
	}
	if len(stats.data) != 2 || !stats.data[0].fin || string(stats.data[0].payload) != "hello" || stats.data[0].opcode != 1 {
		t.Fatalf("first frame = %+v", stats.data)
	}
	if !stats.data[1].fin || string(stats.data[1].payload) != "world" {
		t.Fatalf("second frame = %+v", stats.data[1])
	}
}

func TestPingNotForwardedOrIndexed(t *testing.T) {
	var pings atomic.Int32
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
			OnPingReceived: func(context.Context, []byte) bool {
				pings.Add(1)
				return true
			},
		})
		if err != nil {
			return
		}
		defer c.CloseNow()
		c.SetReadLimit(1 << 20)
		ctx := r.Context()
		for {
			typ, msg, err := c.Read(ctx)
			if err != nil {
				return
			}
			if err := c.Write(ctx, typ, msg); err != nil {
				return
			}
		}
	}))
	defer up.Close()

	proxy := startProxy(t, "-upstream", hostOf(t, up.URL), "-print", "messages")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/echo", nil)
	defer c.CloseNow()

	// Ping waits until a concurrent Read consumes the pong.
	readErr := make(chan error, 1)
	go func() {
		for _, want := range []string{"a", "b"} {
			_, msg, err := c.Read(ctx)
			if err != nil || string(msg) != want {
				readErr <- fmt.Errorf("read %s: %v %q", want, err, msg)
				return
			}
		}
		readErr <- nil
	}()
	if err := c.Ping(ctx); err != nil {
		t.Fatal(err)
	}
	if err := c.Write(ctx, websocket.MessageText, []byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := c.Write(ctx, websocket.MessageText, []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := <-readErr; err != nil {
		t.Fatal(err)
	}
	if got := pings.Load(); got != 0 {
		t.Fatalf("upstream saw %d pings", got)
	}
	logs := proxy.stderr.String()
	for _, want := range []string{
		`dir=client_to_upstream index=1 route=/echo bytes=1 rule=- action=forward preview="a"`,
		`dir=client_to_upstream index=2 route=/echo bytes=1 rule=- action=forward preview="b"`,
		`dir=upstream_to_client index=1 route=/echo bytes=1 rule=- action=forward preview="a"`,
		`dir=upstream_to_client index=2 route=/echo bytes=1 rule=- action=forward preview="b"`,
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("missing %s in %s", want, logs)
		}
	}
	if strings.Contains(logs, "index=3") {
		t.Fatalf("ping counted toward index: %s", logs)
	}
}

func TestCloseForwarded(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
		})
		if err != nil {
			return
		}
		defer c.CloseNow()
		ctx := r.Context()
		_, msg, err := c.Read(ctx)
		if err != nil || string(msg) != "hi" {
			return
		}
		if err := c.Write(ctx, websocket.MessageText, []byte("hi")); err != nil {
			return
		}
		_ = c.Close(websocket.StatusNormalClosure, "bye")
	}))
	defer up.Close()

	proxy := startProxy(t, "-upstream", hostOf(t, up.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/feed", nil)

	if err := c.Write(ctx, websocket.MessageText, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	_, msg, err := c.Read(ctx)
	if err != nil || string(msg) != "hi" {
		t.Fatalf("read: %v %q", err, msg)
	}
	_, _, err = c.Read(ctx)
	var ce websocket.CloseError
	if !errors.As(err, &ce) {
		t.Fatalf("close err = %v", err)
	}
	if ce.Code != websocket.StatusNormalClosure || ce.Reason != "bye" {
		t.Fatalf("close = %+v", ce)
	}

	// Client close in the other direction, on a fresh connection.
	saw := make(chan websocket.CloseError, 1)
	up2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
		})
		if err != nil {
			return
		}
		defer c.CloseNow()
		ctx := r.Context()
		_, msg, err := c.Read(ctx)
		if err != nil || string(msg) != "hi" {
			return
		}
		_, _, err = c.Read(ctx)
		var ce websocket.CloseError
		if errors.As(err, &ce) {
			saw <- ce
		}
	}))
	defer up2.Close()
	proxy2 := startProxy(t, "-upstream", hostOf(t, up2.URL))
	c2 := dialWS(t, ctx, proxy2.addr, "/feed", nil)
	if err := c2.Write(ctx, websocket.MessageText, []byte("hi")); err != nil {
		t.Fatal(err)
	}
	if err := c2.Close(4000, "stop"); err != nil {
		t.Fatal(err)
	}
	select {
	case ce := <-saw:
		if ce.Code != 4000 || ce.Reason != "stop" {
			t.Fatalf("upstream close = %+v", ce)
		}
	case <-ctx.Done():
		t.Fatal("upstream did not observe close")
	}
}

func TestUpstreamDown502(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			c.Close()
		}
	}()
	proxy := startProxy(t, "-upstream", ln.Addr().String())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, resp, err := websocket.Dial(ctx, "ws://"+proxy.addr+"/feed", nil)
	if err == nil {
		t.Fatal("dial succeeded")
	}
	if resp == nil || resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("status = %v, err = %v", resp, err)
	}
	// The process stays up and can still accept a later handshake attempt.
	_, resp, err = websocket.Dial(ctx, "ws://"+proxy.addr+"/again", nil)
	if err == nil || resp == nil || resp.StatusCode != http.StatusBadGateway {
		t.Fatalf("second status = %v, err = %v", resp, err)
	}
	if code := proxy.stop(t); code != 0 {
		t.Fatalf("exit = %d", code)
	}
}

func TestMaxStreams503(t *testing.T) {
	up := echoServer(t)
	defer up.Close()
	proxy := startProxy(t, "-upstream", hostOf(t, up.URL), "-max-streams", "1")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first := dialWS(t, ctx, proxy.addr, "/feed", nil)
	defer first.CloseNow()

	_, resp, err := websocket.Dial(ctx, "ws://"+proxy.addr+"/feed", nil)
	if err == nil {
		t.Fatal("second dial succeeded")
	}
	if resp == nil || resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status = %v, err = %v", resp, err)
	}
	first.CloseNow()

	// The slot frees when the handler returns. Give it a moment.
	deadline := time.Now().Add(2 * time.Second)
	var last error
	for time.Now().Before(deadline) {
		c, _, err := websocket.Dial(ctx, "ws://"+proxy.addr+"/feed", &websocket.DialOptions{
			CompressionMode: websocket.CompressionDisabled,
		})
		if err == nil {
			c.CloseNow()
			return
		}
		last = err
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("stream slot did not free: %v", last)
}

func TestOversizeClose1009(t *testing.T) {
	up := echoServer(t)
	defer up.Close()
	proxy := startProxy(t, "-upstream", hostOf(t, up.URL), "-max-message-bytes", "32")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	c := dialWS(t, ctx, proxy.addr, "/feed", nil)
	exact := bytes.Repeat([]byte("x"), 32)
	if err := c.Write(ctx, websocket.MessageText, exact); err != nil {
		t.Fatal(err)
	}
	if _, msg, err := c.Read(ctx); err != nil || !bytes.Equal(msg, exact) {
		t.Fatalf("exact read: %v %q", err, msg)
	}
	err := c.Write(ctx, websocket.MessageText, bytes.Repeat([]byte("y"), 33))
	if err == nil {
		_, _, err = c.Read(ctx)
	}
	if websocket.CloseStatus(err) != websocket.StatusMessageTooBig {
		t.Fatalf("oversize status = %v, err = %v", websocket.CloseStatus(err), err)
	}

	c2 := dialWS(t, ctx, proxy.addr, "/feed", nil)
	defer c2.CloseNow()
	if err := c2.Write(ctx, websocket.MessageText, []byte("ok")); err != nil {
		t.Fatal(err)
	}
	if _, msg, err := c2.Read(ctx); err != nil || string(msg) != "ok" {
		t.Fatalf("process died after oversize: %v %q", err, msg)
	}
	code := proxy.stop(t)
	if code != 1 {
		t.Fatalf("exit = %d, stderr = %s", code, proxy.stderr.String())
	}
	if !strings.Contains(proxy.stderr.String(), `"msg":"oversize"`) {
		t.Fatalf("stderr = %s", proxy.stderr.String())
	}
}

func TestStubDropsWithoutUpstream(t *testing.T) {
	proxy := startProxy(t, "-print", "messages")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/drop", nil)
	defer c.CloseNow()
	if err := c.Write(ctx, websocket.MessageText, []byte("secret")); err != nil {
		t.Fatal(err)
	}
	readCtx, readCancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer readCancel()
	_, _, err := c.Read(readCtx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read err = %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		logs := proxy.stderr.String()
		if strings.Contains(logs, `"msg":"dropped_no_upstream"`) &&
			strings.Contains(logs, `dir=client_to_upstream index=1 route=/drop bytes=6 rule=- action=drop preview="secret"`) {
			if code := proxy.stop(t); code != 0 {
				t.Fatalf("exit = %d", code)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("stderr = %s", proxy.stderr.String())
}

func TestHandshakePreservesRequest(t *testing.T) {
	type seen struct {
		host   string
		path   string
		query  string
		origin string
		trace  string
		ext    string
		proto  string
	}
	got := make(chan seen, 1)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case got <- seen{
			host:   r.Host,
			path:   r.URL.Path,
			query:  r.URL.RawQuery,
			origin: r.Header.Get("Origin"),
			trace:  r.Header.Get("X-Trace"),
			ext:    r.Header.Get("Sec-WebSocket-Extensions"),
			proto:  r.Header.Get("Sec-WebSocket-Protocol"),
		}:
		default:
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			Subprotocols:       []string{"beta", "alpha"},
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
		})
		if err != nil {
			return
		}
		c.CloseNow()
	}))
	defer up.Close()

	proxy := startProxy(t, "-upstream", hostOf(t, up.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws://"+proxy.addr+"/feed?x=1", &websocket.DialOptions{
		Subprotocols:    []string{"alpha", "beta"},
		CompressionMode: websocket.CompressionDisabled,
		HTTPHeader: http.Header{
			"Origin":  {"http://app.example"},
			"X-Trace": {"abc"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if c.Subprotocol() != "beta" {
		t.Fatalf("subprotocol = %q", c.Subprotocol())
	}
	select {
	case s := <-got:
		if s.host != hostOf(t, up.URL) || s.path != "/feed" || s.query != "x=1" {
			t.Fatalf("url = host %s path %s query %s", s.host, s.path, s.query)
		}
		if s.origin != "http://app.example" || s.trace != "abc" {
			t.Fatalf("headers = origin %q trace %q", s.origin, s.trace)
		}
		if s.ext != "" {
			t.Fatalf("extension forwarded: %q", s.ext)
		}
	case <-ctx.Done():
		t.Fatal("upstream did not see the handshake")
	}
}

func TestUpstreamPath(t *testing.T) {
	got := make(chan string, 1)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case got <- r.URL.RequestURI():
		default:
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{InsecureSkipVerify: true})
		if err != nil {
			return
		}
		c.CloseNow()
	}))
	defer up.Close()
	proxy := startProxy(t, "-upstream", hostOf(t, up.URL), "-upstream-path", "/override")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proxy.addr, "/feed?x=1", nil)
	defer c.CloseNow()
	select {
	case uri := <-got:
		if uri != "/override?x=1" {
			t.Fatalf("uri = %s", uri)
		}
	case <-ctx.Done():
		t.Fatal("upstream did not see the handshake")
	}
}

func TestExtensionRejected(t *testing.T) {
	gotExt := make(chan string, 1)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case gotExt <- r.Header.Get("Sec-WebSocket-Extensions"):
		default:
		}
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
		})
		if err != nil {
			return
		}
		defer c.CloseNow()
		ctx := r.Context()
		typ, msg, err := c.Read(ctx)
		if err != nil {
			return
		}
		_ = c.Write(ctx, typ, msg)
	}))
	defer up.Close()
	proxy := startProxy(t, "-upstream", hostOf(t, up.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, "ws://"+proxy.addr+"/feed", &websocket.DialOptions{
		CompressionMode: websocket.CompressionContextTakeover,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer c.CloseNow()
	if err := c.Write(ctx, websocket.MessageText, []byte("still-open")); err != nil {
		t.Fatal(err)
	}
	if _, msg, err := c.Read(ctx); err != nil || string(msg) != "still-open" {
		t.Fatalf("read: %v %q", err, msg)
	}
	select {
	case ext := <-gotExt:
		if ext != "" {
			t.Fatalf("upstream extensions = %q", ext)
		}
	case <-ctx.Done():
		t.Fatal("upstream did not see the handshake")
	}
	if !strings.Contains(proxy.stderr.String(), `"msg":"extension_rejected"`) {
		t.Fatalf("stderr = %s", proxy.stderr.String())
	}
}

func TestAllowCleartextPublic(t *testing.T) {
	proxy := startProxy(t, "-listen", "0.0.0.0:0", "-allow-cleartext-public")
	if _, port, err := net.SplitHostPort(proxy.addr); err != nil || port == "" || port == "0" {
		t.Fatalf("addr = %q", proxy.addr)
	}
	if code := proxy.stop(t); code != 0 {
		t.Fatalf("exit = %d, stderr = %s", code, proxy.stderr.String())
	}
}

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type proxyProc struct {
	addr     string
	stdout   *lockedBuf
	stderr   *lockedBuf
	stop     func(t *testing.T) int
	cancel   context.CancelFunc
	code     chan int
	copyDone chan struct{}
	once     sync.Once
	exit     int
}

func startProxy(t *testing.T, extra ...string) *proxyProc {
	t.Helper()
	args := []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-grace", "1s"}
	// A repeated -listen replaces the loopback default. Flags parse in order.
	args = append(args, extra...)

	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	stdout := &lockedBuf{}
	stderr := &lockedBuf{}
	codeCh := make(chan int, 1)
	copyDone := make(chan struct{})
	ready := make(chan string, 1)
	go func() {
		codeCh <- cli.Execute(ctx, args, pw, stderr)
		_ = pw.Close()
	}()
	go func() {
		defer close(copyDone)
		rd := bufio.NewReader(pr)
		line, err := rd.ReadString('\n')
		if err != nil {
			ready <- ""
			_, _ = io.Copy(stdout, rd)
			return
		}
		_, _ = stdout.Write([]byte(line))
		ready <- line
		_, _ = io.Copy(stdout, rd)
	}()

	p := &proxyProc{
		stdout:   stdout,
		stderr:   stderr,
		cancel:   cancel,
		code:     codeCh,
		copyDone: copyDone,
	}
	p.stop = p.stopFn
	select {
	case line := <-ready:
		if !strings.HasPrefix(line, "addr=") {
			cancel()
			<-codeCh
			t.Fatalf("addr line = %q, stderr = %s", line, stderr.String())
		}
		p.addr = strings.TrimPrefix(strings.TrimRight(line, "\r\n"), "addr=")
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatal("timed out waiting for addr")
	}
	t.Cleanup(func() { p.stopFn(t) })
	return p
}

func (p *proxyProc) stopFn(t *testing.T) int {
	t.Helper()
	p.once.Do(func() {
		p.cancel()
		select {
		case p.exit = <-p.code:
		case <-time.After(15 * time.Second):
			t.Errorf("proxy did not exit")
			p.exit = -1
		}
		select {
		case <-p.copyDone:
		case <-time.After(2 * time.Second):
			t.Errorf("stdout copy did not finish")
		}
	})
	return p.exit
}

func echoServer(t *testing.T) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
			InsecureSkipVerify: true,
			CompressionMode:    websocket.CompressionDisabled,
		})
		if err != nil {
			return
		}
		defer c.CloseNow()
		c.SetReadLimit(2 << 20)
		ctx := r.Context()
		for {
			typ, msg, err := c.Read(ctx)
			if err != nil {
				return
			}
			if err := c.Write(ctx, typ, msg); err != nil {
				return
			}
		}
	}))
}

func dialWS(t *testing.T, ctx context.Context, addr, path string, opts *websocket.DialOptions) *websocket.Conn {
	t.Helper()
	if opts == nil {
		opts = &websocket.DialOptions{}
	}
	if opts.CompressionMode == 0 {
		opts.CompressionMode = websocket.CompressionDisabled
	}
	c, _, err := websocket.Dial(ctx, "ws://"+addr+path, opts)
	if err != nil {
		t.Fatalf("dial %s: %v", path, err)
	}
	c.SetReadLimit(2 << 20)
	return c
}

func hostOf(t *testing.T, raw string) string {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u.Host
}

type frameSeen struct {
	opcode  byte
	fin     bool
	payload []byte
}

type frameStats struct {
	mu   sync.Mutex
	data []frameSeen
	cont int
	ping int
}

func startFrameBridge(t *testing.T, echoAddr string, stats *frameStats) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() {
		cancel()
		ln.Close()
	})
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go bridgeConn(ctx, c, echoAddr, stats)
		}
	}()
	return ln.Addr().String()
}

func bridgeConn(ctx context.Context, client net.Conn, echoAddr string, stats *frameStats) {
	defer client.Close()
	up, err := net.Dial("tcp", echoAddr)
	if err != nil {
		return
	}
	defer up.Close()
	go func() {
		<-ctx.Done()
		client.Close()
		up.Close()
	}()
	req, err := readHTTPHeader(client)
	if err != nil {
		return
	}
	if _, err := up.Write(req); err != nil {
		return
	}
	resp, err := readHTTPHeader(up)
	if err != nil {
		return
	}
	if _, err := client.Write(resp); err != nil {
		return
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.Copy(client, up)
	}()
	_ = copyFrames(up, client, stats)
	<-done
}

func readHTTPHeader(r io.Reader) ([]byte, error) {
	var buf []byte
	tmp := make([]byte, 1)
	for {
		if _, err := io.ReadFull(r, tmp); err != nil {
			return nil, err
		}
		buf = append(buf, tmp[0])
		if bytes.HasSuffix(buf, []byte("\r\n\r\n")) {
			return buf, nil
		}
		if len(buf) > 64<<10 {
			return nil, errors.New("header too large")
		}
	}
}

func copyFrames(dst io.Writer, src io.Reader, stats *frameStats) error {
	for {
		opcode, fin, payload, raw, err := readWSFrame(src)
		if err != nil {
			return err
		}
		if _, err := dst.Write(raw); err != nil {
			return err
		}
		stats.mu.Lock()
		switch opcode {
		case 0:
			stats.cont++
		case 1, 2:
			stats.data = append(stats.data, frameSeen{opcode: opcode, fin: fin, payload: append([]byte(nil), payload...)})
		case 9:
			stats.ping++
		}
		stats.mu.Unlock()
	}
}

func readWSFrame(r io.Reader) (opcode byte, fin bool, payload, raw []byte, err error) {
	hdr := make([]byte, 2)
	if _, err = io.ReadFull(r, hdr); err != nil {
		return
	}
	raw = append(raw, hdr...)
	fin = hdr[0]&0x80 != 0
	opcode = hdr[0] & 0x0f
	masked := hdr[1]&0x80 != 0
	ln := int(hdr[1] & 0x7f)
	switch ln {
	case 126:
		ext := make([]byte, 2)
		if _, err = io.ReadFull(r, ext); err != nil {
			return
		}
		raw = append(raw, ext...)
		ln = int(binary.BigEndian.Uint16(ext))
	case 127:
		ext := make([]byte, 8)
		if _, err = io.ReadFull(r, ext); err != nil {
			return
		}
		raw = append(raw, ext...)
		ln = int(binary.BigEndian.Uint64(ext))
	}
	var mask []byte
	if masked {
		mask = make([]byte, 4)
		if _, err = io.ReadFull(r, mask); err != nil {
			return
		}
		raw = append(raw, mask...)
	}
	body := make([]byte, ln)
	if _, err = io.ReadFull(r, body); err != nil {
		return
	}
	raw = append(raw, body...)
	if masked {
		payload = make([]byte, ln)
		for i := range body {
			payload[i] = body[i] ^ mask[i%4]
		}
	} else {
		payload = body
	}
	return opcode, fin, payload, raw, nil
}
