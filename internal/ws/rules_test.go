package ws_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
	"github.com/SussyaPusya/wirecut/internal/ws"
)

func TestCanonicalThirdMessageCloses(t *testing.T) {
	eng := loadRulesFile(t, "ws-third-504.yaml")
	up := scriptUpstream(t, "one", "two", "three", "four")
	defer up.Close()
	gate := newGate()
	defer gate.Release()
	proc := startRules(t, eng, gate, hostOf(t, up.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proc.addr, "/feed", nil)
	defer c.CloseNow()

	if got := readText(t, ctx, c); got != "one" {
		t.Fatalf("first = %q", got)
	}
	if got := readText(t, ctx, c); got != "two" {
		t.Fatalf("second = %q", got)
	}
	select {
	case d := <-gate.entered:
		if d != 2*time.Second {
			t.Fatalf("delay = %s", d)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("delay did not start")
	}
	// A cancelled Read closes the websocket, so the hold uses a live read.
	pending := readAsync(ctx, c)
	expectQuiet(t, pending)
	gate.Release()
	r := <-pending
	var ce websocket.CloseError
	if !errors.As(r.err, &ce) || ce.Code != websocket.StatusInternalError || ce.Reason != "504" {
		t.Fatalf("close err = %v payload = %q", r.err, r.msg)
	}
	proc.stop(t)
	if proc.res.Counts[0].Fires != 1 {
		t.Fatalf("counts = %+v err=%v", proc.res.Counts, proc.err)
	}
}

func TestCanonicalCloseDoesNotSleepRealTime(t *testing.T) {
	eng := loadRulesFile(t, "ws-third-504.yaml")
	fake := clock.NewFake()
	up := scriptUpstream(t, "one", "two", "three")
	defer up.Close()
	proc := startRules(t, eng, fake, hostOf(t, up.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proc.addr, "/feed", nil)
	defer c.CloseNow()

	start := time.Now()
	if got := readText(t, ctx, c); got != "one" {
		t.Fatalf("first = %q", got)
	}
	if got := readText(t, ctx, c); got != "two" {
		t.Fatalf("second = %q", got)
	}
	_, _, err := c.Read(ctx)
	elapsed := time.Since(start)
	var ce websocket.CloseError
	if !errors.As(err, &ce) || ce.Code != 1011 || ce.Reason != "504" {
		t.Fatalf("close err = %v", err)
	}
	if elapsed >= 1500*time.Millisecond {
		t.Fatalf("elapsed %s; rule delay slept for real", elapsed)
	}
	slept := fake.Slept()
	if len(slept) != 1 || slept[0] != 2*time.Second {
		t.Fatalf("slept = %v", slept)
	}
}

func TestHeadOfLineDelayBlocksDirection(t *testing.T) {
	eng := mustRules(t, `
version: 1
rules:
  - name: hold-first
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 1
    delay: 2s
`)
	up := scriptUpstream(t, "one", "two", "three")
	defer up.Close()
	gate := newGate()
	defer gate.Release()
	proc := startRules(t, eng, gate, hostOf(t, up.URL))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proc.addr, "/feed", nil)
	defer c.CloseNow()

	select {
	case <-gate.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("delay did not start")
	}
	pending := readAsync(ctx, c)
	expectQuiet(t, pending)
	gate.Release()
	first := <-pending
	if first.err != nil || string(first.msg) != "one" {
		t.Fatalf("first = %q err=%v", first.msg, first.err)
	}
	for _, want := range []string{"two", "three"} {
		if got := readText(t, ctx, c); got != want {
			t.Fatalf("got %q want %q", got, want)
		}
	}
}

func TestDropRewriteDuplicateInject(t *testing.T) {
	t.Run("drop", func(t *testing.T) {
		eng := mustRules(t, ruleYAML("drop-two", 2, "drop: true"))
		up := scriptUpstream(t, "a", "b", "c")
		defer up.Close()
		assertPayloads(t, eng, hostOf(t, up.URL), "a", "c")
	})
	t.Run("rewrite", func(t *testing.T) {
		eng := mustRules(t, ruleYAML("rw", 2, "rewrite:\n      body: changed"))
		up := scriptUpstream(t, "a", "b", "c")
		defer up.Close()
		assertPayloads(t, eng, hostOf(t, up.URL), "a", "changed", "c")
	})
	t.Run("duplicate", func(t *testing.T) {
		eng := mustRules(t, ruleYAML("dup", 1, "duplicate: true"))
		up := scriptUpstream(t, "a", "b")
		defer up.Close()
		assertPayloads(t, eng, hostOf(t, up.URL), "a", "a", "b")
	})
	t.Run("inject", func(t *testing.T) {
		eng := mustRules(t, ruleYAML("extra", 1, "inject:\n      direction: upstream_to_client\n      body: extra"))
		up := scriptUpstream(t, "a", "b")
		defer up.Close()
		assertPayloads(t, eng, hostOf(t, up.URL), "a", "extra", "b")
	})
	t.Run("json set", func(t *testing.T) {
		eng := mustRules(t, ruleYAML("cool", 1, "rewrite:\n      set:\n        - path: temp\n          value: 0"))
		up := scriptUpstream(t, `{"temp":1}`)
		defer up.Close()
		proc := startRules(t, eng, clock.Real{}, hostOf(t, up.URL))
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c := dialWS(t, ctx, proc.addr, "/feed", nil)
		defer c.CloseNow()
		raw := readText(t, ctx, c)
		var got map[string]any
		if err := json.Unmarshal([]byte(raw), &got); err != nil {
			t.Fatal(err)
		}
		if got["temp"] != float64(0) {
			t.Fatalf("payload = %s", raw)
		}
		readTimesOut(t, c)
	})
}

func TestStubInjectAndClose(t *testing.T) {
	t.Run("inject", func(t *testing.T) {
		eng := mustRules(t, `
version: 1
rules:
  - name: pong
    match:
      protocol: websocket
      direction: client_to_upstream
      index: 1
    drop: true
    inject:
      direction: upstream_to_client
      body: pong
`)
		proc := startRules(t, eng, clock.Real{}, "")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c := dialWS(t, ctx, proc.addr, "/feed", nil)
		defer c.CloseNow()
		if err := c.Write(ctx, websocket.MessageText, []byte("ping")); err != nil {
			t.Fatal(err)
		}
		if got := readText(t, ctx, c); got != "pong" {
			t.Fatalf("got %q", got)
		}
	})
	t.Run("close", func(t *testing.T) {
		eng := mustRules(t, `
version: 1
rules:
  - name: bye
    match:
      protocol: websocket
      direction: client_to_upstream
      index: 1
    close:
      code: 1011
      reason: "504"
`)
		proc := startRules(t, eng, clock.Real{}, "")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c := dialWS(t, ctx, proc.addr, "/feed", nil)
		defer c.CloseNow()
		if err := c.Write(ctx, websocket.MessageText, []byte("ping")); err != nil {
			t.Fatal(err)
		}
		_, _, err := c.Read(ctx)
		var ce websocket.CloseError
		if !errors.As(err, &ce) || ce.Code != 1011 || ce.Reason != "504" {
			t.Fatalf("close err = %v", err)
		}
	})
}

func TestStubRewriteDoesNotAnswer(t *testing.T) {
	eng := mustRules(t, `
version: 1
rules:
  - name: rw
    match:
      protocol: websocket
      direction: client_to_upstream
      index: 1
    rewrite:
      body: nope
`)
	proc := startRules(t, eng, clock.Real{}, "")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proc.addr, "/drop", nil)
	defer c.CloseNow()
	if err := c.Write(ctx, websocket.MessageText, []byte("secret")); err != nil {
		t.Fatal(err)
	}
	readTimesOut(t, c)
	waitLog(t, proc.stderr, `"msg":"dropped_no_upstream"`)
	waitLog(t, proc.stderr, "rule=rw action=rewrite")
	proc.stop(t)
	if len(proc.res.Counts) != 1 || proc.res.Counts[0].Fires != 1 {
		t.Fatalf("counts = %+v stderr=%s", proc.res.Counts, proc.stderr.String())
	}
}

func TestExpectOnShutdown(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "rules.yaml")
	body := []byte(`
version: 1
rules:
  - name: drop-one
    match:
      protocol: websocket
      direction: client_to_upstream
      index: 1
    drop: true
`)
	if err := os.WriteFile(path, body, 0o644); err != nil {
		t.Fatal(err)
	}

	t.Run("match", func(t *testing.T) {
		proxy := startProxy(t, "-rules", path, "-expect", "drop-one=1", "-print", "messages")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c := dialWS(t, ctx, proxy.addr, "/feed", nil)
		defer c.CloseNow()
		if err := c.Write(ctx, websocket.MessageText, []byte("x")); err != nil {
			t.Fatal(err)
		}
		waitLog(t, proxy.stderr, "rule=drop-one")
		if code := proxy.stop(t); code != 0 {
			t.Fatalf("exit = %d, stderr = %s", code, proxy.stderr.String())
		}
		if !strings.Contains(proxy.stdout.String(), "rule=drop-one fires=1\n") {
			t.Fatalf("stdout = %q", proxy.stdout.String())
		}
	})

	t.Run("mismatch", func(t *testing.T) {
		proxy := startProxy(t, "-rules", path, "-expect", "drop-one=2", "-print", "messages")
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		c := dialWS(t, ctx, proxy.addr, "/feed", nil)
		defer c.CloseNow()
		if err := c.Write(ctx, websocket.MessageText, []byte("x")); err != nil {
			t.Fatal(err)
		}
		waitLog(t, proxy.stderr, "rule=drop-one")
		if code := proxy.stop(t); code != 1 {
			t.Fatalf("exit = %d, stderr = %s", code, proxy.stderr.String())
		}
		if !strings.Contains(proxy.stderr.String(), "drop-one=1 want 2") {
			t.Fatalf("stderr = %s", proxy.stderr.String())
		}
	})

	t.Run("no traffic", func(t *testing.T) {
		proxy := startProxy(t, "-rules", path, "-expect", "drop-one=1")
		if code := proxy.stop(t); code != 1 {
			t.Fatalf("exit = %d, stderr = %s", code, proxy.stderr.String())
		}
		if !strings.Contains(proxy.stdout.String(), "rule=drop-one fires=0\n") {
			t.Fatalf("stdout = %q", proxy.stdout.String())
		}
	})
}

type gateClock struct {
	entered chan time.Duration
	release chan struct{}
	once    sync.Once
}

func newGate() *gateClock {
	return &gateClock{
		entered: make(chan time.Duration, 1),
		release: make(chan struct{}),
	}
}

func (g *gateClock) Now() time.Time { return time.Unix(0, 0).UTC() }

func (g *gateClock) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case g.entered <- d:
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-g.release:
		return nil
	}
}

func (g *gateClock) Release() { g.once.Do(func() { close(g.release) }) }

type rulesProc struct {
	addr   string
	stdout *lockedBuf
	stderr *lockedBuf
	res    ws.Result
	err    error
	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

func startRules(t *testing.T, eng *rules.Engine, clk clock.Clock, upstream string) *rulesProc {
	t.Helper()
	pr, pw := io.Pipe()
	stdout := &lockedBuf{}
	stderr := &lockedBuf{}
	ctx, cancel := context.WithCancel(context.Background())
	srv := &ws.Server{
		Listen:          "127.0.0.1:0",
		Upstream:        upstream,
		MaxMessageBytes: proxy.DefaultMaxMessageBytes,
		QueueSlots:      8,
		MaxBufferBytes:  proxy.DefaultMaxBufferBytes,
		MaxStreams:      proxy.DefaultMaxStreams,
		InspectSlots:    proxy.DefaultInspectSlots,
		Print:           true,
		Grace:           time.Second,
		Logger:          slog.New(slog.NewJSONHandler(stderr, nil)),
		Stdout:          pw,
		Stderr:          stderr,
		Engine:          eng,
		Clock:           clk,
	}
	p := &rulesProc{
		stdout: stdout,
		stderr: stderr,
		cancel: cancel,
		done:   make(chan struct{}),
	}
	go func() {
		p.res, p.err = srv.Serve(ctx)
		_ = pw.Close()
		close(p.done)
	}()
	rd := bufio.NewReader(pr)
	line, err := rd.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "addr=") {
		cancel()
		<-p.done
		t.Fatalf("addr line = %q, err = %v, stderr = %s", line, err, stderr.String())
	}
	_, _ = stdout.Write([]byte(line))
	p.addr = strings.TrimPrefix(strings.TrimRight(line, "\r\n"), "addr=")
	go func() { _, _ = io.Copy(stdout, rd) }()
	t.Cleanup(func() { p.stop(t) })
	return p
}

func (p *rulesProc) stop(t *testing.T) {
	t.Helper()
	p.once.Do(func() {
		p.cancel()
		select {
		case <-p.done:
		case <-time.After(15 * time.Second):
			t.Errorf("rules server did not exit")
		}
	})
}

func scriptUpstream(t *testing.T, msgs ...string) *httptest.Server {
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
		c.SetReadLimit(1 << 20)
		ctx := r.Context()
		for _, m := range msgs {
			if err := c.Write(ctx, websocket.MessageText, []byte(m)); err != nil {
				return
			}
		}
		<-ctx.Done()
	}))
}

func assertPayloads(t *testing.T, eng *rules.Engine, upstream string, want ...string) {
	t.Helper()
	proc := startRules(t, eng, clock.Real{}, upstream)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c := dialWS(t, ctx, proc.addr, "/feed", nil)
	defer c.CloseNow()
	for _, body := range want {
		if got := readText(t, ctx, c); got != body {
			t.Fatalf("got %q want %q", got, body)
		}
	}
	readTimesOut(t, c)
}

type readResult struct {
	typ websocket.MessageType
	msg []byte
	err error
}

func readAsync(ctx context.Context, c *websocket.Conn) <-chan readResult {
	ch := make(chan readResult, 1)
	go func() {
		typ, msg, err := c.Read(ctx)
		ch <- readResult{typ: typ, msg: msg, err: err}
	}()
	return ch
}

func expectQuiet(t *testing.T, ch <-chan readResult) {
	t.Helper()
	select {
	case r := <-ch:
		t.Fatalf("message during hold: type=%v payload=%q err=%v", r.typ, r.msg, r.err)
	case <-time.After(150 * time.Millisecond):
	}
}

func readText(t *testing.T, ctx context.Context, c *websocket.Conn) string {
	t.Helper()
	typ, msg, err := c.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if typ != websocket.MessageText {
		t.Fatalf("type %v payload %q", typ, msg)
	}
	return string(msg)
}

func readTimesOut(t *testing.T, c *websocket.Conn) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	_, msg, err := c.Read(ctx)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("read err = %v msg = %q", err, msg)
	}
}

func waitLog(t *testing.T, buf *lockedBuf, sub string) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(buf.String(), sub) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("log missing %q: %s", sub, buf.String())
}

func mustRules(t *testing.T, y string) *rules.Engine {
	t.Helper()
	e, err := rules.Parse("rules.yaml", []byte(y))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func loadRulesFile(t *testing.T, name string) *rules.Engine {
	t.Helper()
	e, err := rules.LoadFiles([]string{filepath.Join("..", "..", "testdata", "rules", name)})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func ruleYAML(name string, index int, action string) string {
	return "version: 1\nrules:\n  - name: " + name + "\n    match:\n      protocol: websocket\n      direction: upstream_to_client\n      index: " + itoaSmall(index) + "\n    " + action + "\n"
}

func itoaSmall(n int) string {
	return string(rune('0' + n))
}
