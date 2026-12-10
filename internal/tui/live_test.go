package tui

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/coder/websocket"

	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/ws"
)

// TestMessagesMoveWithoutAKey proves the inspector is not a gate.
// The client receives each payload while the view is only polling the ring.
func TestMessagesMoveWithoutAKey(t *testing.T) {
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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
	u, err := url.Parse(up.URL)
	if err != nil {
		t.Fatal(err)
	}

	ring := proxy.NewRing(32)
	pr, pw := io.Pipe()
	stderr := &lockedBuf{}
	ctx, cancel := context.WithCancel(context.Background())
	srv := &ws.Server{
		Listen:          "127.0.0.1:0",
		Upstream:        u.Host,
		MaxMessageBytes: proxy.DefaultMaxMessageBytes,
		QueueSlots:      4,
		MaxBufferBytes:  proxy.DefaultMaxBufferBytes,
		MaxStreams:      8,
		InspectSlots:    32,
		Inspect:         ring,
		Print:           true,
		Grace:           time.Second,
		Logger:          slog.New(slog.NewTextHandler(io.Discard, nil)),
		Stdout:          pw,
		Stderr:          stderr,
	}
	errCh := make(chan error, 1)
	go func() {
		_, serveErr := srv.Serve(ctx)
		_ = pw.Close()
		errCh <- serveErr
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-errCh:
		case <-time.After(5 * time.Second):
			t.Errorf("proxy did not exit")
		}
	})

	line, err := bufio.NewReader(pr).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "addr=") {
		t.Fatalf("addr = %q err=%v stderr=%s", line, err, stderr.String())
	}
	addr := strings.TrimSpace(strings.TrimPrefix(line, "addr="))

	cctx, ccancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer ccancel()
	conn, _, err := websocket.Dial(cctx, "ws://"+addr+"/feed", &websocket.DialOptions{
		CompressionMode: websocket.CompressionDisabled,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	conn.SetReadLimit(1 << 20)

	body := []byte("{\n  \"a\": 1\n}")
	if err := conn.Write(cctx, websocket.MessageText, body); err != nil {
		t.Fatal(err)
	}
	typ, got, err := conn.Read(cctx)
	if err != nil || typ != websocket.MessageText || !bytes.Equal(got, body) {
		t.Fatalf("forwarded type=%v %q err=%v", typ, got, err)
	}
	raw := []byte{0xff, 0x00}
	if err := conn.Write(cctx, websocket.MessageBinary, raw); err != nil {
		t.Fatal(err)
	}
	_, got, err = conn.Read(cctx)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatalf("binary forwarded %x err=%v", got, err)
	}

	m := New(ring, "websocket", addr, nil)
	m = step(m, teaWindow())
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	view := m.View()
	for _, want := range []string{
		"id=1 protocol=websocket route=/feed",
		"c2u=2",
		"u2c=2",
		`preview={"a":1}`,
		"preview=ff00",
		"decode_error=unmarshal",
		"dir=client_to_upstream",
		"dir=upstream_to_client",
	} {
		if !strings.Contains(view, want) {
			t.Fatalf("missing %s in\n%s", want, view)
		}
	}
	logs := stderr.String()
	for _, want := range []string{
		"protocol=websocket",
		`preview="{\"a\":1}"`,
		"decode_error=unmarshal",
		`preview="ff00"`,
		"route=/feed",
		"bytes=12",
	} {
		if !strings.Contains(logs, want) {
			t.Fatalf("stderr missing %s: %s", want, logs)
		}
	}
}

func teaWindow() tea.WindowSizeMsg {
	return tea.WindowSizeMsg{Width: 160, Height: 40}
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
