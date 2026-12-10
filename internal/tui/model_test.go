package tui

import (
	"fmt"
	"regexp"
	"strings"
	"testing"

	tea "github.com/charmbracelet/bubbletea"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

func TestModelSelectsStreamMessages(t *testing.T) {
	ring := proxy.NewRing(8)
	ring.Open(1, "websocket", "/feed")
	ring.Add(proxy.Entry{
		StreamID: 1, Protocol: "websocket", Dir: proxy.ClientToUpstream, Index: 1,
		Route: "/feed", Bytes: 7, Preview: []byte(`{"a":1}`),
	})
	ring.Open(2, "websocket", "/echo")
	ring.Add(proxy.Entry{
		StreamID: 2, Protocol: "websocket", Dir: proxy.UpstreamToClient, Index: 3,
		Route: "/echo", Bytes: 4, Rule: "ws-third-504", Action: "close", Preview: []byte("hold"),
	})

	var cancelled bool
	m := New(ring, "websocket", "127.0.0.1:9", func() { cancelled = true })
	m = step(m, tea.WindowSizeMsg{Width: 120, Height: 40})
	view := plain(m.View())
	if !hasLine(view, `websocket\s+/feed\s+1\s+0\s+-`) {
		t.Fatalf("streams missing first row:\n%s", view)
	}
	if !hasLine(view, `websocket\s+/echo\s+0\s+1\s+ws-third-504`) {
		t.Fatalf("streams missing second row:\n%s", view)
	}
	if strings.Contains(view, "hold") {
		t.Fatalf("message shown before enter:\n%s", view)
	}

	m = step(m, key("j"))
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	view = plain(m.View())
	if !strings.Contains(view, "stream 2") || !hasLine(view, `3\s+upstream_to_client\s+/echo\s+ws-third-504\s+close\s+4\s+hold`) {
		t.Fatalf("selected messages:\n%s", view)
	}
	if strings.Contains(view, `{"a":1}`) {
		t.Fatalf("other stream leaked into the selection:\n%s", view)
	}

	ring.Add(proxy.Entry{
		StreamID: 2, Protocol: "websocket", Dir: proxy.UpstreamToClient, Index: 4,
		Route: "/echo", Bytes: 3, Action: "forward", Preview: []byte("new"),
	})
	m = step(m, tickMsg{})
	view = plain(m.View())
	if !hasLine(view, `4\s+upstream_to_client\s+/echo\s+-\s+forward\s+3\s+new`) {
		t.Fatalf("tick did not show the next message:\n%s", view)
	}
	if !strings.Contains(view, "u2c 2") {
		t.Fatalf("counter did not follow the ring:\n%s", view)
	}

	m = step(m, tea.KeyMsg{Type: tea.KeyCtrlC})
	if !cancelled {
		t.Fatal("quit did not cancel the proxy context")
	}
}

func TestModelMQTTRow(t *testing.T) {
	ring := proxy.NewRing(4)
	ring.Add(proxy.Entry{
		StreamID: 1, Protocol: "mqtt", Dir: proxy.ClientToUpstream, Index: 1,
		Route: "lab/state", Topic: "lab/state", QoS: 1, HasQoS: true,
		Bytes: 2, Rule: "mqtt-third-504", Action: "drop", Preview: []byte(`{"e":1}`),
	})
	m := New(ring, "mqtt", "127.0.0.1:9", nil)
	m = step(m, tea.WindowSizeMsg{Width: 160, Height: 30})
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	view := plain(m.View())
	for _, want := range []string{
		"mqtt",
		"lab/state",
		"client_to_upstream",
		"mqtt-third-504",
		"drop",
		"qos=1",
		`{"e":1}`,
	} {
		if !strings.Contains(view, want) {
			t.Fatalf("missing %s in\n%s", want, view)
		}
	}
	if !hasLine(view, `client_to_upstream\s+lab/state qos=1\s+mqtt-third-504\s+drop`) {
		t.Fatalf("mqtt row:\n%s", view)
	}
}

func TestArrowsMoveTheStreamList(t *testing.T) {
	ring := proxy.NewRing(4)
	ring.Open(1, "grpc", "/a")
	ring.Open(2, "grpc", "/b")
	m := New(ring, "grpc", "127.0.0.1:1", nil)
	m = step(m, tea.KeyMsg{Type: tea.KeyDown})
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	if !m.selectedOK || m.selected != 2 {
		t.Fatalf("selected = %d ok=%v", m.selected, m.selectedOK)
	}
	m = step(m, tea.KeyMsg{Type: tea.KeyLeft})
	if m.focus != focusStreams {
		t.Fatal("left did not return to the stream list")
	}
}

func TestSmallTerminalStaysReadable(t *testing.T) {
	ring := proxy.NewRing(8)
	ring.Open(1, "websocket", "/feed")
	ring.Add(proxy.Entry{
		StreamID: 1, Protocol: "websocket", Dir: proxy.ClientToUpstream, Index: 3,
		Route: "/feed", Bytes: 4, Rule: "ws-third-504", Action: "close", Preview: []byte("hold"),
	})
	m := New(ring, "websocket", "127.0.0.1:9", nil)
	const width, height = 40, 16
	m = step(m, tea.WindowSizeMsg{Width: width, Height: height})
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	raw := m.View()
	view := plain(raw)
	lines := strings.Split(strings.TrimSuffix(view, "\n"), "\n")
	if len(lines) > height {
		t.Fatalf("%d lines in a %d-row terminal:\n%s", len(lines), height, view)
	}
	for _, line := range lines {
		if n := runeLen(line); n > width {
			t.Fatalf("line is %d > %d: %q", n, width, line)
		}
	}
	if !strings.Contains(lines[0], "websocket") {
		t.Fatalf("title: %q", lines[0])
	}
	if !hasLine(view, `3\s+c2u\s+/feed\s+ws-third-504\s+hold`) {
		t.Fatalf("message row lost a field:\n%s", view)
	}
	if strings.Count(view, "q quit") != 1 {
		t.Fatalf("help should be one line:\n%s", view)
	}
	if !strings.Contains(lines[len(lines)-1], "q quit") {
		t.Fatalf("help is not the last line: %q", lines[len(lines)-1])
	}
	if strings.Contains(view, "Messages keep moving") {
		t.Fatalf("help turned into a manual:\n%s", view)
	}
	if strings.ContainsAny(view, "┌┐└┘│╭╮╯╰") {
		t.Fatalf("boxed fields:\n%s", view)
	}
}

func TestLinesFitTheTerminal(t *testing.T) {
	longRoute := "/demo.v1.Events/WatchTheSensorFeed"
	longPreview := strings.Repeat("abcdef", 20)
	ring := proxy.NewRing(8)
	ring.Open(1, "grpc", longRoute)
	ring.Add(proxy.Entry{
		StreamID: 1, Protocol: "grpc", Dir: proxy.UpstreamToClient, Index: 3,
		Route: longRoute, Bytes: 99, Rule: "grpc-third-504", Action: "grpc_status",
		Preview: []byte(longPreview), DecodeError: "unmarshal",
	})
	for _, sz := range []struct{ w, h int }{{24, 8}, {40, 12}, {80, 24}, {120, 40}} {
		m := New(ring, "grpc", "127.0.0.1:9", nil)
		m = step(m, tea.WindowSizeMsg{Width: sz.w, Height: sz.h})
		m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
		view := plain(m.View())
		lines := strings.Split(strings.TrimSuffix(view, "\n"), "\n")
		if len(lines) > sz.h {
			t.Fatalf("%dx%d has %d lines\n%s", sz.w, sz.h, len(lines), view)
		}
		for _, line := range lines {
			if n := runeLen(line); n > sz.w {
				t.Fatalf("%dx%d line is %d: %q", sz.w, sz.h, n, line)
			}
		}
		if !strings.Contains(lines[len(lines)-1], "q") {
			t.Fatalf("%dx%d help: %q", sz.w, sz.h, lines[len(lines)-1])
		}
	}
}

func TestMessageTapeScrolls(t *testing.T) {
	ring := proxy.NewRing(64)
	ring.Open(1, "websocket", "/feed")
	for i := 1; i <= 30; i++ {
		ring.Add(proxy.Entry{
			StreamID: 1, Protocol: "websocket", Dir: proxy.ClientToUpstream,
			Index: uint64(i), Route: "/feed", Preview: []byte(fmt.Sprintf("m-%02d", i)),
		})
	}
	m := New(ring, "websocket", "127.0.0.1:9", nil)
	m = step(m, tea.WindowSizeMsg{Width: 80, Height: 12})
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	view := plain(m.View())
	if !strings.Contains(view, "m-30") || strings.Contains(view, "m-01") {
		t.Fatalf("tail window:\n%s", view)
	}
	if !strings.Contains(view, "tail") {
		t.Fatalf("follow marker missing:\n%s", view)
	}

	m = step(m, key("g"))
	view = plain(m.View())
	if !strings.Contains(view, "m-01") || strings.Contains(view, "m-30") {
		t.Fatalf("top window:\n%s", view)
	}
	if strings.Contains(view, "tail") {
		t.Fatalf("still pinned after leaving the end:\n%s", view)
	}
	top := m.msgCursor

	m = step(m, tea.KeyMsg{Type: tea.KeyPgDown})
	if m.msgCursor <= top {
		t.Fatalf("pgdown cursor %d", m.msgCursor)
	}
	m = step(m, key("G"))
	view = plain(m.View())
	if !strings.Contains(view, "m-30") || strings.Contains(view, "m-01") {
		t.Fatalf("end jump:\n%s", view)
	}

	m = step(m, key("g"))
	m = step(m, tea.KeyMsg{Type: tea.KeyLeft})
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	if m.msgCursor != 0 {
		t.Fatalf("reselect moved the tape to %d", m.msgCursor)
	}
	m = step(m, key("e"))
	m = step(m, key("x"))
	if m.msgCursor != 0 || m.selected != 1 {
		t.Fatal("a key edited the selection")
	}
}

func step(m Model, msg tea.Msg) Model {
	next, _ := m.Update(msg)
	return next.(Model)
}

func key(s string) tea.KeyMsg {
	return tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(s)}
}

var ansiRE = regexp.MustCompile(`\x1b\[[0-9;]*[A-Za-z]`)

func plain(s string) string {
	return ansiRE.ReplaceAllString(s, "")
}

func hasLine(view, expr string) bool {
	re := regexp.MustCompile(expr)
	for _, line := range strings.Split(view, "\n") {
		if re.MatchString(line) {
			return true
		}
	}
	return false
}
