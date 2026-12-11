package tui

import (
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"

	tea "github.com/charmbracelet/bubbletea"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

func TestMain(m *testing.M) {
	// This environment sets NO_COLOR, which would hide the palette.
	// The inspector still colors a real terminal; tests force the same path.
	os.Unsetenv("NO_COLOR")
	os.Setenv("CLICOLOR_FORCE", "1")
	os.Exit(m.Run())
}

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
	if !strings.Contains(view, "stream 2") || !hasLine(view, `u2c\s+#3\s+4 B\s+close · ws-third-504\s+/echo\s+hold`) {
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
	if !hasLine(view, `u2c\s+#4\s+3 B\s+forward\s+/echo\s+new`) {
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
		"c2u",
		"mqtt-third-504",
		"drop",
		"qos 1",
		`{"e":1}`,
	} {
		if !strings.Contains(view, want) {
			t.Fatalf("missing %s in\n%s", want, view)
		}
	}
	if !hasLine(view, `c2u\s+#1\s+2 B\s+drop · mqtt-third-504\s+qos 1\s+lab/state\s+\{"e":1\}`) {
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
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	m = step(m, tea.KeyMsg{Type: tea.KeyCtrlQuestionMark}) // backspace
	if m.focus != focusStreams {
		t.Fatal("backspace did not return to the stream list")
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
	if !strings.Contains(view, "/feed") || !hasLine(view, `c2u\s+#3\s+.*ws-third-504.*hold`) {
		t.Fatalf("message row lost a field:\n%s", view)
	}
	if !strings.Contains(view, "tape") {
		t.Fatalf("tape is not open:\n%s", view)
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
	if strings.ContainsAny(view, "╭╮╯╰┌┐└┘│") {
		t.Fatalf("framed card:\n%s", view)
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

func TestIdleScreenWaitsForAClient(t *testing.T) {
	m := New(nil, "websocket", "127.0.0.1:8080", nil)
	const width, height = 80, 24
	m = step(m, tea.WindowSizeMsg{Width: width, Height: height})
	raw := m.View()
	view := plain(raw)
	for _, want := range []string{
		"wirecut",
		"websocket",
		"127.0.0.1:8080",
		"up ",
		"0 streams",
		"waiting for a client",
		"q quit",
	} {
		if !strings.Contains(view, want) {
			t.Fatalf("missing %s\n%s", want, view)
		}
	}
	if strings.Contains(view, "listening") || strings.Contains(view, "Listening for") {
		t.Fatalf("idle is still a listening card:\n%s", view)
	}
	if strings.Contains(view, "█") {
		t.Fatalf("idle meters should sit at zero:\n%s", view)
	}
	if !strings.Contains(view, "░") {
		t.Fatalf("idle meters have no track:\n%s", view)
	}
	if strings.Count(view, "waiting for a client") != 1 {
		t.Fatalf("waiting text is a card:\n%s", view)
	}
	if strings.ContainsAny(view, "╭╮╯╰┌┐└┘│") {
		t.Fatalf("framed card:\n%s", view)
	}
	if strings.Contains(view, "\nnone\n") || strings.Contains(view, "  none") {
		t.Fatalf("blank table:\n%s", view)
	}
	if strings.Contains(view, "j/k") || strings.Contains(view, "enter open") {
		t.Fatalf("idle footer lists keys that do nothing:\n%s", view)
	}
	assertFrame(t, raw, width, height)
}

func TestLiveMetersAndSolidBar(t *testing.T) {
	ring := proxy.NewRing(8)
	ring.Open(1, "websocket", "/feed")
	ring.Add(proxy.Entry{
		StreamID: 1, Protocol: "websocket", Dir: proxy.ClientToUpstream, Index: 1,
		Route: "/feed", Bytes: 2, Preview: []byte("one"),
	})
	ring.Open(2, "websocket", "/echo")
	ring.Add(proxy.Entry{
		StreamID: 2, Protocol: "websocket", Dir: proxy.UpstreamToClient, Index: 1,
		Route: "/echo", Bytes: 2, Rule: "ws-third-504", Action: "drop", Preview: []byte("two"),
	})
	m := New(ring, "websocket", "127.0.0.1:9", nil)
	const width, height = 100, 28
	m = step(m, tea.WindowSizeMsg{Width: width, Height: height})
	raw := m.View()
	view := plain(raw)
	assertFrame(t, raw, width, height)
	if !strings.Contains(view, "█") || !strings.Contains(view, "streams") || !strings.Contains(view, "hits") {
		t.Fatalf("meters:\n%s", view)
	}
	if strings.ContainsAny(view, "╭╮╯╰┌┐└┘│") {
		t.Fatalf("framed card:\n%s", view)
	}
	feed := rawLine(raw, "/feed")
	echo := rawLine(raw, "/echo")
	if feed == "" || echo == "" {
		t.Fatalf("rows:\n%s", view)
	}
	if plain(feed) == plain(echo) {
		t.Fatal("rows are identical")
	}
	if !colored(feed, "104m", "104;", "48;2;0;95;135") {
		t.Fatalf("first row is not the solid bar:\n%s", feed)
	}
	if colored(echo, "104m", "104;", "48;2;0;95;135") {
		t.Fatalf("second row is also selected:\n%s", echo)
	}
	if strings.HasPrefix(strings.TrimLeft(plain(feed), " "), ">") {
		t.Fatalf("chevron selection:\n%s", plain(feed))
	}
	// The idle table and the live table share a header. The live tape stays
	// closed until enter, and a drop is colored when it opens.
	if strings.Contains(view, "two") {
		t.Fatalf("tape opened early:\n%s", view)
	}
	m = step(m, key("j"))
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	tape := m.View()
	drop := rawLine(tape, "drop")
	if !colored(drop, "91m", "91;", "38;2;255;0;95") {
		t.Fatalf("drop has no color:\n%s", drop)
	}
	if !strings.Contains(plain(tape), "id") || !strings.Contains(plain(tape), "proto") {
		t.Fatalf("stream table left the screen:\n%s", plain(tape))
	}
}

func TestFooterFollowsTheScreen(t *testing.T) {
	ring := proxy.NewRing(4)
	ring.Open(1, "websocket", "/feed")
	ring.Open(2, "websocket", "/echo")
	m := New(ring, "websocket", "127.0.0.1:9", nil)
	m = step(m, tea.WindowSizeMsg{Width: 100, Height: 30})
	view := plain(m.View())
	if !strings.Contains(view, "enter open") || !strings.Contains(view, "j/k move") {
		t.Fatalf("stream footer:\n%s", view)
	}
	if strings.Contains(view, "left back") {
		t.Fatalf("stream footer offers back:\n%s", view)
	}
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	view = plain(m.View())
	if !strings.Contains(view, "left back") || !strings.Contains(view, "q quit") {
		t.Fatalf("tape footer:\n%s", view)
	}
	if strings.Contains(view, "enter open") {
		t.Fatalf("tape footer still offers open:\n%s", view)
	}
}

func TestLongPreviewIsCut(t *testing.T) {
	long := strings.Repeat("abcdef", 30)
	ring := proxy.NewRing(4)
	ring.Add(proxy.Entry{
		StreamID: 1, Protocol: "websocket", Dir: proxy.ClientToUpstream,
		Index: 1, Route: "/feed", Bytes: len(long), Preview: []byte(long),
	})
	m := New(ring, "websocket", "127.0.0.1:9", nil)
	m = step(m, tea.WindowSizeMsg{Width: 120, Height: 30})
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	view := plain(m.View())
	if strings.Contains(view, long) {
		t.Fatal("full preview shown")
	}
	if !strings.Contains(view, "…") || !strings.Contains(view, "abcdef") {
		t.Fatalf("preview:\n%s", view)
	}
}

func TestSemanticColors(t *testing.T) {
	ring := proxy.NewRing(4)
	ring.Open(1, "websocket", "/feed")
	ring.Add(proxy.Entry{
		StreamID: 1, Protocol: "websocket", Dir: proxy.UpstreamToClient, Index: 2,
		Route: "/feed", Bytes: 4, Rule: "ws-third-504", Action: "close",
		Preview: []byte("hold"), DecodeError: "unmarshal",
	})
	m := New(ring, "websocket", "127.0.0.1:9", nil)
	m = step(m, tea.WindowSizeMsg{Width: 100, Height: 28})
	list := m.View()
	row := rawLine(list, "ws-third-504")
	if !colored(row, "104m", "104;", "48;2;0;95;135") {
		t.Fatalf("selected row has no background:\n%s", row)
	}
	if strings.Contains(plain(row), "> ") {
		t.Fatalf("selection is a mark, not a bar:\n%s", plain(row))
	}
	if runeLen(plain(row)) != 100 {
		t.Fatalf("selection bar width %d", runeLen(plain(row)))
	}
	if !colored(row, "93m", "93;", "38;2;255;215;0") {
		t.Fatalf("rule hit has no color:\n%s", row)
	}
	if !colored(row, "96m", "96;", "38;2;0;215;255") || !colored(row, "92m", "92;", "38;2;0;255;95") {
		t.Fatalf("direction counts have no color:\n%s", row)
	}
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	tape := m.View()
	msg := rawLine(tape, "unmarshal")
	if !colored(msg, "92m", "92;", "38;2;0;255;95") {
		t.Fatalf("direction has no color:\n%s", msg)
	}
	if !colored(msg, "91m", "91;", "38;2;255;95;0") {
		t.Fatalf("error has no color:\n%s", msg)
	}
	if !colored(msg, "95m", "95;", "38;2;255;0;255") {
		t.Fatalf("close has no color:\n%s", msg)
	}
	if !colored(msg, "93m", "93;", "38;2;255;215;0") {
		t.Fatalf("tape rule has no color:\n%s", msg)
	}
}

func rawLine(view, needle string) string {
	plains := strings.Split(plain(view), "\n")
	raws := strings.Split(view, "\n")
	for i, line := range plains {
		if strings.Contains(line, needle) && i < len(raws) {
			return raws[i]
		}
	}
	return view
}

func colored(view string, needles ...string) bool {
	for _, n := range needles {
		if strings.Contains(view, n) {
			return true
		}
	}
	return false
}

func assertFrame(t *testing.T, raw string, width, height int) {
	t.Helper()
	lines := strings.Split(plain(raw), "\n")
	if len(lines) != height {
		t.Fatalf("lines = %d, want %d\n%s", len(lines), height, plain(raw))
	}
	for i, line := range lines {
		if n := runeLen(line); n != width {
			t.Fatalf("line %d width %d, want %d: %q", i, n, width, line)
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
	if !strings.Contains(view, "following") {
		t.Fatalf("follow marker missing:\n%s", view)
	}

	m = step(m, key("g"))
	view = plain(m.View())
	if !strings.Contains(view, "m-01") || strings.Contains(view, "m-30") {
		t.Fatalf("top window:\n%s", view)
	}
	if strings.Contains(view, "following") {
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
