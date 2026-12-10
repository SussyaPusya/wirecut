package tui

import (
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
	view := m.View()
	if !strings.Contains(view, "id=1 protocol=websocket route=/feed c2u=1 u2c=0 rule=-") {
		t.Fatalf("streams missing first row:\n%s", view)
	}
	if !strings.Contains(view, "id=2 protocol=websocket route=/echo c2u=0 u2c=1 rule=ws-third-504") {
		t.Fatalf("streams missing second row:\n%s", view)
	}
	if strings.Contains(view, "preview=hold") {
		t.Fatalf("message shown before enter:\n%s", view)
	}

	m = step(m, key("j"))
	m = step(m, tea.KeyMsg{Type: tea.KeyEnter})
	view = m.View()
	if !strings.Contains(view, "messages  stream=2") || !strings.Contains(view, "index=3 dir=upstream_to_client route=/echo bytes=4 rule=ws-third-504 action=close preview=hold") {
		t.Fatalf("selected messages:\n%s", view)
	}
	if strings.Contains(view, `preview={"a":1}`) {
		t.Fatalf("other stream leaked into the selection:\n%s", view)
	}

	ring.Add(proxy.Entry{
		StreamID: 2, Protocol: "websocket", Dir: proxy.UpstreamToClient, Index: 4,
		Route: "/echo", Bytes: 3, Action: "forward", Preview: []byte("new"),
	})
	m = step(m, tickMsg{})
	view = m.View()
	if !strings.Contains(view, "index=4 dir=upstream_to_client route=/echo bytes=3 rule=- action=forward preview=new") {
		t.Fatalf("tick did not show the next message:\n%s", view)
	}
	if !strings.Contains(view, "u2c=2") {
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
	view := m.View()
	for _, want := range []string{
		"protocol=mqtt",
		"route=lab/state",
		"index=1 dir=client_to_upstream route=lab/state bytes=2 rule=mqtt-third-504 action=drop qos=1",
		`preview={"e":1}`,
	} {
		if !strings.Contains(view, want) {
			t.Fatalf("missing %s in\n%s", want, view)
		}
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

func step(m Model, msg tea.Msg) Model {
	next, _ := m.Update(msg)
	return next.(Model)
}

func key(s string) tea.KeyMsg {
	return tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune(s)}
}
