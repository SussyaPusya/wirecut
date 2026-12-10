// Package tui is the bubbletea view of the inspector ring.
// The screen lists streams and the messages of the selected stream.
// Keys move that view. They do not pause a message and they do not edit a payload.
// The relay writes the ring and never waits for a reader. Mutations stay in YAML.
package tui

import (
	"fmt"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

const tickEvery = 200 * time.Millisecond

const (
	focusStreams = iota
	focusMessages
)

var (
	titleStyle  = lipgloss.NewStyle().Bold(true)
	cursorStyle = lipgloss.NewStyle().Reverse(true)
	hintStyle   = lipgloss.NewStyle().Faint(true)
)

type tickMsg struct{}

// Model renders one snapshot of the inspector ring.
type Model struct {
	src      *proxy.Ring
	protocol string
	addr     string
	cancel   func()

	snap         proxy.Snapshot
	focus        int
	streamCursor int
	msgCursor    int
	selected     uint64
	selectedOK   bool
	follow       bool
	width        int
	height       int
}

// New starts on the stream list. cancel runs on q, the same shutdown as SIGTERM.
func New(ring *proxy.Ring, protocol, addr string, cancel func()) Model {
	m := Model{
		src:      ring,
		protocol: protocol,
		addr:     addr,
		cancel:   cancel,
		width:    80,
	}
	if ring != nil {
		m.snap = ring.Snapshot()
	}
	return m
}

func (m Model) Init() tea.Cmd {
	return tick()
}

func tick() tea.Cmd {
	return tea.Tick(tickEvery, func(time.Time) tea.Msg { return tickMsg{} })
}

func (m Model) Update(msg tea.Msg) (tea.Model, tea.Cmd) {
	switch msg := msg.(type) {
	case tea.WindowSizeMsg:
		if msg.Width > 0 {
			m.width = msg.Width
		}
		if msg.Height > 0 {
			m.height = msg.Height
		}
		return m, nil
	case tickMsg:
		if m.src != nil {
			m.snap = m.src.Snapshot()
		}
		m = m.placeCursor()
		return m, tick()
	case tea.KeyMsg:
		switch msg.String() {
		case "q", "ctrl+c":
			if m.cancel != nil {
				m.cancel()
			}
			return m, tea.Quit
		case "j", "down":
			m = m.move(1)
		case "k", "up":
			m = m.move(-1)
		case "enter", "right":
			m = m.selectStream()
		case "left", "esc":
			m.focus = focusStreams
		}
		return m, nil
	default:
		return m, nil
	}
}

func (m Model) move(d int) Model {
	if m.focus == focusStreams {
		n := len(m.snap.Streams)
		if n == 0 {
			return m
		}
		m.streamCursor = clamp(m.streamCursor+d, 0, n-1)
		return m
	}
	msgs := m.messages()
	if len(msgs) == 0 {
		return m
	}
	m.msgCursor = clamp(m.msgCursor+d, 0, len(msgs)-1)
	m.follow = m.msgCursor == len(msgs)-1
	return m
}

func (m Model) selectStream() Model {
	if m.focus != focusStreams || len(m.snap.Streams) == 0 {
		return m
	}
	m.streamCursor = clamp(m.streamCursor, 0, len(m.snap.Streams)-1)
	m.selected = m.snap.Streams[m.streamCursor].ID
	m.selectedOK = true
	m.focus = focusMessages
	m.follow = true
	return m.placeCursor()
}

func (m Model) placeCursor() Model {
	if n := len(m.snap.Streams); n == 0 {
		m.streamCursor = 0
	} else {
		m.streamCursor = clamp(m.streamCursor, 0, n-1)
	}
	msgs := m.messages()
	if len(msgs) == 0 {
		m.msgCursor = 0
		return m
	}
	if m.follow {
		m.msgCursor = len(msgs) - 1
		return m
	}
	m.msgCursor = clamp(m.msgCursor, 0, len(msgs)-1)
	return m
}

func (m Model) messages() []proxy.Entry {
	if !m.selectedOK {
		return nil
	}
	var out []proxy.Entry
	for _, e := range m.snap.Entries {
		if e.StreamID == m.selected {
			out = append(out, e)
		}
	}
	return out
}

func (m Model) View() string {
	var b strings.Builder
	head := fmt.Sprintf("wirecut  %s  %s", m.protocol, m.addr)
	b.WriteString(titleStyle.Render(head))
	b.WriteByte('\n')
	b.WriteString(m.renderStreams())
	b.WriteByte('\n')
	b.WriteString(m.renderMessages())
	b.WriteByte('\n')
	b.WriteString(hintStyle.Render("j/k or arrows move    enter selects    q quits"))
	b.WriteByte('\n')
	b.WriteString("Messages keep moving. YAML rules are the only way to change them.")
	b.WriteByte('\n')
	return b.String()
}

func (m Model) renderStreams() string {
	var b strings.Builder
	b.WriteString("streams\n")
	if len(m.snap.Streams) == 0 {
		b.WriteString("  (none)\n")
		return b.String()
	}
	rows := m.snap.Streams
	start, end := visible(len(rows), m.streamCursor, m.pane(len(rows)))
	for i := start; i < end; i++ {
		st := rows[i]
		rule := st.LastRule
		if rule == "" {
			rule = "-"
		}
		protocol := st.Protocol
		if protocol == "" {
			protocol = m.protocol
		}
		route := st.Route
		if route == "" {
			route = "-"
		}
		line := fmt.Sprintf("id=%d protocol=%s route=%s c2u=%d u2c=%d rule=%s",
			st.ID, protocol, route, st.ToUpstream, st.ToClient, rule)
		mark := "  "
		if m.selectedOK && st.ID == m.selected && m.focus != focusStreams {
			mark = "* "
		}
		if i == m.streamCursor && m.focus == focusStreams {
			mark = "> "
			line = cursorStyle.Render(line)
		}
		b.WriteString(mark)
		b.WriteString(clip(line, m.width-2))
		b.WriteByte('\n')
	}
	return b.String()
}

func (m Model) renderMessages() string {
	var b strings.Builder
	if !m.selectedOK {
		b.WriteString("messages\n")
		b.WriteString("  enter selects a stream\n")
		return b.String()
	}
	msgs := m.messages()
	fmt.Fprintf(&b, "messages  stream=%d\n", m.selected)
	if len(msgs) == 0 {
		b.WriteString("  (no messages yet)\n")
		return b.String()
	}
	start, end := visible(len(msgs), m.msgCursor, m.pane(len(msgs)))
	for i := start; i < end; i++ {
		line := messageLine(msgs[i])
		mark := "  "
		if i == m.msgCursor && m.focus == focusMessages {
			mark = "> "
			line = cursorStyle.Render(line)
		}
		b.WriteString(mark)
		b.WriteString(clip(line, m.width-2))
		b.WriteByte('\n')
	}
	return b.String()
}

func messageLine(e proxy.Entry) string {
	rule := e.Rule
	if rule == "" {
		rule = "-"
	}
	action := e.Action
	if action == "" {
		action = "forward"
	}
	route := e.Route
	if e.Topic != "" {
		route = e.Topic
	}
	if route == "" {
		route = "-"
	}
	line := fmt.Sprintf("index=%d dir=%s route=%s bytes=%d rule=%s action=%s",
		e.Index, e.Dir, route, e.Bytes, rule, action)
	if e.HasQoS {
		line += fmt.Sprintf(" qos=%d", e.QoS)
	}
	if e.Topic != "" && e.Topic != e.Route {
		line += " topic=" + e.Topic
	}
	line += " preview=" + oneLine(e.Preview)
	if e.DecodeError != "" {
		line += " decode_error=" + e.DecodeError
	}
	return line
}

func (m Model) pane(rows int) int {
	if m.height <= 0 {
		return rows
	}
	h := m.height/2 - 3
	if h < 1 {
		return 1
	}
	return h
}

func visible(n, cursor, height int) (start, end int) {
	if n <= 0 {
		return 0, 0
	}
	if height < 1 || height >= n {
		return 0, n
	}
	start = cursor - height/2
	if start < 0 {
		start = 0
	}
	end = start + height
	if end > n {
		end = n
		start = end - height
		if start < 0 {
			start = 0
		}
	}
	if cursor < start {
		start = cursor
		end = start + height
		if end > n {
			end = n
		}
	}
	if cursor >= end {
		end = cursor + 1
		start = end - height
		if start < 0 {
			start = 0
		}
	}
	return start, end
}

func oneLine(b []byte) string {
	s := strings.ReplaceAll(string(b), "\r", `\r`)
	return strings.ReplaceAll(s, "\n", `\n`)
}

func clip(s string, n int) string {
	if n <= 0 {
		return ""
	}
	rs := []rune(s)
	if len(rs) <= n {
		return s
	}
	if n == 1 {
		return "…"
	}
	return string(rs[:n-1]) + "…"
}

func clamp(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}
