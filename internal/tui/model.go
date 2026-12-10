// Package tui is the bubbletea view of the inspector ring.
// The screen lists streams and the messages of the selected stream.
// Keys move that view. They do not pause a message and they do not edit a payload.
// The relay writes the ring and never waits for a reader. Mutations stay in YAML.
package tui

import (
	"math"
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

// Attribute styles only. A hue on a row is noise next to the transcript.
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
		case "pgdown", "ctrl+d":
			m = m.move(m.page())
		case "pgup", "ctrl+u":
			m = m.move(-m.page())
		case "home", "g":
			m = m.moveTo(0)
		case "end", "G":
			m = m.moveTo(math.MaxInt)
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

func (m Model) moveTo(i int) Model {
	if m.focus == focusStreams {
		n := len(m.snap.Streams)
		if n == 0 {
			return m
		}
		m.streamCursor = clamp(i, 0, n-1)
		return m
	}
	return m.move(i - m.msgCursor)
}

func (m Model) page() int {
	_, _, streamRows, msgRows := m.frame()
	n := streamRows
	if m.focus == focusMessages {
		n = msgRows
	}
	if n < 1 {
		return 1
	}
	return n
}

func (m Model) selectStream() Model {
	if m.focus != focusStreams || len(m.snap.Streams) == 0 {
		return m
	}
	m.streamCursor = clamp(m.streamCursor, 0, len(m.snap.Streams)-1)
	id := m.snap.Streams[m.streamCursor].ID
	same := m.selectedOK && m.selected == id
	m.selected = id
	m.selectedOK = true
	m.focus = focusMessages
	if !same {
		m.follow = true
	}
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
