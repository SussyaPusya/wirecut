package tui

import (
	"fmt"
	"strings"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

// View is one snapshot of the inspector ring.
// Streams, the selected stream, and that stream's messages are rows of
// previews. The view does not hold the relay payload and it does not edit one.
func (m Model) View() string {
	w := m.width
	if w <= 0 {
		w = 80
	}
	streamHead, msgHead, streamRows, msgRows := m.frame()
	lines := make([]string, 0, 8+streamRows+msgRows)
	lines = append(lines, titleStyle.Render(clip(m.title(), w)))

	if streamHead || streamRows > 0 {
		cols := measureStreams(m.snap.Streams, m.protocol, w)
		if streamHead {
			lines = append(lines, hintStyle.Render(cols.header(w)))
		}
		lines = append(lines, m.streamLines(cols, streamRows, w)...)
	}

	if m.height <= 0 || m.height >= 3 {
		lines = append(lines, clip(m.selectedLine(w), w))
	}

	if msgHead || msgRows > 0 {
		msgs := m.messages()
		cols := measureMessages(msgs, w)
		if msgHead {
			lines = append(lines, hintStyle.Render(cols.header(w)))
		}
		lines = append(lines, m.messageLines(msgs, cols, msgRows, w)...)
	}

	help := hintStyle.Render(helpText(w))
	lines = append(lines, help)
	lines = fitHeight(lines, m.height)
	return strings.Join(lines, "\n")
}

func (m Model) title() string {
	parts := []string{"wirecut"}
	if m.protocol != "" {
		parts = append(parts, m.protocol)
	}
	if m.addr != "" {
		parts = append(parts, m.addr)
	}
	return strings.Join(parts, "  ")
}

func (m Model) selectedLine(width int) string {
	if !m.selectedOK {
		return "no stream selected"
	}
	st, ok := m.findStream(m.selected)
	if !ok {
		return fmt.Sprintf("stream %d", m.selected)
	}
	proto := st.Protocol
	if proto == "" {
		proto = m.protocol
	}
	if proto == "" {
		proto = "-"
	}
	route := st.Route
	if route == "" {
		route = "-"
	}
	rule := st.LastRule
	if rule == "" {
		rule = "-"
	}
	parts := []string{
		fmt.Sprintf("stream %d", st.ID),
		proto,
		route,
		fmt.Sprintf("c2u %d", st.ToUpstream),
		fmt.Sprintf("u2c %d", st.ToClient),
		"rule " + rule,
	}
	if n := len(m.messages()); n > 1 {
		if m.follow {
			parts = append(parts, "tail")
		} else {
			parts = append(parts, "scroll")
		}
	}
	return joinFit(parts, width)
}

func (m Model) findStream(id uint64) (proxy.Stream, bool) {
	for _, st := range m.snap.Streams {
		if st.ID == id {
			return st, true
		}
	}
	return proxy.Stream{}, false
}

func (m Model) streamLines(cols streamCols, rows, width int) []string {
	if rows <= 0 {
		return nil
	}
	items := m.snap.Streams
	if len(items) == 0 {
		return []string{clip("  none", width)}
	}
	start, end := visible(len(items), m.streamCursor, rows)
	if end-start > rows {
		end = start + rows
	}
	out := make([]string, 0, end-start)
	for i := start; i < end; i++ {
		st := items[i]
		active := i == m.streamCursor && m.focus == focusStreams
		mark := "  "
		if active {
			mark = "> "
		} else if m.selectedOK && st.ID == m.selected {
			mark = "* "
		}
		line := cols.stream(mark, st, m.protocol, width)
		if active {
			line = cursorStyle.Render(line)
		}
		out = append(out, line)
	}
	return out
}

func (m Model) messageLines(msgs []proxy.Entry, cols msgCols, rows, width int) []string {
	if rows <= 0 {
		return nil
	}
	if !m.selectedOK {
		return []string{clip("  enter selects a stream", width)}
	}
	if len(msgs) == 0 {
		return []string{clip("  none", width)}
	}
	start, end := visible(len(msgs), m.msgCursor, rows)
	if end-start > rows {
		end = start + rows
	}
	out := make([]string, 0, end-start)
	for i := start; i < end; i++ {
		active := i == m.msgCursor && m.focus == focusMessages
		mark := "  "
		if active {
			mark = "> "
		}
		line := cols.message(mark, msgs[i], width)
		if active {
			line = cursorStyle.Render(line)
		}
		out = append(out, line)
	}
	return out
}

// frame is how many body rows fit under the title and above the help line.
// A short terminal keeps one stream row and gives the rest to messages.
func (m Model) frame() (streamHead, msgHead bool, streamRows, msgRows int) {
	nS := len(m.snap.Streams)
	if nS == 0 {
		nS = 1
	}
	nM := 1
	if m.selectedOK {
		if n := len(m.messages()); n > 0 {
			nM = n
		}
	}
	if m.height <= 0 {
		return true, true, nS, nM
	}
	if m.height < 3 {
		return false, false, 0, 0
	}
	body := m.height - 3 // title, selected stream, help
	heads := body >= 6
	if heads {
		body -= 2
	}
	if body < 1 {
		return false, false, 0, 0
	}
	s := body / 3
	if s < 1 {
		s = 1
	}
	if s > nS {
		s = nS
	}
	msg := body - s
	if msg < 1 && s > 1 {
		s--
		msg = body - s
	}
	if msg < 0 {
		msg = 0
	}
	if msg > nM {
		msg = nM
	}
	return heads && s > 0, heads && msg > 0, s, msg
}

func fitHeight(lines []string, height int) []string {
	if height <= 0 || len(lines) <= height {
		return lines
	}
	if height == 1 {
		return lines[:1]
	}
	mid := lines[1 : len(lines)-1]
	room := height - 2
	if room < len(mid) {
		mid = mid[:room]
	}
	out := make([]string, 0, height)
	out = append(out, lines[0])
	out = append(out, mid...)
	out = append(out, lines[len(lines)-1])
	return out
}

func helpText(width int) string {
	choices := []string{
		"j/k move  pgup/pgdn page  enter select  left back  g/G ends  q quit",
		"j/k move  enter select  left back  g/G ends  q quit",
		"j/k move  enter select  left back  q quit",
		"j/k move  enter select  q quit",
		"j/k  enter  q",
	}
	for _, s := range choices {
		if runeLen(s) <= width || width <= 0 {
			return s
		}
	}
	return clip(choices[len(choices)-1], width)
}

func joinFit(parts []string, width int) string {
	if len(parts) == 0 || width <= 0 {
		return ""
	}
	for n := len(parts); n >= 1; n-- {
		s := strings.Join(parts[:n], "  ")
		if runeLen(s) <= width || n == 1 {
			return clip(s, width)
		}
	}
	return ""
}

type cell struct {
	w     int
	text  string
	right bool
}

func joinCells(mark string, cells []cell, width int) string {
	last := -1
	for i, c := range cells {
		if c.w > 0 {
			last = i
		}
	}
	var b strings.Builder
	b.WriteString(mark)
	first := true
	for i, c := range cells {
		if c.w <= 0 {
			continue
		}
		if !first {
			b.WriteByte(' ')
		}
		first = false
		// The last column is the preview or the rule. Padding it only
		// draws an empty bar after the text.
		if i == last {
			b.WriteString(clip(c.text, c.w))
			continue
		}
		if c.right {
			b.WriteString(padLeft(c.text, c.w))
		} else {
			b.WriteString(padRight(c.text, c.w))
		}
	}
	return clip(b.String(), width)
}

type streamCols struct {
	id, proto, route, up, down, rule int
}

func (c streamCols) header(width int) string {
	return joinCells("  ", []cell{
		{c.id, "id", true},
		{c.proto, "proto", false},
		{c.route, "route", false},
		{c.up, "c2u", true},
		{c.down, "u2c", true},
		{c.rule, "rule", false},
	}, width)
}

func (c streamCols) stream(mark string, st proxy.Stream, fallback string, width int) string {
	proto := st.Protocol
	if proto == "" {
		proto = fallback
	}
	route := st.Route
	if route == "" {
		route = "-"
	}
	rule := st.LastRule
	if rule == "" {
		rule = "-"
	}
	return joinCells(mark, []cell{
		{c.id, fmt.Sprintf("%d", st.ID), true},
		{c.proto, proto, false},
		{c.route, route, false},
		{c.up, fmt.Sprintf("%d", st.ToUpstream), true},
		{c.down, fmt.Sprintf("%d", st.ToClient), true},
		{c.rule, rule, false},
	}, width)
}

func measureStreams(streams []proxy.Stream, fallback string, width int) streamCols {
	c := streamCols{id: 2, proto: 5, route: 5, up: 3, down: 3, rule: 4}
	for _, st := range streams {
		c.id = max(c.id, digits(st.ID))
		proto := st.Protocol
		if proto == "" {
			proto = fallback
		}
		c.proto = max(c.proto, runeLen(proto))
		route := st.Route
		if route == "" {
			route = "-"
		}
		c.route = max(c.route, runeLen(route))
		c.up = max(c.up, digits(st.ToUpstream))
		c.down = max(c.down, digits(st.ToClient))
		rule := st.LastRule
		if rule == "" {
			rule = "-"
		}
		c.rule = max(c.rule, runeLen(rule))
	}
	if c.id > 6 {
		c.id = 6
	}
	if c.proto > 9 {
		c.proto = 9
	}
	if c.route > 32 {
		c.route = 32
	}
	if c.rule > 18 {
		c.rule = 18
	}
	if c.up < 3 {
		c.up = 3
	}
	if c.down < 3 {
		c.down = 3
	}
	for c.used() > width && c.proto > 0 {
		c.proto = 0
	}
	for c.used() > width && c.route > 4 {
		c.route--
	}
	for c.used() > width && c.rule > 4 {
		c.rule--
	}
	for c.used() > width && c.up > 1 {
		c.up--
		if c.down > 1 {
			c.down--
		}
	}
	return c
}

func (c streamCols) used() int {
	n := 2 + c.id + c.route + c.up + c.down + c.rule
	gaps := 4
	if c.proto > 0 {
		n += c.proto
		gaps++
	}
	return n + gaps
}

type msgCols struct {
	idx, dir, route, rule, action, bytes, preview int
}

func (c msgCols) header(width int) string {
	return joinCells("  ", []cell{
		{c.idx, "idx", true},
		{c.dir, "dir", false},
		{c.route, "route", false},
		{c.rule, "rule", false},
		{c.action, "action", false},
		{c.bytes, "bytes", true},
		{c.preview, "preview", false},
	}, width)
}

func (c msgCols) message(mark string, e proxy.Entry, width int) string {
	return joinCells(mark, []cell{
		{c.idx, fmt.Sprintf("%d", e.Index), true},
		{c.dir, dirText(e.Dir, c.dir), false},
		{c.route, routeText(e, c.route), false},
		{c.rule, dash(e.Rule), false},
		{c.action, actionText(e.Action), false},
		{c.bytes, fmt.Sprintf("%d", e.Bytes), true},
		{c.preview, previewText(e, c.preview), false},
	}, width)
}

func (c msgCols) used() int {
	n := 2 + c.idx + c.dir + c.route + c.rule + c.preview
	gaps := 4
	if c.action > 0 {
		n += c.action
		gaps++
	}
	if c.bytes > 0 {
		n += c.bytes
		gaps++
	}
	return n + gaps
}

func measureMessages(msgs []proxy.Entry, width int) msgCols {
	c := msgCols{idx: 3, dir: 3, route: 5, rule: 4, preview: 8}
	maxRoute, maxRule, maxAction, maxBytes := 5, 4, 7, 1
	for _, e := range msgs {
		c.idx = max(c.idx, digits(e.Index))
		maxRoute = max(maxRoute, runeLen(routeText(e, 0)))
		maxRule = max(maxRule, runeLen(dash(e.Rule)))
		maxAction = max(maxAction, runeLen(actionText(e.Action)))
		n := e.Bytes
		if n < 0 {
			n = 0
		}
		if d := digits(uint64(n)); d > maxBytes {
			maxBytes = d
		}
	}
	if c.idx > 6 {
		c.idx = 6
	}
	c.route = maxRoute
	if c.route > 36 {
		c.route = 36
	}
	c.rule = maxRule
	if c.rule > 18 {
		c.rule = 18
	}
	c.dir = 19
	if width >= 84 {
		c.action = maxAction
		if c.action < 6 {
			c.action = 6
		}
		if c.action > 10 {
			c.action = 10
		}
	}
	if width >= 100 {
		c.bytes = maxBytes
		if c.bytes < 5 {
			c.bytes = 5
		}
		if c.bytes > 8 {
			c.bytes = 8
		}
	}
	for c.used() > width && c.bytes > 0 {
		c.bytes = 0
	}
	for c.used() > width && c.action > 0 {
		c.action = 0
	}
	for c.used() > width && c.dir > 3 {
		c.dir = 3
	}
	for c.used() > width && c.route > 6 {
		c.route--
	}
	for c.used() > width && c.preview > 6 {
		c.preview--
	}
	for c.used() > width && c.rule > 8 {
		c.rule--
	}
	for c.used() > width && c.route > 4 {
		c.route--
	}
	for c.used() > width && c.rule > 4 {
		c.rule--
	}
	for c.used() > width && c.preview > 1 {
		c.preview--
	}
	spare := width - c.used()
	if spare > 0 {
		room := 36 - c.preview
		if room > spare {
			room = spare
		}
		if room > 0 {
			c.preview += room
		}
	}
	return c
}

func dirText(d proxy.Direction, col int) string {
	full := d.String()
	if col >= runeLen(full) {
		return full
	}
	switch d {
	case proxy.ClientToUpstream:
		return "c2u"
	case proxy.UpstreamToClient:
		return "u2c"
	default:
		return "unk"
	}
}

func routeText(e proxy.Entry, col int) string {
	route := e.Route
	if e.Topic != "" {
		route = e.Topic
	}
	if route == "" {
		route = "-"
	}
	if !e.HasQoS {
		return route
	}
	with := fmt.Sprintf("%s qos=%d", route, e.QoS)
	if col <= 0 || runeLen(with) <= col {
		return with
	}
	return route
}

func previewText(e proxy.Entry, col int) string {
	p := oneLine(e.Preview)
	if p == "" {
		p = "-"
	}
	if e.DecodeError == "" {
		return p
	}
	note := "decode_error=" + e.DecodeError
	if col > 0 && runeLen(note) > col {
		note = e.DecodeError
	}
	both := p + " " + note
	if col <= 0 || runeLen(both) <= col {
		return both
	}
	if col <= runeLen(note) {
		return clip(note, col)
	}
	room := col - runeLen(note) - 1
	if room < 1 {
		return clip(note, col)
	}
	return clip(p, room) + " " + note
}

func actionText(s string) string {
	if s == "" {
		return "forward"
	}
	return s
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func oneLine(b []byte) string {
	var buf strings.Builder
	buf.Grow(len(b))
	for _, r := range string(b) {
		switch {
		case r == '\n':
			buf.WriteString(`\n`)
		case r == '\r':
			buf.WriteString(`\r`)
		case r == '\t':
			buf.WriteByte(' ')
		case r < 0x20 || r == 0x7f:
			fmt.Fprintf(&buf, `\x%02x`, r)
		default:
			buf.WriteRune(r)
		}
	}
	return buf.String()
}

func padLeft(s string, n int) string {
	s = clip(s, n)
	if gap := n - runeLen(s); gap > 0 {
		return strings.Repeat(" ", gap) + s
	}
	return s
}

func padRight(s string, n int) string {
	s = clip(s, n)
	if gap := n - runeLen(s); gap > 0 {
		return s + strings.Repeat(" ", gap)
	}
	return s
}

func runeLen(s string) int {
	return len([]rune(s))
}

func digits(n uint64) int {
	if n < 10 {
		return 1
	}
	d := 0
	for n > 0 {
		n /= 10
		d++
	}
	return d
}
