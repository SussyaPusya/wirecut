package tui

import (
	"fmt"
	"strings"

	"github.com/charmbracelet/lipgloss"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

// View is one snapshot of the inspector ring.
// The screen is a listening header, a stream list, and the selected tape.
// Keys move that view. They do not hold a payload and they do not edit one.
func (m Model) View() string {
	w := m.termWidth()
	lines := m.render(w)
	if m.height > 0 && len(lines) > m.height {
		lines = fitHeight(lines, m.height)
	}
	for i, line := range lines {
		if lipgloss.Width(line) > w {
			lines[i] = clipVisible(line, w)
		}
	}
	return strings.Join(lines, "\n")
}

func (m Model) termWidth() int {
	if m.width <= 0 {
		return 80
	}
	return m.width
}

// plan is the line budget. dataRows is how far pgup and pgdn move.
type plan struct {
	mode          string
	streamContent int
	msgContent    int
	dataRows      int
}

func (m Model) plan() plan {
	w := m.termWidth()
	h := m.height
	tape := m.focus == focusMessages && m.selectedOK
	if h <= 0 {
		if tape {
			n := len(m.messages())
			if n < 1 {
				n = 6
			}
			return plan{mode: "open-tape", msgContent: n, dataRows: max(n, 1)}
		}
		n := len(m.snap.Streams)
		rows := n
		if rows < 1 {
			rows = 6
		}
		return plan{mode: "open-list", streamContent: rows, msgContent: 5, dataRows: max(n, 1)}
	}
	if tape {
		if h < 6 || w < 16 {
			rows := h - 2
			if rows < 1 {
				rows = 1
			}
			return plan{mode: "compact-tape", msgContent: rows, dataRows: rows}
		}
		content := h - 5
		if content < 1 {
			content = 1
		}
		return plan{mode: "tape", msgContent: content, dataRows: content}
	}
	if h < 8 || w < 16 {
		rows := h - 2
		if rows < 1 {
			rows = 1
		}
		return plan{mode: "compact-list", streamContent: rows, dataRows: rows}
	}
	body := h - 2
	streamOuter := body * 3 / 5
	if streamOuter < 3 {
		streamOuter = 3
	}
	msgOuter := body - streamOuter
	if msgOuter < 3 {
		msgOuter = 3
		streamOuter = body - msgOuter
	}
	sContent := streamOuter - 2
	mContent := msgOuter - 2
	data := sContent
	if len(m.snap.Streams) > 0 && sContent >= 2 {
		data = sContent - 1
	}
	if data < 1 {
		data = 1
	}
	return plan{mode: "list", streamContent: sContent, msgContent: mContent, dataRows: data}
}

func (m Model) page() int {
	n := m.plan().dataRows
	if n < 1 {
		return 1
	}
	return n
}

func (m Model) render(w int) []string {
	switch m.plan().mode {
	case "tape":
		return m.tapeScreen(w)
	case "compact-tape", "open-tape":
		return m.compactTape(w)
	case "compact-list":
		return m.compactList(w)
	case "open-list":
		return m.openList(w)
	default:
		return m.listScreen(w)
	}
}

func (m Model) listScreen(w int) []string {
	p := m.plan()
	lines := []string{m.header(w)}
	lines = append(lines, frameLines(streamTitle(len(m.snap.Streams)), m.streamBody(w-2, p.streamContent), w)...)
	lines = append(lines, frameLines("messages", m.listMessageBody(w-2, p.msgContent), w)...)
	lines = append(lines, m.footer(w))
	return lines
}

func (m Model) tapeScreen(w int) []string {
	p := m.plan()
	lines := []string{m.header(w), m.contextLine(w)}
	lines = append(lines, frameLines(m.tapeTitle(), m.tapeBody(w-2, p.msgContent), w)...)
	lines = append(lines, m.footer(w))
	return lines
}

func (m Model) openList(w int) []string {
	p := m.plan()
	s := p.streamContent
	if s < 6 {
		s = 6
	}
	msg := p.msgContent
	if msg < 4 {
		msg = 4
	}
	lines := []string{m.header(w)}
	lines = append(lines, frameLines(streamTitle(len(m.snap.Streams)), m.streamBody(w-2, s), w)...)
	lines = append(lines, frameLines("messages", m.listMessageBody(w-2, msg), w)...)
	lines = append(lines, m.footer(w))
	return lines
}

func (m Model) compactList(w int) []string {
	p := m.plan()
	lines := []string{m.header(w)}
	body := m.streamBody(w, p.streamContent)
	if len(body) > p.streamContent {
		body = body[:p.streamContent]
	}
	lines = append(lines, body...)
	for len(lines) < m.height-1 {
		lines = append(lines, fillLine(w, colBg))
	}
	if m.height > 0 && len(lines) > m.height-1 {
		lines = lines[:m.height-1]
	}
	lines = append(lines, m.footer(w))
	return lines
}

func (m Model) compactTape(w int) []string {
	p := m.plan()
	lines := []string{m.header(w)}
	room := p.msgContent
	if m.height > 0 {
		room = m.height - 2
	}
	if room > 1 {
		lines = append(lines, m.contextLine(w))
		room--
	}
	body := m.tapeBody(w, room)
	if len(body) > room {
		body = body[:room]
	}
	lines = append(lines, body...)
	for m.height > 0 && len(lines) < m.height-1 {
		lines = append(lines, fillLine(w, colBg))
	}
	if m.height > 0 && len(lines) > m.height-1 {
		lines = lines[:m.height-1]
	}
	lines = append(lines, m.footer(w))
	return lines
}

func streamTitle(n int) string {
	switch n {
	case 0:
		return "streams"
	case 1:
		return "1 stream"
	default:
		return fmt.Sprintf("%d streams", n)
	}
}

func (m Model) tapeTitle() string {
	if len(m.messages()) < 2 {
		return "tape"
	}
	if m.follow {
		return "tape · following"
	}
	return "tape · paused"
}

func (m Model) header(w int) string {
	name := styleText(" wirecut", colFg, colBar, true)
	used := runeLen(" wirecut")
	var pill string
	pillW := 0
	right := m.headerRight()
	// The status chip stays when the protocol still fits beside it.
	if used+runeLen(" listening ")+1+runeLen(m.protocolOrDash()) <= w {
		pill = styleText(" listening ", colOnAccent, colAccent, true)
		pillW = runeLen(" listening ")
		used += pillW
	}
	if used+1+runeLen(right) > w {
		right = m.protocolOrDash()
	}
	if used+1+runeLen(right) > w {
		right = clip(right, max(0, w-used-1))
	}
	rightW := runeLen(right)
	gap := w - used - rightW
	if gap < 0 {
		gap = 0
	}
	mid := styleText(strings.Repeat(" ", gap), colFg, colBar, false)
	line := name + pill + mid
	if rightW > 0 {
		line += styleText(right, colFg, colBar, false)
	}
	if lipgloss.Width(line) < w {
		line += styleText(strings.Repeat(" ", w-lipgloss.Width(line)), colFg, colBar, false)
	}
	return line
}

func (m Model) protocolOrDash() string {
	if m.protocol == "" {
		return "-"
	}
	return m.protocol
}

func (m Model) headerRight() string {
	proto := m.protocolOrDash()
	if m.addr == "" {
		return proto
	}
	return proto + " · " + m.addr
}

func (m Model) footer(w int) string {
	text := footerText(m.footerMode(), w)
	groups := strings.Split(text, "  ")
	var spans []span
	if text != "" && runeLen(text)+1 <= w {
		spans = append(spans, span{" ", colMuted, false})
	}
	for i, g := range groups {
		if g == "" {
			continue
		}
		if i > 0 {
			spans = append(spans, span{"  ", colMuted, false})
		}
		key, label, ok := strings.Cut(g, " ")
		spans = append(spans, span{key, colAccent, true})
		if ok {
			spans = append(spans, span{" " + label, colMuted, false})
		}
	}
	return paint(spans, w, colBar)
}

func (m Model) footerMode() string {
	if m.focus == focusMessages {
		if len(m.messages()) == 0 {
			return "tape-empty"
		}
		return "tape"
	}
	if len(m.snap.Streams) == 0 {
		return "idle"
	}
	return "streams"
}

func footerText(mode string, w int) string {
	var choices []string
	switch mode {
	case "tape":
		choices = []string{
			"j/k move  pgup/pgdn page  g/G top/end  left back  q quit",
			"j/k move  g/G top/end  left back  q quit",
			"j/k move  left back  q quit",
			"left back  q quit",
			"q quit",
		}
	case "tape-empty":
		choices = []string{"left back  q quit", "q quit"}
	case "idle":
		choices = []string{"q quit"}
	default:
		choices = []string{
			"j/k move  pgup/pgdn page  g/G top/end  enter open  q quit",
			"j/k move  g/G top/end  enter open  q quit",
			"j/k move  enter open  q quit",
			"enter open  q quit",
			"q quit",
		}
	}
	for _, s := range choices {
		if w <= 0 || runeLen(s) <= w {
			return s
		}
	}
	return clip("q quit", w)
}

func (m Model) contextLine(w int) string {
	st, ok := m.findStream(m.selected)
	if !ok {
		return paint([]span{{fmt.Sprintf("stream %d", m.selected), colFg, true}}, w, colBar)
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
	spans := []span{
		{fmt.Sprintf(" stream %d", st.ID), colFg, true},
		{proto, colFg, false},
		{route, colFg, false},
		{fmt.Sprintf("c2u %d", st.ToUpstream), colC2U, false},
		{fmt.Sprintf("u2c %d", st.ToClient), colU2C, false},
	}
	if st.LastRule != "" {
		spans = append(spans, span{st.LastRule, colRule, false})
	}
	if n := len(m.messages()); n > 1 {
		if m.follow {
			spans = append(spans, span{"following", colAccent, false})
		} else {
			spans = append(spans, span{"paused", colRule, false})
		}
	}
	return paintFit(spans, span{"  ", colMuted, false}, w, colBar)
}

func paintFit(spans []span, sep span, width int, bg lipgloss.Color) string {
	for len(spans) > 1 && joinedWidth(spans, sep) > width {
		spans = spans[:len(spans)-1]
	}
	var out []span
	for i, sp := range spans {
		if i > 0 {
			out = append(out, sep)
		}
		out = append(out, sp)
	}
	return paint(out, width, bg)
}

func joinedWidth(spans []span, sep span) int {
	n := 0
	for i, sp := range spans {
		if i > 0 {
			n += runeLen(sep.text)
		}
		n += runeLen(sp.text)
	}
	return n
}

func (m Model) streamBody(inner, n int) []string {
	if n <= 0 {
		return nil
	}
	if inner < 1 {
		inner = 1
	}
	if len(m.snap.Streams) == 0 {
		return hintBody(inner, n, "waiting for a client", m.listenLine(), "A stream appears here when a client connects.")
	}
	cols := measureStreams(m.snap.Streams, m.protocol, inner)
	lines := make([]string, 0, n)
	room := n
	if n >= 2 {
		lines = append(lines, m.streamHeader(cols, inner))
		room--
	}
	lines = append(lines, m.streamRows(cols, room, inner)...)
	for len(lines) < n {
		lines = append(lines, fillLine(inner, colBg))
	}
	if len(lines) > n {
		lines = lines[:n]
	}
	return lines
}

func (m Model) listenLine() string {
	proto := m.protocol
	if proto == "" {
		proto = "connections"
	}
	if m.addr == "" {
		return "Listening for " + proto + "."
	}
	return fmt.Sprintf("Listening for %s on %s.", proto, m.addr)
}

func (m Model) listMessageBody(inner, n int) []string {
	if !m.selectedOK {
		return hintBody(inner, n, "no stream selected", "Enter opens the tape.")
	}
	count := len(m.messages())
	noun := "messages"
	if count == 1 {
		noun = "message"
	}
	return hintBody(inner, n,
		fmt.Sprintf("stream %d", m.selected),
		fmt.Sprintf("%d %s. Enter opens the tape.", count, noun),
	)
}

func hintBody(inner, n int, title string, details ...string) []string {
	out := make([]string, n)
	for i := range out {
		out[i] = fillLine(inner, colBg)
	}
	if n <= 0 {
		return out
	}
	row := 0
	if n > 1 {
		row = 1
	}
	out[row] = paint([]span{{"  " + title, colAccent, true}}, inner, colBg)
	row += 2
	for _, line := range details {
		if row >= n {
			break
		}
		out[row] = paint([]span{{"  " + line, colMuted, false}}, inner, colBg)
		row++
	}
	return out
}

func (m Model) tapeBody(inner, n int) []string {
	if n <= 0 {
		return nil
	}
	if inner < 1 {
		inner = 1
	}
	msgs := m.messages()
	if len(msgs) == 0 {
		return hintBody(inner, n, "no messages yet", "This stream has no records in the ring.")
	}
	start, end := visible(len(msgs), m.msgCursor, n)
	if end-start > n {
		end = start + n
	}
	out := make([]string, 0, n)
	for i := start; i < end; i++ {
		active := i == m.msgCursor && m.focus == focusMessages
		out = append(out, messageLine(msgs[i], inner, active))
	}
	for len(out) < n {
		out = append(out, fillLine(inner, colBg))
	}
	return out
}

func (m Model) streamHeader(cols streamCols, width int) string {
	protoLabel := "proto"
	if cols.proto >= 8 {
		protoLabel = "protocol"
	}
	return paintRow("  ", colMuted, []cell{
		{cols.id, "id", true, colMuted, false},
		{cols.proto, protoLabel, false, colMuted, false},
		{cols.route, "route", false, colMuted, false},
		{cols.up, "c2u", true, colC2U, false},
		{cols.down, "u2c", true, colU2C, false},
		{cols.rule, "rule", false, colRule, false},
	}, width, colBg)
}

func (m Model) streamRows(cols streamCols, rows, width int) []string {
	if rows <= 0 {
		return nil
	}
	items := m.snap.Streams
	start, end := visible(len(items), m.streamCursor, rows)
	if end-start > rows {
		end = start + rows
	}
	out := make([]string, 0, rows)
	for i := start; i < end; i++ {
		out = append(out, m.streamRow(cols, items[i], i == m.streamCursor && m.focus == focusStreams, width))
	}
	return out
}

func (m Model) streamRow(cols streamCols, st proxy.Stream, active bool, width int) string {
	bg := colBg
	mark := "  "
	markFg := colMuted
	if active {
		bg = colSelect
		mark = "> "
		markFg = colAccent
	}
	proto := st.Protocol
	if proto == "" {
		proto = m.protocol
	}
	route := st.Route
	if route == "" {
		route = "-"
	}
	rule := st.LastRule
	ruleFg := colMuted
	if rule == "" {
		rule = "-"
	} else {
		ruleFg = colRule
	}
	idFg := colFg
	idBold := false
	if active {
		idFg = colAccent
		idBold = true
	}
	return paintRow(mark, markFg, []cell{
		{cols.id, fmt.Sprintf("%d", st.ID), true, idFg, idBold},
		{cols.proto, proto, false, colFg, false},
		{cols.route, route, false, colFg, false},
		{cols.up, fmt.Sprintf("%d", st.ToUpstream), true, colC2U, false},
		{cols.down, fmt.Sprintf("%d", st.ToClient), true, colU2C, false},
		{cols.rule, rule, false, ruleFg, false},
	}, width, bg)
}

type cell struct {
	w     int
	text  string
	right bool
	fg    lipgloss.Color
	bold  bool
}

func paintRow(mark string, markFg lipgloss.Color, cells []cell, width int, bg lipgloss.Color) string {
	last := -1
	for i, c := range cells {
		if c.w > 0 {
			last = i
		}
	}
	spans := []span{{mark, markFg, mark == "> "}}
	first := true
	for i, c := range cells {
		if c.w <= 0 {
			continue
		}
		if !first {
			spans = append(spans, span{" ", colMuted, false})
		}
		first = false
		text := c.text
		if i == last {
			text = clip(text, c.w)
		} else if c.right {
			text = padLeft(text, c.w)
		} else {
			text = padRight(text, c.w)
		}
		spans = append(spans, span{text, c.fg, c.bold})
	}
	return paint(spans, width, bg)
}

func messageLine(e proxy.Entry, width int, active bool) string {
	bg := colBg
	mark := "  "
	markFg := colMuted
	if active {
		bg = colSelect
		mark = "> "
		markFg = colAccent
	}
	body := width - runeLen(mark)
	if body < 1 {
		return paint([]span{{clip(mark, width), markFg, active}}, width, bg)
	}
	spans := append([]span{{mark, markFg, active}}, messageSpans(e, body)...)
	return paint(spans, width, bg)
}

func messageSpans(e proxy.Entry, width int) []span {
	if width <= 0 {
		return nil
	}
	dir, dfg := shortDir(e.Dir)
	pieces := []msgPiece{
		{name: "dir", spans: []span{{dir, dfg, true}}, keep: true},
		{name: "idx", spans: []span{{fmt.Sprintf("#%d", e.Index), colFg, false}}, keep: true},
		{name: "size", spans: []span{{fmt.Sprintf("%d B", e.Bytes), colMuted, false}}},
	}
	action := actionText(e.Action)
	act := []span{{action, actionColor(action), false}}
	if e.Rule != "" {
		act = append(act, span{" · ", colMuted, false}, span{e.Rule, colRule, false})
	}
	pieces = append(pieces, msgPiece{name: "action", spans: act, keep: true})
	if e.HasQoS {
		pieces = append(pieces, msgPiece{name: "qos", spans: []span{{fmt.Sprintf("qos %d", e.QoS), colMuted, false}}})
	}
	if route := messageRoute(e); route != "" {
		pieces = append(pieces, msgPiece{name: "route", spans: []span{{route, colMuted, false}}})
	}
	if preview := oneLine(e.Preview); preview != "" {
		if runeLen(preview) > 64 {
			preview = clip(preview, 64)
		}
		pieces = append(pieces, msgPiece{name: "preview", spans: []span{{preview, colFg, false}}})
	}
	if e.DecodeError != "" {
		pieces = append(pieces, msgPiece{name: "error", spans: []span{{"error " + e.DecodeError, colError, false}}, keep: true})
	}
	pieces = fitPieces(pieces, width)
	var spans []span
	for i, p := range pieces {
		if len(p.spans) == 0 {
			continue
		}
		if i > 0 {
			spans = append(spans, span{"  ", colMuted, false})
		}
		spans = append(spans, p.spans...)
	}
	return spans
}

type msgPiece struct {
	name  string
	spans []span
	keep  bool
}

func fitPieces(pieces []msgPiece, width int) []msgPiece {
	for piecesWidth(pieces) > width {
		if shrinkNamed(pieces, "preview", 12) {
			continue
		}
		if dropNamed(pieces, "route") || dropNamed(pieces, "qos") || dropNamed(pieces, "size") {
			continue
		}
		if shrinkNamed(pieces, "preview", 4) {
			continue
		}
		if shrinkRule(pieces) {
			continue
		}
		if dropNamed(pieces, "preview") {
			continue
		}
		if shrinkNamed(pieces, "error", 6) {
			continue
		}
		if dropNamed(pieces, "action") || dropNamed(pieces, "error") || dropNamed(pieces, "idx") {
			continue
		}
		break
	}
	return pieces
}

func piecesWidth(pieces []msgPiece) int {
	n := 0
	seen := 0
	for _, p := range pieces {
		if len(p.spans) == 0 {
			continue
		}
		if seen > 0 {
			n += 2
		}
		seen++
		for _, sp := range p.spans {
			n += runeLen(sp.text)
		}
	}
	return n
}

func findPiece(pieces []msgPiece, name string) *msgPiece {
	for i := range pieces {
		if pieces[i].name == name && len(pieces[i].spans) > 0 {
			return &pieces[i]
		}
	}
	return nil
}

func dropNamed(pieces []msgPiece, name string) bool {
	p := findPiece(pieces, name)
	if p == nil || p.keep && name != "action" && name != "error" && name != "idx" {
		return false
	}
	if p.keep && name == "dir" {
		return false
	}
	p.spans = nil
	return true
}

func shrinkNamed(pieces []msgPiece, name string, min int) bool {
	p := findPiece(pieces, name)
	if p == nil {
		return false
	}
	last := &p.spans[len(p.spans)-1]
	if runeLen(last.text) <= min {
		return false
	}
	next := runeLen(last.text) - 1
	if next < min {
		next = min
	}
	clipped := clip(last.text, next)
	if clipped == last.text {
		return false
	}
	last.text = clipped
	return true
}

func shrinkRule(pieces []msgPiece) bool {
	p := findPiece(pieces, "action")
	if p == nil || len(p.spans) < 3 {
		return false
	}
	rule := &p.spans[len(p.spans)-1]
	if runeLen(rule.text) <= 8 {
		return false
	}
	rule.text = clip(rule.text, runeLen(rule.text)-1)
	return true
}

func shortDir(d proxy.Direction) (string, lipgloss.Color) {
	switch d {
	case proxy.ClientToUpstream:
		return "c2u", colC2U
	case proxy.UpstreamToClient:
		return "u2c", colU2C
	default:
		return "unk", colMuted
	}
}

func messageRoute(e proxy.Entry) string {
	if e.Topic != "" {
		return e.Topic
	}
	return e.Route
}

func actionColor(action string) lipgloss.Color {
	switch action {
	case "drop", "close":
		return colError
	case "forward":
		return colMuted
	default:
		return colRule
	}
}

func (m Model) findStream(id uint64) (proxy.Stream, bool) {
	for _, st := range m.snap.Streams {
		if st.ID == id {
			return st, true
		}
	}
	return proxy.Stream{}, false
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

type streamCols struct {
	id, proto, route, up, down, rule int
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

func actionText(s string) string {
	if s == "" {
		return "forward"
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
