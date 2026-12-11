package tui

import (
	"fmt"
	"strings"
	"time"

	"github.com/charmbracelet/lipgloss"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

// View is one snapshot of the inspector ring.
// The screen fills the terminal: status, meters, a stream table, and a tape.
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

func (m Model) render(w int) []string {
	h := m.height
	status := m.header(w)
	meters := m.meterLines(w)
	if h == 1 {
		return []string{status}
	}
	if h > 0 {
		room := h - 2
		if room < 0 {
			room = 0
		}
		if len(meters) > room {
			meters = meters[:room]
		}
	}
	bodyRoom := -1
	if h > 0 {
		bodyRoom = h - 2 - len(meters)
		if bodyRoom < 0 {
			bodyRoom = 0
		}
	}
	lines := make([]string, 0, 16)
	lines = append(lines, status)
	lines = append(lines, meters...)
	lines = append(lines, m.body(w, bodyRoom)...)
	footer := m.footer(w)
	if h <= 0 {
		lines = append(lines, footer)
		return lines
	}
	if len(lines) > h-1 {
		lines = lines[:h-1]
	}
	for len(lines) < h-1 {
		lines = append(lines, fillLine(w, colBg))
	}
	lines = append(lines, footer)
	return lines
}

// split is the body budget under the meters and above the footer.
// Until a stream is open the table fills the body. After enter, the table
// keeps the open rows (capped) and the tape takes the rest.
// room < 0 means the terminal size is not known yet.
func (m Model) split(room int) (streamHead bool, streamRows int, msgHead bool, msgRows int) {
	showTape := m.selectedOK
	nStreams := len(m.snap.Streams)
	if nStreams < 1 {
		nStreams = 1
	}
	if room < 0 {
		nMsg := 1
		if showTape {
			if k := len(m.messages()); k > 0 {
				nMsg = k
			}
		}
		if !showTape {
			return true, nStreams, false, 0
		}
		return true, nStreams, true, nMsg
	}
	if room <= 0 {
		return false, 0, false, 0
	}
	if !showTape {
		if room == 1 {
			return false, 1, false, 0
		}
		return true, room - 1, false, 0
	}
	capRows := room / 3
	if capRows < 1 {
		capRows = 1
	}
	streamRows = nStreams
	if streamRows > capRows {
		streamRows = capRows
	}
	if room-streamRows < 1 {
		return false, room, false, 0
	}
	rest := room - 1 - streamRows
	if rest <= 0 {
		return true, streamRows, false, 0
	}
	if rest == 1 {
		return true, streamRows, true, 0
	}
	return true, streamRows, true, rest - 1
}

func (m Model) page() int {
	w := m.termWidth()
	meters := len(m.meterLines(w))
	room := -1
	if m.height > 0 {
		maxMeters := m.height - 2
		if maxMeters < 0 {
			maxMeters = 0
		}
		if meters > maxMeters {
			meters = maxMeters
		}
		room = m.height - 2 - meters
		if room < 0 {
			room = 0
		}
	}
	_, streamRows, _, msgRows := m.split(room)
	n := streamRows
	if m.focus == focusMessages {
		n = msgRows
	}
	if n < 1 {
		return 1
	}
	return n
}

func (m Model) body(w, room int) []string {
	streamHead, streamRows, msgHead, msgRows := m.split(room)
	cols := measureStreams(m.snap.Streams, m.protocol, w)
	var out []string
	if streamHead {
		out = append(out, m.streamHeader(cols, w))
	}
	out = append(out, m.streamRows(cols, streamRows, w)...)
	if msgHead {
		out = append(out, m.tapeHeader(w))
	}
	out = append(out, m.tapeRows(msgRows, w)...)
	if room >= 0 {
		if len(out) > room {
			out = out[:room]
		}
		for len(out) < room {
			out = append(out, fillLine(w, colBg))
		}
	}
	return out
}

func (m Model) header(w int) string {
	parts := []span{{"wirecut", colGreen, true}}
	if m.protocol != "" {
		parts = append(parts, span{m.protocol, colCyan, true})
	}
	if m.addr != "" {
		parts = append(parts, span{m.addr, colYellow, false})
	}
	parts = append(parts,
		span{m.uptime(), colGreen, false},
		span{fmt.Sprintf("%d streams", len(m.snap.Streams)), colMagenta, false},
	)
	return paintFit(parts, span{"  ", colFg, false}, w, colHead)
}

func (m Model) uptime() string {
	if m.started.IsZero() {
		return "up 0:00:00"
	}
	d := time.Since(m.started)
	if d < 0 {
		d = 0
	}
	d = d.Truncate(time.Second)
	hours := int(d / time.Hour)
	mins := int(d % time.Hour / time.Minute)
	secs := int(d % time.Minute / time.Second)
	return fmt.Sprintf("up %d:%02d:%02d", hours, mins, secs)
}

type meter struct {
	label string
	value uint64
	scale int
	color lipgloss.Color
}

func (m Model) meterItems() []meter {
	streams, c2u, u2c, hits := m.totals()
	return []meter{
		{"streams", uint64(streams), 8, colGreen},
		{"c2u", c2u, 32, colCyan},
		{"u2c", u2c, 32, colGreen},
		{"hits", uint64(hits), 8, colRed},
	}
}

func (m Model) totals() (streams int, c2u, u2c uint64, hits int) {
	streams = len(m.snap.Streams)
	for _, st := range m.snap.Streams {
		c2u += st.ToUpstream
		u2c += st.ToClient
	}
	for _, e := range m.snap.Entries {
		if e.Rule != "" || e.Action == "drop" || e.Action == "close" || e.Action == "grpc_status" {
			hits++
		}
	}
	return streams, c2u, u2c, hits
}

func (m Model) meterLines(w int) []string {
	if w <= 0 {
		return nil
	}
	items := m.meterItems()
	if line, bar, ok := paintMeters(items, w); ok && bar >= 4 {
		return []string{line}
	}
	if len(items) >= 4 {
		if a, _, oka := paintMeters(items[:2], w); oka {
			if b, _, okb := paintMeters(items[2:], w); okb {
				return []string{a, b}
			}
		}
	}
	streams, c2u, u2c, hits := m.totals()
	text := fmt.Sprintf("streams %d  c2u %d  u2c %d  hits %d", streams, c2u, u2c, hits)
	return []string{paint([]span{{text, colFg, false}}, w, colBg)}
}

func paintMeters(items []meter, width int) (string, int, bool) {
	n := len(items)
	if n == 0 || width <= 0 {
		return "", 0, false
	}
	nums := make([]string, n)
	base := 0
	for i, it := range items {
		nums[i] = fmt.Sprintf("%d", it.value)
		// label, space, bracket, bar, bracket, space, number.
		base += runeLen(it.label) + len(nums[i]) + 4
		if i > 0 {
			base += 2
		}
	}
	if base+n > width {
		return "", 0, false
	}
	remain := width - base
	bar := remain / n
	extra := remain % n
	spans := make([]span, 0, n*6)
	for i, it := range items {
		if i > 0 {
			spans = append(spans, span{"  ", colMuted, false})
		}
		cells := bar
		if i < extra {
			cells++
		}
		filled := fillCount(it.value, it.scale, cells)
		spans = append(spans,
			span{it.label, it.color, true},
			span{" [", colMuted, false},
			span{strings.Repeat("█", filled), it.color, true},
			span{strings.Repeat("░", cells-filled), colMuted, false},
			span{"] ", colMuted, false},
			span{nums[i], it.color, true},
		)
	}
	return paint(spans, width, colBg), bar, true
}

func fillCount(value uint64, scale, cells int) int {
	if cells <= 0 || value == 0 || scale <= 0 {
		return 0
	}
	if value >= uint64(scale) {
		return cells
	}
	n := int(value) * cells / scale
	if n < 1 {
		return 1
	}
	if n > cells {
		return cells
	}
	return n
}

func (m Model) streamHeader(cols streamCols, width int) string {
	return paintRow("  ", colCyan, []cell{
		{cols.id, "id", true, colCyan, true},
		{cols.proto, "proto", false, colCyan, true},
		{cols.route, "route", false, colCyan, true},
		{cols.up, "c2u", true, colCyan, true},
		{cols.down, "u2c", true, colGreen, true},
		{cols.rule, "rule", false, colYellow, true},
	}, width, colHead)
}

func (m Model) streamRows(cols streamCols, rows, width int) []string {
	if rows <= 0 {
		return nil
	}
	if len(m.snap.Streams) == 0 {
		out := []string{paint([]span{{"  waiting for a client", colYellow, false}}, width, colBg)}
		for len(out) < rows {
			out = append(out, fillLine(width, colBg))
		}
		return out
	}
	items := m.snap.Streams
	start, end := visible(len(items), m.streamCursor, rows)
	if end-start > rows {
		end = start + rows
	}
	out := make([]string, 0, rows)
	for i := start; i < end; i++ {
		st := items[i]
		active := m.streamActive(st, i)
		out = append(out, m.streamRow(cols, st, active, i%2 == 1, width))
	}
	for len(out) < rows {
		out = append(out, fillLine(width, colBg))
	}
	return out
}

func (m Model) streamActive(st proxy.Stream, i int) bool {
	if m.focus == focusStreams {
		return i == m.streamCursor
	}
	return m.selectedOK && st.ID == m.selected
}

func (m Model) streamRow(cols streamCols, st proxy.Stream, active, alt bool, width int) string {
	bg := colBg
	if alt {
		bg = colBgAlt
	}
	if active {
		bg = colSel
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
		ruleFg = colYellow
	}
	idFg := colFg
	idBold := false
	if active {
		idFg = colWhite
		idBold = true
	}
	return paintRow("  ", colFg, []cell{
		{cols.id, fmt.Sprintf("%d", st.ID), true, idFg, idBold},
		{cols.proto, proto, false, colFg, false},
		{cols.route, route, false, colFg, false},
		{cols.up, fmt.Sprintf("%d", st.ToUpstream), true, colCyan, false},
		{cols.down, fmt.Sprintf("%d", st.ToClient), true, colGreen, false},
		{cols.rule, rule, false, ruleFg, false},
	}, width, bg)
}

func (m Model) tapeHeader(w int) string {
	spans := []span{{"tape", colCyan, true}}
	if m.selectedOK {
		spans = append(spans, span{fmt.Sprintf("stream %d", m.selected), colWhite, true})
		if n := len(m.messages()); n > 1 {
			if m.follow {
				spans = append(spans, span{"following", colGreen, false})
			} else {
				spans = append(spans, span{"paused", colYellow, false})
			}
		}
		if st, ok := m.findStream(m.selected); ok {
			spans = append(spans,
				span{fmt.Sprintf("c2u %d", st.ToUpstream), colCyan, false},
				span{fmt.Sprintf("u2c %d", st.ToClient), colGreen, false},
			)
			if st.Route != "" {
				spans = append(spans, span{st.Route, colFg, false})
			}
			if st.LastRule != "" {
				spans = append(spans, span{st.LastRule, colYellow, false})
			}
		}
	}
	return paintFit(spans, span{"  ", colMuted, false}, w, colHead)
}

func (m Model) tapeRows(rows, width int) []string {
	if rows <= 0 {
		return nil
	}
	if !m.selectedOK {
		out := make([]string, rows)
		for i := range out {
			out[i] = fillLine(width, colBg)
		}
		return out
	}
	msgs := m.messages()
	if len(msgs) == 0 {
		out := []string{paint([]span{{"  no messages", colMuted, false}}, width, colBg)}
		for len(out) < rows {
			out = append(out, fillLine(width, colBg))
		}
		return out
	}
	start, end := visible(len(msgs), m.msgCursor, rows)
	if end-start > rows {
		end = start + rows
	}
	out := make([]string, 0, rows)
	for i := start; i < end; i++ {
		active := i == m.msgCursor && m.focus == focusMessages
		out = append(out, messageLine(msgs[i], width, active, i%2 == 1))
	}
	for len(out) < rows {
		out = append(out, fillLine(width, colBg))
	}
	return out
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
		spans = append(spans, span{key, colMuted, false})
		if ok {
			spans = append(spans, span{" " + label, colMuted, false})
		}
	}
	return paint(spans, w, colBg)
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
	spans := []span{{mark, markFg, false}}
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

func messageLine(e proxy.Entry, width int, active, alt bool) string {
	bg := colBg
	if alt {
		bg = colBgAlt
	}
	if active {
		bg = colSel
	}
	mark := "  "
	body := width - runeLen(mark)
	if body < 1 {
		return paint([]span{{clip(mark, width), colFg, false}}, width, bg)
	}
	spans := append([]span{{mark, colFg, false}}, messageSpans(e, body)...)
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
		act = append(act, span{" · ", colMuted, false}, span{e.Rule, colYellow, false})
	}
	pieces = append(pieces, msgPiece{name: "action", spans: act, keep: true})
	if e.HasQoS {
		pieces = append(pieces, msgPiece{name: "qos", spans: []span{{fmt.Sprintf("qos %d", e.QoS), colYellow, false}}})
	}
	if route := messageRoute(e); route != "" {
		pieces = append(pieces, msgPiece{name: "route", spans: []span{{route, colFg, false}}})
	}
	if preview := oneLine(e.Preview); preview != "" {
		if runeLen(preview) > 64 {
			preview = clip(preview, 64)
		}
		pieces = append(pieces, msgPiece{name: "preview", spans: []span{{preview, colFg, false}}})
	}
	if e.DecodeError != "" {
		pieces = append(pieces, msgPiece{name: "error", spans: []span{{"error " + e.DecodeError, colOrange, false}}, keep: true})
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
		return "c2u", colCyan
	case proxy.UpstreamToClient:
		return "u2c", colGreen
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
	case "drop":
		return colRed
	case "close", "grpc_status":
		return colMagenta
	case "forward", "":
		return colMuted
	default:
		return colYellow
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
