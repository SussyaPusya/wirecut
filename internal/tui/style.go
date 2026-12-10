package tui

import (
	"strings"
	"unicode/utf8"

	"github.com/charmbracelet/lipgloss"
)

// A small palette. Direction, rule hits, and errors are the only hues
// on a row. Chrome uses one accent so the screen stays calm.
const (
	colBg       = lipgloss.Color("#1b2128")
	colBar      = lipgloss.Color("#30363d")
	colFg       = lipgloss.Color("#dce3ea")
	colMuted    = lipgloss.Color("#93a0b0")
	colLine     = lipgloss.Color("#6d8b92")
	colAccent   = lipgloss.Color("#8ec8c8")
	colSelect   = lipgloss.Color("#2f555c")
	colC2U      = lipgloss.Color("#9dccb0")
	colU2C      = lipgloss.Color("#8eb4d4")
	colRule     = lipgloss.Color("#e0b060")
	colError    = lipgloss.Color("#e09090")
	colOnAccent = lipgloss.Color("#142226")
)

type span struct {
	text string
	fg   lipgloss.Color
	bold bool
}

func styleText(text string, fg, bg lipgloss.Color, bold bool) string {
	if text == "" {
		return ""
	}
	st := lipgloss.NewStyle().Foreground(fg).Background(bg).Inline(true)
	if bold {
		st = st.Bold(true)
	}
	return st.Render(text)
}

// paint draws spans on a solid background and pads or clips to width.
// Width is in runes. The palette is ASCII plus a few width-1 marks.
func paint(spans []span, width int, bg lipgloss.Color) string {
	if width <= 0 {
		return ""
	}
	var b strings.Builder
	used := 0
	for _, sp := range spans {
		if used >= width {
			break
		}
		text := sp.text
		n := runeLen(text)
		if used+n > width {
			text = clip(text, width-used)
			n = runeLen(text)
		}
		if text == "" {
			continue
		}
		fg := sp.fg
		if fg == "" {
			fg = colFg
		}
		b.WriteString(styleText(text, fg, bg, sp.bold))
		used += n
	}
	if used < width {
		b.WriteString(styleText(strings.Repeat(" ", width-used), colFg, bg, false))
	}
	return b.String()
}

func fillLine(width int, bg lipgloss.Color) string {
	return paint(nil, width, bg)
}

func borderRune(ch string) string {
	return styleText(ch, colLine, colBg, false)
}

func topBorder(title string, w int) string {
	if w <= 0 {
		return ""
	}
	if w < 2 {
		return paint([]span{{strings.Repeat("─", w), colLine, false}}, w, colBg)
	}
	// ╭─ title ─╮  chrome is 5 runes plus the title.
	maxTitle := w - 5
	if title == "" || maxTitle < 1 {
		return paint([]span{{"╭" + strings.Repeat("─", w-2) + "╮", colLine, false}}, w, colBg)
	}
	title = clip(title, maxTitle)
	dashes := w - 5 - runeLen(title)
	if dashes < 0 {
		dashes = 0
	}
	return paint([]span{
		{"╭─ ", colLine, false},
		{title, colAccent, true},
		{" " + strings.Repeat("─", dashes) + "╮", colLine, false},
	}, w, colBg)
}

func bottomBorder(w int) string {
	if w <= 0 {
		return ""
	}
	if w < 2 {
		return paint([]span{{strings.Repeat("─", w), colLine, false}}, w, colBg)
	}
	return paint([]span{{"╰" + strings.Repeat("─", w-2) + "╯", colLine, false}}, w, colBg)
}

func frameLines(title string, body []string, w int) []string {
	out := make([]string, 0, len(body)+2)
	out = append(out, topBorder(title, w))
	inner := w - 2
	if inner < 1 {
		return out
	}
	for _, line := range body {
		if lipgloss.Width(line) != inner {
			line = paint([]span{{stripANSI(line), colFg, false}}, inner, colBg)
		}
		out = append(out, borderRune("│")+line+borderRune("│"))
	}
	out = append(out, bottomBorder(w))
	return out
}

func clipVisible(s string, n int) string {
	if n <= 0 || s == "" {
		return ""
	}
	if lipgloss.Width(s) <= n {
		return s
	}
	var b strings.Builder
	used := 0
	for i := 0; i < len(s); {
		if s[i] == 0x1b {
			j := i + 1
			if j < len(s) && s[j] == '[' {
				j++
				for j < len(s) && !isFinal(s[j]) {
					j++
				}
				if j < len(s) {
					j++
				}
			}
			b.WriteString(s[i:j])
			i = j
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		rw := lipgloss.Width(string(r))
		if used+rw > n {
			break
		}
		b.WriteString(s[i : i+size])
		used += rw
		i += size
	}
	b.WriteString("\x1b[0m")
	return b.String()
}

func isFinal(b byte) bool {
	return (b >= 'A' && b <= 'Z') || (b >= 'a' && b <= 'z')
}

func stripANSI(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		if s[i] == 0x1b {
			j := i + 1
			if j < len(s) && s[j] == '[' {
				j++
				for j < len(s) && !isFinal(s[j]) {
					j++
				}
				if j < len(s) {
					j++
				}
			}
			i = j
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}
