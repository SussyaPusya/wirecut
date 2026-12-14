package tui

import (
	"strings"
	"unicode/utf8"

	"github.com/charmbracelet/lipgloss"
)

// btop-like palette: a dark field and a few strong hues.
// Green, cyan, yellow, red, and magenta are the only accents.
const (
	colBg      = lipgloss.Color("#121212")
	colBgAlt   = lipgloss.Color("#3a3a3a")
	colHead    = lipgloss.Color("#00005f")
	colSel     = lipgloss.Color("#005f87")
	colFg      = lipgloss.Color("#e8e8e8")
	colMuted   = lipgloss.Color("#6c6c6c")
	colGreen   = lipgloss.Color("#00ff5f")
	colCyan    = lipgloss.Color("#00d7ff")
	colYellow  = lipgloss.Color("#ffd700")
	colRed     = lipgloss.Color("#ff005f")
	colMagenta = lipgloss.Color("#ff00ff")
	colOrange  = lipgloss.Color("#ff5f00")
	colWhite   = lipgloss.Color("#ffffff")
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
// Width is in runes. Meter blocks and the selection bar are width 1.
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
