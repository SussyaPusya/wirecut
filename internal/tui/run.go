package tui

import (
	"context"
	"errors"
	"io"

	tea "github.com/charmbracelet/bubbletea"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

// Run draws the view on stdout until q, ctrl+c, or ctx is cancelled.
// Cancellation is ErrProgramKilled inside bubbletea and is a clean stop here.
// The ring is only read. Run does not take part in forwarding a message.
func Run(ctx context.Context, ring *proxy.Ring, protocol, addr string, stdout io.Writer, stdin io.Reader, cancel func()) error {
	m := New(ring, protocol, addr, cancel)
	opts := []tea.ProgramOption{tea.WithAltScreen()}
	if ctx != nil {
		opts = append(opts, tea.WithContext(ctx))
	}
	if stdout != nil {
		opts = append(opts, tea.WithOutput(stdout))
	}
	if stdin != nil {
		opts = append(opts, tea.WithInput(stdin))
	}
	_, err := tea.NewProgram(m, opts...).Run()
	if errors.Is(err, tea.ErrProgramKilled) {
		return nil
	}
	return err
}
