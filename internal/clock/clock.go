// Package clock is the time source for rule delays.
// Production code calls Real. Tests substitute Fake, which records the pause and returns.
package clock

import (
	"context"
	"sync"
	"time"
)

// Clock is the time source a direction writer uses while it holds the queue head.
type Clock interface {
	Now() time.Time
	Sleep(ctx context.Context, d time.Duration) error
}

// Real is the process clock.
type Real struct{}

func (Real) Now() time.Time { return time.Now() }

// Sleep waits for d or until ctx is cancelled. A non-positive d returns immediately.
func (Real) Sleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Fake records sleeps and returns without waiting.
// Now advances by each recorded sleep.
type Fake struct {
	mu    sync.Mutex
	now   time.Time
	slept []time.Duration
}

func NewFake() *Fake {
	return &Fake{now: time.Unix(0, 0).UTC()}
}

func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *Fake) Sleep(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d < 0 {
		d = 0
	}
	f.mu.Lock()
	f.slept = append(f.slept, d)
	f.now = f.now.Add(d)
	f.mu.Unlock()
	return nil
}

// Slept returns a copy of the durations passed to Sleep.
func (f *Fake) Slept() []time.Duration {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]time.Duration, len(f.slept))
	copy(out, f.slept)
	return out
}
