package proxy

import (
	"context"
	"sync"
)

// Budget is the process-wide accounted payload buffer.
// Reserve blocks instead of reading another message when the cap is reached.
type Budget struct {
	mu     sync.Mutex
	notify chan struct{}
	max    int64
	used   int64
}

func NewBudget(maxBytes int64) *Budget {
	return &Budget{max: maxBytes, notify: make(chan struct{})}
}

func (b *Budget) Used() int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.used
}

func (b *Budget) Max() int64 {
	return b.max
}

// Reserve accounts for n bytes. n == 0 succeeds immediately.
// A single reservation larger than the budget fails without waiting.
func (b *Budget) Reserve(ctx context.Context, n int64) error {
	if n < 0 {
		return errNegative
	}
	if n == 0 {
		return nil
	}
	if n > b.max {
		return errTooBig
	}

	for {
		b.mu.Lock()
		if err := ctx.Err(); err != nil {
			b.mu.Unlock()
			return err
		}
		if b.used+n <= b.max {
			b.used += n
			b.mu.Unlock()
			return nil
		}
		wait := b.notify
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-wait:
		}
	}
}

func (b *Budget) Release(n int64) {
	if n <= 0 {
		return
	}
	b.mu.Lock()
	b.used -= n
	if b.used < 0 {
		b.used = 0
	}
	close(b.notify)
	b.notify = make(chan struct{})
	b.mu.Unlock()
}

type budgetError string

func (e budgetError) Error() string { return string(e) }

const (
	errNegative budgetError = "negative buffer reservation"
	errTooBig   budgetError = "reservation exceeds buffer budget"
)
