package proxy

import "context"

// Queue is the per-direction slot limit. Send blocks when slots are full
// so the reader stops instead of buffering the rest of the stream.
// Only one goroutine may Send, and it must Close after its last Send.
type Queue struct {
	ch chan Frame
}

func NewQueue(slots int) *Queue {
	if slots < 1 {
		slots = 1
	}
	return &Queue{ch: make(chan Frame, slots)}
}

func (q *Queue) Send(ctx context.Context, f Frame) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case q.ch <- f:
		return nil
	}
}

func (q *Queue) Close() { close(q.ch) }

func (q *Queue) Chan() <-chan Frame { return q.ch }

func (q *Queue) Cap() int { return cap(q.ch) }
