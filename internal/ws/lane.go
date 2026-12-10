package ws

import (
	"context"
	"errors"
	"sync"

	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

// lanePair is the ordered queue for both directions of one stream.
// Data messages occupy a slot. Injected messages and peer closes do not,
// so a full data queue can still accept a close. The writer sleeps on the
// head after popping it, so a later message in that direction cannot pass.
type lanePair struct {
	mu         sync.Mutex
	notify     chan struct{}
	slots      int
	lanes      [3][]queued
	dataN      [3]int
	readers    int
	executing  int
	writerDone [3]bool
}

type queuedKind int

const (
	qData queuedKind = iota
	qPeerClose
	qInject
)

type queued struct {
	kind     queuedKind
	msg      proxy.Message
	reserved int64
	dec      rules.Decision
	code     int
	reason   string
	inj      *rules.Injection
}

var errWriterDone = errors.New("writer stopped")

func newPair(slots int) *lanePair {
	if slots < 1 {
		slots = 1
	}
	return &lanePair{notify: make(chan struct{}), slots: slots}
}

func (p *lanePair) wakeLocked() {
	close(p.notify)
	p.notify = make(chan struct{})
}

func (p *lanePair) push(ctx context.Context, dir proxy.Direction, it queued, slot bool) error {
	idx := int(dir)
	for {
		p.mu.Lock()
		if p.writerDone[idx] {
			p.mu.Unlock()
			return errWriterDone
		}
		if !slot || p.dataN[idx] < p.slots {
			p.lanes[idx] = append(p.lanes[idx], it)
			if slot {
				p.dataN[idx]++
			}
			p.wakeLocked()
			p.mu.Unlock()
			return nil
		}
		ch := p.notify
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

func (p *lanePair) pop(ctx context.Context, dir proxy.Direction) (queued, bool) {
	idx := int(dir)
	for {
		p.mu.Lock()
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return queued{}, false
		}
		if len(p.lanes[idx]) > 0 {
			it := p.lanes[idx][0]
			p.lanes[idx][0] = queued{}
			p.lanes[idx] = p.lanes[idx][1:]
			if it.kind == qData {
				p.dataN[idx]--
			}
			p.executing++
			p.wakeLocked()
			p.mu.Unlock()
			return it, true
		}
		if p.readers >= 2 && p.executing == 0 && p.emptyLocked() {
			p.wakeLocked()
			p.mu.Unlock()
			return queued{}, false
		}
		ch := p.notify
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return queued{}, false
		case <-ch:
		}
	}
}

func (p *lanePair) finish() {
	p.mu.Lock()
	p.executing--
	p.wakeLocked()
	p.mu.Unlock()
}

func (p *lanePair) readerDone() {
	p.mu.Lock()
	p.readers++
	p.wakeLocked()
	p.mu.Unlock()
}

func (p *lanePair) markWriterDone(dir proxy.Direction) {
	p.mu.Lock()
	p.writerDone[int(dir)] = true
	p.wakeLocked()
	p.mu.Unlock()
}

func (p *lanePair) drain(dir proxy.Direction) []queued {
	p.mu.Lock()
	defer p.mu.Unlock()
	idx := int(dir)
	items := p.lanes[idx]
	p.lanes[idx] = nil
	p.dataN[idx] = 0
	p.wakeLocked()
	return items
}

func (p *lanePair) emptyLocked() bool {
	for _, lane := range p.lanes {
		if len(lane) > 0 {
			return false
		}
	}
	return true
}
