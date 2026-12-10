package grpcproxy

import (
	"context"
	"errors"
	"sync"

	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

// lanePair is the ordered queue for both directions of one RPC.
// Data messages occupy a slot. Injected messages and the client half-close
// do not, so a full data queue can still accept them. The writer sleeps on
// the head after popping it, so a later message in that direction cannot pass.
type lanePair struct {
	mu         sync.Mutex
	notify     chan struct{}
	slots      int
	lanes      [3][]item
	dataN      [3]int
	readers    int
	executing  int
	writerDone [3]bool
}

type itemKind int

const (
	itemData itemKind = iota
	itemHalf
	itemInject
	itemFail
)

type item struct {
	kind     itemKind
	msg      proxy.Message
	reserved int64
	dec      rules.Decision
	inj      *rules.Injection
	err      error
	// unimpl ends a stub call after this first client message.
	// No rule sent a response or a grpc status.
	unimpl bool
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

func (p *lanePair) push(ctx context.Context, dir proxy.Direction, it item, slot bool) error {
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

func (p *lanePair) pop(ctx context.Context, dir proxy.Direction) (item, bool) {
	idx := int(dir)
	for {
		p.mu.Lock()
		if err := ctx.Err(); err != nil {
			p.mu.Unlock()
			return item{}, false
		}
		if len(p.lanes[idx]) > 0 {
			it := p.lanes[idx][0]
			p.lanes[idx][0] = item{}
			p.lanes[idx] = p.lanes[idx][1:]
			if it.kind == itemData {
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
			return item{}, false
		}
		ch := p.notify
		p.mu.Unlock()
		select {
		case <-ctx.Done():
			return item{}, false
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

func (p *lanePair) drain(dir proxy.Direction) []item {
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
