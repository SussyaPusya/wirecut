package mqtt

import (
	"context"
	"errors"
	"sync"

	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

// controlQueueSlots is the bypass queue for PING and QoS acknowledgements.
// Those packets must not wait behind a delayed PUBLISH.
const controlQueueSlots = 16

type itemKind int

const (
	itemPublish itemKind = iota
	itemInject
)

type item struct {
	kind     itemKind
	raw      []byte
	msg      proxy.Message
	topic    string
	payload  []byte
	qos      byte
	retain   bool
	dup      bool
	packetID uint16
	props    []byte
	dec      rules.Decision
	reserved int64
	inj      *rules.Injection
}

type controlPkt struct {
	raw      []byte
	reserved int64
}

type dirLane struct {
	publish    []item
	control    []controlPkt
	dataN      int
	inflight   map[uint16]int
	readerDone bool
	writerDone bool
}

// lanes is the per-direction publish queue plus the control bypass.
// One reader per direction may push. One writer per direction may pop.
type lanes struct {
	mu     sync.Mutex
	notify chan struct{}
	slots  int
	lane   [3]dirLane
}

var (
	errSuppressed = errors.New("duplicate publish suppressed")
	errWriterDone = errors.New("writer stopped")
)

const (
	nextWait = iota
	nextControl
	nextDelay
	nextPublish
	nextIdle
)

func newLanes(slots int) *lanes {
	if slots < 1 {
		slots = 1
	}
	return &lanes{notify: make(chan struct{}), slots: slots}
}

func (p *lanes) wakeLocked() {
	close(p.notify)
	p.notify = make(chan struct{})
}

func (p *lanes) packetBusy(dir proxy.Direction, id uint16) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.lane[int(dir)].inflight[id] > 0
}

func (p *lanes) pushControl(ctx context.Context, dir proxy.Direction, raw []byte, reserved int64) error {
	idx := int(dir)
	for {
		p.mu.Lock()
		ln := &p.lane[idx]
		if ln.writerDone {
			p.mu.Unlock()
			return errWriterDone
		}
		if len(ln.control) < controlQueueSlots {
			ln.control = append(ln.control, controlPkt{raw: append([]byte(nil), raw...), reserved: reserved})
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

func (p *lanes) pushPublish(ctx context.Context, dir proxy.Direction, it item) error {
	idx := int(dir)
	for {
		p.mu.Lock()
		ln := &p.lane[idx]
		if ln.writerDone {
			p.mu.Unlock()
			return errWriterDone
		}
		if it.kind == itemPublish && it.dup && it.qos > 0 && ln.inflight[it.packetID] > 0 {
			p.mu.Unlock()
			return errSuppressed
		}
		if ln.dataN < p.slots {
			if it.kind == itemPublish && it.qos > 0 {
				if ln.inflight == nil {
					ln.inflight = map[uint16]int{}
				}
				ln.inflight[it.packetID]++
			}
			ln.publish = append(ln.publish, it)
			ln.dataN++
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

// popControl takes one bypass packet, or returns the channel to wait on.
func (p *lanes) popControl(dir proxy.Direction) (controlPkt, <-chan struct{}, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ln := &p.lane[int(dir)]
	if len(ln.control) > 0 {
		c := ln.control[0]
		ln.control[0] = controlPkt{}
		ln.control = ln.control[1:]
		p.wakeLocked()
		return c, nil, true
	}
	return controlPkt{}, p.notify, false
}

// next is the writer's view of one direction.
// A delayed PUBLISH stays at the head. Control packets are taken first.
func (p *lanes) next(dir proxy.Direction) (int, controlPkt, item, <-chan struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ln := &p.lane[int(dir)]
	if len(ln.control) > 0 {
		c := ln.control[0]
		ln.control[0] = controlPkt{}
		ln.control = ln.control[1:]
		p.wakeLocked()
		return nextControl, c, item{}, nil
	}
	if len(ln.publish) > 0 {
		if ln.publish[0].dec.Delay > 0 {
			return nextDelay, controlPkt{}, ln.publish[0], nil
		}
		it := ln.publish[0]
		ln.publish[0] = item{}
		ln.publish = ln.publish[1:]
		ln.dataN--
		if it.kind == itemPublish && it.qos > 0 {
			ln.inflight[it.packetID]--
			if ln.inflight[it.packetID] <= 0 {
				delete(ln.inflight, it.packetID)
			}
		}
		p.wakeLocked()
		return nextPublish, controlPkt{}, it, nil
	}
	if ln.readerDone {
		return nextIdle, controlPkt{}, item{}, nil
	}
	return nextWait, controlPkt{}, item{}, p.notify
}

func (p *lanes) clearDelay(dir proxy.Direction) {
	p.mu.Lock()
	defer p.mu.Unlock()
	ln := &p.lane[int(dir)]
	if len(ln.publish) > 0 {
		ln.publish[0].dec.Delay = 0
	}
	p.wakeLocked()
}

func (p *lanes) markReader(dir proxy.Direction) {
	p.mu.Lock()
	p.lane[int(dir)].readerDone = true
	p.wakeLocked()
	p.mu.Unlock()
}

func (p *lanes) markWriter(dir proxy.Direction) {
	p.mu.Lock()
	p.lane[int(dir)].writerDone = true
	p.wakeLocked()
	p.mu.Unlock()
}

func (p *lanes) drain(dir proxy.Direction) []item {
	p.mu.Lock()
	defer p.mu.Unlock()
	ln := &p.lane[int(dir)]
	out := append([]item(nil), ln.publish...)
	for _, c := range ln.control {
		out = append(out, item{reserved: c.reserved})
	}
	ln.publish = nil
	ln.control = nil
	ln.dataN = 0
	ln.inflight = nil
	p.wakeLocked()
	return out
}
