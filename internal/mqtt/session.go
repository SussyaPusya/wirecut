package mqtt

import (
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"time"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/mqtt/packet"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

// errStop ends the writer after it has already closed the session.
var errStop = errors.New("stop")

// link is one side of a splice. Write sends one MQTT control packet.
// Next reads one control packet. TCP reads from the byte stream. WebSocket
// reads one binary message and requires that message to be exactly one packet.
type link interface {
	Write(b []byte) error
	Close() error
	Next(max int, level byte) (packet.Packet, error)
}

// session is one client connection spliced to the broker.
// The reader never sleeps on a rule delay. The writer of that direction does,
// and it keeps draining the control queue while it waits.
type session struct {
	srv    *Server
	id     uint64
	ctx    context.Context
	cancel context.CancelFunc
	client link
	up     link
	lanes  *lanes
	clock  clock.Clock
	engine *rules.Engine
	max    int
	level  byte
	proto  string
	pubN   [3]uint64
	once   sync.Once
}

type lockedConn struct {
	mu sync.Mutex
	c  net.Conn
}

func (c *lockedConn) Write(b []byte) error {
	if c == nil || c.c == nil {
		return net.ErrClosed
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.c.Write(b)
	return err
}

func (c *lockedConn) Read(b []byte) (int, error) {
	if c == nil || c.c == nil {
		return 0, net.ErrClosed
	}
	return c.c.Read(b)
}

func (c *lockedConn) Close() error {
	if c == nil || c.c == nil {
		return net.ErrClosed
	}
	return c.c.Close()
}

func (c *lockedConn) Next(max int, level byte) (packet.Packet, error) {
	return packet.ReadAtLevel(c, max, level)
}

func (s *session) src(dir proxy.Direction) link {
	if dir == proxy.ClientToUpstream {
		return s.client
	}
	return s.up
}

func (s *session) dst(dir proxy.Direction) link {
	if dir == proxy.ClientToUpstream {
		return s.up
	}
	return s.client
}

func other(dir proxy.Direction) proxy.Direction {
	if dir == proxy.ClientToUpstream {
		return proxy.UpstreamToClient
	}
	return proxy.ClientToUpstream
}

func (s *session) run() {
	var wg sync.WaitGroup
	wg.Add(4)
	go func() {
		defer wg.Done()
		s.read(proxy.ClientToUpstream)
	}()
	go func() {
		defer wg.Done()
		s.read(proxy.UpstreamToClient)
	}()
	go func() {
		defer wg.Done()
		s.write(proxy.ClientToUpstream)
	}()
	go func() {
		defer wg.Done()
		s.write(proxy.UpstreamToClient)
	}()
	wg.Wait()
}

func (s *session) stop() {
	s.once.Do(func() {
		s.cancel()
		_ = s.client.Close()
		_ = s.up.Close()
	})
}

// disconnectBoth sends DISCONNECT to the broker first, then the client,
// so a Will stored in the forwarded CONNECT does not fire for an ordinary close.
// MQTT 5 carries reason. MQTT 3.1.1 has no reason code; reason is ignored there.
func (s *session) disconnectBoth(reason byte) {
	disc := packet.EncodeDisconnect()
	if s.level == packet.ProtocolLevel5 {
		disc = packet.EncodeDisconnect5(reason)
	}
	_ = s.up.Write(disc)
	_ = s.client.Write(disc)
}

func (s *session) read(dir proxy.Direction) {
	defer s.lanes.markReader(dir)
	src := s.src(dir)
	for {
		pkt, err := src.Next(s.max, s.level)
		if err != nil {
			if errors.Is(err, packet.ErrOversize) {
				s.srv.oversize.Add(1)
				s.srv.log.Info("oversize", "stream", s.id, "dir", dir.String())
				s.disconnectBoth(packet.ReasonPacketTooLarge)
			} else if errors.Is(err, errTextFrame) {
				s.srv.log.Info("text_frame", "stream", s.id, "dir", dir.String())
				s.disconnectBoth(packet.ReasonNormal)
			} else if !quietRead(err, s.ctx) {
				s.srv.log.Info("malformed_packet", "stream", s.id, "dir", dir.String(), "err", err.Error())
			}
			s.stop()
			return
		}
		if err := s.enqueue(dir, pkt); err != nil {
			s.stop()
			return
		}
	}
}

func quietRead(err error, ctx context.Context) bool {
	if err == nil || errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || errors.Is(err, context.Canceled) {
		return true
	}
	return ctx.Err() != nil
}

func (s *session) enqueue(dir proxy.Direction, pkt packet.Packet) error {
	ctx := s.ctx
	n := int64(len(pkt.Raw))
	if pkt.Type != packet.TypePublish || pkt.Publish == nil {
		if err := s.srv.budget.Reserve(ctx, n); err != nil {
			return err
		}
		if err := s.lanes.pushControl(ctx, dir, pkt.Raw, n); err != nil {
			s.srv.budget.Release(n)
			return err
		}
		return nil
	}
	pub := pkt.Publish
	if pub.Dup && pub.QoS > 0 && s.lanes.packetBusy(dir, pub.PacketID) {
		return nil
	}
	if err := s.srv.budget.Reserve(ctx, n); err != nil {
		return err
	}
	s.pubN[dir]++
	qos := pub.QoS
	retain := pub.Retain
	msg := proxy.Message{
		StreamID: s.id,
		Dir:      dir,
		Index:    s.pubN[dir],
		Route:    pub.Topic,
		Payload:  pub.Payload,
	}
	var dec rules.Decision
	if s.engine != nil {
		dec = s.engine.Decide(rules.Input{
			Protocol: s.proto,
			Msg:      msg,
			Topic:    pub.Topic,
			QoS:      &qos,
			Retain:   &retain,
		})
	}
	if qos == 2 && mutates(dec) {
		s.srv.skipped.Add(1)
		s.srv.log.Info("skipped_qos2", "stream", s.id, "rule", dec.Rule, "topic", pub.Topic)
		dec = rules.Decision{Matched: true, Rule: dec.Rule, Kind: rules.KindForward}
	}
	it := item{
		kind:     itemPublish,
		raw:      pkt.Raw,
		msg:      msg,
		topic:    pub.Topic,
		payload:  append([]byte(nil), pub.Payload...),
		qos:      pub.QoS,
		retain:   pub.Retain,
		dup:      pub.Dup,
		packetID: pub.PacketID,
		props:    append([]byte(nil), pub.Props...),
		dec:      dec,
		reserved: n,
	}
	if err := s.lanes.pushPublish(ctx, dir, it); err != nil {
		s.srv.budget.Release(n)
		if errors.Is(err, errSuppressed) {
			return nil
		}
		return err
	}
	return nil
}

func mutates(d rules.Decision) bool {
	if !d.Matched {
		return false
	}
	if d.Delay > 0 || d.Inject != nil {
		return true
	}
	return d.Kind != rules.KindForward
}

func (s *session) write(dir proxy.Direction) {
	defer s.lanes.markWriter(dir)
	defer func() {
		for _, it := range s.lanes.drain(dir) {
			s.srv.budget.Release(it.reserved)
		}
	}()
	for {
		if s.ctx.Err() != nil {
			return
		}
		kind, ctrl, pub, wait := s.lanes.next(dir)
		switch kind {
		case nextControl:
			err := s.dst(dir).Write(ctrl.raw)
			s.srv.budget.Release(ctrl.reserved)
			if err != nil {
				s.stop()
				return
			}
		case nextDelay:
			if err := s.waitDelay(dir, pub.dec.Delay); err != nil {
				s.stop()
				return
			}
			s.lanes.clearDelay(dir)
		case nextPublish:
			err := s.exec(dir, pub)
			s.srv.budget.Release(pub.reserved)
			if err != nil {
				if !errors.Is(err, errStop) {
					s.stop()
				}
				return
			}
		case nextIdle:
			return
		default:
			select {
			case <-s.ctx.Done():
				return
			case <-wait:
			}
		}
	}
}

// waitDelay sleeps on the direction writer and still writes control packets.
// The clock runs beside the writer so a PING can leave before the timer fires.
func (s *session) waitDelay(dir proxy.Direction, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	sleepCtx, cancel := context.WithCancel(s.ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- s.clock.Sleep(sleepCtx, d)
	}()
	for {
		ctrl, wait, ok := s.lanes.popControl(dir)
		if ok {
			err := s.dst(dir).Write(ctrl.raw)
			s.srv.budget.Release(ctrl.reserved)
			if err != nil {
				return err
			}
			continue
		}
		select {
		case err := <-done:
			return err
		case <-wait:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}
}

func (s *session) exec(dir proxy.Direction, it item) error {
	if it.kind == itemInject {
		s.srv.observe(it.msg, it.inj.Rule, "inject", it.topic, 0)
		return s.dst(dir).Write(it.raw)
	}
	dec := it.dec
	if dec.RewriteFailed {
		s.srv.log.Info("rewrite_error", "rule", dec.Rule, "err", dec.RewriteErr)
	}
	switch {
	case dec.Matched && dec.Kind == rules.KindDrop:
		s.srv.observe(it.msg, dec.Rule, "drop", it.topic, it.qos)
		if it.qos == 1 {
			if err := s.sendPUBACK(dir, it.packetID); err != nil {
				return err
			}
		}
		return s.deliverInject(dir, dec.Inject)
	case dec.Matched && dec.Kind == rules.KindClose:
		s.srv.observe(it.msg, dec.Rule, "close", it.topic, it.qos)
		if err := s.writeInjectNow(dec.Inject); err != nil {
			return err
		}
		s.disconnectBoth(byte(dec.CloseCode))
		s.stop()
		return errStop
	case dec.Matched && dec.Kind == rules.KindDuplicate:
		if it.qos != 0 {
			s.srv.log.Info("duplicate_skipped", "stream", s.id, "qos", it.qos, "rule", dec.Rule)
			s.srv.observe(it.msg, dec.Rule, "forward", it.topic, it.qos)
			if err := s.dst(dir).Write(it.raw); err != nil {
				return err
			}
			return s.deliverInject(dir, dec.Inject)
		}
		s.srv.observe(it.msg, dec.Rule, "duplicate", it.topic, it.qos)
		if err := s.dst(dir).Write(it.raw); err != nil {
			return err
		}
		if err := s.dst(dir).Write(it.raw); err != nil {
			return err
		}
		return s.deliverInject(dir, dec.Inject)
	case dec.Matched && dec.Kind == rules.KindRewrite:
		raw := it.raw
		if !dec.RewriteFailed {
			encoded, err := packet.EncodePublish(packet.Publish{
				Dup:      it.dup,
				QoS:      it.qos,
				Retain:   it.retain,
				Topic:    it.topic,
				PacketID: it.packetID,
				Payload:  dec.Payload,
				Props:    it.props,
			})
			if err != nil {
				s.srv.log.Info("rewrite_error", "rule", dec.Rule, "err", err.Error())
			} else {
				raw = encoded
				it.msg.Payload = dec.Payload
			}
		}
		s.srv.observe(it.msg, dec.Rule, "rewrite", it.topic, it.qos)
		if err := s.dst(dir).Write(raw); err != nil {
			return err
		}
		return s.deliverInject(dir, dec.Inject)
	default:
		rule := ""
		if dec.Matched {
			rule = dec.Rule
		}
		s.srv.observe(it.msg, rule, "forward", it.topic, it.qos)
		if err := s.dst(dir).Write(it.raw); err != nil {
			return err
		}
		return s.deliverInject(dir, dec.Inject)
	}
}

func (s *session) sendPUBACK(dir proxy.Direction, id uint16) error {
	raw := packet.EncodePUBACK(id)
	n := int64(len(raw))
	if err := s.srv.budget.Reserve(s.ctx, n); err != nil {
		return err
	}
	if err := s.lanes.pushControl(s.ctx, other(dir), raw, n); err != nil {
		s.srv.budget.Release(n)
		return err
	}
	return nil
}

func (s *session) deliverInject(dir proxy.Direction, inj *rules.Injection) error {
	if inj == nil {
		return nil
	}
	raw, err := s.encodeQoS0(inj.Topic, inj.Payload)
	if err != nil {
		s.srv.log.Info("inject_error", "rule", inj.Rule, "err", err.Error())
		return nil
	}
	if inj.Dir == dir {
		msg := proxy.Message{
			StreamID: s.id,
			Dir:      inj.Dir,
			Route:    inj.Topic,
			Payload:  inj.Payload,
		}
		s.srv.observe(msg, inj.Rule, "inject", inj.Topic, 0)
		return s.dst(dir).Write(raw)
	}
	n := int64(len(raw))
	if err := s.srv.budget.Reserve(s.ctx, n); err != nil {
		return err
	}
	it := item{
		kind:     itemInject,
		raw:      raw,
		reserved: n,
		inj:      inj,
		topic:    inj.Topic,
		payload:  inj.Payload,
		msg: proxy.Message{
			StreamID: s.id,
			Dir:      inj.Dir,
			Route:    inj.Topic,
			Payload:  inj.Payload,
		},
	}
	if err := s.lanes.pushPublish(s.ctx, inj.Dir, it); err != nil {
		s.srv.budget.Release(n)
		return err
	}
	return nil
}

// writeInjectNow delivers an inject on close, before either DISCONNECT.
func (s *session) writeInjectNow(inj *rules.Injection) error {
	if inj == nil {
		return nil
	}
	raw, err := s.encodeQoS0(inj.Topic, inj.Payload)
	if err != nil {
		s.srv.log.Info("inject_error", "rule", inj.Rule, "err", err.Error())
		return nil
	}
	msg := proxy.Message{
		StreamID: s.id,
		Dir:      inj.Dir,
		Route:    inj.Topic,
		Payload:  inj.Payload,
	}
	s.srv.observe(msg, inj.Rule, "inject", inj.Topic, 0)
	return s.dst(inj.Dir).Write(raw)
}

// encodeQoS0 builds an injected PUBLISH. MQTT 5 needs an empty property block
// so the peer does not treat the payload as properties.
func (s *session) encodeQoS0(topic string, payload []byte) ([]byte, error) {
	p := packet.Publish{Topic: topic, Payload: payload}
	if s.level == packet.ProtocolLevel5 {
		p.Props = []byte{0x00}
	}
	return packet.EncodePublish(p)
}
