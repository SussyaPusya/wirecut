package ws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"

	"github.com/coder/websocket"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/inspect"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

var errStop = errors.New("stop direction")

// relay copies assembled data messages both ways until both directions finish.
// Each direction reads one message, reserves it, and queues it. The writer
// sends in queue order. delay sleeps on the head of that queue, so a later
// message in the same direction cannot pass it. Ping and pong never enter the queue.
// A nil upstream is stub mode: an unmatched client message is dropped, and only
// inject or close can answer.
func relay(ctx context.Context, client, upstream *websocket.Conn, srv *Server, id uint64, route string) {
	srv.ring.Open(id, "websocket", route)
	if client != nil {
		client.SetReadLimit(srv.MaxMessageBytes)
	}
	if upstream != nil {
		upstream.SetReadLimit(srv.MaxMessageBytes)
	}
	clk := srv.Clock
	if clk == nil {
		clk = clock.Real{}
	}
	s := &session{
		srv:      srv,
		id:       id,
		route:    route,
		budget:   srv.budget,
		pair:     newPair(srv.QueueSlots),
		client:   client,
		upstream: upstream,
		clock:    clk,
		engine:   srv.Engine,
	}
	var writers sync.WaitGroup
	writers.Add(2)
	go func() {
		defer writers.Done()
		s.write(ctx, proxy.ClientToUpstream)
	}()
	go func() {
		defer writers.Done()
		s.write(ctx, proxy.UpstreamToClient)
	}()

	var readers sync.WaitGroup
	if upstream == nil {
		s.pair.readerDone()
	} else {
		readers.Add(1)
		go func() {
			defer readers.Done()
			s.read(ctx, upstream, proxy.UpstreamToClient)
		}()
	}
	readers.Add(1)
	go func() {
		defer readers.Done()
		s.read(ctx, client, proxy.ClientToUpstream)
	}()
	readers.Wait()
	writers.Wait()
}

type session struct {
	srv      *Server
	id       uint64
	route    string
	budget   *proxy.Budget
	pair     *lanePair
	client   *websocket.Conn
	upstream *websocket.Conn
	clock    clock.Clock
	engine   *rules.Engine

	clientOnce   sync.Once
	upOnce       sync.Once
	clientClosed atomic.Bool
	upClosed     atomic.Bool
}

func (s *session) read(ctx context.Context, src *websocket.Conn, dir proxy.Direction) {
	defer s.pair.readerDone()
	if src == nil {
		return
	}
	var index uint64
	for {
		typ, payload, err := src.Read(ctx)
		if err != nil {
			if isOversize(err) {
				s.srv.oversize.Add(1)
				s.srv.log.Info("oversize", "stream", s.id, "dir", dir.String())
				_ = s.pair.push(ctx, dir, queued{kind: qPeerClose, code: int(websocket.StatusMessageTooBig)}, false)
				return
			}
			code, reason := closeFrom(err)
			_ = s.pair.push(ctx, dir, queued{kind: qPeerClose, code: code, reason: reason}, false)
			return
		}
		buf := append([]byte(nil), payload...)
		n := int64(len(buf))
		if err := s.budget.Reserve(ctx, n); err != nil {
			return
		}
		index++
		msg := proxy.Message{
			StreamID: s.id,
			Dir:      dir,
			Index:    index,
			Route:    s.route,
			Payload:  buf,
			WSOpcode: opcodeOf(typ),
		}
		it := queued{kind: qData, msg: msg, reserved: n, dec: s.decide(msg)}
		if err := s.pair.push(ctx, dir, it, true); err != nil {
			s.budget.Release(n)
			return
		}
	}
}

func (s *session) decide(msg proxy.Message) rules.Decision {
	if s.engine == nil {
		return rules.Decision{}
	}
	return s.engine.Decide(rules.Input{Protocol: "websocket", Msg: msg})
}

func (s *session) write(ctx context.Context, dir proxy.Direction) {
	src := s.source(dir)
	defer func() {
		if src != nil && !s.wasClosed(src) {
			_ = src.CloseNow()
		}
		for _, it := range s.pair.drain(dir) {
			if it.reserved > 0 {
				s.budget.Release(it.reserved)
			}
		}
		s.pair.markWriterDone(dir)
	}()
	for {
		it, ok := s.pair.pop(ctx, dir)
		if !ok {
			return
		}
		stop := false
		func() {
			defer s.pair.finish()
			if err := s.exec(ctx, dir, it); err != nil {
				stop = true
			}
			if it.reserved > 0 {
				s.budget.Release(it.reserved)
			}
		}()
		if stop {
			return
		}
	}
}

func (s *session) exec(ctx context.Context, dir proxy.Direction, it queued) error {
	switch it.kind {
	case qPeerClose:
		if dst := s.forwardConn(dir); dst != nil {
			s.closeOnce(ctx, dst, it.code, it.reason)
		}
		return errStop
	case qInject:
		return s.writeInject(ctx, it.inj)
	default:
		return s.execData(ctx, dir, it)
	}
}

func (s *session) execData(ctx context.Context, dir proxy.Direction, it queued) error {
	d := it.dec
	if d.Delay > 0 {
		if err := s.clock.Sleep(ctx, d.Delay); err != nil {
			return err
		}
	}
	if d.RewriteFailed {
		s.srv.log.Info("rewrite_error", "rule", d.Rule, "err", d.RewriteErr)
	}
	if err := s.applyPrimary(ctx, s.forwardConn(dir), it); err != nil {
		return err
	}
	closing := d.Matched && (d.Kind == rules.KindClose || d.Kind == rules.KindStatus)
	if err := s.deliverInject(ctx, dir, d.Inject, closing); err != nil {
		return err
	}
	if !closing {
		return nil
	}
	code, reason := d.CloseCode, d.CloseReason
	if d.Kind == rules.KindStatus {
		code = int(websocket.StatusInternalError)
		reason = d.StatusText
	}
	s.closeOnce(ctx, s.closeTarget(dir), code, reason)
	return errStop
}

func (s *session) applyPrimary(ctx context.Context, dst *websocket.Conn, it queued) error {
	d := it.dec
	msg := it.msg
	switch {
	case d.Matched && d.Kind == rules.KindDrop:
		s.srv.observe(msg, d.Rule, "drop")
		return nil
	case d.Matched && d.Kind == rules.KindClose:
		s.srv.observe(msg, d.Rule, "close")
		return nil
	case d.Matched && d.Kind == rules.KindStatus:
		s.srv.observe(msg, d.Rule, "grpc_status")
		return nil
	}

	payload := msg.Payload
	action := "forward"
	rule := ""
	times := 1
	if d.Matched {
		rule = d.Rule
		switch d.Kind {
		case rules.KindRewrite:
			action = "rewrite"
			if !d.RewriteFailed {
				payload = d.Payload
				msg.Payload = payload
			}
		case rules.KindDuplicate:
			action = "duplicate"
			times = 2
		}
	}
	if dst == nil {
		if !d.Matched {
			action = "drop"
		}
		s.srv.observe(msg, rule, action)
		s.srv.log.Info("dropped_no_upstream", "stream", msg.StreamID, "index", msg.Index, "bytes", len(it.msg.Payload))
		return nil
	}
	s.srv.observe(msg, rule, action)
	op := messageType(it.msg.WSOpcode)
	for i := 0; i < times; i++ {
		if err := dst.Write(ctx, op, payload); err != nil {
			return err
		}
	}
	return nil
}

func (s *session) deliverInject(ctx context.Context, dir proxy.Direction, inj *rules.Injection, closing bool) error {
	if inj == nil {
		return nil
	}
	syncWrite := inj.Dir == dir
	if closing {
		target := s.closeTarget(dir)
		dest := s.forwardConn(inj.Dir)
		if dest == nil || dest == target {
			syncWrite = true
		}
	}
	if syncWrite {
		return s.writeInject(ctx, inj)
	}
	return s.pair.push(ctx, inj.Dir, queued{kind: qInject, inj: inj}, false)
}

func (s *session) writeInject(ctx context.Context, inj *rules.Injection) error {
	if inj == nil {
		return nil
	}
	msg := proxy.Message{
		StreamID: s.id,
		Dir:      inj.Dir,
		Route:    s.route,
		Payload:  inj.Payload,
		WSOpcode: inj.Opcode,
	}
	dst := s.forwardConn(inj.Dir)
	s.srv.observe(msg, inj.Rule, "inject")
	if dst == nil {
		s.srv.log.Info("dropped_no_upstream", "stream", s.id, "bytes", len(inj.Payload))
		return nil
	}
	return dst.Write(ctx, messageType(inj.Opcode), inj.Payload)
}

func (s *session) forwardConn(dir proxy.Direction) *websocket.Conn {
	if dir == proxy.ClientToUpstream {
		return s.upstream
	}
	return s.client
}

func (s *session) source(dir proxy.Direction) *websocket.Conn {
	if dir == proxy.ClientToUpstream {
		return s.client
	}
	return s.upstream
}

func (s *session) closeTarget(dir proxy.Direction) *websocket.Conn {
	if c := s.forwardConn(dir); c != nil {
		return c
	}
	return s.client
}

func (s *session) wasClosed(c *websocket.Conn) bool {
	if c == s.client {
		return s.clientClosed.Load()
	}
	if c == s.upstream {
		return s.upClosed.Load()
	}
	return false
}

func (s *session) closeOnce(ctx context.Context, c *websocket.Conn, code int, reason string) {
	if c == nil {
		return
	}
	var once *sync.Once
	var flag *atomic.Bool
	switch c {
	case s.client:
		once = &s.clientOnce
		flag = &s.clientClosed
	case s.upstream:
		once = &s.upOnce
		flag = &s.upClosed
	default:
		closeConn(ctx, c, code, reason)
		return
	}
	once.Do(func() {
		flag.Store(true)
		closeConn(ctx, c, code, reason)
	})
}

func closeConn(ctx context.Context, c *websocket.Conn, code int, reason string) {
	if c == nil {
		return
	}
	if code == 0 {
		code = int(websocket.StatusNormalClosure)
	}
	done := make(chan struct{})
	go func() {
		_ = c.Close(websocket.StatusCode(code), reason)
		close(done)
	}()
	select {
	case <-done:
	case <-ctx.Done():
		_ = c.CloseNow()
		<-done
	}
}

func opcodeOf(typ websocket.MessageType) byte {
	switch typ {
	case websocket.MessageBinary:
		return proxy.OpcodeBinary
	default:
		return proxy.OpcodeText
	}
}

func messageType(op byte) websocket.MessageType {
	if op == proxy.OpcodeBinary {
		return websocket.MessageBinary
	}
	return websocket.MessageText
}

func isOversize(err error) bool {
	return errors.Is(err, websocket.ErrMessageTooBig) || websocket.CloseStatus(err) == websocket.StatusMessageTooBig
}

func closeFrom(err error) (int, string) {
	var ce websocket.CloseError
	if errors.As(err, &ce) {
		switch ce.Code {
		case websocket.StatusNoStatusRcvd, websocket.StatusAbnormalClosure, websocket.StatusTLSHandshake, 0:
			return int(websocket.StatusNormalClosure), ""
		default:
			return int(ce.Code), ce.Reason
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) {
		return int(websocket.StatusGoingAway), ""
	}
	return int(websocket.StatusInternalError), ""
}

func (s *Server) observe(msg proxy.Message, rule, action string) {
	preview, decodeError := inspect.BodyPreview(msg.Payload)
	if s.ring != nil {
		s.ring.Add(proxy.Entry{
			StreamID:    msg.StreamID,
			Protocol:    "websocket",
			Dir:         msg.Dir,
			Index:       msg.Index,
			Route:       msg.Route,
			Bytes:       len(msg.Payload),
			Rule:        rule,
			Action:      action,
			Preview:     preview,
			DecodeError: decodeError,
		})
	}
	if !s.Print || s.Stderr == nil {
		return
	}
	line := inspect.LineDecoded(msg.StreamID, msg.Dir.String(), msg.Index, msg.Route, len(msg.Payload), rule, action, preview, decodeError, "websocket")
	s.outMu.Lock()
	fmt.Fprintln(s.Stderr, line)
	s.outMu.Unlock()
}
