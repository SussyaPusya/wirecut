package ws

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"

	"github.com/coder/websocket"

	"github.com/SussyaPusya/wirecut/internal/inspect"
	"github.com/SussyaPusya/wirecut/internal/proxy"
)

// relay copies assembled data messages both ways until both directions finish.
// Each direction reads one message, reserves it, and queues it. The writer
// for that direction sends in queue order. Ping and pong never enter the queue.
func relay(ctx context.Context, client, upstream *websocket.Conn, s *session) {
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		s.pump(ctx, client, upstream, proxy.ClientToUpstream)
	}()
	go func() {
		defer wg.Done()
		s.pump(ctx, upstream, client, proxy.UpstreamToClient)
	}()
	wg.Wait()
}

type session struct {
	srv    *Server
	id     uint64
	route  string
	slots  int
	budget *proxy.Budget
}

func (s *session) pump(ctx context.Context, src, dst *websocket.Conn, dir proxy.Direction) {
	q := proxy.NewQueue(s.slots)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		writeLoop(ctx, src, dst, q.Chan(), s.budget)
	}()
	s.readLoop(ctx, src, q, dir)
	q.Close()
	wg.Wait()
}

func (s *session) readLoop(ctx context.Context, src *websocket.Conn, q *proxy.Queue, dir proxy.Direction) {
	var index uint64
	for {
		typ, payload, err := src.Read(ctx)
		if err != nil {
			if isOversize(err) {
				s.srv.oversize.Add(1)
				s.srv.log.Info("oversize", "stream", s.id, "dir", dir.String())
				_ = q.Send(ctx, proxy.Frame{Close: true, Code: int(websocket.StatusMessageTooBig)})
				return
			}
			code, reason := closeFrom(err)
			_ = q.Send(ctx, proxy.Frame{Close: true, Code: code, Reason: reason})
			return
		}

		buf := make([]byte, len(payload))
		copy(buf, payload)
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
		s.srv.observe(msg, "forward")
		if err := q.Send(ctx, proxy.Frame{Message: msg, Reserved: n}); err != nil {
			s.budget.Release(n)
			return
		}
	}
}

func writeLoop(ctx context.Context, src, dst *websocket.Conn, ch <-chan proxy.Frame, budget *proxy.Budget) {
	defer func() {
		// Unblock the reader, then release anything still queued.
		_ = src.CloseNow()
		for f := range ch {
			if f.Reserved > 0 {
				budget.Release(f.Reserved)
			}
		}
	}()
	for f := range ch {
		if f.Close {
			closeConn(ctx, dst, f.Code, f.Reason)
			return
		}
		err := dst.Write(ctx, messageType(f.Message.WSOpcode), f.Message.Payload)
		if f.Reserved > 0 {
			budget.Release(f.Reserved)
		}
		if err != nil {
			return
		}
	}
}

func closeConn(ctx context.Context, c *websocket.Conn, code int, reason string) {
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

// serveStub accepts a client with nowhere to forward. Data messages are
// counted and dropped. Responses require the rule engine, which is absent.
func (s *Server) serveStub(ctx context.Context, conn *websocket.Conn, id uint64, route string) {
	conn.SetReadLimit(s.MaxMessageBytes)
	var index uint64
	for {
		typ, payload, err := conn.Read(ctx)
		if err != nil {
			if isOversize(err) {
				s.oversize.Add(1)
				s.log.Info("oversize", "stream", id, "dir", proxy.ClientToUpstream.String())
			}
			return
		}
		buf := append([]byte(nil), payload...)
		index++
		msg := proxy.Message{
			StreamID: id,
			Dir:      proxy.ClientToUpstream,
			Index:    index,
			Route:    route,
			Payload:  buf,
			WSOpcode: opcodeOf(typ),
		}
		s.observe(msg, "drop")
		s.log.Info("dropped_no_upstream", "stream", id, "index", index, "bytes", len(buf))
	}
}

func (s *Server) observe(msg proxy.Message, action string) {
	if s.ring != nil {
		s.ring.Add(proxy.Entry{
			StreamID: msg.StreamID,
			Dir:      msg.Dir,
			Index:    msg.Index,
			Route:    msg.Route,
			Bytes:    len(msg.Payload),
			Action:   action,
			Preview:  msg.Payload,
		})
	}
	if !s.Print || s.Stderr == nil {
		return
	}
	line := inspect.Line(msg.StreamID, msg.Dir.String(), msg.Index, msg.Route, len(msg.Payload), "", action, msg.Payload)
	s.outMu.Lock()
	fmt.Fprintln(s.Stderr, line)
	s.outMu.Unlock()
}
