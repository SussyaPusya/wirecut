package mqtt

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"

	"github.com/coder/websocket"

	"github.com/SussyaPusya/wirecut/internal/mqtt/packet"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/ws"
)

var (
	errTextFrame   = errors.New("text frame")
	errMultiPacket = errors.New("binary message holds more than one mqtt packet")
)

// serveWebSocket listens with the WebSocket relay and splices MQTT inside it.
// Each binary message is one control packet. That packet uses the existing splice.
func (s *Server) serveWebSocket(ctx context.Context) (Result, error) {
	wsRes, err := (&ws.Server{
		Listen:          s.Listen,
		Upstream:        s.Upstream,
		UpstreamPath:    s.UpstreamPath,
		MaxMessageBytes: s.MaxMessageBytes,
		QueueSlots:      s.QueueSlots,
		MaxBufferBytes:  s.MaxBufferBytes,
		MaxStreams:      s.MaxStreams,
		InspectSlots:    s.InspectSlots,
		Inspect:         s.ring,
		Grace:           s.Grace,
		Logger:          s.log,
		Stdout:          s.Stdout,
		Stderr:          s.Stderr,
		Clock:           s.clock(),
		TLS:             s.TLS,
		UpstreamTLS:     s.UpstreamTLS,
		After: func(pairCtx context.Context, client, upstream *websocket.Conn, id uint64, route string) {
			s.spliceWebSocket(pairCtx, client, upstream, id, route)
		},
	}).Serve(ctx)
	res := Result{
		Oversize:    s.oversize.Load(),
		SkippedQoS2: s.skipped.Load(),
		BufferBytes: s.budget.Used(),
		Started:     wsRes.Started,
	}
	if s.Engine != nil {
		res.Counts = s.Engine.Counts()
	}
	if wsRes.Started {
		s.logExit()
	}
	return res, err
}

func (s *Server) spliceWebSocket(ctx context.Context, client, upstream *websocket.Conn, id uint64, route string) {
	sessCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cLink := newWSLink(sessCtx, client)
	uLink := newWSLink(sessCtx, upstream)
	max := packetLimit(s.MaxMessageBytes)
	pkt, err := cLink.Next(max, packet.ProtocolLevel311)
	if err != nil {
		s.rejectFrame(sessCtx, id, cLink, err)
		return
	}
	if pkt.Type != packet.TypeConnect || pkt.Connect == nil {
		s.log.Info("expected_connect", "stream", id, "type", pkt.Type)
		_ = cLink.Close()
		return
	}
	level := pkt.Connect.ProtocolLevel
	if pkt.Connect.ProtocolName != packet.ProtocolName311 || (level != packet.ProtocolLevel311 && level != packet.ProtocolLevel5) {
		s.log.Info("unsupported_version", "stream", id, "protocol", pkt.Connect.ProtocolName, "level", level)
		_ = cLink.Close()
		return
	}
	if err := uLink.Write(pkt.Raw); err != nil {
		s.log.Info("upstream_unavailable", "upstream", s.Upstream, "err", err.Error())
		return
	}

	s.ring.Open(id, s.protocolName(), route)
	sess := &session{
		srv:    s,
		id:     id,
		ctx:    sessCtx,
		cancel: cancel,
		client: cLink,
		up:     uLink,
		lanes:  newLanes(s.QueueSlots),
		clock:  s.clock(),
		engine: s.Engine,
		max:    max,
		level:  level,
		proto:  s.protocolName(),
	}
	sess.run()
}

func (s *Server) rejectFrame(ctx context.Context, id uint64, side *wsLink, err error) {
	switch {
	case errors.Is(err, packet.ErrOversize):
		s.oversize.Add(1)
		s.log.Info("oversize", "stream", id, "dir", proxy.ClientToUpstream.String())
		// A frame over the read limit is already closed with 1009 by the
		// WebSocket library. Closing again would race that handshake.
		// A declared MQTT size over the limit still needs a close from us.
		if side.statusCode() == 0 {
			return
		}
	case errors.Is(err, errTextFrame):
		s.log.Info("text_frame", "stream", id, "dir", proxy.ClientToUpstream.String())
	case !quietRead(err, ctx):
		s.log.Info("malformed_packet", "stream", id, "err", err.Error())
	default:
		return
	}
	_ = side.Close()
}

// onePacket parses a single WebSocket payload as one MQTT control packet.
// Leftover bytes mean the message carried more than one packet.
func onePacket(payload []byte, max int, level byte) (packet.Packet, error) {
	if len(payload) == 0 {
		return packet.Packet{}, packet.ErrMalformed
	}
	if max > 0 && len(payload) > max {
		return packet.Packet{}, packet.ErrOversize
	}
	r := bytes.NewReader(payload)
	pkt, err := packet.ReadAtLevel(r, max, level)
	if err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return packet.Packet{}, packet.ErrMalformed
		}
		return packet.Packet{}, err
	}
	if r.Len() != 0 {
		return packet.Packet{}, errMultiPacket
	}
	return pkt, nil
}

// wsLink is one WebSocket connection seen as an MQTT packet pipe.
// Write sends one binary message. Next reads one message and requires it
// to be exactly one control packet. A text frame is rejected.
type wsLink struct {
	ctx    context.Context
	conn   *websocket.Conn
	mu     sync.Mutex
	closed bool
	status int
}

func newWSLink(ctx context.Context, conn *websocket.Conn) *wsLink {
	return &wsLink{ctx: ctx, conn: conn}
}

func (w *wsLink) setStatus(code websocket.StatusCode) {
	w.mu.Lock()
	if w.status == 0 {
		w.status = int(code)
	}
	w.mu.Unlock()
}

func (w *wsLink) statusCode() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.status
}

func (w *wsLink) Write(b []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return net.ErrClosed
	}
	return w.conn.Write(w.ctx, websocket.MessageBinary, b)
}

func (w *wsLink) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	status := w.status
	w.mu.Unlock()
	if status != 0 {
		return w.conn.Close(websocket.StatusCode(status), "")
	}
	return w.conn.CloseNow()
}

func (w *wsLink) Next(max int, level byte) (packet.Packet, error) {
	typ, payload, err := w.conn.Read(w.ctx)
	if err != nil {
		if errors.Is(err, websocket.ErrMessageTooBig) || websocket.CloseStatus(err) == websocket.StatusMessageTooBig {
			return packet.Packet{}, packet.ErrOversize
		}
		if w.ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, net.ErrClosed) || errors.Is(err, io.EOF) || websocket.CloseStatus(err) != -1 {
			return packet.Packet{}, io.EOF
		}
		return packet.Packet{}, err
	}
	if typ != websocket.MessageBinary {
		w.setStatus(websocket.StatusUnsupportedData)
		return packet.Packet{}, errTextFrame
	}
	pkt, err := onePacket(payload, max, level)
	if errors.Is(err, packet.ErrOversize) {
		w.setStatus(websocket.StatusMessageTooBig)
	} else if err != nil {
		w.setStatus(websocket.StatusProtocolError)
	}
	return pkt, err
}
