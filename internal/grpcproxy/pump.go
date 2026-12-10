package grpcproxy

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/SussyaPusya/wirecut/internal/clock"
	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

var errStop = errors.New("stop direction")

// call is one RPC. Both directions share the rule engine and the buffer budget.
// Reading stops at a grpc_status match, so later messages on that direction
// are not pulled off the wire. The HTTP/2 connection stays up for other RPCs.
type call struct {
	srv    *Server
	id     uint64
	route  string
	down   grpc.ServerStream
	up     grpc.ClientStream
	ctx    context.Context
	cancel context.CancelFunc
	pair   *lanePair
	clock  clock.Clock
	engine *rules.Engine
	stub   bool
	reqEnc string
	upEnc  *compressBox

	allowProto bool
	reqDesc    protoreflect.MessageDescriptor
	respDesc   protoreflect.MessageDescriptor

	mu         sync.Mutex
	hasStatus  bool
	status     error
	trailersOK atomic.Bool

	headerOnce  sync.Once
	headerErr   error
	headerMD    metadata.MD
	headerReady bool
	sendMu      sync.Mutex
}

func (c *call) pump() error {
	var writers sync.WaitGroup
	writers.Add(2)
	go func() {
		defer writers.Done()
		c.write(proxy.ClientToUpstream)
	}()
	go func() {
		defer writers.Done()
		c.write(proxy.UpstreamToClient)
	}()

	var readers sync.WaitGroup
	if c.stub {
		c.pair.readerDone()
	} else {
		readers.Add(1)
		go func() {
			defer readers.Done()
			c.readUpstream()
		}()
	}
	readers.Add(1)
	go func() {
		defer readers.Done()
		c.readClient()
	}()
	readers.Wait()
	writers.Wait()
	return c.result()
}

func (c *call) readClient() {
	defer c.pair.readerDone()
	var index uint64
	for {
		msg, err := c.recv(c.down)
		if err != nil {
			c.endRead(proxy.ClientToUpstream, err, true)
			return
		}
		reserved := int64(len(msg.b))
		if err := c.srv.budget.Reserve(c.ctx, reserved); err != nil {
			return
		}
		index++
		dec := c.decide(proxy.ClientToUpstream, index, msg.b)
		it := item{kind: itemData, msg: c.message(proxy.ClientToUpstream, index, msg.b), dec: dec, reserved: reserved}
		// A stub call that neither answers nor returns a status ends here.
		// Later client messages are not part of an open call.
		if c.stub && index == 1 && !answersClient(dec) {
			it.unimpl = true
			if err := c.pair.push(c.ctx, proxy.ClientToUpstream, it, true); err != nil {
				c.srv.budget.Release(it.reserved)
			}
			return
		}
		if err := c.pair.push(c.ctx, proxy.ClientToUpstream, it, true); err != nil {
			c.srv.budget.Release(it.reserved)
			return
		}
		if dec.Matched && dec.Kind == rules.KindStatus {
			return
		}
	}
}

func (c *call) readUpstream() {
	defer c.pair.readerDone()
	var index uint64
	for {
		msg, err := c.recv(c.up)
		if err != nil {
			c.endRead(proxy.UpstreamToClient, err, false)
			return
		}
		reserved := int64(len(msg.b))
		if err := c.srv.budget.Reserve(c.ctx, reserved); err != nil {
			return
		}
		index++
		dec := c.decide(proxy.UpstreamToClient, index, msg.b)
		it := item{kind: itemData, msg: c.message(proxy.UpstreamToClient, index, msg.b), dec: dec, reserved: reserved}
		if err := c.pair.push(c.ctx, proxy.UpstreamToClient, it, true); err != nil {
			c.srv.budget.Release(it.reserved)
			return
		}
		// The matched message is queued. Do not read the rest of this direction.
		if dec.Matched && dec.Kind == rules.KindStatus {
			return
		}
	}
}

func (c *call) endRead(dir proxy.Direction, err error, client bool) {
	if err == nil {
		return
	}
	if errors.Is(err, io.EOF) {
		if client && !c.stub {
			_ = c.pair.push(c.ctx, dir, item{kind: itemHalf}, false)
		}
		if !client {
			c.trailersOK.Store(true)
		}
		return
	}
	if isOversize(err) {
		c.srv.oversize.Add(1)
		c.srv.log.Info("oversize", "stream", c.id, "dir", dir.String())
	}
	if !client {
		c.trailersOK.Store(true)
	}
	if pushErr := c.pair.push(c.ctx, dir, item{kind: itemFail, err: err}, false); pushErr != nil {
		c.setStatus(err)
	}
}

func (c *call) recv(stream interface{ RecvMsg(any) error }) (rawMessage, error) {
	type got struct {
		msg rawMessage
		err error
	}
	ch := make(chan got, 1)
	go func() {
		var msg rawMessage
		err := stream.RecvMsg(&msg)
		ch <- got{msg, err}
	}()
	select {
	case g := <-ch:
		return g.msg, g.err
	case <-c.ctx.Done():
	}
	// A recv that already failed (for example RESOURCE_EXHAUSTED) wins over
	// cancellation. RecvMsg writes that status before it returns.
	select {
	case g := <-ch:
		return g.msg, g.err
	default:
		return rawMessage{}, c.ctx.Err()
	}
}

func (c *call) decide(dir proxy.Direction, index uint64, payload []byte) rules.Decision {
	in := rules.Input{
		Protocol: "grpc",
		Msg:      c.message(dir, index, payload),
	}
	if c.allowProto {
		in.MsgDesc = c.descFor(dir)
	}
	if c.engine == nil {
		return rules.Decision{}
	}
	return c.engine.Decide(in)
}

func (c *call) message(dir proxy.Direction, index uint64, payload []byte) proxy.Message {
	return proxy.Message{
		StreamID: c.id,
		Dir:      dir,
		Index:    index,
		Route:    c.route,
		Payload:  payload,
	}
}

func (c *call) write(dir proxy.Direction) {
	defer func() {
		for _, it := range c.pair.drain(dir) {
			if it.reserved > 0 {
				c.srv.budget.Release(it.reserved)
			}
		}
		c.pair.markWriterDone(dir)
	}()
	for {
		it, ok := c.pair.pop(c.ctx, dir)
		if !ok {
			return
		}
		stop := false
		func() {
			defer c.pair.finish()
			err := c.exec(it)
			if it.reserved > 0 {
				c.srv.budget.Release(it.reserved)
			}
			if err == nil {
				return
			}
			if !errors.Is(err, errStop) {
				c.setStatus(err)
			}
			stop = true
		}()
		if stop {
			return
		}
	}
}

func (c *call) exec(it item) error {
	switch it.kind {
	case itemFail:
		c.setStatus(it.err)
		return errStop
	case itemHalf:
		if c.up == nil {
			return nil
		}
		c.sendMu.Lock()
		err := c.up.CloseSend()
		c.sendMu.Unlock()
		return err
	case itemInject:
		return c.writeInject(it.inj)
	default:
		return c.execData(it)
	}
}

func (c *call) execData(it item) error {
	d := it.dec
	if d.Delay > 0 {
		if err := c.clock.Sleep(c.ctx, d.Delay); err != nil {
			return err
		}
	}
	if d.RewriteFailed {
		c.srv.log.Info("rewrite_error", "rule", d.Rule, "err", d.RewriteErr)
	}
	if it.unimpl {
		c.observeDecision(it.msg, d, true)
		c.srv.log.Info("dropped_no_upstream", "stream", it.msg.StreamID, "index", it.msg.Index, "bytes", len(it.msg.Payload))
		c.setStatus(status.Error(codes.Unimplemented, "UNIMPLEMENTED"))
		return errStop
	}
	if err := c.applyPrimary(it); err != nil {
		return err
	}
	closing := d.Matched && d.Kind == rules.KindStatus
	if err := c.deliverInject(it.msg.Dir, d.Inject, closing); err != nil {
		return err
	}
	if !closing {
		return nil
	}
	// The original payload is not forwarded. Trailers carry grpc-status.
	// :status was already 200 with the response headers.
	c.setStatus(statusErr(d.StatusCode, d.StatusText))
	return errStop
}

func (c *call) applyPrimary(it item) error {
	d := it.dec
	msg := it.msg
	switch {
	case d.Matched && (d.Kind == rules.KindDrop || d.Kind == rules.KindStatus):
		c.observe(msg, d.Rule, d.Kind.String())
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
	dstMissing := (it.msg.Dir == proxy.ClientToUpstream && c.up == nil) || (it.msg.Dir == proxy.UpstreamToClient && c.down == nil)
	if dstMissing {
		if !d.Matched {
			action = "drop"
		}
		c.observe(msg, rule, action)
		c.srv.log.Info("dropped_no_upstream", "stream", msg.StreamID, "index", msg.Index, "bytes", len(it.msg.Payload))
		return nil
	}
	c.observe(msg, rule, action)
	for i := 0; i < times; i++ {
		if err := c.send(it.msg.Dir, payload); err != nil {
			return err
		}
	}
	return nil
}

func (c *call) observeDecision(msg proxy.Message, d rules.Decision, noUpstream bool) {
	action := "drop"
	rule := ""
	if d.Matched {
		rule = d.Rule
		action = d.Kind.String()
		if action == "forward" && noUpstream {
			action = "drop"
		}
	}
	c.observe(msg, rule, action)
}

func (c *call) deliverInject(dir proxy.Direction, inj *rules.Injection, closing bool) error {
	if inj == nil {
		return nil
	}
	if closing || inj.Dir == dir {
		return c.writeInject(inj)
	}
	return c.pair.push(c.ctx, inj.Dir, item{kind: itemInject, inj: inj}, false)
}

func (c *call) writeInject(inj *rules.Injection) error {
	if inj == nil {
		return nil
	}
	msg := proxy.Message{
		StreamID: c.id,
		Dir:      inj.Dir,
		Route:    c.route,
		Payload:  inj.Payload,
	}
	c.observe(msg, inj.Rule, "inject")
	if inj.Dir == proxy.ClientToUpstream && c.up == nil {
		c.srv.log.Info("dropped_no_upstream", "stream", c.id, "bytes", len(inj.Payload))
		return nil
	}
	return c.send(inj.Dir, inj.Payload)
}

func (c *call) send(dir proxy.Direction, payload []byte) error {
	// Header() blocks until upstream sends response headers. It must not hold
	// sendMu, or the request that unblocks upstream cannot be written.
	if dir == proxy.UpstreamToClient {
		if err := c.prepareHeaders(); err != nil {
			return err
		}
	}
	c.sendMu.Lock()
	defer c.sendMu.Unlock()
	if dir == proxy.ClientToUpstream {
		if c.up == nil {
			return nil
		}
		return c.up.SendMsg(&rawMessage{b: payload})
	}
	if err := c.flushHeaders(); err != nil {
		return err
	}
	return c.down.SendMsg(&rawMessage{b: payload})
}

func (c *call) prepareHeaders() error {
	c.headerOnce.Do(func() {
		if c.up == nil {
			return
		}
		md, err := c.up.Header()
		if err != nil {
			c.headerErr = err
			return
		}
		c.headerMD = filterMD(md)
		c.headerReady = true
	})
	return c.headerErr
}

func (c *call) flushHeaders() error {
	if !c.headerReady {
		return nil
	}
	c.headerReady = false
	if c.upEnc.get() == gzip.Name || c.reqEnc == gzip.Name {
		// Recompress toward the client when this hop, or the request, used gzip.
		// A client that did not advertise gzip keeps identity; the payload bytes stay.
		_ = grpc.SetSendCompressor(c.down.Context(), gzip.Name)
	}
	if len(c.headerMD) == 0 {
		return nil
	}
	return c.down.SendHeader(c.headerMD)
}

func (c *call) setStatus(err error) {
	c.mu.Lock()
	if !c.hasStatus {
		c.hasStatus = true
		c.status = err
		c.cancel()
	}
	c.mu.Unlock()
}

func (c *call) result() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasStatus {
		return nil
	}
	return c.status
}

// answersClient reports whether a stub rule produced a client-visible result.
// Forwarding has nowhere to go without an upstream, so only inject toward the
// client or grpc_status keeps the call open.
func answersClient(d rules.Decision) bool {
	if !d.Matched {
		return false
	}
	if d.Kind == rules.KindStatus {
		return true
	}
	return d.Inject != nil && d.Inject.Dir == proxy.UpstreamToClient
}

func isOversize(err error) bool {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.ResourceExhausted {
		return false
	}
	return true
}
