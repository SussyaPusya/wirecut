package ws

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/SussyaPusya/wirecut/internal/proxy"
	"github.com/SussyaPusya/wirecut/internal/rules"
)

func TestLanePreservesOrder(t *testing.T) {
	p := newPair(4)
	dir := proxy.UpstreamToClient
	ctx := context.Background()
	for i := uint64(1); i <= 3; i++ {
		if err := p.push(ctx, dir, queued{kind: qData, msg: proxy.Message{Index: i}}, true); err != nil {
			t.Fatal(err)
		}
	}
	inj := &rules.Injection{Rule: "extra", Payload: []byte("x")}
	if err := p.push(ctx, dir, queued{kind: qInject, inj: inj}, false); err != nil {
		t.Fatal(err)
	}
	p.readerDone()
	p.readerDone()

	for i := uint64(1); i <= 3; i++ {
		it, ok := p.pop(ctx, dir)
		if !ok || it.kind != qData || it.msg.Index != i {
			t.Fatalf("pop %d = %+v ok=%v", i, it, ok)
		}
		p.finish()
	}
	it, ok := p.pop(ctx, dir)
	if !ok || it.kind != qInject || it.inj != inj {
		t.Fatalf("inject = %+v ok=%v", it, ok)
	}
	p.finish()
	if _, ok := p.pop(ctx, dir); ok {
		t.Fatal("pop after drain")
	}
}

func TestLaneSlotLimitUnblocksOnCancel(t *testing.T) {
	p := newPair(1)
	dir := proxy.ClientToUpstream
	ctx, cancel := context.WithCancel(context.Background())
	if err := p.push(ctx, dir, queued{kind: qData, msg: proxy.Message{Index: 1}}, true); err != nil {
		t.Fatal(err)
	}
	errCh := make(chan error, 1)
	go func() {
		errCh <- p.push(ctx, dir, queued{kind: qData, msg: proxy.Message{Index: 2}}, true)
	}()
	select {
	case err := <-errCh:
		t.Fatalf("second push returned early: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	cancel()
	select {
	case err := <-errCh:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("push stayed blocked after cancel")
	}
}
