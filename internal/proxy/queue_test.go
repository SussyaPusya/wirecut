package proxy

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestQueuePreservesOrderAndSlotLimit(t *testing.T) {
	q := NewQueue(2)
	ctx := context.Background()
	for i, payload := range []string{"one", "two"} {
		err := q.Send(ctx, Frame{Message: Message{Index: uint64(i + 1), Payload: []byte(payload)}})
		if err != nil {
			t.Fatal(err)
		}
	}
	done := make(chan error, 1)
	go func() {
		done <- q.Send(ctx, Frame{Message: Message{Index: 3, Payload: []byte("three")}})
	}()
	select {
	case err := <-done:
		t.Fatalf("third send returned early: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	first := <-q.Chan()
	if string(first.Message.Payload) != "one" {
		t.Fatalf("first = %q", first.Message.Payload)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("third send stayed blocked")
	}
	second := <-q.Chan()
	third := <-q.Chan()
	if string(second.Message.Payload) != "two" || string(third.Message.Payload) != "three" {
		t.Fatalf("order = %q %q", second.Message.Payload, third.Message.Payload)
	}
}

func TestQueueSendCancel(t *testing.T) {
	q := NewQueue(1)
	ctx := context.Background()
	if err := q.Send(ctx, Frame{}); err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- q.Send(waitCtx, Frame{})
	}()
	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("send did not observe cancel")
	}
}
