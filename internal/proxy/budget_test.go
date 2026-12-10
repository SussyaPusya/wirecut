package proxy

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestBudgetReleaseReturnsToZero(t *testing.T) {
	b := NewBudget(1000)
	ctx := context.Background()
	for i := 0; i < 10000; i++ {
		if err := b.Reserve(ctx, 100); err != nil {
			t.Fatal(err)
		}
		b.Release(100)
	}
	if got := b.Used(); got != 0 {
		t.Fatalf("used = %d", got)
	}
}

func TestBudgetBlocksUntilRelease(t *testing.T) {
	b := NewBudget(250)
	ctx := context.Background()
	if err := b.Reserve(ctx, 200); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		done <- b.Reserve(ctx, 100)
	}()
	select {
	case err := <-done:
		t.Fatalf("reserve returned early: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	b.Release(200)
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reserve stayed blocked after release")
	}
	if got := b.Used(); got != 100 {
		t.Fatalf("used = %d", got)
	}
	b.Release(100)
	if got := b.Used(); got != 0 {
		t.Fatalf("used = %d", got)
	}
}

func TestBudgetCancelDoesNotReserve(t *testing.T) {
	b := NewBudget(250)
	ctx := context.Background()
	if err := b.Reserve(ctx, 200); err != nil {
		t.Fatal(err)
	}
	waitCtx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- b.Reserve(waitCtx, 100)
	}()
	time.Sleep(30 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("err = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reserve did not observe cancel")
	}
	if got := b.Used(); got != 200 {
		t.Fatalf("used = %d", got)
	}
}

func TestBudgetConcurrent(t *testing.T) {
	b := NewBudget(80)
	ctx := context.Background()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 200; j++ {
				if err := b.Reserve(ctx, 10); err != nil {
					t.Errorf("reserve: %v", err)
					return
				}
				b.Release(10)
			}
		}()
	}
	wg.Wait()
	if got := b.Used(); got != 0 {
		t.Fatalf("used = %d", got)
	}
}

func TestBudgetRejectsOversizedReservation(t *testing.T) {
	b := NewBudget(10)
	err := b.Reserve(context.Background(), 11)
	if err == nil {
		t.Fatal("expected error")
	}
	if got := b.Used(); got != 0 {
		t.Fatalf("used = %d", got)
	}
}
