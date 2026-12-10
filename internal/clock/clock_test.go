package clock

import (
	"context"
	"testing"
	"time"
)

func TestFakeSleepReturnsImmediately(t *testing.T) {
	f := NewFake()
	start := time.Now()
	ctx := context.Background()
	if err := f.Sleep(ctx, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("fake sleep blocked for %s", elapsed)
	}
	got := f.Slept()
	if len(got) != 1 || got[0] != 2*time.Second {
		t.Fatalf("slept = %v", got)
	}
	if !f.Now().Equal(time.Unix(0, 0).UTC().Add(2 * time.Second)) {
		t.Fatalf("now = %s", f.Now())
	}
}

func TestFakeSleepObservesCancel(t *testing.T) {
	f := NewFake()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := f.Sleep(ctx, time.Second); err != context.Canceled {
		t.Fatalf("err = %v", err)
	}
	if len(f.Slept()) != 0 {
		t.Fatalf("slept = %v", f.Slept())
	}
}

func TestRealSleepCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	start := time.Now()
	err := Real{}.Sleep(ctx, time.Hour)
	if err != context.Canceled {
		t.Fatalf("err = %v", err)
	}
	if time.Since(start) > time.Second {
		t.Fatal("cancelled sleep blocked")
	}
}
