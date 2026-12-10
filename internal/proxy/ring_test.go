package proxy

import (
	"bytes"
	"testing"
)

func TestRingEvictsOldest(t *testing.T) {
	r := NewRing(2)
	r.Add(Entry{Route: "a", Preview: []byte("a")})
	r.Add(Entry{Route: "b", Preview: []byte("b")})
	r.Add(Entry{Route: "c", Preview: []byte("c")})
	got := r.Entries()
	if len(got) != 2 || got[0].Route != "b" || got[1].Route != "c" {
		t.Fatalf("entries = %+v", got)
	}
}

func TestRingCopiesPreview(t *testing.T) {
	r := NewRing(1)
	payload := bytes.Repeat([]byte("x"), PreviewBytes+100)
	r.Add(Entry{Preview: payload})
	payload[0] = 'y'
	got := r.Entries()
	if len(got) != 1 || len(got[0].Preview) != PreviewBytes || got[0].Preview[0] != 'x' {
		t.Fatalf("preview len=%d first=%q", len(got[0].Preview), got[0].Preview[:1])
	}
}

func TestRingSkipsPreviewThatCannotFit(t *testing.T) {
	r := &Ring{slots: 2, previewCap: 8, previewBudget: 5}
	r.Add(Entry{Route: "too-big", Preview: []byte("12345678")})
	if r.Len() != 0 {
		t.Fatalf("len = %d", r.Len())
	}
}

func TestRingPreviewBudget(t *testing.T) {
	r := NewRing(1000)
	body := bytes.Repeat([]byte("x"), PreviewBytes)
	const n = 600
	for i := 0; i < n; i++ {
		r.Add(Entry{Index: uint64(i), Preview: body})
	}
	const want = PreviewBudget / PreviewBytes
	if r.Len() != want {
		t.Fatalf("len = %d, want %d", r.Len(), want)
	}
	if r.PreviewUsed() != want*PreviewBytes {
		t.Fatalf("preview used = %d", r.PreviewUsed())
	}
	got := r.Entries()
	if got[0].Index != n-want {
		t.Fatalf("oldest index = %d", got[0].Index)
	}
}
