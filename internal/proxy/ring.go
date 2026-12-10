package proxy

import "sync"

// Entry is one inspector record. Preview is a copy, not the relay payload.
type Entry struct {
	StreamID uint64
	Dir      Direction
	Index    uint64
	Route    string
	Bytes    int
	Rule     string
	Action   string
	Preview  []byte
}

// Ring keeps a bounded preview history. It never blocks the relay:
// overflow evicts the oldest entry, and a preview that cannot fit is skipped.
type Ring struct {
	mu            sync.Mutex
	slots         int
	previewCap    int
	previewBudget int
	buf           []Entry
	start         int
	n             int
	previewUsed   int
}

func NewRing(slots int) *Ring {
	if slots < 0 {
		slots = 0
	}
	return &Ring{
		slots:         slots,
		previewCap:    PreviewBytes,
		previewBudget: PreviewBudget,
	}
}

func (r *Ring) Add(e Entry) {
	if r == nil || r.slots == 0 || r.previewCap <= 0 {
		return
	}
	preview := e.Preview
	if len(preview) > r.previewCap {
		preview = preview[:r.previewCap]
	}
	buf := make([]byte, len(preview))
	copy(buf, preview)
	e.Preview = buf

	r.mu.Lock()
	defer r.mu.Unlock()
	if len(buf) > r.previewBudget {
		return
	}
	if r.buf == nil {
		r.buf = make([]Entry, r.slots)
	}
	for r.n > 0 && (r.n >= r.slots || r.previewUsed+len(buf) > r.previewBudget) {
		r.evict()
	}
	if r.previewUsed+len(buf) > r.previewBudget {
		return
	}
	idx := (r.start + r.n) % len(r.buf)
	r.buf[idx] = e
	r.n++
	r.previewUsed += len(buf)
}

func (r *Ring) evict() {
	old := r.buf[r.start]
	r.previewUsed -= len(old.Preview)
	r.buf[r.start] = Entry{}
	r.start = (r.start + 1) % len(r.buf)
	r.n--
}

func (r *Ring) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.n
}

func (r *Ring) PreviewUsed() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.previewUsed
}

func (r *Ring) Entries() []Entry {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Entry, r.n)
	for i := 0; i < r.n; i++ {
		src := r.buf[(r.start+i)%len(r.buf)]
		dst := src
		dst.Preview = append([]byte(nil), src.Preview...)
		out[i] = dst
	}
	return out
}
