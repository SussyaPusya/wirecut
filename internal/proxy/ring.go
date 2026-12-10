package proxy

import (
	"sort"
	"sync"
)

// Entry is one inspector record. Preview is a copy, not the relay payload.
type Entry struct {
	StreamID    uint64
	Protocol    string
	Dir         Direction
	Index       uint64
	Route       string
	Topic       string
	QoS         byte
	HasQoS      bool
	Bytes       int
	Rule        string
	Action      string
	Preview     []byte
	DecodeError string
}

// Stream is one row of the inspector stream table.
// Direction counters count records stored in the ring and stay after eviction.
type Stream struct {
	ID         uint64
	Protocol   string
	Route      string
	ToUpstream uint64
	ToClient   uint64
	LastRule   string
}

// Snapshot is a copy of the ring at one moment.
// Reading it does not wait on the relay, and the relay does not wait on a reader.
type Snapshot struct {
	Streams []Stream
	Entries []Entry
}

// Ring keeps a bounded preview history. It never blocks the relay:
// overflow evicts the oldest entry, and a preview that cannot fit is skipped.
type Ring struct {
	mu            sync.Mutex
	slots         int
	previewCap    int
	previewBudget int
	streamCap     int
	buf           []Entry
	start         int
	n             int
	previewUsed   int
	streams       map[uint64]*streamRow
	seq           uint64
}

type streamRow struct {
	id         uint64
	protocol   string
	route      string
	toUpstream uint64
	toClient   uint64
	lastRule   string
	seq        uint64
}

func NewRing(slots int) *Ring {
	if slots < 0 {
		slots = 0
	}
	return &Ring{
		slots:         slots,
		previewCap:    PreviewBytes,
		previewBudget: PreviewBudget,
		streamCap:     1024,
	}
}

// Open records a stream before its first message.
// A full table drops the least recently touched other stream.
func (r *Ring) Open(id uint64, protocol, route string) {
	if r == nil || r.slots == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.note(Entry{StreamID: id, Protocol: protocol, Route: route}, false)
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
	r.note(e, true)
}

func (r *Ring) note(e Entry, count bool) {
	if r.streams == nil {
		r.streams = map[uint64]*streamRow{}
	}
	row := r.streams[e.StreamID]
	if row == nil {
		if r.streamCap > 0 && len(r.streams) >= r.streamCap {
			r.dropOldest(e.StreamID)
		}
		row = &streamRow{id: e.StreamID}
		r.streams[e.StreamID] = row
	}
	r.seq++
	row.seq = r.seq
	if e.Protocol != "" {
		row.protocol = e.Protocol
	}
	if e.Route != "" {
		row.route = e.Route
	}
	if e.Rule != "" {
		row.lastRule = e.Rule
	}
	if !count {
		return
	}
	switch e.Dir {
	case ClientToUpstream:
		row.toUpstream++
	case UpstreamToClient:
		row.toClient++
	}
}

func (r *Ring) dropOldest(keep uint64) {
	var oldest uint64
	var oldestSeq uint64
	found := false
	for id, row := range r.streams {
		if id == keep {
			continue
		}
		if !found || row.seq < oldestSeq {
			found = true
			oldest = id
			oldestSeq = row.seq
		}
	}
	if found {
		delete(r.streams, oldest)
	}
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
	return r.entries()
}

// Snapshot copies stream rows and the preview entries currently stored.
func (r *Ring) Snapshot() Snapshot {
	if r == nil {
		return Snapshot{}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	streams := make([]Stream, 0, len(r.streams))
	for _, row := range r.streams {
		streams = append(streams, Stream{
			ID:         row.id,
			Protocol:   row.protocol,
			Route:      row.route,
			ToUpstream: row.toUpstream,
			ToClient:   row.toClient,
			LastRule:   row.lastRule,
		})
	}
	sort.Slice(streams, func(i, j int) bool { return streams[i].ID < streams[j].ID })
	return Snapshot{Streams: streams, Entries: r.entries()}
}

func (r *Ring) entries() []Entry {
	out := make([]Entry, r.n)
	for i := 0; i < r.n; i++ {
		src := r.buf[(r.start+i)%len(r.buf)]
		dst := src
		dst.Preview = append([]byte(nil), src.Preview...)
		out[i] = dst
	}
	return out
}
