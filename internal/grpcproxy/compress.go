package grpcproxy

import (
	"context"
	"sync"

	"google.golang.org/grpc/stats"
)

type compressKey struct{}

// compressBox records the grpc-encoding of one hop.
// The transport goroutine writes it and the pump reads it.
type compressBox struct {
	mu sync.Mutex
	v  string
}

func (b *compressBox) set(v string) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.v = v
	b.mu.Unlock()
}

func (b *compressBox) get() string {
	if b == nil {
		return ""
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.v
}

func compressFrom(ctx context.Context) string {
	box, _ := ctx.Value(compressKey{}).(*compressBox)
	return box.get()
}

// encodingStats stores grpc-encoding from the header stats event.
// gzip is decompressed by the registered compressor before the raw codec
// sees the payload, then recompressed on the way out. Any other encoding is
// left to grpc-go: it rejects the RPC before the handler when no decompressor
// is registered, so those bytes are not rewritten here.
type encodingStats struct{}

func (encodingStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	if box, _ := ctx.Value(compressKey{}).(*compressBox); box != nil {
		return ctx
	}
	return context.WithValue(ctx, compressKey{}, &compressBox{})
}

func (encodingStats) HandleRPC(ctx context.Context, st stats.RPCStats) {
	hdr, ok := st.(*stats.InHeader)
	if !ok {
		return
	}
	box, _ := ctx.Value(compressKey{}).(*compressBox)
	box.set(hdr.Compression)
}

func (encodingStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (encodingStats) HandleConn(context.Context, stats.ConnStats) {}
