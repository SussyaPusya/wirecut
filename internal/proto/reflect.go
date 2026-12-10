package proto

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	"log/slog"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"

	reflectpb "google.golang.org/grpc/reflection/grpc_reflection_v1"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

// ReflectTimeout is the deadline of one Server Reflection attempt.
const ReflectTimeout = 2 * time.Second

// Resolver looks up a method in the local registry, then, when a connection
// is set, in gRPC Server Reflection. Success and failure are cached for the
// upstream address until the process exits.
type Resolver struct {
	local   *Registry
	conn    grpc.ClientConnInterface
	addr    string
	log     *slog.Logger
	timeout time.Duration
}

// NewResolver builds a resolver. conn may be nil when reflection is off.
// addr is the upstream address and the cache key.
func NewResolver(local *Registry, conn grpc.ClientConnInterface, addr string, log *slog.Logger) *Resolver {
	return &Resolver{
		local:   local,
		conn:    conn,
		addr:    addr,
		log:     log,
		timeout: ReflectTimeout,
	}
}

// Message resolves the request or response message for fullMethod.
// A miss is (nil, false). It does not fail the RPC.
func (r *Resolver) Message(ctx context.Context, fullMethod string, dir proxy.Direction) (protoreflect.MessageDescriptor, bool) {
	if r == nil {
		return nil, false
	}
	if d, ok := r.local.Message(fullMethod, dir); ok {
		return d, true
	}
	if r.conn == nil || r.addr == "" {
		return nil, false
	}
	ent := cacheFor(r.addr)
	ent.mu.Lock()
	defer ent.mu.Unlock()
	if ent.down {
		return nil, false
	}
	if m, ok := ent.methods[fullMethod]; ok {
		return pick(m, dir)
	}
	if _, miss := ent.missing[fullMethod]; miss {
		return nil, false
	}
	err := r.fetch(ctx, ent, fullMethod)
	if err == nil {
		if m, ok := ent.methods[fullMethod]; ok {
			return pick(m, dir)
		}
		ent.missing[fullMethod] = struct{}{}
		return nil, false
	}
	if errors.Is(err, errSkip) {
		return nil, false
	}
	if errors.Is(err, errSymbol) {
		ent.missing[fullMethod] = struct{}{}
		return nil, false
	}
	ent.down = true
	if !ent.logged {
		ent.logged = true
		if r.log != nil {
			r.log.Info("reflect_unavailable", "upstream", r.addr, "err", err.Error())
		}
	}
	return nil, false
}

func pick(m methodDesc, dir proxy.Direction) (protoreflect.MessageDescriptor, bool) {
	if dir == proxy.ClientToUpstream {
		return m.in, m.in != nil
	}
	return m.out, m.out != nil
}

var (
	errSymbol = errors.New("symbol not found")
	errSkip   = errors.New("reflection cancelled")
)

func (r *Resolver) fetch(parent context.Context, ent *reflectEntry, fullMethod string) error {
	ctx, cancel := context.WithTimeout(parent, r.timeout)
	defer cancel()
	err := r.reflect(ctx, ent, fullMethod)
	if err == nil || errors.Is(err, errSymbol) {
		return err
	}
	if parent.Err() != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return errSkip
	}
	return err
}

func (r *Resolver) reflect(ctx context.Context, ent *reflectEntry, fullMethod string) error {
	codec := encoding.GetCodecV2("proto")
	if codec == nil {
		return errors.New("proto codec is not registered")
	}
	client := reflectpb.NewServerReflectionClient(r.conn)
	// The proxy connection forces the raw codec by default. This call option
	// is applied after that default, so reflection speaks real protobuf.
	stream, err := client.ServerReflectionInfo(ctx, grpc.ForceCodecV2(codec))
	if err != nil {
		return err
	}
	symbol := methodSymbol(fullMethod)
	if err := stream.Send(&reflectpb.ServerReflectionRequest{
		MessageRequest: &reflectpb.ServerReflectionRequest_FileContainingSymbol{
			FileContainingSymbol: symbol,
		},
	}); err != nil {
		return err
	}
	resp, err := stream.Recv()
	if err != nil {
		return err
	}
	if errResp := resp.GetErrorResponse(); errResp != nil {
		return errSymbol
	}
	fds := resp.GetFileDescriptorResponse().GetFileDescriptorProto()
	if len(fds) == 0 {
		return errSymbol
	}
	files, err := filesFromBytes(fds)
	if err != nil {
		return err
	}
	if ent.methods == nil {
		ent.methods = map[string]methodDesc{}
	}
	indexFiles(files, ent.methods)
	return nil
}

func filesFromBytes(raws [][]byte) (fileRanger, error) {
	set := &descriptorpb.FileDescriptorSet{}
	for _, b := range raws {
		fd := &descriptorpb.FileDescriptorProto{}
		if err := proto.Unmarshal(b, fd); err != nil {
			return nil, err
		}
		set.File = append(set.File, fd)
	}
	return protodesc.NewFiles(set)
}

// fileRanger is the registry protodesc.NewFiles returns.
type fileRanger interface {
	RangeFiles(func(protoreflect.FileDescriptor) bool)
}

func methodSymbol(fullMethod string) string {
	rest := strings.TrimPrefix(fullMethod, "/")
	svc, method, ok := strings.Cut(rest, "/")
	if !ok || svc == "" || method == "" {
		return rest
	}
	return svc + "." + method
}

type reflectEntry struct {
	mu      sync.Mutex
	down    bool
	logged  bool
	methods map[string]methodDesc
	missing map[string]struct{}
}

func (e *reflectEntry) init() {
	if e.missing == nil {
		e.missing = map[string]struct{}{}
	}
}

var reflectCache sync.Map // upstream address -> *reflectEntry

// ResetReflectCache drops the process reflection cache.
// Tests use it so a reused loopback port does not keep an earlier result.
func ResetReflectCache() {
	reflectCache.Range(func(k, _ any) bool {
		reflectCache.Delete(k)
		return true
	})
}

func cacheFor(addr string) *reflectEntry {
	if v, ok := reflectCache.Load(addr); ok {
		ent := v.(*reflectEntry)
		ent.init()
		return ent
	}
	ent := &reflectEntry{missing: map[string]struct{}{}}
	actual, _ := reflectCache.LoadOrStore(addr, ent)
	got := actual.(*reflectEntry)
	got.init()
	return got
}
