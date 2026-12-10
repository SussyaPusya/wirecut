package proto

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/reflection"
	reflectpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/stats"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

func TestReflectSuccessAndCache(t *testing.T) {
	resetReflectCache()
	desc := eventDesc(t)
	files := mustFiles(t, desc.ParentFile())
	var lookups atomic.Int32
	counted := countingResolver{Resolver: files, n: &lookups}
	srv := grpc.NewServer()
	reflectpb.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{
		Services:           srv,
		DescriptorResolver: counted,
	}))
	addr := serve(t, srv)
	stats := &rpcCount{}
	conn := dial(t, addr, grpc.WithStatsHandler(stats))
	var log bytes.Buffer
	r := NewResolver(nil, conn, addr, slog.New(slog.NewTextHandler(&log, nil)))
	for i := 0; i < 2; i++ {
		got, ok := r.Message(context.Background(), "/demo.v1.Events/Watch", proxy.UpstreamToClient)
		if !ok || got.Name() != "Event" {
			t.Fatalf("try %d: %v ok=%v", i, got, ok)
		}
	}
	if stats.n.Load() != 1 {
		t.Fatalf("reflection rpcs = %d", stats.n.Load())
	}
	if lookups.Load() != 1 {
		t.Fatalf("symbol lookups = %d", lookups.Load())
	}
	if strings.Contains(log.String(), "reflect_unavailable") {
		t.Fatalf("log = %s", log.String())
	}
}

func TestReflectLocalWins(t *testing.T) {
	resetReflectCache()
	reg := loadEvents(t)
	var lookups atomic.Int32
	// A resolver that fails the test if reflection is asked.
	blocker := &blockingResolver{n: &lookups}
	srv := grpc.NewServer()
	reflectpb.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{
		Services:           srv,
		DescriptorResolver: blocker,
	}))
	addr := serve(t, srv)
	conn := dial(t, addr)
	r := NewResolver(reg, conn, addr, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	got, ok := r.Message(ctx, "/demo.v1.Events/Watch", proxy.UpstreamToClient)
	if !ok || got.FullName() != "demo.v1.Event" {
		t.Fatalf("local = %v ok=%v", got, ok)
	}
	if lookups.Load() != 0 {
		t.Fatalf("reflection lookups = %d", lookups.Load())
	}
}

func TestReflectNegativeCache(t *testing.T) {
	resetReflectCache()
	srv := grpc.NewServer()
	addr := serve(t, srv)
	stats := &rpcCount{}
	conn := dial(t, addr, grpc.WithStatsHandler(stats))
	var log bytes.Buffer
	r := NewResolver(nil, conn, addr, slog.New(slog.NewTextHandler(&log, nil)))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, ok := r.Message(ctx, "/demo.v1.Events/Watch", proxy.UpstreamToClient); ok {
		t.Fatal("reflection resolved a server that does not serve it")
	}
	if _, ok := r.Message(ctx, "/demo.v1.Events/Get", proxy.UpstreamToClient); ok {
		t.Fatal("second method asked reflection again")
	}
	if stats.n.Load() != 1 {
		t.Fatalf("reflection rpcs = %d", stats.n.Load())
	}
	if strings.Count(log.String(), "reflect_unavailable") != 1 {
		t.Fatalf("log = %s", log.String())
	}
}

func TestReflectTimeout(t *testing.T) {
	resetReflectCache()
	if ReflectTimeout != 2*time.Second {
		t.Fatalf("timeout = %s", ReflectTimeout)
	}
	srv := grpc.NewServer()
	reflectpb.RegisterServerReflectionServer(srv, blockReflect{})
	addr := serve(t, srv)
	conn := dial(t, addr)
	var log bytes.Buffer
	r := NewResolver(nil, conn, addr, slog.New(slog.NewTextHandler(&log, nil)))
	start := time.Now()
	if _, ok := r.Message(context.Background(), "/demo.v1.Events/Watch", proxy.UpstreamToClient); ok {
		t.Fatal("hung reflection returned a descriptor")
	}
	elapsed := time.Since(start)
	if elapsed < ReflectTimeout-200*time.Millisecond {
		t.Fatalf("first attempt returned in %s", elapsed)
	}
	start = time.Now()
	if _, ok := r.Message(context.Background(), "/demo.v1.Events/Get", proxy.ClientToUpstream); ok {
		t.Fatal("cached failure returned a descriptor")
	}
	if time.Since(start) > 200*time.Millisecond {
		t.Fatalf("cached failure took %s", time.Since(start))
	}
	if strings.Count(log.String(), "reflect_unavailable") != 1 {
		t.Fatalf("log = %s", log.String())
	}
}

type blockReflect struct {
	reflectpb.UnimplementedServerReflectionServer
}

func (blockReflect) ServerReflectionInfo(stream reflectpb.ServerReflection_ServerReflectionInfoServer) error {
	<-stream.Context().Done()
	return stream.Context().Err()
}

type countingResolver struct {
	protodesc.Resolver
	n *atomic.Int32
}

func (c countingResolver) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	c.n.Add(1)
	return c.Resolver.FindDescriptorByName(name)
}

type blockingResolver struct {
	n *atomic.Int32
}

func (b *blockingResolver) FindFileByPath(string) (protoreflect.FileDescriptor, error) {
	b.n.Add(1)
	return nil, protoregistry.NotFound
}

func (b *blockingResolver) FindDescriptorByName(protoreflect.FullName) (protoreflect.Descriptor, error) {
	b.n.Add(1)
	return nil, protoregistry.NotFound
}

type rpcCount struct {
	n atomic.Int32
}

func (c *rpcCount) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if strings.Contains(info.FullMethodName, "ServerReflection") {
		c.n.Add(1)
	}
	return ctx
}
func (c *rpcCount) HandleRPC(context.Context, stats.RPCStats)                         {}
func (c *rpcCount) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (c *rpcCount) HandleConn(context.Context, stats.ConnStats)                       {}

func mustFiles(t *testing.T, fd protoreflect.FileDescriptor) *protoregistry.Files {
	t.Helper()
	set := &descriptorpb.FileDescriptorSet{
		File: []*descriptorpb.FileDescriptorProto{protodesc.ToFileDescriptorProto(fd)},
	}
	files, err := protodesc.NewFiles(set)
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func serve(t *testing.T, srv *grpc.Server) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(srv.Stop)
	return ln.Addr().String()
}

func dial(t *testing.T, addr string, opt ...grpc.DialOption) *grpc.ClientConn {
	t.Helper()
	opts := []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(),
	}
	opts = append(opts, opt...)
	conn, err := grpc.NewClient("passthrough:///"+addr, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func resetReflectCache() { ResetReflectCache() }
