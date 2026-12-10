package grpcproxy

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/encoding"
	"google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/mem"
	"google.golang.org/grpc/reflection"
	reflectpb "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/SussyaPusya/wirecut/internal/clock"
	wireproto "github.com/SussyaPusya/wirecut/internal/proto"
	"github.com/SussyaPusya/wirecut/internal/proxy"
)

func TestProtoPrintAndUnchangedBytes(t *testing.T) {
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	body := marshalEvent(t, desc, "lab", 3, "north", 1, true)
	up := startPayloads(t, [][]byte{body})
	proc := startProxy(t, nil, clock.Real{}, up, func(s *Server) { s.Schemas = reg })
	got := readRaw(t, proc.addr, 1)
	if len(got) != 1 || !bytes.Equal(got[0], body) {
		t.Fatalf("forwarded %x want %x", got, body)
	}
	line := proc.stderr.String()
	// -print quotes the preview, so protojson quotes are escaped.
	for _, want := range []string{`\"name\":\"lab\"`, `\"sensor\":\"north\"`, `\"kind\":\"KIND_HOT\"`, "route=/demo.v1.Events/Watch"} {
		if !strings.Contains(line, want) {
			t.Fatalf("stderr missing %s: %s", want, line)
		}
	}
	if strings.Contains(line, "decode_error=") {
		t.Fatalf("decoded message was marked failed: %s", line)
	}
}

func TestProtoRewriteSetKeepsUnknown(t *testing.T) {
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	body := marshalEvent(t, desc, "lab", 3, "north", 1, true)
	eng := mustRules(t, `
version: 1
rules:
  - name: set-sensor
    match:
      protocol: grpc
      direction: upstream_to_client
      index: 1
    rewrite:
      set:
        - path: payload.sensor
          value: oven
`)
	up := startPayloads(t, [][]byte{body})
	proc := startProxy(t, eng, clock.Real{}, up, func(s *Server) { s.Schemas = reg })
	got := readRaw(t, proc.addr, 1)
	if len(got) != 1 || bytes.Equal(got[0], body) {
		t.Fatalf("rewrite did not change bytes: %x", got)
	}
	msg := dynamicpb.NewMessage(desc)
	opts := proto.UnmarshalOptions{DiscardUnknown: false}
	if err := opts.Unmarshal(got[0], msg); err != nil {
		t.Fatal(err)
	}
	if msg.Get(desc.Fields().ByName("name")).String() != "lab" {
		t.Fatalf("name = %s", msg.Get(desc.Fields().ByName("name")).String())
	}
	sensor := msg.Get(desc.Fields().ByName("payload")).Message().Get(desc.Fields().ByName("payload").Message().Fields().ByName("sensor")).String()
	if sensor != "oven" {
		t.Fatalf("sensor = %s", sensor)
	}
	if !unknownField(msg.GetUnknown(), 50) {
		t.Fatalf("unknown = %x", msg.GetUnknown())
	}
	proc.stop(t)
	if !strings.Contains(proc.stderr.String(), `"rewrite_errors":0`) {
		t.Fatalf("stderr = %s", proc.stderr.String())
	}
}

func TestProtoRewriteSetGzip(t *testing.T) {
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	body := marshalEvent(t, desc, "lab", 3, "north", 0, true)
	eng := mustRules(t, `
version: 1
rules:
  - name: set-sensor
    match:
      protocol: grpc
      direction: upstream_to_client
      index: 1
    rewrite:
      set:
        - path: payload.sensor
          value: oven
`)
	up := startPayloads(t, [][]byte{body})
	proc := startProxy(t, eng, clock.Real{}, up, func(s *Server) { s.Schemas = reg })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr, grpc.WithDefaultCallOptions(
		grpc.ForceCodec(rawCodec{}),
		grpc.UseCompressor(gzip.Name),
	))
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, "/demo.v1.Events/Watch")
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	var m rawMessage
	if err := stream.RecvMsg(&m); err != nil {
		t.Fatal(err)
	}
	msg := dynamicpb.NewMessage(desc)
	opts := proto.UnmarshalOptions{DiscardUnknown: false}
	if err := opts.Unmarshal(m.b, msg); err != nil {
		t.Fatal(err)
	}
	sensor := msg.Get(desc.Fields().ByName("payload")).Message().Get(desc.Fields().ByName("payload").Message().Fields().ByName("sensor")).String()
	if sensor != "oven" || !unknownField(msg.GetUnknown(), 50) {
		t.Fatalf("sensor=%s unknown=%x", sensor, msg.GetUnknown())
	}
}

func TestProtoSetMissingKeepsBytes(t *testing.T) {
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	body := marshalEvent(t, desc, "lab", 3, "north", 0, true)
	eng := mustRules(t, `
version: 1
rules:
  - name: missing
    match:
      protocol: grpc
      direction: upstream_to_client
      index: 1
    rewrite:
      set:
        - path: nope
          value: 1
`)
	up := startPayloads(t, [][]byte{body})
	proc := startProxy(t, eng, clock.Real{}, up, func(s *Server) { s.Schemas = reg })
	got := readRaw(t, proc.addr, 1)
	if len(got) != 1 || !bytes.Equal(got[0], body) {
		t.Fatalf("got %x want %x", got, body)
	}
	proc.stop(t)
	log := proc.stderr.String()
	if !strings.Contains(log, "rewrite_error") || !strings.Contains(log, `"rewrite_errors":1`) {
		t.Fatalf("stderr = %s", log)
	}
	if proc.res.Counts[0].Fires != 1 {
		t.Fatalf("fires = %+v", proc.res.Counts)
	}
}

func TestProtoDecodeErrorDoesNotBreakStream(t *testing.T) {
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	good := marshalEvent(t, desc, "lab", 1, "north", 0, false)
	bad := []byte{0xff}
	up := startPayloads(t, [][]byte{bad, good})
	proc := startProxy(t, nil, clock.Real{}, up, func(s *Server) { s.Schemas = reg })
	got := readRaw(t, proc.addr, 2)
	if len(got) != 2 || !bytes.Equal(got[0], bad) || !bytes.Equal(got[1], good) {
		t.Fatalf("got %x", got)
	}
	log := proc.stderr.String()
	if !strings.Contains(log, "decode_error=unmarshal") || !strings.Contains(log, `preview="ff"`) {
		t.Fatalf("stderr = %s", log)
	}
	if !strings.Contains(log, `\"name\":\"lab\"`) {
		t.Fatalf("valid message was not printed: %s", log)
	}
}

func TestProtoNoSchema(t *testing.T) {
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	body := marshalEvent(t, desc, "lab", 3, "north", 0, false)
	up := startPayloads(t, [][]byte{body, body})
	proc := startProxy(t, nil, clock.Real{}, up, nil)
	got := readRaw(t, proc.addr, 2)
	if len(got) != 2 || !bytes.Equal(got[0], body) || !bytes.Equal(got[1], body) {
		t.Fatalf("got %x", got)
	}
	log := proc.stderr.String()
	if strings.Count(log, "decode_error=no_schema") < 2 || strings.Contains(log, `\"name\":\"lab\"`) {
		t.Fatalf("stderr = %s", log)
	}
}

func TestProtoReflect(t *testing.T) {
	wireproto.ResetReflectCache()
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	body := marshalEvent(t, desc, "lab", 4, "east", 1, false)
	var lookups atomic.Int32
	up := startReflecting(t, [][]byte{body}, &lookups)
	proc := startProxy(t, nil, clock.Real{}, up, func(s *Server) { s.Reflect = true })
	if got := readRaw(t, proc.addr, 1); len(got) != 1 || !bytes.Equal(got[0], body) {
		t.Fatalf("first %x", got)
	}
	if got := readRaw(t, proc.addr, 1); len(got) != 1 || !bytes.Equal(got[0], body) {
		t.Fatalf("second %x", got)
	}
	log := proc.stderr.String()
	if !strings.Contains(log, `\"name\":\"lab\"`) || strings.Contains(log, "decode_error=") {
		t.Fatalf("stderr = %s", log)
	}
	if lookups.Load() != 1 {
		t.Fatalf("reflection lookups = %d", lookups.Load())
	}
}

func TestProtoReflectUnavailable(t *testing.T) {
	wireproto.ResetReflectCache()
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	body := marshalEvent(t, desc, "lab", 1, "north", 0, false)
	var reflections atomic.Int32
	up := startPayloadsCounted(t, [][]byte{body}, &reflections)
	proc := startProxy(t, nil, clock.Real{}, up, func(s *Server) { s.Reflect = true })
	if got := readRaw(t, proc.addr, 1); len(got) != 1 || !bytes.Equal(got[0], body) {
		t.Fatalf("first %x", got)
	}
	if got := readRaw(t, proc.addr, 1); len(got) != 1 || !bytes.Equal(got[0], body) {
		t.Fatalf("second %x", got)
	}
	log := proc.stderr.String()
	if strings.Count(log, "reflect_unavailable") != 1 || !strings.Contains(log, "decode_error=no_schema") {
		t.Fatalf("stderr = %s", log)
	}
	if reflections.Load() != 1 {
		t.Fatalf("reflection attempts = %d", reflections.Load())
	}
}

func TestUnexpectedContentType(t *testing.T) {
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	body := marshalEvent(t, desc, "lab", 3, "north", 0, false)
	eng := mustRules(t, `
version: 1
rules:
  - name: set-sensor
    match:
      protocol: grpc
      direction: upstream_to_client
      index: 1
    rewrite:
      set:
        - path: payload.sensor
          value: oven
`)
	up := startPayloads(t, [][]byte{body, body})
	proc := startProxy(t, eng, clock.Real{}, up, func(s *Server) { s.Schemas = reg })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, proc.addr, grpc.WithDefaultCallOptions(grpc.ForceCodec(namedCodec{name: "json"})))
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, "/demo.v1.Events/Watch")
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	var got [][]byte
	for {
		var m rawMessage
		err := stream.RecvMsg(&m)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, append([]byte(nil), m.b...))
	}
	if len(got) != 2 || !bytes.Equal(got[0], body) || !bytes.Equal(got[1], body) {
		t.Fatalf("forwarded %x", got)
	}
	proc.stop(t)
	log := proc.stderr.String()
	if strings.Count(log, "unexpected_content_type") != 1 {
		t.Fatalf("stderr = %s", log)
	}
	if strings.Contains(log, `\"sensor\":\"oven\"`) || strings.Contains(log, `\"name\":\"lab\"`) {
		t.Fatalf("json content type was decoded: %s", log)
	}
	if !strings.Contains(log, `"rewrite_errors":1`) {
		t.Fatalf("stderr = %s", log)
	}
}

type namedCodec struct{ name string }

func (c namedCodec) Name() string { return c.name }

func (c namedCodec) Marshal(v any) ([]byte, error) {
	msg, ok := v.(*rawMessage)
	if !ok {
		return nil, status.Error(codes.Internal, "codec")
	}
	return msg.b, nil
}

func (c namedCodec) Unmarshal(data []byte, v any) error {
	msg, ok := v.(*rawMessage)
	if !ok {
		return status.Error(codes.Internal, "codec")
	}
	msg.b = append([]byte(nil), data...)
	return nil
}

func startPayloads(t *testing.T, payloads [][]byte) string {
	t.Helper()
	return startPayloadsCounted(t, payloads, nil)
}

func startPayloadsCounted(t *testing.T, payloads [][]byte, reflections *atomic.Int32) string {
	t.Helper()
	srv := grpc.NewServer(
		grpc.ForceServerCodec(rawCodec{}),
		grpc.UnknownServiceHandler(func(_ any, ss grpc.ServerStream) error {
			method, _ := grpc.MethodFromServerStream(ss)
			if strings.Contains(method, "ServerReflection") {
				if reflections != nil {
					reflections.Add(1)
				}
				return status.Error(codes.Unimplemented, "reflection off")
			}
			for _, p := range payloads {
				if err := ss.SendMsg(&rawMessage{b: p}); err != nil {
					return err
				}
			}
			return nil
		}),
	)
	return serveTCP(t, srv)
}

func startReflecting(t *testing.T, payloads [][]byte, lookups *atomic.Int32) string {
	t.Helper()
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	files := mustFileReg(t, desc.ParentFile())
	counted := &countResolver{Resolver: files, n: lookups}
	// Watch sends the original bytes. Reflection messages still use the proto codec.
	base := encoding.GetCodecV2("proto")
	if base == nil {
		t.Fatal("proto codec is not registered")
	}
	srv := grpc.NewServer(
		grpc.ForceServerCodecV2(rawOrProto{base: base}),
		grpc.UnknownServiceHandler(func(_ any, ss grpc.ServerStream) error {
			for _, p := range payloads {
				if err := ss.SendMsg(&rawMessage{b: p}); err != nil {
					return err
				}
			}
			return nil
		}),
	)
	reflectpb.RegisterServerReflectionServer(srv, reflection.NewServerV1(reflection.ServerOptions{
		Services:           srv,
		DescriptorResolver: counted,
	}))
	return serveTCP(t, srv)
}

// rawOrProto lets one server speak raw payloads for Watch and protobuf for reflection.
type rawOrProto struct {
	base encoding.CodecV2
}

func (c rawOrProto) Name() string { return "proto" }

func (c rawOrProto) Marshal(v any) (mem.BufferSlice, error) {
	if msg, ok := v.(*rawMessage); ok {
		return mem.BufferSlice{mem.SliceBuffer(append([]byte(nil), msg.b...))}, nil
	}
	return c.base.Marshal(v)
}

func (c rawOrProto) Unmarshal(data mem.BufferSlice, v any) error {
	if msg, ok := v.(*rawMessage); ok {
		msg.b = append([]byte(nil), data.Materialize()...)
		return nil
	}
	return c.base.Unmarshal(data, v)
}

type countResolver struct {
	protodesc.Resolver
	n *atomic.Int32
}

func (c *countResolver) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	if c.n != nil {
		c.n.Add(1)
	}
	return c.Resolver.FindDescriptorByName(name)
}

func loadEvents(t *testing.T) *wireproto.Registry {
	t.Helper()
	reg, err := wireproto.Load(context.Background(), wireproto.Sources{
		ProtoFiles: []string{filepath.Join("..", "..", "testdata", "proto", "events.proto")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func mustFileReg(t *testing.T, fd protoreflect.FileDescriptor) *protoregistry.Files {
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

func marshalEvent(t *testing.T, desc protoreflect.MessageDescriptor, name string, temp int32, sensor string, kind protoreflect.EnumNumber, unknown bool) []byte {
	t.Helper()
	msg := dynamicpb.NewMessage(desc)
	msg.Set(desc.Fields().ByName("name"), protoreflect.ValueOfString(name))
	msg.Set(desc.Fields().ByName("temp"), protoreflect.ValueOfInt32(temp))
	pd := desc.Fields().ByName("payload").Message()
	payload := dynamicpb.NewMessage(pd)
	payload.Set(pd.Fields().ByName("sensor"), protoreflect.ValueOfString(sensor))
	msg.Set(desc.Fields().ByName("payload"), protoreflect.ValueOfMessage(payload))
	if kind != 0 {
		msg.Set(desc.Fields().ByName("kind"), protoreflect.ValueOfEnum(kind))
	}
	b, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	if unknown {
		b = protowire.AppendTag(b, 50, protowire.VarintType)
		b = protowire.AppendVarint(b, 9)
	}
	return b
}

func unknownField(raw []byte, num protowire.Number) bool {
	for len(raw) > 0 {
		n, typ, nlen := protowire.ConsumeTag(raw)
		if nlen < 0 {
			return false
		}
		raw = raw[nlen:]
		vlen := protowire.ConsumeFieldValue(n, typ, raw)
		if vlen < 0 {
			return false
		}
		if n == num {
			return true
		}
		raw = raw[vlen:]
	}
	return false
}

func readRaw(t *testing.T, addr string, n int) [][]byte {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn := dialProxy(t, addr, grpc.WithDefaultCallOptions(grpc.ForceCodec(rawCodec{})))
	stream, err := conn.NewStream(ctx, &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}, "/demo.v1.Events/Watch")
	if err != nil {
		t.Fatal(err)
	}
	if err := stream.CloseSend(); err != nil {
		t.Fatal(err)
	}
	var got [][]byte
	for {
		var m rawMessage
		err := stream.RecvMsg(&m)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		got = append(got, append([]byte(nil), m.b...))
	}
	if n >= 0 && len(got) != n {
		t.Fatalf("messages = %d, want %d", len(got), n)
	}
	return got
}

// Ensure the json codec name is distinct from the registered proto codec.
var _ encoding.Codec = namedCodec{}
