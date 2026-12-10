package proto

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/google/go-cmp/cmp"

	"github.com/SussyaPusya/wirecut/internal/proxy"
)

func TestLoadEventsProto(t *testing.T) {
	reg := loadEvents(t)
	out, ok := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	if !ok || out.Name() != "Event" {
		t.Fatalf("watch response = %v ok=%v", out, ok)
	}
	in, ok := reg.Message("/demo.v1.Events/Watch", proxy.ClientToUpstream)
	if !ok || in.Name() != "WatchRequest" {
		t.Fatalf("watch request = %v ok=%v", in, ok)
	}
	if _, ok := reg.Message("/demo.v1.Events/Missing", proxy.UpstreamToClient); ok {
		t.Fatal("missing method resolved")
	}

	dir := loadDir(t, filepath.Join("..", "..", "testdata", "proto"))
	if _, ok := dir.Message("/demo.v1.Events/Get", proxy.UpstreamToClient); !ok {
		t.Fatal("directory load missed Get")
	}
}

func TestDescriptorSetRoundTrip(t *testing.T) {
	reg := loadEvents(t)
	desc, _ := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	set := &descriptorpb.FileDescriptorSet{
		File: []*descriptorpb.FileDescriptorProto{protodesc.ToFileDescriptorProto(desc.ParentFile())},
	}
	raw, err := proto.Marshal(set)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "events.fds")
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	loaded, err := Load(context.Background(), Sources{DescriptorSets: []string{path}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := loaded.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	if !ok || got.Name() != "Event" {
		t.Fatalf("descriptor set = %v ok=%v", got, ok)
	}
}

func TestProtoImportPath(t *testing.T) {
	dir := t.TempDir()
	extra := filepath.Join(dir, "extra")
	if err := os.Mkdir(extra, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(extra, "b.proto"), []byte(`
syntax = "proto3";
package demo.v1;
message Extra { string sensor = 1; }
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a.proto"), []byte(`
syntax = "proto3";
package demo.v1;
import "b.proto";
message Envelope { Extra extra = 1; }
service Box { rpc Get(Envelope) returns (Envelope); }
`), 0o644); err != nil {
		t.Fatal(err)
	}
	reg, err := Load(context.Background(), Sources{
		ProtoFiles: []string{filepath.Join(dir, "a.proto")},
		ProtoPaths: []string{extra},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient); ok {
		t.Fatal("import fixture registered Events")
	}
	msg, ok := reg.Message("/demo.v1.Box/Get", proxy.ClientToUpstream)
	if !ok || msg.Fields().ByName("extra") == nil {
		t.Fatalf("imported message = %v ok=%v", msg, ok)
	}
}

func TestPreviewEnumNames(t *testing.T) {
	desc := eventDesc(t)
	body := eventBytes(t, desc, "lab", 3, "north", 1, false)
	text, err := Preview(desc, body)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(text, "\n") {
		t.Fatalf("preview is not one line: %s", text)
	}
	for _, want := range []string{`"name":"lab"`, `"temp":3`, `"sensor":"north"`, `"kind":"KIND_HOT"`} {
		if !strings.Contains(text, want) {
			t.Fatalf("preview %s missing %s", text, want)
		}
	}
	if _, err := Preview(desc, []byte{0xff}); err == nil {
		t.Fatal("invalid protobuf decoded")
	}
}

func TestApplySetKeepsUnknown(t *testing.T) {
	desc := eventDesc(t)
	body := eventBytes(t, desc, "lab", 3, "north", 1, true)
	out, err := ApplySet(desc, body, []SetOp{{
		Path:  []Step{{Name: "payload"}, {Name: "sensor"}},
		Value: "oven",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(out, body) {
		t.Fatal("set did not change the payload")
	}
	opts := proto.UnmarshalOptions{DiscardUnknown: false}
	got := dynamicpb.NewMessage(desc)
	if err := opts.Unmarshal(out, got); err != nil {
		t.Fatal(err)
	}
	want := dynamicpb.NewMessage(desc)
	if err := opts.Unmarshal(body, want); err != nil {
		t.Fatal(err)
	}
	sensor := desc.Fields().ByName("payload").Message().Fields().ByName("sensor")
	want.Get(desc.Fields().ByName("payload")).Message().Set(sensor, protoreflect.ValueOfString("oven"))
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Fatal(diff)
	}
	if !hasField(got.GetUnknown(), 50) {
		t.Fatalf("unknown fields = %x", got.GetUnknown())
	}

	cleared, err := ApplySet(desc, body, []SetOp{{
		Path:  []Step{{Name: "payload"}, {Name: "sensor"}},
		Value: nil,
	}})
	if err != nil {
		t.Fatal(err)
	}
	after := dynamicpb.NewMessage(desc)
	if err := opts.Unmarshal(cleared, after); err != nil {
		t.Fatal(err)
	}
	if after.Get(desc.Fields().ByName("payload")).Message().Has(sensor) {
		t.Fatal("null did not clear sensor")
	}
	if after.Get(desc.Fields().ByName("name")).String() != "lab" {
		t.Fatal("clear dropped name")
	}
	if !hasField(after.GetUnknown(), 50) {
		t.Fatal("clear dropped unknown fields")
	}
}

func TestApplySetRejects(t *testing.T) {
	desc := eventDesc(t)
	body := eventBytes(t, desc, "lab", 3, "north", 0, true)
	cases := []struct {
		name string
		ops  []SetOp
	}{
		{name: "missing", ops: []SetOp{{Path: []Step{{Name: "nope"}}, Value: "x"}}},
		{name: "map", ops: []SetOp{{Path: []Step{{Name: "labels"}, {Name: "room"}}, Value: "a"}}},
		{name: "repeated without index", ops: []SetOp{{Path: []Step{{Name: "items"}, {Name: "id"}}, Value: 1}}},
		{name: "index missing", ops: []SetOp{{Path: []Step{{Name: "items"}, {Index: 3, IsIndex: true}, {Name: "id"}}, Value: 1}}},
		{name: "bad bytes", ops: []SetOp{{Path: []Step{{Name: "name"}}, Value: "x"}}},
		{name: "no schema", ops: []SetOp{{Path: []Step{{Name: "name"}}, Value: "x"}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload := body
			d := desc
			if tc.name == "bad bytes" {
				payload = []byte{0xff}
			}
			if tc.name == "no schema" {
				d = nil
			}
			out, err := ApplySet(d, payload, tc.ops)
			if err == nil || out != nil {
				t.Fatalf("out=%x err=%v", out, err)
			}
		})
	}

	// A parent message that is unset can still receive a scalar.
	empty, err := proto.Marshal(dynamicpb.NewMessage(desc))
	if err != nil {
		t.Fatal(err)
	}
	out, err := ApplySet(desc, empty, []SetOp{{
		Path:  []Step{{Name: "payload"}, {Name: "sensor"}},
		Value: "new",
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := Value(desc, out, []Step{{Name: "payload"}, {Name: "sensor"}})
	if !ok || got != "new" {
		t.Fatalf("created sensor = %v ok=%v", got, ok)
	}
}

func TestApplySetRepeatedIndex(t *testing.T) {
	desc := eventDesc(t)
	msg := dynamicpb.NewMessage(desc)
	itemDesc := desc.Fields().ByName("items").Message()
	item := dynamicpb.NewMessage(itemDesc)
	item.Set(itemDesc.Fields().ByName("id"), protoreflect.ValueOfInt32(7))
	msg.Mutable(desc.Fields().ByName("items")).List().Append(protoreflect.ValueOfMessage(item))
	body, err := proto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	out, err := ApplySet(desc, body, []SetOp{{
		Path:  []Step{{Name: "items"}, {Index: 0, IsIndex: true}, {Name: "id"}},
		Value: 9,
	}})
	if err != nil {
		t.Fatal(err)
	}
	got, ok := Value(desc, out, []Step{{Name: "items"}, {Index: 0, IsIndex: true}, {Name: "id"}})
	if !ok || got != int64(9) {
		t.Fatalf("items[0].id = %v ok=%v", got, ok)
	}
}

func TestValuePredicate(t *testing.T) {
	desc := eventDesc(t)
	body := eventBytes(t, desc, "lab", 3, "north", 1, false)
	if got, ok := Value(desc, body, []Step{{Name: "kind"}}); !ok || got != "KIND_HOT" {
		t.Fatalf("kind = %v ok=%v", got, ok)
	}
	if _, ok := Value(desc, []byte{0xff}, []Step{{Name: "name"}}); ok {
		t.Fatal("bad bytes produced a value")
	}
	if _, ok := Value(desc, body, []Step{{Name: "labels"}}); ok {
		t.Fatal("map path resolved")
	}
}

func loadEvents(t *testing.T) *Registry {
	t.Helper()
	reg, err := Load(context.Background(), Sources{
		ProtoFiles: []string{filepath.Join("..", "..", "testdata", "proto", "events.proto")},
	})
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func loadDir(t *testing.T, dir string) *Registry {
	t.Helper()
	reg, err := Load(context.Background(), Sources{ProtoFiles: []string{dir}})
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func eventDesc(t *testing.T) protoreflect.MessageDescriptor {
	t.Helper()
	desc, ok := loadEvents(t).Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	if !ok {
		t.Fatal("no Event descriptor")
	}
	return desc
}

func eventBytes(t *testing.T, desc protoreflect.MessageDescriptor, name string, temp int32, sensor string, kind protoreflect.EnumNumber, unknown bool) []byte {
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

func hasField(raw []byte, num protowire.Number) bool {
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
