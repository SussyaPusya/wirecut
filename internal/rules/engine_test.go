package rules

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
	"sync"
	"testing"
	"time"

	gproto "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"

	wireproto "github.com/SussyaPusya/wirecut/internal/proto"
	"github.com/SussyaPusya/wirecut/internal/proxy"
)

func TestCanonicalThirdClose(t *testing.T) {
	e := loadFile(t, "ws-third-504.yaml")
	for _, body := range []string{"one", "two"} {
		d := e.Decide(wsUp("/feed", []byte(body)))
		if d.Matched {
			t.Fatalf("%q matched %+v", body, d)
		}
	}
	d := e.Decide(wsUp("/feed", []byte("three")))
	if !d.Matched || d.Rule != "ws-third-504" || d.Kind != KindClose || d.Delay != 2*time.Second || d.CloseCode != 1011 || d.CloseReason != "504" {
		t.Fatalf("third = %+v", d)
	}
	if d.Payload != nil {
		t.Fatalf("close carried payload %q", d.Payload)
	}
	if again := e.Decide(wsUp("/feed", []byte("four"))); again.Matched {
		t.Fatalf("fourth matched %+v", again)
	}
	if fires := e.Counts()[0].Fires; fires != 1 {
		t.Fatalf("fires = %d", fires)
	}
}

func TestPredicateDoesNotMoveIndex(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: only-a
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 1
      utf8_contains: a
    drop: true
`)
	if d := e.Decide(wsUp("/feed", []byte("b"))); d.Matched {
		t.Fatal(d)
	}
	if d := e.Decide(wsUp("/feed", []byte("a"))); d.Matched {
		t.Fatalf("second message reused index 1: %+v", d)
	}
	if e.Counts()[0].Fires != 0 {
		t.Fatalf("fires = %d", e.Counts()[0].Fires)
	}
}

func TestFailedPredicateFallsThrough(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: picky
    match:
      protocol: websocket
      direction: upstream_to_client
      utf8_contains: nope
    drop: true
  - name: rest
    match:
      protocol: websocket
      direction: upstream_to_client
    drop: true
`)
	d := e.Decide(wsUp("/feed", []byte("hello")))
	if !d.Matched || d.Rule != "rest" || d.Kind != KindDrop {
		t.Fatalf("%+v", d)
	}
	counts := e.Counts()
	if counts[0].Fires != 0 || counts[1].Fires != 1 {
		t.Fatalf("%+v", counts)
	}
}

func TestBothRulesCountBeforeFirstWins(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: first
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 1
    drop: true
  - name: second
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 2
    drop: true
`)
	if d := e.Decide(wsUp("/feed", []byte("a"))); !d.Matched || d.Rule != "first" {
		t.Fatalf("first = %+v", d)
	}
	if d := e.Decide(wsUp("/feed", []byte("b"))); !d.Matched || d.Rule != "second" {
		t.Fatalf("second = %+v; loser counter did not advance on the first message", d)
	}
}

func TestFirstMatchDoesNotFallThrough(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: first
    match:
      protocol: websocket
      direction: upstream_to_client
    drop: true
  - name: second
    match:
      protocol: websocket
      direction: upstream_to_client
    drop: true
`)
	e.Decide(wsUp("/feed", []byte("a")))
	e.Decide(wsUp("/feed", []byte("b")))
	counts := e.Counts()
	if counts[0].Fires != 2 || counts[1].Fires != 0 {
		t.Fatalf("%+v", counts)
	}
}

func TestPathPrefixAndOpcodeAndStreams(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: prefix
    match:
      protocol: websocket
      path: /feed*
      direction: upstream_to_client
      opcode: text
      index: 1
    drop: true
`)
	bin := Input{Protocol: "websocket", Msg: proxy.Message{
		StreamID: 1, Dir: proxy.UpstreamToClient, Route: "/feed",
		Payload: []byte("nope"), WSOpcode: proxy.OpcodeBinary,
	}}
	if e.Decide(bin).Matched {
		t.Fatal("binary counted as text")
	}
	if !e.Decide(wsUp("/feed", []byte("a"))).Matched {
		t.Fatal("/feed")
	}
	if e.Decide(wsUp("/feed", []byte("b"))).Matched {
		t.Fatal("same stream index 2")
	}
	other := Input{Protocol: "websocket", Msg: proxy.Message{
		StreamID: 2, Dir: proxy.UpstreamToClient, Route: "/feedback",
		Payload: []byte("c"), WSOpcode: proxy.OpcodeText,
	}}
	if !e.Decide(other).Matched {
		t.Fatal("other stream or /feedback")
	}
	miss := wsUp("/fee", []byte("d"))
	miss.Msg.StreamID = 3
	if e.Decide(miss).Matched {
		t.Fatal("/fee")
	}
	side := wsUp("/feed", []byte("e"))
	side.Msg.Dir = proxy.ClientToUpstream
	side.Msg.StreamID = 1
	if e.Decide(side).Matched {
		t.Fatal("other direction counted")
	}
}

func TestJSONHexAndUTF8(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: temp
    match:
      protocol: websocket
      direction: upstream_to_client
      json:
        path: temp
        eq: 0
    drop: true
  - name: tags
    match:
      protocol: websocket
      direction: upstream_to_client
      json:
        path: items[0].tags
        contains: hot
    drop: true
  - name: note
    match:
      protocol: websocket
      direction: upstream_to_client
      json:
        path: note
        contains: err
    drop: true
  - name: magic
    match:
      protocol: websocket
      direction: client_to_upstream
      hex_prefix: "00ff"
    drop: true
  - name: text
    match:
      protocol: websocket
      direction: client_to_upstream
      index: 1
      utf8_contains: a
    drop: true
`)
	if d := e.Decide(wsUp("/x", []byte(`{"temp":0}`))); d.Rule != "temp" {
		t.Fatalf("eq = %+v", d)
	}
	if e.Decide(wsUp("/x", []byte(`{"temp":1}`))).Matched {
		t.Fatal("temp 1")
	}
	if e.Decide(wsUp("/x", []byte(`{"temp":"0"}`))).Matched {
		t.Fatal("string zero")
	}
	if d := e.Decide(wsUp("/x", []byte(`{"items":[{"tags":["cold","hot"]}]}`))); d.Rule != "tags" {
		t.Fatalf("contains = %+v", d)
	}
	if d := e.Decide(wsUp("/x", []byte(`{"note":"upstream err"}`))); d.Rule != "note" {
		t.Fatalf("substring = %+v", d)
	}
	if e.Decide(wsUp("/x", []byte(`not json`))).Matched {
		t.Fatal("invalid json matched")
	}

	magic := wsDown([]byte{0x00, 0xff, 0x01})
	if e.Decide(magic).Rule != "magic" {
		t.Fatal("hex prefix")
	}
	bad := wsDown([]byte{0xff, 'a'})
	if e.Decide(bad).Matched {
		t.Fatal("invalid utf-8 counted as a match")
	}
	if e.Decide(wsDown([]byte("a"))).Matched {
		t.Fatal("invalid utf-8 consumed the index")
	}
}

func TestRewriteDuplicateAndFailure(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: set-temp
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 1
    rewrite:
      set:
        - path: temp
          value: 0
        - path: items[0].id
          value: 2
  - name: body
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 2
    rewrite:
      body_hex: "00ff"
  - name: repl
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 3
    rewrite:
      replace: {find: a, replace: b, all: true}
  - name: copy
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 4
    duplicate: true
  - name: broken
    match:
      protocol: websocket
      direction: upstream_to_client
      index: 5
    rewrite:
      set:
        - path: missing
          value: 1
`)
	d := e.Decide(wsUp("/x", []byte(`{"temp":1,"ok":true,"items":[{"id":1}]}`)))
	if d.Kind != KindRewrite || d.RewriteFailed {
		t.Fatalf("%+v", d)
	}
	var got map[string]any
	if err := json.Unmarshal(d.Payload, &got); err != nil {
		t.Fatal(err)
	}
	if got["temp"] != float64(0) || got["ok"] != true {
		t.Fatalf("%s", d.Payload)
	}
	items := got["items"].([]any)
	if items[0].(map[string]any)["id"] != float64(2) {
		t.Fatalf("%s", d.Payload)
	}

	d = e.Decide(wsUp("/x", []byte("old")))
	if !bytes.Equal(d.Payload, []byte{0x00, 0xff}) {
		t.Fatalf("hex = %x", d.Payload)
	}
	d = e.Decide(wsUp("/x", []byte("aaa")))
	if string(d.Payload) != "bbb" {
		t.Fatalf("replace = %q", d.Payload)
	}
	d = e.Decide(wsUp("/x", []byte("same")))
	if d.Kind != KindDuplicate || d.Payload != nil {
		t.Fatalf("duplicate = %+v", d)
	}
	d = e.Decide(wsUp("/x", []byte(`{"temp":1}`)))
	if !d.Matched || !d.RewriteFailed || d.Payload != nil || d.Kind != KindRewrite {
		t.Fatalf("failed rewrite = %+v", d)
	}
	if e.RewriteErrors() != 1 {
		t.Fatalf("rewrite errors = %d", e.RewriteErrors())
	}
	if e.Counts()[4].Fires != 1 {
		t.Fatal("failed rewrite did not fire")
	}
}

func TestDelayOnlyForwards(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: hold
    match:
      protocol: websocket
      direction: upstream_to_client
    delay: 2s
`)
	d := e.Decide(wsUp("/x", []byte("a")))
	if !d.Matched || d.Kind != KindForward || d.Delay != 2*time.Second {
		t.Fatalf("%+v", d)
	}
}

func TestGRPCAndMQTTCanonical(t *testing.T) {
	grpcEng := loadFile(t, "grpc-third-504.yaml")
	ws := wsUp("/demo.v1.Events/Watch", []byte("x"))
	if grpcEng.Decide(ws).Matched {
		t.Fatal("grpc rule matched a websocket input")
	}
	in := Input{Protocol: "grpc", Msg: proxy.Message{
		StreamID: 7, Dir: proxy.UpstreamToClient, Route: "/demo.v1.Events/Watch", Payload: []byte("m"),
	}}
	for i := 0; i < 2; i++ {
		if grpcEng.Decide(in).Matched {
			t.Fatalf("grpc message %d", i+1)
		}
	}
	d := grpcEng.Decide(in)
	if d.Kind != KindStatus || d.StatusCode != 14 || d.StatusText != "504" || d.Delay != 2*time.Second || d.Rule != "grpc-third-504" {
		t.Fatalf("%+v", d)
	}

	mqttEng := loadFile(t, "mqtt-third-504.yaml")
	other := mqttIn("devices/x/y/state")
	if mqttEng.Decide(other).Matched {
		t.Fatal("topic filter")
	}
	hit := mqttIn("devices/lab/state")
	for i := 0; i < 2; i++ {
		if mqttEng.Decide(hit).Matched {
			t.Fatalf("mqtt message %d", i+1)
		}
	}
	d = mqttEng.Decide(hit)
	if d.Kind != KindDrop || d.Delay != 2*time.Second || d.Inject == nil {
		t.Fatalf("%+v", d)
	}
	if d.Inject.Dir != proxy.UpstreamToClient || d.Inject.Topic != "devices/err" || d.Inject.QoS != 0 || string(d.Inject.Payload) != `{"error":"504"}` {
		t.Fatalf("inject %+v", d.Inject)
	}
}

func TestTopicHashMatchesEmptyRemainder(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: all
    match:
      protocol: mqtt
      topic: a/#
      direction: client_to_upstream
    drop: true
`)
	if !e.Decide(mqttIn("a")).Matched || !e.Decide(mqttIn("a/b")).Matched {
		t.Fatal("a/#")
	}
	if e.Decide(mqttIn("b")).Matched {
		t.Fatal("b")
	}
}

func TestDecideConcurrent(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: all
    match:
      protocol: websocket
      direction: upstream_to_client
    drop: true
`)
	var wg sync.WaitGroup
	for stream := uint64(1); stream <= 2; stream++ {
		wg.Add(1)
		go func(id uint64) {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				in := wsUp("/feed", []byte("x"))
				in.Msg.StreamID = id
				if d := e.Decide(in); !d.Matched || d.Rule != "all" {
					t.Errorf("stream %d: %+v", id, d)
					return
				}
			}
		}(stream)
	}
	wg.Wait()
	if e.Counts()[0].Fires != 200 {
		t.Fatalf("fires = %d", e.Counts()[0].Fires)
	}
}

func TestExpectCounts(t *testing.T) {
	e := mustParse(t, `
version: 1
rules:
  - name: all
    match:
      protocol: websocket
      direction: upstream_to_client
    drop: true
`)
	e.Decide(wsUp("/x", []byte("a")))
	if err := e.Expect(map[string]uint64{"all": 1}); err != nil {
		t.Fatal(err)
	}
	if err := e.Expect(map[string]uint64{"all": 2}); err == nil {
		t.Fatal("mismatch accepted")
	}
	if err := e.Expect(nil); err != nil {
		t.Fatal(err)
	}
	var none *Engine
	if err := none.Expect(nil); err != nil {
		t.Fatal(err)
	}
}

func TestGRPCRewriteSet(t *testing.T) {
	reg, err := wireproto.Load(context.Background(), wireproto.Sources{
		ProtoFiles: []string{filepath.Join("..", "..", "testdata", "proto", "events.proto")},
	})
	if err != nil {
		t.Fatal(err)
	}
	desc, ok := reg.Message("/demo.v1.Events/Watch", proxy.UpstreamToClient)
	if !ok {
		t.Fatal("no descriptor")
	}
	msg := dynamicpb.NewMessage(desc)
	msg.Set(desc.Fields().ByName("name"), protoreflect.ValueOfString("lab"))
	msg.Set(desc.Fields().ByName("temp"), protoreflect.ValueOfInt32(3))
	body, err := gproto.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	e := mustParse(t, `
version: 1
rules:
  - name: set-name
    match:
      protocol: grpc
      direction: upstream_to_client
      index: 1
      json:
        path: name
        eq: lab
    rewrite:
      set:
        - path: temp
          value: 0
        - path: payload.sensor
          value: oven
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
	in := Input{
		Protocol: "grpc",
		MsgDesc:  desc,
		Msg: proxy.Message{
			StreamID: 1,
			Dir:      proxy.UpstreamToClient,
			Route:    "/demo.v1.Events/Watch",
			Payload:  body,
		},
	}
	d := e.Decide(in)
	if d.Rule != "set-name" || d.Kind != KindRewrite || d.RewriteFailed || len(d.Payload) == 0 {
		t.Fatalf("%+v", d)
	}
	got := dynamicpb.NewMessage(desc)
	if err := gproto.Unmarshal(d.Payload, got); err != nil {
		t.Fatal(err)
	}
	if got.Get(desc.Fields().ByName("temp")).Int() != 0 {
		t.Fatalf("temp = %d", got.Get(desc.Fields().ByName("temp")).Int())
	}
	sensor := got.Get(desc.Fields().ByName("payload")).Message().Get(desc.Fields().ByName("payload").Message().Fields().ByName("sensor")).String()
	if sensor != "oven" || got.Get(desc.Fields().ByName("name")).String() != "lab" {
		t.Fatalf("name=%s sensor=%s", got.Get(desc.Fields().ByName("name")).String(), sensor)
	}

	// A different stream has no descriptor: the original bytes stay and the counter grows.
	bare := in
	bare.Msg.StreamID = 2
	bare.MsgDesc = nil
	d = e.Decide(bare)
	if !d.RewriteFailed || d.Payload != nil || e.RewriteErrors() != 1 {
		t.Fatalf("%+v errors=%d", d, e.RewriteErrors())
	}
}

func loadFile(t *testing.T, name string) *Engine {
	t.Helper()
	e, err := LoadFiles([]string{filepath.Join("..", "..", "testdata", "rules", name)})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func mustParse(t *testing.T, y string) *Engine {
	t.Helper()
	e, err := Parse("test.yaml", []byte(y))
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func wsUp(route string, payload []byte) Input {
	return Input{Protocol: "websocket", Msg: proxy.Message{
		StreamID: 1,
		Dir:      proxy.UpstreamToClient,
		Route:    route,
		Payload:  payload,
		WSOpcode: proxy.OpcodeText,
	}}
}

func wsDown(payload []byte) Input {
	return Input{Protocol: "websocket", Msg: proxy.Message{
		StreamID: 1,
		Dir:      proxy.ClientToUpstream,
		Route:    "/feed",
		Payload:  payload,
		WSOpcode: proxy.OpcodeBinary,
	}}
}

func mqttIn(topic string) Input {
	return Input{
		Protocol: "mqtt",
		Topic:    topic,
		Msg: proxy.Message{
			StreamID: 1,
			Dir:      proxy.ClientToUpstream,
			Payload:  []byte("x"),
		},
	}
}
