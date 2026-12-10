package inspect

import (
	"bytes"
	"strings"
	"testing"
)

func TestLineEscapesPreview(t *testing.T) {
	got := Line(7, "upstream_to_client", 3, "/feed", 12, "ws-third-504", "close", []byte("say \"hi\"\nnext"), "")
	want := `stream=7 dir=upstream_to_client index=3 route=/feed bytes=12 rule=ws-third-504 action=close preview="say \"hi\"\nnext"`
	if got != want {
		t.Fatalf("line = %s", got)
	}
	if strings.Contains(got, "\n") {
		t.Fatal("preview newline was not escaped")
	}
}

func TestLineDefaults(t *testing.T) {
	got := Line(1, "client_to_upstream", 1, "/echo", 0, "", "", nil, "")
	if !strings.Contains(got, "rule=-") || !strings.Contains(got, "action=forward") || !strings.Contains(got, `preview=""`) {
		t.Fatalf("line = %s", got)
	}
}

func TestLineMQTT(t *testing.T) {
	got := LineMQTT(1, "client_to_upstream", 3, "devices/lab/state", 16, "mqtt-third-504", "drop", []byte(`{"error":"504"}`), "devices/lab/state", 1, "mqtt", "")
	if !strings.Contains(got, "topic=devices/lab/state") || !strings.Contains(got, "qos=1") || !strings.Contains(got, "action=drop") || !strings.Contains(got, "protocol=mqtt") {
		t.Fatalf("line = %s", got)
	}
	if strings.Contains(got, "\n") {
		t.Fatal("mqtt line broke")
	}
}

func TestLineDecodeError(t *testing.T) {
	raw := bytes.Repeat([]byte{0xff}, 300)
	preview := HexPreview(raw)
	if len(preview) != HexPreviewBytes*2 {
		t.Fatalf("hex len = %d", len(preview))
	}
	got := LineDecoded(1, "upstream_to_client", 2, "/demo.v1.Events/Watch", len(raw), "", "forward", preview, DecodeNoSchema, "grpc")
	if !strings.Contains(got, "decode_error=no_schema") || !strings.Contains(got, "protocol=grpc") || strings.Contains(got, "\n") {
		t.Fatalf("line = %s", got)
	}
	if !strings.HasPrefix(got, "stream=1 ") {
		t.Fatalf("line = %s", got)
	}
}

func TestLineProtocolOptional(t *testing.T) {
	plain := Line(1, "upstream_to_client", 3, "/feed", 2, "ws-third-504", "close", []byte("ok"), "")
	if strings.Contains(plain, "protocol=") {
		t.Fatalf("line = %s", plain)
	}
	got := Line(1, "upstream_to_client", 3, "/feed", 2, "ws-third-504", "close", []byte("ok"), "websocket")
	if !strings.Contains(got, "protocol=websocket") || !strings.HasPrefix(got, "stream=1 dir=upstream_to_client") {
		t.Fatalf("line = %s", got)
	}
}

func TestBodyPreviewJSONAndHex(t *testing.T) {
	got, errMark := BodyPreview([]byte("{\n  \"a\": 1\n}"))
	if errMark != "" || string(got) != `{"a":1}` {
		t.Fatalf("json preview = %q %s", got, errMark)
	}
	got, errMark = BodyPreview([]byte("secret"))
	if errMark != "" || string(got) != "secret" {
		t.Fatalf("text preview = %q %s", got, errMark)
	}
	got, errMark = BodyPreview([]byte{0xff, 0x00})
	if errMark != DecodeUnmarshal || string(got) != "ff00" {
		t.Fatalf("hex preview = %q %s", got, errMark)
	}
	line := LineDecoded(1, "client_to_upstream", 1, "/echo", 2, "", "", got, errMark, "websocket")
	if !strings.Contains(line, `preview="ff00"`) || !strings.Contains(line, "decode_error=unmarshal") || !strings.Contains(line, "protocol=websocket") {
		t.Fatalf("line = %s", line)
	}
}
