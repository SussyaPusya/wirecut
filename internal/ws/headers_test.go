package ws

import (
	"net/http"
	"testing"
)

func TestForwardHeaders(t *testing.T) {
	h := make(http.Header)
	h.Set("Origin", "http://app.example")
	h.Set("X-Trace", "abc")
	h.Set("Host", "proxy.example")
	h.Set("Content-Length", "0")
	h.Set("Connection", "Upgrade, X-Hop")
	h.Set("Upgrade", "websocket")
	h.Set("Keep-Alive", "timeout=5")
	h.Set("X-Hop", "nope")
	h.Set("Sec-WebSocket-Key", "dGhlIHNhbXBsZSBub25jZQ==")
	h.Set("Sec-WebSocket-Version", "13")
	h.Set("Sec-WebSocket-Extensions", "permessage-deflate")

	out := forwardHeaders(h)
	if got := out.Get("Origin"); got != "http://app.example" {
		t.Fatalf("origin = %q", got)
	}
	if got := out.Get("X-Trace"); got != "abc" {
		t.Fatalf("trace = %q", got)
	}
	for _, dropped := range []string{
		"Host", "Content-Length", "Connection", "Upgrade", "Keep-Alive",
		"X-Hop", "Sec-WebSocket-Key", "Sec-WebSocket-Version", "Sec-WebSocket-Extensions",
	} {
		if v := out.Get(dropped); v != "" {
			t.Fatalf("%s was forwarded: %q", dropped, v)
		}
	}
}
