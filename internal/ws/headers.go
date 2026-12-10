package ws

import (
	"net/http"
	"strings"
)

// hopByHop are headers that must not be copied onto the upstream handshake.
// Sec-WebSocket-* is also dropped: the WebSocket library builds that family.
var hopByHop = map[string]struct{}{
	"Connection":        {},
	"Upgrade":           {},
	"Proxy-Connection":  {},
	"Keep-Alive":        {},
	"Transfer-Encoding": {},
	"Te":                {},
	"Trailer":           {},
	"Host":              {},
	"Content-Length":    {},
}

// forwardHeaders copies the client handshake headers that belong to the
// upstream request. Origin is preserved. Host is not: the dialer sets it
// from the upstream address.
func forwardHeaders(h http.Header) http.Header {
	skip := make(map[string]struct{}, len(hopByHop)+4)
	for k := range hopByHop {
		skip[k] = struct{}{}
	}
	for _, v := range h.Values("Connection") {
		for _, token := range strings.Split(v, ",") {
			token = http.CanonicalHeaderKey(strings.TrimSpace(token))
			if token == "" {
				continue
			}
			skip[token] = struct{}{}
		}
	}

	out := make(http.Header)
	for k, vs := range h {
		ck := http.CanonicalHeaderKey(k)
		if _, ok := skip[ck]; ok {
			continue
		}
		if strings.HasPrefix(ck, "Sec-Websocket-") {
			continue
		}
		for _, v := range vs {
			out.Add(ck, v)
		}
	}
	return out
}

// offeredSubprotocols reads Sec-WebSocket-Protocol in client order.
func offeredSubprotocols(r *http.Request) []string {
	var out []string
	for _, v := range r.Header.Values("Sec-WebSocket-Protocol") {
		for _, part := range strings.Split(v, ",") {
			part = strings.TrimSpace(part)
			if part != "" {
				out = append(out, part)
			}
		}
	}
	return out
}
