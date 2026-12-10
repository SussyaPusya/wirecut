package inspect

import (
	"encoding/hex"
	"fmt"
)

// PrintPreview is the maximum preview width on a -print=messages line.
const PrintPreview = 120

// HexPreviewBytes is how much of an undecoded payload is shown as hex.
const HexPreviewBytes = 256

// Decode marks printed when a protobuf body cannot be shown as protojson.
const (
	DecodeNoSchema  = "no_schema"
	DecodeUnmarshal = "unmarshal"
)

// HexPreview is the lowercase hex of the first 256 bytes.
func HexPreview(b []byte) []byte {
	if len(b) > HexPreviewBytes {
		b = b[:HexPreviewBytes]
	}
	dst := make([]byte, hex.EncodedLen(len(b)))
	hex.Encode(dst, b)
	return dst
}

// Line formats one inspector record for stderr.
// Quotes and newlines in the preview are escaped so the record stays one line.
// An empty protocol omits protocol= so the canonical record stays unchanged.
func Line(streamID uint64, dir string, index uint64, route string, n int, rule, action string, preview []byte, protocol string) string {
	return line(streamID, dir, index, route, n, rule, action, preview, "", protocol)
}

// LineDecoded is Line with an optional decode_error mark.
// An empty decodeError leaves that mark off the record.
func LineDecoded(streamID uint64, dir string, index uint64, route string, n int, rule, action string, preview []byte, decodeError, protocol string) string {
	return line(streamID, dir, index, route, n, rule, action, preview, decodeError, protocol)
}

// LineMQTT is Line with the topic and qos of one PUBLISH.
// topic and qos are appended so the shared prefix stays one record.
func LineMQTT(streamID uint64, dir string, index uint64, route string, n int, rule, action string, preview []byte, topic string, qos byte, protocol, decodeError string) string {
	return line(streamID, dir, index, route, n, rule, action, preview, decodeError, protocol) + fmt.Sprintf(" topic=%s qos=%d", topic, qos)
}

func line(streamID uint64, dir string, index uint64, route string, n int, rule, action string, preview []byte, decodeError, protocol string) string {
	if rule == "" {
		rule = "-"
	}
	if action == "" {
		action = "forward"
	}
	if len(preview) > PrintPreview {
		preview = preview[:PrintPreview]
	}
	base := fmt.Sprintf("stream=%d dir=%s index=%d route=%s bytes=%d rule=%s action=%s preview=%q",
		streamID, dir, index, route, n, rule, action, string(preview))
	if protocol != "" {
		base += " protocol=" + protocol
	}
	if decodeError == "" {
		return base
	}
	return base + " decode_error=" + decodeError
}
