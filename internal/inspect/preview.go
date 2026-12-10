package inspect

import (
	"bytes"
	"encoding/json"
	"unicode/utf8"
)

// bodyPreviewCap matches the per-entry inspector preview.
// A longer text body is cut here so the preview copy stays bounded.
const bodyPreviewCap = 4096

// BodyPreview is the inspector text for a payload that is not decoded as protobuf.
// JSON that fits in the preview cap is compacted to one value. Valid text is kept.
// Any other body is hex, with decode_error unmarshal.
// The scan stays inside the preview cap so a large body does not stall the writer.
func BodyPreview(payload []byte) (preview []byte, decodeError string) {
	if len(payload) > 0 && len(payload) <= bodyPreviewCap && json.Valid(payload) {
		var buf bytes.Buffer
		if err := json.Compact(&buf, payload); err == nil {
			return buf.Bytes(), ""
		}
	}
	if text, ok := textPrefix(payload); ok {
		return text, ""
	}
	return HexPreview(payload), DecodeUnmarshal
}

// textPrefix copies up to bodyPreviewCap of valid text.
// A truncated rune at the cap is left off. An invalid byte means the body is not text.
func textPrefix(payload []byte) ([]byte, bool) {
	n := 0
	for n < len(payload) && n < bodyPreviewCap {
		r, size := utf8.DecodeRune(payload[n:])
		if r == utf8.RuneError && size == 1 {
			return nil, false
		}
		if n+size > bodyPreviewCap {
			break
		}
		n += size
	}
	return append([]byte(nil), payload[:n]...), true
}
