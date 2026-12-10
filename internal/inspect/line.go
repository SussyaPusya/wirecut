package inspect

import "fmt"

// PrintPreview is the maximum preview width on a -print=messages line.
const PrintPreview = 120

// Line formats one inspector record for stderr.
// Quotes and newlines in the preview are escaped so the record stays one line.
func Line(streamID uint64, dir string, index uint64, route string, n int, rule, action string, preview []byte) string {
	if rule == "" {
		rule = "-"
	}
	if action == "" {
		action = "forward"
	}
	if len(preview) > PrintPreview {
		preview = preview[:PrintPreview]
	}
	return fmt.Sprintf("stream=%d dir=%s index=%d route=%s bytes=%d rule=%s action=%s preview=%q",
		streamID, dir, index, route, n, rule, action, string(preview))
}
