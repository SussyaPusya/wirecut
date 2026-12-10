package inspect

import (
	"strings"
	"testing"
)

func TestLineEscapesPreview(t *testing.T) {
	got := Line(7, "upstream_to_client", 3, "/feed", 12, "ws-third-504", "close", []byte("say \"hi\"\nnext"))
	want := `stream=7 dir=upstream_to_client index=3 route=/feed bytes=12 rule=ws-third-504 action=close preview="say \"hi\"\nnext"`
	if got != want {
		t.Fatalf("line = %s", got)
	}
	if strings.Contains(got, "\n") {
		t.Fatal("preview newline was not escaped")
	}
}

func TestLineDefaults(t *testing.T) {
	got := Line(1, "client_to_upstream", 1, "/echo", 0, "", "", nil)
	if !strings.Contains(got, "rule=-") || !strings.Contains(got, "action=forward") || !strings.Contains(got, `preview=""`) {
		t.Fatalf("line = %s", got)
	}
}
