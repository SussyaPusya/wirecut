package cli

import (
	"bytes"
	"context"
	"net"
	"strings"
	"testing"
	"time"
)

func TestVersion(t *testing.T) {
	var out, errBuf bytes.Buffer
	code := Execute(context.Background(), []string{"version"}, &out, &errBuf)
	if code != ExitOK {
		t.Fatalf("code = %d, stderr = %s", code, errBuf.String())
	}
	if out.String() != "wirecut "+Version+"\n" {
		t.Fatalf("stdout = %q", out.String())
	}
}

func TestUsage(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{name: "no command", args: nil},
		{name: "unknown", args: []string{"tui"}},
		{name: "proxy missing listen", args: []string{"proxy", "-protocol", "websocket"}},
		{name: "proxy missing protocol", args: []string{"proxy", "-listen", "127.0.0.1:0"}},
		{name: "grpc not in this slice", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "grpc"}},
		{name: "tls not in this slice", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-tls", "mitm"}},
		{name: "bad print", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-print", "yaml"}},
		{name: "public cleartext", args: []string{"proxy", "-listen", "0.0.0.0:0", "-protocol", "websocket"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			var out, errBuf bytes.Buffer
			code := Execute(ctx, tc.args, &out, &errBuf)
			if code != ExitUsage {
				t.Fatalf("code = %d, stdout = %q, stderr = %s", code, out.String(), errBuf.String())
			}
			if out.Len() != 0 {
				t.Fatalf("stdout = %q", out.String())
			}
		})
	}
}

func TestBindFailure(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var out, errBuf bytes.Buffer
	code := Execute(ctx, []string{"proxy", "-listen", ln.Addr().String(), "-protocol", "websocket"}, &out, &errBuf)
	if code != ExitBind {
		t.Fatalf("code = %d, stderr = %s", code, errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "bind") {
		t.Fatalf("stderr = %s", errBuf.String())
	}
}
