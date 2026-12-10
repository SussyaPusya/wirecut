package cli

import (
	"bufio"
	"bytes"
	"context"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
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
		{name: "unknown", args: []string{"nope"}},
		{name: "proxy missing listen", args: []string{"proxy", "-protocol", "websocket"}},
		{name: "proxy missing protocol", args: []string{"proxy", "-listen", "127.0.0.1:0"}},
		{name: "mqtt without upstream", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "mqtt"}},
		{name: "mqtt-ws without upstream", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "mqtt-ws"}},
		{name: "bad tls", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-tls", "nope"}},
		{name: "cert without files", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-tls", "cert"}},
		{name: "upstream cert without key", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-upstream", "127.0.0.1:1", "-upstream-tls", "-upstream-cert", "device.pem"}},
		{name: "upstream tls without upstream", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-upstream-tls"}},
		{name: "advertise without mitm", args: []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-advertise-name", "app.example"}},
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

func TestTUIRequiresTerminal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var out, errBuf bytes.Buffer
	code := Execute(ctx, []string{"tui", "-listen", "127.0.0.1:0", "-protocol", "websocket"}, &out, &errBuf)
	if code != ExitUsage || out.Len() != 0 || !strings.Contains(errBuf.String(), "tui requires a terminal") {
		t.Fatalf("code = %d stdout=%q stderr=%s", code, out.String(), errBuf.String())
	}
}

func TestMQTTWSListens(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var out safeBuf
	var errBuf bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- Execute(ctx, []string{
			"proxy", "-listen", "127.0.0.1:0", "-upstream", "127.0.0.1:1",
			"-protocol", "mqtt-ws", "-grace", "200ms",
		}, &out, &errBuf)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && !strings.HasPrefix(out.String(), "addr=") {
		time.Sleep(5 * time.Millisecond)
	}
	if !strings.HasPrefix(out.String(), "addr=") {
		cancel()
		t.Fatalf("stdout %q stderr %s", out.String(), errBuf.String())
	}
	cancel()
	select {
	case code := <-done:
		if code != ExitOK {
			t.Fatalf("code %d stderr %s stdout %q", code, errBuf.String(), out.String())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("proxy did not exit")
	}
}

type safeBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *safeBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *safeBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

func TestMQTTRequiresUpstream(t *testing.T) {
	for _, proto := range []string{"mqtt", "mqtt-ws"} {
		t.Run(proto, func(t *testing.T) {
			var out, errBuf bytes.Buffer
			code := Execute(context.Background(), []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", proto}, &out, &errBuf)
			if code != ExitUsage || out.Len() != 0 || !strings.Contains(errBuf.String(), "mqtt requires -upstream") {
				t.Fatalf("code = %d, stdout = %q, stderr = %s", code, out.String(), errBuf.String())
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

func TestCheck(t *testing.T) {
	var out, errBuf bytes.Buffer
	code := Execute(context.Background(), []string{"check"}, &out, &errBuf)
	if code != ExitUsage || out.Len() != 0 {
		t.Fatalf("code = %d, stdout = %q, stderr = %s", code, out.String(), errBuf.String())
	}

	canonical := filepath.Join("..", "..", "testdata", "rules", "ws-third-504.yaml")
	out.Reset()
	errBuf.Reset()
	code = Execute(context.Background(), []string{"check", "-rules", canonical}, &out, &errBuf)
	if code != ExitOK || out.Len() != 0 {
		t.Fatalf("code = %d, stdout = %q, stderr = %s", code, out.String(), errBuf.String())
	}

	dir := filepath.Join("..", "..", "testdata", "rules", "invalid")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		out.Reset()
		errBuf.Reset()
		code = Execute(context.Background(), []string{"check", "-rules", filepath.Join(dir, entry.Name())}, &out, &errBuf)
		if code != ExitUsage || out.Len() != 0 || errBuf.Len() == 0 {
			t.Fatalf("%s: code = %d, stdout = %q, stderr = %s", entry.Name(), code, out.String(), errBuf.String())
		}
		if entry.Name() == "http-status.yaml" && !strings.Contains(errBuf.String(), "для индекса 3 используйте grpc_status, канон UNAVAILABLE и message \"504\"") {
			t.Fatalf("stderr = %s", errBuf.String())
		}
	}
}

func TestProtoFlags(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var out, errBuf bytes.Buffer
	code := Execute(ctx, []string{
		"proxy", "-listen", "127.0.0.1:0", "-protocol", "grpc",
		"-proto", filepath.Join("..", "..", "testdata", "proto", "missing.proto"),
	}, &out, &errBuf)
	if code != ExitUsage || out.Len() != 0 || !strings.Contains(errBuf.String(), "proto") {
		t.Fatalf("code = %d stdout=%q stderr=%s", code, out.String(), errBuf.String())
	}

	bad := filepath.Join(t.TempDir(), "bad.fds")
	if err := os.WriteFile(bad, []byte("not a descriptor"), 0o644); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	errBuf.Reset()
	code = Execute(ctx, []string{
		"proxy", "-listen", "127.0.0.1:0", "-protocol", "grpc",
		"-descriptor-set", bad,
	}, &out, &errBuf)
	if code != ExitUsage || out.Len() != 0 {
		t.Fatalf("code = %d stdout=%q stderr=%s", code, out.String(), errBuf.String())
	}
}

func TestProxyRulesBeforeBind(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var out, errBuf bytes.Buffer
	bad := filepath.Join("..", "..", "testdata", "rules", "invalid", "unknown.yaml")
	code := Execute(ctx, []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-rules", bad}, &out, &errBuf)
	if code != ExitUsage || out.Len() != 0 {
		t.Fatalf("code = %d, stdout = %q, stderr = %s", code, out.String(), errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = Execute(ctx, []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "websocket", "-expect", "missing=1"}, &out, &errBuf)
	if code != ExitUsage || out.Len() != 0 || !strings.Contains(errBuf.String(), "unknown rule missing") {
		t.Fatalf("code = %d, stdout = %q, stderr = %s", code, out.String(), errBuf.String())
	}
}

func TestGRPCProxyStub(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	var stdout, stderr bytes.Buffer
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- Execute(ctx, []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "grpc", "-grace", "1s"}, pw, &stderr)
		_ = pw.Close()
	}()
	line, err := bufio.NewReader(pr).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "addr=") {
		cancel()
		t.Fatalf("addr = %q err=%v stderr=%s", line, err, stderr.String())
	}
	addr := strings.TrimSpace(strings.TrimPrefix(line, "addr="))
	conn, err := grpc.NewClient("passthrough:///"+addr,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithDisableServiceConfig(),
	)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	defer conn.Close()
	callCtx, callCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer callCancel()
	invokeErr := conn.Invoke(callCtx, "/demo.v1.Events/Get", wrapperspb.String("x"), &wrapperspb.StringValue{})
	st, _ := status.FromError(invokeErr)
	if st.Code() != codes.Unimplemented {
		t.Fatalf("status = %v", invokeErr)
	}
	cancel()
	select {
	case code := <-codeCh:
		if code != 0 {
			t.Fatalf("exit = %d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not exit")
	}
}

func TestCleartextOnlyWhenTLSOff(t *testing.T) {
	off := tlsSettings{mode: "off", listen: "0.0.0.0:80"}
	if err := off.validate(); err == nil {
		t.Fatal("expected cleartext to be refused")
	}
	off.allowClear = true
	if err := off.validate(); err != nil {
		t.Fatal(err)
	}
	loop := tlsSettings{mode: "off", listen: "127.0.0.1:80"}
	if err := loop.validate(); err != nil {
		t.Fatal(err)
	}
	mitm := tlsSettings{mode: "mitm", listen: "0.0.0.0:443"}
	if err := mitm.validate(); err != nil {
		t.Fatal(err)
	}
	cert := tlsSettings{mode: "cert", listen: "192.0.2.10:443", certFile: "c.pem", keyFile: "c.key"}
	if err := cert.validate(); err != nil {
		t.Fatal(err)
	}
}

func TestCACommands(t *testing.T) {
	home := t.TempDir()
	var out, errBuf bytes.Buffer
	code := Execute(context.Background(), []string{"ca"}, &out, &errBuf)
	if code != ExitUsage || out.Len() != 0 {
		t.Fatalf("code = %d stdout=%q stderr=%s", code, out.String(), errBuf.String())
	}

	out.Reset()
	errBuf.Reset()
	code = Execute(context.Background(), []string{"ca", "path", "-home", home}, &out, &errBuf)
	if code != ExitOK || errBuf.Len() != 0 {
		t.Fatalf("path code = %d stdout=%q stderr=%s", code, out.String(), errBuf.String())
	}
	wantPath := filepath.Join(home, "ca.pem")
	if out.String() != wantPath+"\n" {
		t.Fatalf("path stdout = %q", out.String())
	}

	out.Reset()
	errBuf.Reset()
	code = Execute(context.Background(), []string{"ca", "init", "-home", home}, &out, &errBuf)
	if code != ExitOK || out.Len() != 0 {
		t.Fatalf("init code = %d stdout=%q stderr=%s", code, out.String(), errBuf.String())
	}
	if !strings.Contains(errBuf.String(), "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH") || !strings.Contains(errBuf.String(), "SSL_CERT_FILE") {
		t.Fatalf("init stderr = %s", errBuf.String())
	}
	info, err := os.Stat(filepath.Join(home, "ca.key"))
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("key mode = %o", info.Mode().Perm())
	}
	first, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatal(err)
	}

	out.Reset()
	errBuf.Reset()
	code = Execute(context.Background(), []string{"ca", "init", "-home", home}, &out, &errBuf)
	if code != ExitOK || out.Len() != 0 {
		t.Fatalf("second init code = %d stdout=%q stderr=%s", code, out.String(), errBuf.String())
	}
	second, err := os.ReadFile(wantPath)
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != string(second) {
		t.Fatal("ca init rewrote an existing CA")
	}
}

func TestMITMListenerStarts(t *testing.T) {
	t.Setenv("WIRECUT_HOME", t.TempDir())
	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	var stderr bytes.Buffer
	codeCh := make(chan int, 1)
	go func() {
		codeCh <- Execute(ctx, []string{
			"proxy", "-listen", "127.0.0.1:0", "-protocol", "grpc", "-tls", "mitm", "-grace", "0",
		}, pw, &stderr)
		_ = pw.Close()
	}()
	line, err := bufio.NewReader(pr).ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "addr=") {
		cancel()
		t.Fatalf("addr = %q err=%v stderr=%s", line, err, stderr.String())
	}
	if strings.Contains(line, "GRPC_DEFAULT") || strings.Contains(line, "SSL_CERT_FILE") {
		t.Fatalf("stdout = %q", line)
	}
	if !strings.Contains(stderr.String(), "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH") || !strings.Contains(stderr.String(), "SSL_CERT_FILE") {
		cancel()
		t.Fatalf("stderr = %s", stderr.String())
	}
	cancel()
	select {
	case code := <-codeCh:
		if code != 0 {
			t.Fatalf("exit = %d stderr=%s", code, stderr.String())
		}
	case <-time.After(5 * time.Second):
		t.Fatal("proxy did not exit")
	}
}
