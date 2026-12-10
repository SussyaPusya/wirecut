package ws_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/SussyaPusya/wirecut/internal/cli"
)

// TestWSSHandshakeTrustsOnlyNewCA is the one TLS integration test.
// Every other CI test stays on plaintext. The client trusts only the CA
// `wirecut ca init` just wrote, not the system store.
func TestWSSHandshakeTrustsOnlyNewCA(t *testing.T) {
	home := t.TempDir()
	t.Setenv("WIRECUT_HOME", home)

	var initOut, initErr bytes.Buffer
	if code := cli.Execute(context.Background(), []string{"ca", "init"}, &initOut, &initErr); code != cli.ExitOK || initOut.Len() != 0 {
		t.Fatalf("init code=%d stdout=%q stderr=%s", code, initOut.String(), initErr.String())
	}
	if !strings.Contains(initErr.String(), "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH") || !strings.Contains(initErr.String(), "SSL_CERT_FILE") {
		t.Fatalf("init stderr = %s", initErr.String())
	}

	var pathOut, pathErr bytes.Buffer
	if code := cli.Execute(context.Background(), []string{"ca", "path"}, &pathOut, &pathErr); code != cli.ExitOK || pathErr.Len() != 0 {
		t.Fatalf("path code=%d stdout=%q stderr=%s", code, pathOut.String(), pathErr.String())
	}
	pemPath := strings.TrimSpace(pathOut.String())
	if strings.Contains(pathOut.String(), "\n") && strings.Count(pathOut.String(), "\n") != 1 {
		t.Fatalf("path stdout = %q", pathOut.String())
	}
	pemBytes, err := os.ReadFile(pemPath)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("ca.pem has no certificate")
	}

	up := echoServer(t)
	defer up.Close()
	proxy := startProxy(t, "-upstream", hostOf(t, up.URL), "-tls", "mitm")
	if !strings.Contains(proxy.stderr.String(), "GRPC_DEFAULT_SSL_ROOTS_FILE_PATH") || !strings.Contains(proxy.stderr.String(), "SSL_CERT_FILE") {
		t.Fatalf("proxy stderr = %s", proxy.stderr.String())
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	dial := func(roots *x509.CertPool) (*websocket.Conn, error) {
		t.Helper()
		tr := &http.Transport{
			Proxy: nil,
			TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS12,
				RootCAs:    roots,
				ServerName: "wirecut.test",
				NextProtos: []string{"http/1.1"},
			},
			TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
		}
		conn, _, err := websocket.Dial(ctx, "wss://"+proxy.addr+"/feed", &websocket.DialOptions{
			HTTPClient:      &http.Client{Transport: tr},
			CompressionMode: websocket.CompressionDisabled,
		})
		return conn, err
	}

	if conn, err := dial(x509.NewCertPool()); err == nil {
		conn.CloseNow()
		t.Fatal("handshake succeeded with an empty trust store")
	}

	raw, err := tls.Dial("tcp", proxy.addr, &tls.Config{
		MinVersion: tls.VersionTLS12,
		RootCAs:    pool,
		ServerName: "wirecut.test",
		NextProtos: []string{"http/1.1"},
	})
	if err != nil {
		t.Fatal(err)
	}
	leaf := raw.ConnectionState().PeerCertificates[0]
	if len(leaf.DNSNames) != 1 || leaf.DNSNames[0] != "wirecut.test" {
		_ = raw.Close()
		t.Fatalf("leaf names = %v", leaf.DNSNames)
	}
	remain := time.Until(leaf.NotAfter)
	if remain < 23*time.Hour || remain > 24*time.Hour+time.Minute {
		_ = raw.Close()
		t.Fatalf("leaf remaining = %s", remain)
	}
	_ = raw.Close()

	conn, err := dial(pool)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.CloseNow()
	if err := conn.Write(ctx, websocket.MessageText, []byte("hello")); err != nil {
		t.Fatal(err)
	}
	typ, msg, err := conn.Read(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if typ != websocket.MessageText || string(msg) != "hello" {
		t.Fatalf("echo = %v %q", typ, msg)
	}

	code := proxy.stop(t)
	if code != 0 {
		t.Fatalf("exit = %d stderr=%s", code, proxy.stderr.String())
	}
	stdout := proxy.stdout.String()
	if !strings.HasPrefix(stdout, "addr=") || strings.Contains(stdout, "SSL_CERT_FILE") || strings.Count(stdout, "\n") != 1 {
		t.Fatalf("stdout = %q", stdout)
	}
}
