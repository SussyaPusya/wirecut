package tlsx

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestInitCreatesKeyAndReusesIt(t *testing.T) {
	dir := t.TempDir()
	ca, err := Init(dir)
	if err != nil {
		t.Fatal(err)
	}
	keyInfo, err := os.Stat(filepath.Join(dir, keyName))
	if err != nil {
		t.Fatal(err)
	}
	if keyInfo.Mode().Perm() != 0o600 {
		t.Fatalf("key mode = %o", keyInfo.Mode().Perm())
	}
	dirInfo, err := os.Stat(dir)
	if err != nil {
		t.Fatal(err)
	}
	if dirInfo.Mode().Perm() != 0o700 {
		t.Fatalf("dir mode = %o", dirInfo.Mode().Perm())
	}
	first := append([]byte(nil), ca.PEM()...)
	if !bytes.Contains(first, []byte("BEGIN CERTIFICATE")) {
		t.Fatalf("pem = %q", first)
	}
	life := ca.Cert().NotAfter.Sub(ca.Cert().NotBefore)
	if life < 3*365*24*time.Hour {
		t.Fatalf("CA lifetime = %s", life)
	}
	if !ca.Cert().IsCA {
		t.Fatal("not a CA")
	}

	again, err := Init(dir)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(first, again.PEM()) {
		t.Fatal("second init rewrote the CA")
	}
}

func TestInitRejectsHalfPair(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, certName), []byte("nope"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Init(dir); err == nil {
		t.Fatal("expected incomplete CA")
	}
}

func TestLeafLifetimeCacheAndNames(t *testing.T) {
	dir := t.TempDir()
	ca, err := Init(dir)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	ca.clock = stubClock{now: now}

	leaf, err := ca.Leaf("Wirecut.Test")
	if err != nil {
		t.Fatal(err)
	}
	if leaf.Leaf.NotAfter.Sub(now) != LeafLifetime {
		t.Fatalf("notAfter delta = %s", leaf.Leaf.NotAfter.Sub(now))
	}
	if now.Sub(leaf.Leaf.NotBefore) != leafSkew {
		t.Fatalf("notBefore delta = %s", now.Sub(leaf.Leaf.NotBefore))
	}
	if len(leaf.Leaf.DNSNames) != 1 || leaf.Leaf.DNSNames[0] != "wirecut.test" {
		t.Fatalf("dns = %v", leaf.Leaf.DNSNames)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca.Cert())
	if _, err := leaf.Leaf.Verify(x509.VerifyOptions{
		Roots:       pool,
		DNSName:     "wirecut.test",
		CurrentTime: now,
	}); err != nil {
		t.Fatal(err)
	}

	again, err := ca.Leaf("wirecut.test")
	if err != nil {
		t.Fatal(err)
	}
	if again != leaf {
		t.Fatal("expected the cached leaf")
	}

	ca.clock = stubClock{now: now.Add(leafCacheTTL)}
	reissued, err := ca.Leaf("wirecut.test")
	if err != nil {
		t.Fatal(err)
	}
	if reissued == leaf || reissued.Leaf.SerialNumber.Cmp(leaf.Leaf.SerialNumber) == 0 {
		t.Fatal("expected a new leaf after the cache hour")
	}

	ipLeaf, err := ca.Leaf("127.0.0.1")
	if err != nil {
		t.Fatal(err)
	}
	if len(ipLeaf.Leaf.IPAddresses) != 1 || !ipLeaf.Leaf.IPAddresses[0].Equal(net.ParseIP("127.0.0.1")) {
		t.Fatalf("ips = %v", ipLeaf.Leaf.IPAddresses)
	}
}

func TestListenerALPN(t *testing.T) {
	dir := t.TempDir()
	ca, err := Init(dir)
	if err != nil {
		t.Fatal(err)
	}
	ws := ca.Listener("websocket", "", nil)
	if len(ws.NextProtos) != 1 || ws.NextProtos[0] != "http/1.1" || contains(ws.NextProtos, "h2") {
		t.Fatalf("websocket protos = %v", ws.NextProtos)
	}
	grpcCfg := ca.Listener("grpc", "", nil)
	if len(grpcCfg.NextProtos) != 1 || grpcCfg.NextProtos[0] != "h2" {
		t.Fatalf("grpc protos = %v", grpcCfg.NextProtos)
	}

	var buf bytes.Buffer
	log := slog.New(slog.NewTextHandler(&buf, nil))
	mqttCfg := ca.Listener("mqtt", "broker.example", log)
	if mqttCfg.NextProtos != nil {
		t.Fatalf("mqtt protos = %v", mqttCfg.NextProtos)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", mqttCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 3 {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			_ = c.(*tls.Conn).Handshake()
			_ = c.Close()
		}
	}()
	for _, proto := range []string{"x-amzn-mqtt-ca", "mqtt", "not-a-protocol"} {
		c, err := tls.Dial("tcp", ln.Addr().String(), &tls.Config{
			InsecureSkipVerify: true,
			ServerName:         "broker.example",
			NextProtos:         []string{proto},
		})
		if err != nil {
			t.Fatalf("dial %s: %v", proto, err)
		}
		_ = c.Close()
	}
	<-done
	if got := strings.Count(buf.String(), "alpn"); got != 1 {
		t.Fatalf("alpn logs = %d, stderr = %s", got, buf.String())
	}

	wsLn, err := tls.Listen("tcp", "127.0.0.1:0", ws)
	if err != nil {
		t.Fatal(err)
	}
	defer wsLn.Close()
	errCh := make(chan error, 1)
	go func() {
		c, err := wsLn.Accept()
		if err != nil {
			errCh <- err
			return
		}
		errCh <- c.(*tls.Conn).Handshake()
		_ = c.Close()
	}()
	client, err := tls.Dial("tcp", wsLn.Addr().String(), &tls.Config{
		InsecureSkipVerify: true,
		ServerName:         "only-h2.example",
		NextProtos:         []string{"h2"},
	})
	if err == nil {
		_ = client.Close()
		t.Fatal("websocket listener accepted an h2-only client")
	}
	if hs := <-errCh; hs == nil {
		t.Fatal("server handshake succeeded for h2-only client")
	}

	share, err := ca.Leaf("shared.example")
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca.Cert())
	if _, err := share.Leaf.Verify(x509.VerifyOptions{Roots: pool, DNSName: "shared.example"}); err != nil {
		t.Fatal(err)
	}
	fallback, err := ca.Listener("websocket", "fallback.example", nil).GetCertificate(&tls.ClientHelloInfo{})
	if err != nil {
		t.Fatal(err)
	}
	if len(fallback.Leaf.DNSNames) != 1 || fallback.Leaf.DNSNames[0] != "fallback.example" {
		t.Fatalf("fallback = %v", fallback.Leaf.DNSNames)
	}
	if _, err := ca.Listener("websocket", "", nil).GetCertificate(&tls.ClientHelloInfo{}); err == nil {
		t.Fatal("expected an error without SNI or -advertise-name")
	}

	grpcLeaf, err := ca.Listener("grpc", "", nil).GetCertificate(&tls.ClientHelloInfo{ServerName: "grpc.example"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := grpcLeaf.Leaf.Verify(x509.VerifyOptions{Roots: pool, DNSName: "grpc.example"}); err != nil {
		t.Fatal(err)
	}
}

func TestUpstreamLoadsOperatorKey(t *testing.T) {
	dir := t.TempDir()
	certPEM, keyPEM := selfSignedPair(t)
	certFile := filepath.Join(dir, "device.pem")
	keyFile := filepath.Join(dir, "device.key")
	if err := os.WriteFile(certFile, certPEM, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, keyPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err := Upstream(certFile, certFile, keyFile, false)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RootCAs == nil || len(cfg.Certificates) != 1 {
		t.Fatalf("roots=%v certs=%d", cfg.RootCAs != nil, len(cfg.Certificates))
	}
	if cfg.InsecureSkipVerify {
		t.Fatal("verification disabled")
	}
	got, err := x509.MarshalPKIXPublicKey(cfg.Certificates[0].PrivateKey.(*ecdsa.PrivateKey).Public())
	if err != nil {
		t.Fatal(err)
	}
	block, _ := pem.Decode(certPEM)
	wantCert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		t.Fatal(err)
	}
	want, err := x509.MarshalPKIXPublicKey(wantCert.PublicKey)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatal("upstream key is not the file the operator passed")
	}

	insecure, err := Upstream("", "", "", true)
	if err != nil || !insecure.InsecureSkipVerify {
		t.Fatalf("insecure = %+v err=%v", insecure, err)
	}
	if _, err := Upstream("", certFile, "", false); err == nil {
		t.Fatal("expected both cert and key")
	}
}

func TestDirPrefersFlagThenEnv(t *testing.T) {
	t.Setenv("WIRECUT_HOME", filepath.Join(t.TempDir(), "from-env"))
	flagDir := filepath.Join(t.TempDir(), "from-flag")
	got, err := Dir(flagDir)
	if err != nil {
		t.Fatal(err)
	}
	if got != flagDir {
		t.Fatalf("flag dir = %s", got)
	}
	got, err = Dir("")
	if err != nil {
		t.Fatal(err)
	}
	want, _ := filepath.Abs(os.Getenv("WIRECUT_HOME"))
	if got != want {
		t.Fatalf("env dir = %s, want %s", got, want)
	}
	if PEMPath(got) != filepath.Join(got, "ca.pem") {
		t.Fatal(PEMPath(got))
	}
}

type stubClock struct{ now time.Time }

func (s stubClock) Now() time.Time { return s.now }

func (s stubClock) Sleep(context.Context, time.Duration) error { return nil }

func contains(ss []string, want string) bool {
	for _, s := range ss {
		if s == want {
			return true
		}
	}
	return false
}

func selfSignedPair(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "device"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
}
