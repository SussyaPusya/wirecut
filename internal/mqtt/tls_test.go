package mqtt_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log"
	"log/slog"
	"math/big"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/eclipse/paho.golang/autopaho"
	"github.com/eclipse/paho.golang/paho"
	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	mochi "github.com/mochi-mqtt/server/v2"
	"github.com/mochi-mqtt/server/v2/hooks/auth"
	"github.com/mochi-mqtt/server/v2/listeners"

	"github.com/SussyaPusya/wirecut/internal/cli"
)

// TestListenerTLSAndUpstreamMTLS publishes through a TLS listener to a broker
// that requires a client certificate. The listener certificate and the device
// certificate are issued by different CAs. The device pair is the files passed
// as -upstream-cert and -upstream-key.
func TestListenerTLSAndUpstreamMTLS(t *testing.T) {
	dir := t.TempDir()
	listenerCA := newCA(t, "listener")
	deviceCA := newCA(t, "device")
	brokerCA := newCA(t, "broker")
	listenerLeaf := newLeaf(t, listenerCA, "wirecut.test", false, []string{"wirecut.test"}, nil)
	deviceLeaf := newLeaf(t, deviceCA, "device-1", true, nil, nil)
	brokerLeaf := newLeaf(t, brokerCA, "127.0.0.1", false, nil, []net.IP{net.ParseIP("127.0.0.1")})
	if bytes.Equal(listenerCA.cert.Raw, deviceCA.cert.Raw) {
		t.Fatal("listener and device CAs are the same")
	}

	listenerCert := writePair(t, dir, "listener", listenerLeaf)
	listenerKey := writeKey(t, dir, "listener", listenerLeaf)
	deviceCert := writePair(t, dir, "device", deviceLeaf)
	deviceKey := writeKey(t, dir, "device", deviceLeaf)
	brokerCAPath := writePEM(t, dir, "broker-ca.pem", brokerCA.certPEM)

	brokerPool := poolOf(t, brokerCA.certPEM)
	devicePool := poolOf(t, deviceCA.certPEM)
	listenerPool := poolOf(t, listenerCA.certPEM)
	brokerTLSCert := tlsCert(t, brokerLeaf)
	deviceTLSCert := tlsCert(t, deviceLeaf)

	brokerCfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{brokerTLSCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
		ClientCAs:    devicePool,
	}
	brokerAddr := startMochiMTLS(t, brokerCfg)

	bare := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: brokerPool, ServerName: "127.0.0.1"}
	if err := tlsSessionStaysOpen(brokerAddr, bare); err == nil {
		t.Fatalf("broker %s kept a TLS session open without a device certificate", brokerAddr)
	}
	withDevice := bare.Clone()
	withDevice.Certificates = []tls.Certificate{deviceTLSCert}
	if err := tlsSessionStaysOpen(brokerAddr, withDevice); err != nil {
		t.Fatal(err)
	}

	got := make(chan string, 1)
	sub := pahomqtt.NewClientOptions().AddBroker("ssl://" + brokerAddr)
	sub.SetClientID("mtls-sub")
	sub.SetProtocolVersion(4)
	sub.SetAutoReconnect(false)
	sub.SetConnectRetry(false)
	sub.SetConnectTimeout(3 * time.Second)
	sub.SetTLSConfig(withDevice)
	subClient := pahomqtt.NewClient(sub)
	tok := subClient.Connect()
	if !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatalf("subscriber: %v", tok.Error())
	}
	t.Cleanup(func() { subClient.Disconnect(200) })
	if tok := subClient.Subscribe("lab/state", 0, func(_ pahomqtt.Client, m pahomqtt.Message) {
		got <- string(m.Payload())
	}); !tok.WaitTimeout(3*time.Second) || tok.Error() != nil {
		t.Fatal(tok.Error())
	}

	proxy := startMQTTProxy(t,
		"-upstream", brokerAddr,
		"-tls", "cert",
		"-tls-cert", listenerCert,
		"-tls-key", listenerKey,
		"-upstream-tls",
		"-upstream-ca", brokerCAPath,
		"-upstream-cert", deviceCert,
		"-upstream-key", deviceKey,
	)

	if _, err := openV5TLS(t, proxy.addr, "no-trust", x509.NewCertPool(), "wirecut.test", time.Second); err == nil {
		t.Fatal("listener handshake succeeded with an empty trust store")
	}
	cm, err := openV5TLS(t, proxy.addr, "mtls-dev", listenerPool, "wirecut.test", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		dctx, done := context.WithTimeout(context.Background(), time.Second)
		_ = cm.Disconnect(dctx)
		done()
	})
	pubCtx, pubStop := context.WithTimeout(context.Background(), 3*time.Second)
	_, err = cm.Publish(pubCtx, &paho.Publish{Topic: "lab/state", Payload: []byte("mtls-ok")})
	pubStop()
	if err != nil {
		t.Fatal(err)
	}

	select {
	case body := <-got:
		if body != "mtls-ok" {
			t.Fatalf("payload %q", body)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("broker did not receive the publish\n%s", proxy.stderr.String())
	}
	if strings.Contains(proxy.stderr.String(), "upstream_unavailable") {
		t.Fatalf("upstream TLS failed: %s", proxy.stderr.String())
	}
	if code := proxy.stop(t); code != 0 {
		t.Fatalf("exit %d stderr %s", code, proxy.stderr.String())
	}
}

func openV5TLS(t *testing.T, addr, id string, roots *x509.CertPool, serverName string, wait time.Duration) (*autopaho.ConnectionManager, error) {
	t.Helper()
	u, err := url.Parse("tls://" + addr)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cfg := autopaho.ClientConfig{
		ServerUrls:                    []*url.URL{u},
		KeepAlive:                     30,
		CleanStartOnInitialConnection: true,
		ConnectTimeout:                wait,
		ReconnectBackoff: func(n int) time.Duration {
			if n == 0 {
				return 0
			}
			return time.Hour
		},
		OnConnectionDown: func() bool { return false },
		TlsCfg: &tls.Config{
			MinVersion: tls.VersionTLS12,
			RootCAs:    roots,
			ServerName: serverName,
		},
		ClientConfig: paho.ClientConfig{
			ClientID:      id,
			OnClientError: func(error) {},
		},
		Errors: log.New(io.Discard, "", 0),
	}
	cm, err := autopaho.NewConnection(ctx, cfg)
	if err != nil {
		cancel()
		return nil, err
	}
	t.Cleanup(cancel)
	await, stop := context.WithTimeout(context.Background(), wait)
	defer stop()
	if err := cm.AwaitConnection(await); err != nil {
		return nil, err
	}
	return cm, nil
}

// tlsSessionStaysOpen reports whether addr kept the TLS session open.
// TLS 1.3 completes the client handshake before the server checks a client
// certificate, so a missing certificate surfaces on the next read.
func tlsSessionStaysOpen(addr string, cfg *tls.Config) error {
	conn, err := tls.Dial("tcp", addr, cfg)
	if err != nil {
		return err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	_, err = conn.Read(make([]byte, 1))
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return nil
	}
	if err == nil {
		return errors.New("broker wrote application data before the client sent MQTT")
	}
	return err
}

func startMochiMTLS(t *testing.T, cfg *tls.Config) string {
	t.Helper()
	srv := mochi.New(&mochi.Options{Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err := srv.AddHook(new(auth.AllowHook), nil); err != nil {
		t.Fatal(err)
	}
	tcp := listeners.NewTCP(listeners.Config{ID: "tls", Address: "127.0.0.1:0", TLSConfig: cfg})
	if err := srv.AddListener(tcp); err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() { _ = srv.Close() })
	return tcp.Address()
}

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

type proxyProc struct {
	addr   string
	stderr *lockedBuf
	cancel context.CancelFunc
	code   chan int
	once   sync.Once
	exit   int
}

func startMQTTProxy(t *testing.T, extra ...string) *proxyProc {
	t.Helper()
	args := []string{"proxy", "-listen", "127.0.0.1:0", "-protocol", "mqtt", "-grace", "1s"}
	args = append(args, extra...)
	ctx, cancel := context.WithCancel(context.Background())
	pr, pw := io.Pipe()
	stdout, stderr := &lockedBuf{}, &lockedBuf{}
	codeCh := make(chan int, 1)
	ready := make(chan string, 1)
	go func() {
		codeCh <- cli.Execute(ctx, args, pw, stderr)
		_ = pw.Close()
	}()
	go func() {
		rd := bufio.NewReader(pr)
		line, err := rd.ReadString('\n')
		if err != nil {
			ready <- ""
			_, _ = io.Copy(stdout, rd)
			return
		}
		_, _ = stdout.Write([]byte(line))
		ready <- line
		_, _ = io.Copy(stdout, rd)
	}()
	p := &proxyProc{stderr: stderr, cancel: cancel, code: codeCh}
	select {
	case line := <-ready:
		if !strings.HasPrefix(line, "addr=") {
			cancel()
			<-codeCh
			t.Fatalf("addr line = %q stderr = %s", line, stderr.String())
		}
		p.addr = strings.TrimSpace(strings.TrimPrefix(line, "addr="))
	case <-time.After(5 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for addr: %s", stderr.String())
	}
	t.Cleanup(func() { p.stop(t) })
	return p
}

func (p *proxyProc) stop(t *testing.T) int {
	t.Helper()
	p.once.Do(func() {
		p.cancel()
		select {
		case p.exit = <-p.code:
		case <-time.After(8 * time.Second):
			t.Errorf("proxy did not exit")
			p.exit = -1
		}
	})
	return p.exit
}

type issued struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
	keyPEM  []byte
}

func newCA(t *testing.T, cn string) issued {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial(t),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().AddDate(1, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	return sign(t, tmpl, tmpl, &key.PublicKey, key, key)
}

func newLeaf(t *testing.T, ca issued, cn string, client bool, dns []string, ips []net.IP) issued {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	ku := x509.KeyUsageDigitalSignature
	var eku []x509.ExtKeyUsage
	if client {
		eku = []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}
	} else {
		eku = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial(t),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     ku,
		ExtKeyUsage:  eku,
		DNSNames:     dns,
		IPAddresses:  ips,
	}
	return sign(t, tmpl, ca.cert, &key.PublicKey, ca.key, key)
}

func sign(t *testing.T, tmpl, parent *x509.Certificate, pub any, signer, key *ecdsa.PrivateKey) issued {
	t.Helper()
	der, err := x509.CreateCertificate(rand.Reader, tmpl, parent, pub, signer)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	return issued{
		cert:    cert,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		keyPEM:  pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}),
	}
}

func serial(t *testing.T) *big.Int {
	t.Helper()
	n, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	if n.Sign() == 0 {
		return big.NewInt(1)
	}
	return n
}

func writePair(t *testing.T, dir, name string, in issued) string {
	t.Helper()
	return writePEM(t, dir, name+".pem", in.certPEM)
}

func writeKey(t *testing.T, dir, name string, in issued) string {
	t.Helper()
	return writePEM(t, dir, name+".key", in.keyPEM)
}

func writePEM(t *testing.T, dir, name string, raw []byte) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func poolOf(t *testing.T, pemBytes []byte) *x509.CertPool {
	t.Helper()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pemBytes) {
		t.Fatal("no certificate in pem")
	}
	return pool
}

func tlsCert(t *testing.T, in issued) tls.Certificate {
	t.Helper()
	pair, err := tls.X509KeyPair(in.certPEM, in.keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	return pair
}
