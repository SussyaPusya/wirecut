package tlsx

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
)

// Listener builds the TLS config for a protocol listener.
// protocol is websocket, grpc, mqtt, or mqtt-ws. WebSocket and mqtt-ws do not offer h2.
// MQTT accepts the client's ALPN, including an unknown value, and logs it once.
// advertise is the leaf name when the client sends no SNI.
func (ca *CA) Listener(protocol, advertise string, log *slog.Logger) *tls.Config {
	var once sync.Once
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS12,
		NextProtos: nextProtos(protocol),
		GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
			if protocol == "mqtt" && log != nil {
				once.Do(func() {
					log.Info("alpn", "offered", strings.Join(hello.SupportedProtos, ","))
				})
			}
			name := strings.TrimSpace(hello.ServerName)
			if name == "" {
				name = strings.TrimSpace(advertise)
			}
			if name == "" {
				return nil, fmt.Errorf("tls: client sent no SNI and -advertise-name is empty")
			}
			return ca.Leaf(name)
		},
	}
	return cfg
}

// StaticListener loads -tls-cert and -tls-key. ALPN follows protocol.
func StaticListener(certFile, keyFile, protocol string, log *slog.Logger) (*tls.Config, error) {
	pair, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("tls certificate: %w", err)
	}
	var once sync.Once
	cfg := &tls.Config{
		MinVersion:   tls.VersionTLS12,
		Certificates: []tls.Certificate{pair},
		NextProtos:   nextProtos(protocol),
	}
	if protocol == "mqtt" && log != nil {
		cfg.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
			once.Do(func() {
				log.Info("alpn", "offered", strings.Join(hello.SupportedProtos, ","))
			})
			return nil, nil
		}
	}
	return cfg, nil
}

// nextProtos is the ALPN list the listener offers.
// gRPC is h2. WebSocket v1 is HTTP/1.1 and must not offer h2.
// MQTT offers nothing: an empty list does not abort the handshake when the
// client sends mqtt, an empty list, or a vendor value such as x-amzn-mqtt-ca.
func nextProtos(protocol string) []string {
	switch protocol {
	case "grpc":
		return []string{"h2"}
	case "websocket", "mqtt-ws":
		return []string{"http/1.1"}
	default:
		return nil
	}
}

// Upstream loads the TLS config for the connection wirecut opens to the real server.
// A client certificate is used only when the operator passed both files.
// The device private key is never extracted from the client handshake.
func Upstream(caFile, certFile, keyFile string, insecure bool) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if insecure {
		cfg.InsecureSkipVerify = true
	}
	if caFile != "" {
		raw, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("upstream CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(raw) {
			return nil, fmt.Errorf("upstream CA: no certificates in %s", caFile)
		}
		cfg.RootCAs = pool
	}
	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, fmt.Errorf("upstream mTLS requires both -upstream-cert and -upstream-key")
		}
		pair, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("upstream client certificate: %w", err)
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}
