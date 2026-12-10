// Package tlsx issues the wirecut MITM CA and listener leaves.
// The package is named tlsx because the standard library already owns tls.
//
// The CA lives in WIRECUT_HOME, or in ~/.wirecut when that variable is unset.
// Files are ca.pem and ca.key. The key is mode 0600. Nothing in this package
// writes into the OS, Android, or iOS trust store: the client that opens the
// connection has to trust ca.pem itself. gRPC clients often ignore the system
// store, so command output names GRPC_DEFAULT_SSL_ROOTS_FILE_PATH and SSL_CERT_FILE.
package tlsx

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/SussyaPusya/wirecut/internal/clock"
)

const (
	certName = "ca.pem"
	keyName  = "ca.key"

	// LeafLifetime is how long a freshly issued leaf stays valid.
	LeafLifetime = 24 * time.Hour
	// leafCacheTTL is how long an already issued leaf is reused for one name.
	leafCacheTTL = time.Hour
	// leafSkew keeps NotBefore slightly in the past so a peer clock can be behind.
	leafSkew = time.Minute

	// TrustHint is printed by `ca init` and by `proxy -tls=mitm`.
	// gRPC C-core reads GRPC_DEFAULT_SSL_ROOTS_FILE_PATH. Go's default
	// client reads SSL_CERT_FILE. Neither looks at a CA that was only
	// dropped into the system store, and this process never installs one.
	TrustHint = "gRPC clients often ignore the system trust store: set GRPC_DEFAULT_SSL_ROOTS_FILE_PATH and SSL_CERT_FILE to the CA PEM"
)

// Dir is the CA directory: homeFlag, else WIRECUT_HOME, else ~/.wirecut.
func Dir(homeFlag string) (string, error) {
	dir := strings.TrimSpace(homeFlag)
	if dir == "" {
		dir = strings.TrimSpace(os.Getenv("WIRECUT_HOME"))
	}
	if dir == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("CA directory: %w", err)
		}
		dir = filepath.Join(home, ".wirecut")
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("CA directory: %w", err)
	}
	return abs, nil
}

// PEMPath is the certificate file inside dir.
func PEMPath(dir string) string {
	return filepath.Join(dir, certName)
}

// CA is a certificate authority that can mint short-lived leaves.
type CA struct {
	dir  string
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte

	clock clock.Clock

	mu    sync.Mutex
	leafs map[string]cachedLeaf
}

type cachedLeaf struct {
	cert  *tls.Certificate
	until time.Time
}

// Init creates ca.pem and ca.key when they are absent and loads them either way.
// An existing pair is left in place. The key file is mode 0600.
func Init(dir string) (*CA, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("CA directory: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, fmt.Errorf("CA directory: %w", err)
	}
	certPath := filepath.Join(dir, certName)
	keyPath := filepath.Join(dir, keyName)
	_, certErr := os.Stat(certPath)
	_, keyErr := os.Stat(keyPath)
	switch {
	case certErr == nil && keyErr == nil:
		ca, err := load(dir, certPath, keyPath)
		if err != nil {
			return nil, err
		}
		if err := os.Chmod(keyPath, 0o600); err != nil {
			return nil, fmt.Errorf("CA key: %w", err)
		}
		return ca, nil
	case os.IsNotExist(certErr) && os.IsNotExist(keyErr):
		return create(dir, certPath, keyPath)
	case certErr != nil && !os.IsNotExist(certErr):
		return nil, fmt.Errorf("CA certificate: %w", certErr)
	case keyErr != nil && !os.IsNotExist(keyErr):
		return nil, fmt.Errorf("CA key: %w", keyErr)
	default:
		return nil, fmt.Errorf("incomplete CA in %s", dir)
	}
}

func create(dir, certPath, keyPath string) (*CA, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	serial, err := newSerial()
	if err != nil {
		return nil, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{Organization: []string{"wirecut"}, CommonName: "wirecut"},
		NotBefore:             now.Add(-time.Hour),
		NotAfter:              now.Add(-time.Hour).AddDate(3, 0, 0),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
		MaxPathLenZero:        true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, err
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})
	if err := writeNew(keyPath, keyPEM, 0o600); err != nil {
		return nil, err
	}
	if err := writeNew(certPath, certPEM, 0o644); err != nil {
		_ = os.Remove(keyPath)
		return nil, err
	}
	return &CA{dir: dir, cert: cert, key: key, pem: certPEM, leafs: map[string]cachedLeaf{}}, nil
}

func load(dir, certPath, keyPath string) (*CA, error) {
	certPEM, err := os.ReadFile(certPath)
	if err != nil {
		return nil, err
	}
	keyPEM, err := os.ReadFile(keyPath)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(certPEM)
	if block == nil || block.Type != "CERTIFICATE" {
		return nil, fmt.Errorf("CA certificate: no CERTIFICATE block in %s", certPath)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("CA certificate: %w", err)
	}
	if !cert.IsCA || !cert.BasicConstraintsValid {
		return nil, fmt.Errorf("CA certificate: %s is not a CA", certPath)
	}
	key, err := parseKey(keyPEM)
	if err != nil {
		return nil, err
	}
	if !samePublic(cert.PublicKey, &key.PublicKey) {
		return nil, fmt.Errorf("CA key does not match %s", certPath)
	}
	now := time.Now()
	if now.After(cert.NotAfter) {
		return nil, fmt.Errorf("CA certificate is expired; remove %s and %s to create a new one", certPath, keyPath)
	}
	return &CA{dir: dir, cert: cert, key: key, pem: certPEM, leafs: map[string]cachedLeaf{}}, nil
}

func parseKey(raw []byte) (*ecdsa.PrivateKey, error) {
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, errors.New("CA key: no PEM block")
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		if ek, eerr := x509.ParseECPrivateKey(block.Bytes); eerr == nil {
			return ek, nil
		}
		return nil, fmt.Errorf("CA key: %w", err)
	}
	key, ok := parsed.(*ecdsa.PrivateKey)
	if !ok {
		return nil, errors.New("CA key: expected an ECDSA private key")
	}
	return key, nil
}

func samePublic(a, b any) bool {
	ab, err1 := x509.MarshalPKIXPublicKey(a)
	bb, err2 := x509.MarshalPKIXPublicKey(b)
	return err1 == nil && err2 == nil && bytes.Equal(ab, bb)
}

func writeNew(path string, data []byte, mode os.FileMode) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	cerr := f.Close()
	if werr != nil {
		_ = os.Remove(tmp)
		return werr
	}
	if cerr != nil {
		_ = os.Remove(tmp)
		return cerr
	}
	if err := os.Chmod(tmp, mode); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func newSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, err
	}
	if n.Sign() == 0 {
		return big.NewInt(1), nil
	}
	return n, nil
}

// PEM is the CA certificate encoding.
func (ca *CA) PEM() []byte {
	return append([]byte(nil), ca.pem...)
}

// Cert is the CA certificate.
func (ca *CA) Cert() *x509.Certificate {
	return ca.cert
}

func (ca *CA) now() time.Time {
	if ca.clock != nil {
		return ca.clock.Now()
	}
	return time.Now()
}

// Leaf returns a certificate for name, valid for LeafLifetime and reused for one hour.
// name is a DNS name or an IP. SNI wins over -advertise-name at the caller.
func (ca *CA) Leaf(name string) (*tls.Certificate, error) {
	norm, ip, err := normalizeName(name)
	if err != nil {
		return nil, err
	}
	now := ca.now()
	ca.mu.Lock()
	defer ca.mu.Unlock()
	if ca.leafs == nil {
		ca.leafs = map[string]cachedLeaf{}
	}
	if hit, ok := ca.leafs[norm]; ok && now.Before(hit.until) {
		return hit.cert, nil
	}
	cert, err := ca.mint(norm, ip, now)
	if err != nil {
		return nil, err
	}
	ca.leafs[norm] = cachedLeaf{cert: cert, until: now.Add(leafCacheTTL)}
	return cert, nil
}

func (ca *CA) mint(name string, ip net.IP, now time.Time) (*tls.Certificate, error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, err
	}
	serial, err := newSerial()
	if err != nil {
		return nil, err
	}
	notBefore := now.Add(-leafSkew)
	notAfter := now.Add(LeafLifetime)
	if notAfter.After(ca.cert.NotAfter) {
		notAfter = ca.cert.NotAfter
	}
	if !notAfter.After(now) {
		return nil, errors.New("CA certificate is expired")
	}
	cn := name
	if len(cn) > 64 {
		cn = "wirecut"
	}
	tmpl := &x509.Certificate{
		SerialNumber: serial,
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		// DigitalSignature covers ECDSA. KeyEncipherment is set as well so
		// stacks that still expect the RSA bit do not reject the leaf.
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
	}
	if ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{name}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		return nil, err
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	return &tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  key,
		Leaf:        parsed,
	}, nil
}

func normalizeName(name string) (string, net.IP, error) {
	name = strings.TrimSpace(name)
	name = strings.TrimSuffix(name, ".")
	if name == "" {
		return "", nil, errors.New("empty certificate name")
	}
	if ip := net.ParseIP(name); ip != nil {
		return ip.String(), ip, nil
	}
	if strings.ContainsAny(name, " /\\") {
		return "", nil, fmt.Errorf("invalid certificate name %q", name)
	}
	return strings.ToLower(name), nil, nil
}

// Host is the hostname of a host:port listen or dial address.
func Host(addr string) string {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		host = addr
	}
	return strings.Trim(host, "[]")
}
