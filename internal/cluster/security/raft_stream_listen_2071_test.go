package security

import (
	"crypto/tls"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/testnet"
)

// #2071: a TLS stream layer given a ListenFunc wraps the listener it returns
// and serves TLS on it, and refuses, as tls.Listen does, a config that has no
// certificate, before binding anything.
func TestTLSStreamLayerWithListenFunc(t *testing.T) {
	certPEM, keyPEM := generateTestCert(t)
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	r := testnet.Reserve(t)
	adopt := func(network, address string) (net.Listener, error) {
		if address != r.Addr() {
			t.Errorf("listen asked for %s, reserved %s", address, r.Addr())
		}
		return r.Listener()
	}
	advertise, _ := net.ResolveTCPAddr("tcp", r.Addr())
	layer, err := NewTLSStreamLayerWith(adopt, r.Addr(), advertise, &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	defer layer.Close()
	go func() {
		if c, err := layer.Accept(); err == nil {
			_ = c.(*tls.Conn).Handshake()
			c.Close()
		}
	}()
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", r.Addr(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatalf("TLS handshake on the adopted listener: %v", err)
	}
	conn.Close()

	binds := 0
	never := func(string, string) (net.Listener, error) { binds++; return nil, errors.New("must not bind") }
	if _, err := NewTLSStreamLayerWith(never, "127.0.0.1:0", nil, &tls.Config{}); !errors.Is(err, errNoTLSCertificate) {
		t.Fatalf("config without a certificate: %v, want errNoTLSCertificate", err)
	}
	if binds != 0 {
		t.Fatal("bound before refusing a config without a certificate")
	}
}
