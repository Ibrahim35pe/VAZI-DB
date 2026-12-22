package vazi

// TLS tests: a fake VZP server behind a real TLS listener with a
// self-signed certificate shaped like the server's generated dev
// cert (CA:FALSE, SAN localhost/127.0.0.1). The client must accept
// it only when pinned via TLSCAPath, and reject a wrong CA, a wrong
// server name, and plaintext.

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func selfSignedPEM(t *testing.T) (certPEM, keyPEM []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "localhost"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature,
		BasicConstraintsValid: true,
		IsCA:                  false, // like the server's generated cert.pem
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDer, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDer})
	return certPEM, keyPEM
}

// fakeTLSServer speaks just enough VZP: HELLO_OK, PONG, BYE_OK.
func fakeTLSServer(t *testing.T, certPEM, keyPEM []byte) int {
	t.Helper()
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatal(err)
	}
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS12,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveFakeVZP(conn)
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

func serveFakeVZP(conn net.Conn) {
	defer conn.Close()
	for {
		header := make([]byte, 12)
		if _, err := io.ReadFull(conn, header); err != nil {
			return
		}
		length := binary.BigEndian.Uint32(header[8:12])
		payload := make([]byte, length)
		if _, err := io.ReadFull(conn, payload); err != nil {
			return
		}
		if _, err := io.ReadFull(conn, make([]byte, 4)); err != nil { // CRC
			return
		}
		switch header[5] {
		case msgHello:
			reply := (&writer{}).u16(1).str("vazi").str("0.1.0").str("default").
				optU64(nil).boolean(false).u32(defaultMaxFrame).
				optU64(nil).optU64(nil).u8(1)
			if _, err := conn.Write(encodeFrame(msgHelloOK, reply.buf)); err != nil {
				return
			}
		case msgPing:
			nonce := binary.BigEndian.Uint64(payload[:8])
			reply := (&writer{}).u64(nonce).optU64(nil).optU64(nil)
			if _, err := conn.Write(encodeFrame(msgPong, reply.buf)); err != nil {
				return
			}
		case msgBye:
			_, _ = conn.Write(encodeFrame(msgByeOK, nil))
			return
		default:
			return
		}
	}
}

func writeTemp(t *testing.T, name string, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestTLSPinnedSelfSigned(t *testing.T) {
	certPEM, keyPEM := selfSignedPEM(t)
	port := fakeTLSServer(t, certPEM, keyPEM)
	caPath := writeTemp(t, "cert.pem", certPEM)

	client, err := Connect(ConnectOptions{
		Host: "localhost", Port: port, TLSCAPath: caPath,
		Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("TLS connect with pinned cert: %v", err)
	}
	defer client.Close()
	if err := client.Ping(); err != nil {
		t.Fatalf("ping over TLS: %v", err)
	}

	// IP host with explicit server-name override also verifies.
	client2, err := Connect(ConnectOptions{
		Host: "127.0.0.1", Port: port, TLSCAPath: caPath,
		TLSServerName: "localhost", Timeout: 5 * time.Second,
	})
	if err != nil {
		t.Fatalf("TLS connect with server-name override: %v", err)
	}
	client2.Close()
}

func TestTLSRejectsWrongCAAndNameAndPlaintext(t *testing.T) {
	certPEM, keyPEM := selfSignedPEM(t)
	otherPEM, _ := selfSignedPEM(t)
	port := fakeTLSServer(t, certPEM, keyPEM)
	caPath := writeTemp(t, "cert.pem", certPEM)
	wrongCAPath := writeTemp(t, "wrong.pem", otherPEM)

	if _, err := Connect(ConnectOptions{
		Host: "localhost", Port: port, TLSCAPath: wrongCAPath,
		Timeout: 5 * time.Second,
	}); err == nil {
		t.Fatal("wrong CA must fail verification")
	}
	if _, err := Connect(ConnectOptions{
		Host: "localhost", Port: port, TLSCAPath: caPath,
		TLSServerName: "wrong.example", Timeout: 5 * time.Second,
	}); err == nil {
		t.Fatal("wrong server name must fail verification")
	}
	if _, err := Connect(ConnectOptions{
		Host: "localhost", Port: port, Timeout: 5 * time.Second,
	}); err == nil {
		t.Fatal("plaintext must not speak to a TLS listener")
	}
	if _, err := Connect(ConnectOptions{
		Host: "localhost", Port: port,
		TLSCAPath: filepath.Join(t.TempDir(), "missing.pem"),
	}); err == nil {
		t.Fatal("missing CA bundle must fail")
	}
	if _, err := Connect(ConnectOptions{
		Host: "localhost", Port: port, TLSServerName: "localhost",
	}); err == nil {
		t.Fatal("server name without a CA bundle must not mean plaintext")
	}
	garbage := writeTemp(t, "garbage.pem", []byte("not a pem"))
	if _, err := Connect(ConnectOptions{
		Host: "localhost", Port: port, TLSCAPath: garbage,
	}); err == nil {
		t.Fatal("CA bundle without a certificate must fail")
	}
}
