// Package pki makes throwaway certificates for localhost.
package pki

import (
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"time"
)

// PKI is a folder with NAME.pem and NAME.key for each kind of certificate, and the root that signed
// them all in ca.pem.
type PKI struct {
	Dir  string // with forward slashes, fit for a configuration file
	Pool *x509.CertPool
}

func (p *PKI) Cert(name string) string { return p.Dir + "/" + name + ".pem" }
func (p *PKI) Key(name string) string  { return p.Dir + "/" + name + ".key" }

// Block is the tls block of a configuration file, with more lines if any.
func (p *PKI) Block(name, more string) string {
	return fmt.Sprintf("tls {\n  cert_file: %q\n  key_file: %q\n  %s\n}\n", p.Cert(name), p.Key(name), more)
}

type pair struct {
	cert *x509.Certificate
	key  crypto.Signer
}

// New writes p256, ed25519, rsa, chain (with an intermediate), nochain (the same without it) and
// expired. Other files are for faulty configurations: see the end.
func New(dir string) (*PKI, error) {
	p := &PKI{Dir: filepath.ToSlash(dir), Pool: x509.NewCertPool()}
	var problems []error
	serial := int64(0)
	issue := func(name string, key crypto.Signer, by *pair, ca bool, until time.Time) *pair {
		serial++
		t := &x509.Certificate{
			SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "conformance " + name},
			NotBefore: time.Now().Add(-48 * time.Hour), NotAfter: until,
			KeyUsage: x509.KeyUsageDigitalSignature, BasicConstraintsValid: true, IsCA: ca,
		}
		if ca {
			t.KeyUsage |= x509.KeyUsageCertSign
		} else {
			t.DNSNames, t.IPAddresses = []string{"localhost"}, []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}
			t.ExtKeyUsage = []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}
		}
		if by == nil {
			by = &pair{t, key}
		}
		der, err := x509.CreateCertificate(rand.Reader, t, by.cert, key.Public(), by.key)
		if err != nil {
			problems = append(problems, err)
			return &pair{t, key}
		}
		cert, err := x509.ParseCertificate(der)
		problems = append(problems, err)
		return &pair{cert, key}
	}
	write := func(name string, blocks ...*pem.Block) {
		var out []byte
		for _, b := range blocks {
			out = append(out, pem.EncodeToMemory(b)...)
		}
		problems = append(problems, os.WriteFile(filepath.Join(dir, name), out, 0o600))
	}
	certBlock := func(x *pair) *pem.Block { return &pem.Block{Type: "CERTIFICATE", Bytes: x.cert.Raw} }
	keyBlock := func(x *pair) *pem.Block {
		der, err := x509.MarshalPKCS8PrivateKey(x.key)
		problems = append(problems, err)
		return &pem.Block{Type: "PRIVATE KEY", Bytes: der}
	}
	ec := func() crypto.Signer {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		problems = append(problems, err)
		return k
	}
	_, ed, err := ed25519.GenerateKey(rand.Reader)
	problems = append(problems, err)
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	problems = append(problems, err)

	soon, past := time.Now().Add(24*time.Hour), time.Now().Add(-24*time.Hour)
	root := issue("root", ec(), nil, true, soon)
	middle := issue("intermediate", ec(), root, true, soon)
	p256, chain := issue("p256", ec(), root, false, soon), issue("chain", ec(), middle, false, soon)
	if err := errors.Join(problems...); err != nil {
		return nil, err
	}
	p.Pool.AddCert(root.cert)
	write("ca.pem", certBlock(root))
	for name, x := range map[string]*pair{
		"p256": p256, "ed25519": issue("ed25519", ed, root, false, soon), "rsa": issue("rsa", rsaKey, root, false, soon),
		"nochain": chain, "expired": issue("expired", ec(), root, false, past),
	} {
		write(name+".pem", certBlock(x))
		write(name+".key", keyBlock(x))
	}
	write("chain.pem", certBlock(chain), certBlock(middle))
	write("chain.key", keyBlock(chain))

	sec1, err := x509.MarshalECPrivateKey(p256.key.(*ecdsa.PrivateKey))
	problems = append(problems, err)
	write("sec1.key", &pem.Block{Type: "EC PRIVATE KEY", Bytes: sec1})
	write("pkcs1.key", &pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(rsaKey)})
	write("both.pem", certBlock(p256), keyBlock(p256))
	write("reversed.pem", certBlock(middle), certBlock(chain))
	write("broken.pem", &pem.Block{Type: "CERTIFICATE", Bytes: p256.cert.Raw[:100]})
	write("broken.key", &pem.Block{Type: "PRIVATE KEY", Bytes: []byte("not a key")})
	write("empty.pem")
	problems = append(problems, os.WriteFile(filepath.Join(dir, "text.pem"), []byte("this is no PEM\n"), 0o600))
	return p, errors.Join(problems...)
}
