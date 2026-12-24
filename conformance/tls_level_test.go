package conformance

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/tls13"
)

var alertCode = regexp.MustCompile(`alert(:.*| \d+)`)

// sameAnswers compares what clients heard. The two servers use different TLS libraries: that an alert
// comes, in clear text or encrypted, must be the same. Its number is an intended difference and is
// only logged.
func sameAnswers(a, b []string) bool {
	return slices.EqualFunc(a, b, func(a, b string) bool {
		return alertCode.ReplaceAllString(a, "alert") == alertCode.ReplaceAllString(b, "alert")
	})
}

// ending tells how the server left: the notice of TLS matters to clients that care for truncation.
func ending(err error) string {
	if err == io.EOF {
		return "close_notify"
	}
	return failure(err)
}

// listen reads until the server has answered a PING, left, or said nothing for a while.
func listen(x *tls13.Conn, c *tap) (out []string) {
	c.SetReadDeadline(time.Now().Add(6 * time.Second))
	var text []byte
	b := make([]byte, 1<<14)
	for {
		n, err := x.Read(b)
		text = append(text, b[:n]...)
		if err == nil && !bytes.HasSuffix(text, []byte("PONG\r\n")) {
			continue
		}
		for line := range strings.Lines(string(text)) {
			out = append(out, "got "+strings.TrimSpace(line))
		}
		if err != nil {
			out = append(out, ending(err))
		}
		return out
	}
}

type levelCase struct {
	name string
	play func(c *tap) []string
}

func suiteName(s uint16) string { return tls.CipherSuiteName(s) }

// shake does a handshake with these options, and tells what was agreed and that NATS works.
func shake(opt tls13.Options) func(c *tap) []string {
	return func(c *tap) []string {
		x := tls13.New(c, opt)
		c.SetReadDeadline(time.Now().Add(3 * time.Second))
		if err := x.Handshake(); err != nil {
			return []string{"handshake: " + ending(err)}
		}
		out := []string{fmt.Sprintf("%s, group %d, retried %t, protocol %q", suiteName(x.Suite), x.Group, x.Retried, x.Protocol)}
		x.Write([]byte(hello))
		return append(out, listen(x, c)...)
	}
}

// then does a usual handshake and a PING, then the rest.
func then(rest func(x *tls13.Conn, c *tap)) func(c *tap) []string {
	return func(c *tap) []string {
		x := tls13.New(c, tls13.Options{})
		if err := x.Handshake(); err != nil {
			return []string{"handshake: " + ending(err)}
		}
		x.Write([]byte(hello))
		first := listen(x, c)
		rest(x, c)
		return append(append(first, "then"), listen(x, c)...)
	}
}

func standard(change func(*tls.Config)) func(c *tap) []string {
	return func(c *tap) []string { return secure(c, hello, change) }
}

func levelCases() []levelCase {
	const (
		unknownSuite = 0x1304
		mlkem        = 4588
	)
	both := []uint16{tls13.X25519, tls13.P256}
	sealed := func(typ byte, body string) func(*tls13.Conn, *tap) {
		return func(x *tls13.Conn, c *tap) { c.Write(x.Seal(typ, []byte(body), 0)) }
	}
	list := []levelCase{
		{"suite AES 128", shake(tls13.Options{Suites: []uint16{tls13.AES128}})},
		{"suite AES 256", shake(tls13.Options{Suites: []uint16{tls13.AES256}})},
		{"suite ChaCha20", shake(tls13.Options{Suites: []uint16{tls13.CHACHA}})},
		{"suite unknown first", shake(tls13.Options{Suites: []uint16{unknownSuite, tls13.AES256}})},
		{"suite unknown", shake(tls13.Options{Suites: []uint16{unknownSuite}})},
		{"suites of TLS 1.2 only", shake(tls13.Options{Suites: []uint16{0xc02b, 0xc02f}})},

		{"group X25519", shake(tls13.Options{Groups: []uint16{tls13.X25519}})},
		{"group P-256", shake(tls13.Options{Groups: []uint16{tls13.P256}})},
		{"group P-384", shake(tls13.Options{Groups: []uint16{tls13.P384}})},
		{"group P-521", shake(tls13.Options{Groups: []uint16{tls13.P521}})},
		{"group unknown", shake(tls13.Options{Groups: []uint16{0x2a2a}})},
		{"group unknown first", shake(tls13.Options{Groups: []uint16{0x2a2a, tls13.X25519}, Shares: []uint16{tls13.X25519}})},
		{"both shares", shake(tls13.Options{Groups: both, Shares: both})},
		{"no share, X25519", shake(tls13.Options{Groups: []uint16{tls13.X25519}, Shares: []uint16{}})},
		{"no share, P-256", shake(tls13.Options{Groups: []uint16{tls13.P256}, Shares: []uint16{}})},
		{"share of a group not listed", shake(tls13.Options{Groups: []uint16{tls13.P256}, Shares: []uint16{tls13.X25519}})},
		{"share P-384, P-256 possible", shake(tls13.Options{Groups: []uint16{tls13.P384, tls13.P256}})},

		{"signatures ECDSA", shake(tls13.Options{Signatures: []uint16{0x0403}})},
		{"signatures without ECDSA", shake(tls13.Options{Signatures: []uint16{0x0804, 0x0807}})},

		{"version 1.3 after an unknown one", shake(tls13.Options{Versions: []uint16{0x7a7a, 0x0304, 0x0303}})},
		{"version unknown", shake(tls13.Options{Versions: []uint16{0x7a7a}})},

		{"no session id", shake(tls13.Options{NoSession: true})},
		{"name localhost", shake(tls13.Options{ServerName: "localhost"})},
		{"name unknown", shake(tls13.Options{ServerName: "nobody.example"})},
		{"name in capitals", shake(tls13.Options{ServerName: "LOCALHOST"})},
		{"name is an address", shake(tls13.Options{ServerName: "127.0.0.1"})},
		{"name with a last dot", shake(tls13.Options{ServerName: "localhost."})},
		{"protocol nats", shake(tls13.Options{ALPN: []string{"nats"}})},
		{"protocols of the web", shake(tls13.Options{ALPN: []string{"h2", "http/1.1"}})},
		{"unknown extension", shake(tls13.Options{Extra: []byte("\x5a\x5a\x00\x03abc")})},
		{"long hello", shake(tls13.Options{Extra: append([]byte("\x5a\x5a\x13\x88"), make([]byte, 5000)...)})},

		{"crypto/tls", func(c *tap) []string {
			x := tls.Client(c, &tls.Config{InsecureSkipVerify: true})
			c.SetReadDeadline(time.Now().Add(3 * time.Second))
			if err := x.Handshake(); err != nil {
				return []string{"handshake: " + failure(err)}
			}
			return append([]string{tls.VersionName(x.ConnectionState().Version)}, talk(x, hello)...)
		}},
		{"crypto/tls, hybrid group only", standard(func(c *tls.Config) { c.CurvePreferences = []tls.CurveID{mlkem} })},
		{"crypto/tls, 1.2 only", standard(func(c *tls.Config) { c.MaxVersion = tls.VersionTLS12 })},
		{"crypto/tls, 1.2 or 1.3", standard(func(c *tls.Config) { c.MinVersion = tls.VersionTLS12 })},
		{"crypto/tls, 1.1 only", standard(func(c *tls.Config) { c.MinVersion, c.MaxVersion = tls.VersionTLS10, tls.VersionTLS11 })},

		{"hello in records of one byte", func(c *tap) []string {
			x := tls13.New(c, tls13.Options{})
			h, finish := x.Hello()
			var cut []byte
			for _, b := range h[5:] {
				cut = append(cut, 22, 3, 1, 0, 1, b)
			}
			c.Write(cut)
			if err := finish(); err != nil {
				return []string{"handshake: " + ending(err)}
			}
			c.Write(x.Finished(false))
			x.Write([]byte(hello))
			return listen(x, c)
		}},
		{"hello in segments of ten bytes", func(c *tap) []string {
			x := tls13.New(c, tls13.Options{})
			h, finish := x.Hello()
			for piece := range slices.Chunk(h, 10) {
				c.Write(piece)
				time.Sleep(time.Millisecond)
			}
			if err := finish(); err != nil {
				return []string{"handshake: " + ending(err)}
			}
			c.Write(x.Finished(false))
			x.Write([]byte(hello))
			return listen(x, c)
		}},
		{"the hello twice", func(c *tap) []string {
			x := tls13.New(c, tls13.Options{})
			h, finish := x.Hello()
			c.Write(append(bytes.Clone(h), h...))
			if err := finish(); err != nil {
				return []string{"handshake: " + ending(err)}
			}
			return listen(x, c)
		}},
		{"data instead of Finished", func(c *tap) []string {
			x := tls13.New(c, tls13.Options{})
			h, finish := x.Hello()
			c.Write(h)
			if err := finish(); err != nil {
				return []string{"handshake: " + ending(err)}
			}
			x.Finished(false) // for the keys
			x.Write([]byte(hello))
			return listen(x, c)
		}},

		{"close_notify", then(func(x *tls13.Conn, c *tap) { c.Write(x.CloseNotify()) })},
		{"close_notify and the end", then(func(x *tls13.Conn, c *tap) { c.Write(x.CloseNotify()); c.Conn.(*net.TCPConn).CloseWrite() })},
		{"the end without notice", then(func(x *tls13.Conn, c *tap) { c.Conn.(*net.TCPConn).CloseWrite() })},
		{"the end inside a record", then(func(x *tls13.Conn, c *tap) {
			c.Write(x.Seal(tls13.Data, []byte(ping), 0)[:9])
			c.Conn.(*net.TCPConn).CloseWrite()
		})},
		{"PING, close_notify, PING", then(func(x *tls13.Conn, c *tap) {
			c.Write(slices.Concat(x.Seal(tls13.Data, []byte(ping), 0), x.CloseNotify(), x.Seal(tls13.Data, []byte(ping), 0)))
		})},
		{"PING and close_notify", then(func(x *tls13.Conn, c *tap) {
			c.Write(slices.Concat(x.Seal(tls13.Data, []byte(ping), 0), x.CloseNotify()))
		})},
		{"unknown verb", then(sealed(tls13.Data, "FOO\r\n"))},
		{"warning alert", then(func(x *tls13.Conn, c *tap) {
			c.Write(append(x.Seal(tls13.Alert, []byte{1, 90}, 0), x.Seal(tls13.Data, []byte(ping), 0)...))
		})},
		{"fatal alert", then(sealed(tls13.Alert, "\x02\x28"))},
		{"alert too short", then(sealed(tls13.Alert, "\x02"))},
		{"damaged record", then(func(x *tls13.Conn, c *tap) {
			b := x.Seal(tls13.Data, []byte(ping), 0)
			b[len(b)-1] ^= 1
			c.Write(b)
		})},
		{"record twice", then(func(x *tls13.Conn, c *tap) {
			b := x.Seal(tls13.Data, []byte("PUB a 0\r\n\r\n"), 0)
			c.Write(append(bytes.Clone(b), b...))
		})},
		{"record of unknown type inside", then(sealed(99, ping))},
		{"empty record", then(func(x *tls13.Conn, c *tap) {
			c.Write(append(x.Seal(tls13.Data, nil, 0), x.Seal(tls13.Data, []byte(ping), 0)...))
		})},
		{"40 empty records", then(func(x *tls13.Conn, c *tap) {
			var b []byte
			for range 40 {
				b = append(b, x.Seal(tls13.Data, nil, 0)...)
			}
			c.Write(append(b, x.Seal(tls13.Data, []byte(ping), 0)...))
		})},
		{"largest record", then(func(x *tls13.Conn, c *tap) {
			body := "PUB a 20000\r\n" + strings.Repeat("x", 20000) + "\r\n" + ping
			c.Write(x.Seal(tls13.Data, []byte(body)[:1<<14], 0))
			x.Write([]byte(body)[1<<14:])
		})},
		{"largest record with padding", then(func(x *tls13.Conn, c *tap) { c.Write(x.Seal(tls13.Data, []byte(ping), 1<<14-len(ping))) })},
		{"record too large by one", then(func(x *tls13.Conn, c *tap) {
			c.Write(x.Seal(tls13.Data, []byte(strings.Repeat("\r\n", 1<<13)+"x"), 0))
		})},
		{"ciphertext too large", then(func(x *tls13.Conn, c *tap) { c.Write(x.Seal(tls13.Data, []byte(ping), 1<<14+300)) })},
		{"KeyUpdate", then(func(x *tls13.Conn, c *tap) {
			c.Write(append(x.KeyUpdate(false), x.Seal(tls13.Data, []byte(ping), 0)...))
		})},
		{"KeyUpdate, request", then(func(x *tls13.Conn, c *tap) {
			c.Write(append(x.KeyUpdate(true), x.Seal(tls13.Data, []byte(ping), 0)...))
		})},
		{"20 KeyUpdates, request", then(func(x *tls13.Conn, c *tap) {
			var b []byte
			for range 20 {
				b = append(b, x.KeyUpdate(true)...)
			}
			c.Write(append(b, x.Seal(tls13.Data, []byte(ping), 0)...))
		})},
		{"KeyUpdate with a wrong value", then(sealed(tls13.Handshake, "\x18\x00\x00\x01\x02"))},
		{"KeyUpdate in two records", then(func(x *tls13.Conn, c *tap) {
			c.Write(append(x.Seal(tls13.Handshake, []byte("\x18\x00\x00"), 0), x.Seal(tls13.Handshake, []byte("\x01\x00"), 0)...))
			x.KeyUpdate(false) // for the keys
			x.Write([]byte(ping))
		})},
		{"data inside a KeyUpdate", then(func(x *tls13.Conn, c *tap) {
			c.Write(append(x.Seal(tls13.Handshake, []byte("\x18\x00\x00"), 0), x.Seal(tls13.Data, []byte(ping), 0)...))
		})},
		{"another hello after the handshake", then(func(x *tls13.Conn, c *tap) { c.Write(x.Seal(tls13.Handshake, helloBytes()[5:], 0)) })},
		{"change cipher spec after the handshake", then(func(x *tls13.Conn, c *tap) { c.Write([]byte("\x14\x03\x03\x00\x01\x01")); x.Write([]byte(ping)) })},
	}
	return list
}

// TestTLSLevel looks below NATS: versions, suites, groups, names, records and endings.
func TestTLSLevel(t *testing.T) {
	t.Parallel()
	p := startPair(t, "-c", configFile(t, throwaway(t).Block("p256", "")))
	atOnce(t, levelCases(), func(lc levelCase) string { return lc.name }, func(t *testing.T, lc levelCase) {
		compareAnswers(t, p, lc.name, func(s *natsd.Server) []string {
			c := tapTo(t, s)
			if line := c.clear(5 * time.Second); !strings.HasPrefix(line, "INFO ") {
				return []string{"no INFO: " + line}
			}
			return lc.play(c)
		})
	})
}

func compareAnswers(t *testing.T, p *pair, name string, play func(*natsd.Server) []string) {
	t.Helper()
	alone := p.got == p.ref
	var got []string
	for attempt := 1; ; attempt++ {
		ref := play(p.ref)
		if alone || got == nil {
			got = play(p.got)
		}
		t.Logf("go: %s", strings.Join(ref, ", "))
		if !alone {
			t.Logf("blood: %s", strings.Join(got, ", "))
			if other, ok := intendedLevel[name]; ok {
				if sameAnswers(other.want, got) && !sameAnswers(ref, got) {
					if strings.HasPrefix(other.reason, limit) {
						t.Log(other.reason)
					} else {
						t.Logf("intended difference: %s", other.reason)
					}
					return
				}
				t.Errorf("recorded: %s", strings.Join(other.want, ", "))
				return
			}
		}
		if sameAnswers(ref, got) {
			return
		}
		words := missing(ref, got)
		if words == nil && alone {
			words = missing(got, ref)
		}
		if words != nil {
			if attempt < 6 {
				continue
			}
			if neverHeard(t, words) {
				return
			}
		} else if attempt < 6 && missing(got, ref) == nil && !sameAnswers(ref, play(p.ref)) {
			got = nil // a busy machine
			continue
		}
		t.Errorf("different\ngo:    %s\n%s: %s", strings.Join(ref, ", "), gotName(), strings.Join(got, ", "))
		return
	}
}

// TestTLSCertificates has clients that check the certificate, one server for each kind.
func TestTLSCertificates(t *testing.T) {
	t.Parallel()
	pki := throwaway(t)
	for _, kind := range []string{"p256", "ed25519", "rsa", "chain", "nochain", "expired", "both", "reversed"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			key := map[string]string{"both": "p256", "reversed": "chain", "nochain": "chain"}[kind]
			if key == "" {
				key = kind
			}
			block := fmt.Sprintf("tls { cert_file: %q, key_file: %q }", pki.Cert(kind), pki.Key(key))
			if kind == "both" {
				block = fmt.Sprintf("tls { cert_file: %[1]q, key_file: %[1]q }", pki.Cert(kind))
			}
			file := configFile(t, block)
			if kind == "reversed" { // the leaf must come first
				for _, path := range []string{*goPath, *bloodPath} {
					if path == "" {
						continue
					}
					if ok, said := parses(t, path, file); ok || strings.TrimSpace(said) == "" {
						t.Errorf("%s: %s, saying %q", path, verdict(ok), said)
					}
				}
				return
			}
			p := startPair(t, "-c", file)
			for _, client := range []struct {
				name   string
				change func(*tls.Config)
			}{
				{"by name", func(c *tls.Config) { c.ServerName = "localhost" }},
				{"by address", func(c *tls.Config) { c.ServerName = "127.0.0.1" }},
				{"wrong name", func(c *tls.Config) { c.ServerName = "nobody.example" }},
				{"no authority", func(c *tls.Config) { c.ServerName, c.RootCAs = "localhost", x509.NewCertPool() }},
				{"P-256", func(c *tls.Config) { c.ServerName, c.CurvePreferences = "localhost", []tls.CurveID{tls.CurveP256} }},
			} {
				t.Run(client.name, func(t *testing.T) {
					compareAnswers(t, p, kind+"/"+client.name, func(s *natsd.Server) []string {
						c := tapTo(t, s)
						c.clear(5 * time.Second)
						return secure(c, hello, func(conf *tls.Config) {
							conf.InsecureSkipVerify, conf.RootCAs = false, pki.Pool
							client.change(conf)
						})
					})
				})
			}
			t.Run("chain sent", func(t *testing.T) {
				compareAnswers(t, p, kind+"/chain sent", func(s *natsd.Server) []string {
					c := tapTo(t, s)
					c.clear(5 * time.Second)
					x := tls13.New(c, tls13.Options{})
					if err := x.Handshake(); err != nil {
						return []string{ending(err)}
					}
					var out []string
					for _, der := range x.Certificates {
						cert, err := x509.ParseCertificate(der)
						if err != nil {
							return []string{err.Error()}
						}
						out = append(out, cert.Subject.CommonName)
					}
					return out
				})
			})
		})
	}
}

// certificateOf does a handshake and gives the name in the certificate.
func certificateOf(c *tap) string {
	x := tls.Client(c, &tls.Config{InsecureSkipVerify: true})
	c.SetReadDeadline(time.Now().Add(5 * time.Second))
	if err := x.Handshake(); err != nil {
		return "handshake: " + failure(err)
	}
	return x.ConnectionState().PeerCertificates[0].Subject.CommonName
}
