package conformance

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/pki"
)

func trust(pool *x509.CertPool) nats.Option { return nats.Secure(&tls.Config{RootCAs: pool}) }

// TestTLSClient has nats.go connect in every way that makes sense, and in some that must fail.
func TestTLSClient(t *testing.T) {
	t.Parallel()
	keys := throwaway(t)
	other, err := pki.New(t.TempDir())
	must(t, err)
	users := fmt.Sprintf("authorization { users: [{user: ann, password: \"pw ann\"}, {nkey: %s}] }\n", pubA)
	type client struct {
		name, scheme string
		opts         []nats.Option
	}
	clients := []client{
		{"trusts", "nats", []nats.Option{trust(keys.Pool)}},
		{"tls://", "tls", []nats.Option{trust(keys.Pool)}},
		{"roots from a file", "tls", []nats.Option{nats.RootCAs(keys.Cert("ca"))}},
		{"system roots", "tls", nil},
		{"no option", "nats", nil},
		{"other authority", "nats", []nats.Option{trust(other.Pool)}},
		{"wrong name", "nats", []nats.Option{nats.Secure(&tls.Config{RootCAs: keys.Pool, ServerName: "nobody.example"})}},
		{"no check", "nats", []nats.Option{nats.Secure(&tls.Config{InsecureSkipVerify: true})}},
		{"handshake first", "tls", []nats.Option{trust(keys.Pool), nats.TLSHandshakeFirst()}},
		{"1.2 only", "nats", []nats.Option{nats.Secure(&tls.Config{RootCAs: keys.Pool, MaxVersion: tls.VersionTLS12})}},
		{"handshake first, nkey", "tls", []nats.Option{trust(keys.Pool), nats.TLSHandshakeFirst(), nkeyOption()}},
		{"nkey", "tls", []nats.Option{trust(keys.Pool), nkeyOption()}},
		{"password", "tls", []nats.Option{trust(keys.Pool), nats.UserInfo("ann", "pw ann")}},
		{"wrong password", "tls", []nats.Option{trust(keys.Pool), nats.UserInfo("ann", "pw-ann")}},
	}
	for _, conf := range slices.Concat(orderConfigs, []struct{ name, block, top string }{
		{"usual, users", "", users}, {"first, users", "handshake_first: true", users}, {"allow, users", "", "allow_non_tls: true\n" + users},
	}) {
		t.Run(conf.name, func(t *testing.T) {
			t.Parallel()
			p := startPair(t, "-c", configFile(t, keys.Block("p256", conf.block)+conf.top))
			atOnce(t, clients, func(cl client) string { return cl.name }, func(t *testing.T, cl client) {
				compareAnswers(t, p, "client "+cl.name+", "+conf.name, func(s *natsd.Server) []string {
					for attempt := 1; ; attempt++ {
						answer := entersBy(s, cl.scheme, cl.opts)
						// Windows may drop the last words of a server that refuses: see refusedAt.
						if attempt == 6 || !strings.Contains(answer, "wsa") && !strings.Contains(answer, "EOF") {
							return []string{answer}
						}
					}
				})
			})
		})
	}
	t.Run("server without TLS", func(t *testing.T) {
		t.Parallel()
		p := startPair(t)
		for _, cl := range clients[:3] {
			compareAnswers(t, p, cl.name, func(s *natsd.Server) []string { return []string{entersBy(s, cl.scheme, cl.opts)} })
		}
	})
}

// entersBy tells how a client got in, after a message to itself, or why it did not.
func entersBy(s *natsd.Server, scheme string, opts []nats.Option) string {
	nc, err := nats.Connect(fmt.Sprintf("%s://127.0.0.1:%d", scheme, s.Port), append([]nats.Option{nats.Timeout(5 * time.Second), nats.NoReconnect()}, opts...)...)
	if err != nil {
		var op *net.OpError
		if errors.As(err, &op) && op.Err != nil && strings.Contains(op.Err.Error(), "wsa") {
			return "wsa"
		}
		return "refused: " + failure(err)
	}
	defer nc.Close()
	how := "clear text"
	if state, err := nc.TLSConnectionState(); err == nil {
		how = tls.VersionName(state.Version)
	}
	sub, err := nc.SubscribeSync("a")
	if err == nil {
		err = nc.Publish("a", []byte(strings.Repeat("x", 100_000)))
	}
	if err == nil {
		var m *nats.Msg
		if m, err = sub.NextMsg(wait); err == nil && len(m.Data) != 100_000 {
			err = fmt.Errorf("%d bytes", len(m.Data))
		}
	}
	if err != nil {
		return how + ", then " + err.Error()
	}
	return how
}

// TestTLSReconnect stops the server and starts it again with another certificate of the same authority.
func TestTLSReconnect(t *testing.T) {
	keys := throwaway(t)
	for _, first := range []bool{false, true} {
		t.Run(fmt.Sprintf("handshake first %t", first), func(t *testing.T) {
			eachServer(t, func(t *testing.T, s *natsd.Server) {
				back := make(chan struct{}, 1)
				opts := []nats.Option{trust(keys.Pool), nats.ReconnectWait(20 * time.Millisecond), nats.ReconnectJitter(0, 0), nats.MaxReconnects(-1),
					nats.ReconnectHandler(func(*nats.Conn) { back <- struct{}{} })}
				if first {
					opts = append(opts, nats.TLSHandshakeFirst())
				}
				nc := dial(t, s, opts...)
				roundTripWith(t, nc)
				s.Kill()
				eventually(t, "the client sees the end", func() bool { return !nc.IsConnected() })
				s.Args = []string{"-c", configFile(t, keys.Block("rsa", fmt.Sprintf("handshake_first: %t", first)))}
				must(t, s.Restart())
				select {
				case <-back:
				case <-time.After(wait):
					t.Fatalf("no reconnection\n%s", s.Log())
				}
				roundTripWith(t, nc)
			}, "-c", configFile(t, keys.Block("p256", fmt.Sprintf("handshake_first: %t", first))))
		})
	}
}

// TestTLSMonitoring compares the TLS fields of the monitoring pages.
func TestTLSMonitoring(t *testing.T) {
	t.Parallel()
	keys := throwaway(t)
	for _, conf := range append(slices.Clone(orderConfigs), struct{ name, block, top string }{"no TLS", "", ""}) {
		t.Run(conf.name, func(t *testing.T) {
			t.Parallel()
			text := keys.Block("p256", "timeout: 3\n"+conf.block) + conf.top
			if conf.name == "no TLS" {
				text = ""
			}
			show := func(name, path string) (out map[string]string) {
				t.Run(name, func(t *testing.T) { out = pages(t, path, text, conf.name, conf.block) })
				return out
			}
			want := show("server go", *goPath)
			for _, k := range slices.Sorted(maps.Keys(want)) {
				t.Logf("go: %s = %s", k, want[k])
			}
			if *bloodPath == "" {
				return
			}
			got := show("server blood", *bloodPath)
			for _, k := range slices.Sorted(maps.Keys(got)) {
				t.Logf("blood: %s = %s", k, got[k])
			}
			if !maps.Equal(want, got) {
				t.Errorf("different")
			}
		})
	}
}

// pages gives the TLS fields after three clients came in the ways that this mode allows. Its servers stop
// when t ends.
func pages(t *testing.T, path, text, mode, block string) map[string]string {
	keys := throwaway(t)
	s := monitor(t, path, text)
	var conns []*nats.Conn
	for _, name := range []string{"one", "two", "three"} {
		opts := []nats.Option{nats.Name(name), nats.NoReconnect()}
		switch {
		case mode == "no TLS":
		case name == "two" && strings.Contains(block, "handshake_first"):
			opts = append(opts, trust(keys.Pool), nats.TLSHandshakeFirst())
		case name == "three" && strings.HasPrefix(mode, "allow") && !strings.Contains(block, "true"):
		case strings.Contains(block, "true"):
			opts = append(opts, trust(keys.Pool), nats.TLSHandshakeFirst())
		default:
			opts = append(opts, trust(keys.Pool))
		}
		nc, err := nats.Connect(s.URL(), opts...)
		must(t, err)
		must(t, nc.Flush())
		conns = append(conns, nc)
	}
	defer func() {
		for _, nc := range conns {
			nc.Close()
		}
	}()
	out := map[string]string{}
	keep := func(page string, all map[string]any) {
		for k, v := range all {
			if strings.HasPrefix(k, "tls") || k == "auth_required" || k == "name" {
				if k == "tls_cert_not_after" {
					v = "a date: " + fmt.Sprint(v)
				}
				out[page+" "+k] = fmt.Sprint(v)
			}
		}
	}
	keep("/varz", s.object(t, "/varz"))
	list, _ := s.object(t, "/connz?sort=cid")["connections"].([]any)
	for i, c := range list {
		keep(fmt.Sprintf("/connz %d", i), c.(map[string]any))
	}
	noSecret(t, s.Server, []string{"PRIVATE KEY"})
	return out
}
