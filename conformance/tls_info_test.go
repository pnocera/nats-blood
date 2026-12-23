package conformance

import (
	"io"
	"nats-blood/conformance/internal/tls13"
	"slices"
	"strings"
	"testing"
	"time"
)

// TestTLSFull compares what a client gets when the server has no room: before a handshake or after.
func TestTLSFull(t *testing.T) {
	t.Parallel()
	for _, conf := range orderConfigs {
		t.Run(conf.name, func(t *testing.T) {
			t.Parallel()
			p := startPair(t, "-c", configFile(t, throwaway(t).Block("p256", "timeout: 1\n  "+conf.block)+conf.top+"\nmax_connections: 1\n"))
			for _, s := range p.servers() {
				for attempt := 1; ; attempt++ {
					c := tapTo(t, s)
					if conf.name == "usual" || conf.name == "allow" {
						c.clear(long)
					}
					heard := secure(c, hello)
					if heard[len(heard)-1] == "got PONG" {
						break
					}
					// The connection that saw the server start may still count.
					if c.Close(); attempt == 20 {
						t.Fatalf("the first client: %q", heard)
					}
					time.Sleep(50 * time.Millisecond)
				}
			}
			for _, name := range []string{"usual", "handshake at once", "clear text at once", "silence"} {
				for _, oc := range orderCases {
					if oc.name == name {
						t.Run(name, func(t *testing.T) { compareOrder(t, p, oc) })
					}
				}
			}
		})
	}
}

// helloAgain asks for a second INFO, which comes after the PONG or before.
const helloAgain = `CONNECT {"verbose":false,"pedantic":false,"protocol":1}` + "\r\n" + ping

// TestTLSInfo compares the TLS fields of every INFO, for clients of protocol 1 that take each way in.
func TestTLSInfo(t *testing.T) {
	t.Parallel()
	ways := []orderCase{
		{"after INFO", func(c *tap) []string { c.clear(long); return secure(c, helloAgain) }},
		{"handshake at once", func(c *tap) []string { return secure(c, helloAgain) }},
		{"clear text", func(c *tap) []string { c.clear(long); return talk(c, helloAgain) }},
	}
	for _, conf := range orderConfigs {
		t.Run(conf.name, func(t *testing.T) {
			t.Parallel()
			p := startPair(t, "-c", configFile(t, throwaway(t).Block("p256", conf.block)+conf.top+"\n"))
			for _, oc := range ways {
				if oc.name != "handshake at once" || conf.block != "" {
					t.Run(oc.name, func(t *testing.T) { compareOrder(t, p, oc) })
				}
			}
		})
	}
}

// TestTLSAuthTimeout has clients that handshake late and then do not log in: the time to log in starts
// after the handshake, or when the server gives up waiting for one.
func TestTLSAuthTimeout(t *testing.T) {
	t.Parallel()
	silent := func(d time.Duration, first bool) func(*tap) []string {
		return func(c *tap) []string {
			if !first {
				c.clear(5 * time.Second)
			}
			time.Sleep(d - time.Since(c.begin))
			x := tls13.New(c, tls13.Options{})
			c.SetReadDeadline(time.Now().Add(time.Second))
			if err := x.Handshake(); err != nil {
				return []string{failure(err)}
			}
			c.SetReadDeadline(time.Now().Add(6 * time.Second))
			text, err := io.ReadAll(x)
			if err == nil {
				err = io.EOF
			}
			var out []string
			for line := range strings.Lines(string(text)) {
				if strings.HasPrefix(line, "INFO ") {
					line = tlsInfo(line)
				}
				out = append(out, "got "+strings.TrimSpace(line))
			}
			return append(out, ending(err))
		}
	}
	for _, conf := range []struct{ name, text string }{
		{"usual", throwaway(t).Block("p256", "timeout: 1.5") + "authorization { user: ann, password: ann, timeout: 1.5 }"},
		{"first", throwaway(t).Block("p256", "timeout: 1.5, handshake_first: true") + "authorization { user: ann, password: ann, timeout: 1.5 }"},
		{"allow", throwaway(t).Block("p256", "timeout: 1.5") + "allow_non_tls: true\nauthorization { user: ann, password: ann, timeout: 1.5 }"},
		{"login time by default", throwaway(t).Block("p256", "timeout: 1") + "authorization { user: ann, password: ann }"},
		{"both by default", throwaway(t).Block("p256", "") + "authorization { user: ann, password: ann }"},
	} {
		t.Run(conf.name, func(t *testing.T) {
			t.Parallel()
			p := startPair(t, "-c", configFile(t, conf.text))
			atOnce(t, []orderCase{
				{"handshake at once", silent(50*time.Millisecond, conf.name == "first")},
				{"handshake after 900 ms", silent(900*time.Millisecond, conf.name == "first")},
				{"nothing", func(c *tap) []string { c.quiet(3600 * time.Millisecond); return nil }},
			}, orderCase.String, func(t *testing.T, oc orderCase) { compareOrder(t, p, oc) })
		})
	}
}

// TestTLSGlued has the first commands arrive in one segment with the end of the handshake. A server that
// forgets to look at them until its next event answers late.
func TestTLSGlued(t *testing.T) {
	t.Parallel()
	p := startPair(t, "-c", configFile(t, throwaway(t).Block("p256", "")))
	for _, s := range p.servers() {
		var times []time.Duration
		for i := range 15 {
			c := tapTo(t, s)
			c.clear(5 * time.Second)
			time.Sleep(time.Duration(i) * 7 * time.Millisecond)
			x := tls13.New(c, tls13.Options{})
			h, finish := x.Hello()
			c.Write(h)
			must(t, finish())
			begin := time.Now()
			c.Write(append(x.Finished(false), x.Seal(tls13.Data, []byte(hello), 0)...))
			if out := talk(x, ""); !slices.Equal(out, []string{"got PONG"}) {
				t.Fatalf("%s: %q", s.Path, out)
			}
			times = append(times, time.Since(begin))
			c.Close()
		}
		slices.Sort(times)
		t.Logf("%s: median %v, last %v", s.Path, times[7], times[14])
		if times[7] > 60*time.Millisecond {
			t.Errorf("%s answers after %v (median)", s.Path, times[7])
		}
	}
}
