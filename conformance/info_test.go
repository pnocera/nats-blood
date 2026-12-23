package conformance

import (
	"bufio"
	"encoding/json"
	"fmt"
	"maps"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
)

// varying fields differ between two servers or two connections. checkInfo looks at them one by one.
var varying = []string{"server_id", "server_name", "version", "go", "git_commit", "port", "client_id", "xkey"}

// optional fields describe the Go build, auth callouts and the JetStream API. Clients do not need
// them, so their absence is logged and not a failure.
var optional = []string{"git_commit", "xkey", "api_lvl"}

type raw struct {
	net.Conn
	r *bufio.Reader
}

func dialRaw(t *testing.T, s *natsd.Server) *raw {
	t.Helper()
	return dialTo(t, s.Addr(), "")
}

func dialTo(t *testing.T, addr, send string) *raw {
	t.Helper()
	nc, err := net.DialTimeout("tcp", addr, 20*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { nc.Close() })
	nc.SetDeadline(time.Now().Add(20 * time.Second))
	if _, err := nc.Write([]byte(send)); err != nil {
		t.Fatal(err)
	}
	return &raw{nc, bufio.NewReader(nc)}
}

// line returns the next line, leaving out the PING that the server sends after a while.
func (c *raw) line(t *testing.T) string {
	t.Helper()
	for {
		s, err := c.r.ReadString('\n')
		if err != nil {
			t.Fatalf("after %q: %v", s, err)
		}
		if s != ping {
			return s
		}
	}
}

// infoLines returns the INFO sent on connect and the one that follows CONNECT and PING.
func infoLines(t *testing.T, s *natsd.Server) (first, second string) {
	c := dialRaw(t, s)
	first = c.line(t)
	fmt.Fprint(c, connect(quietOpts+`,"protocol":1`)+ping)
	if l := c.line(t); l != "PONG\r\n" {
		t.Fatalf("%s: %q instead of PONG", s.Path, l)
	}
	return first, c.line(t)
}

func parseInfo(t *testing.T, line string) (frame string, fields map[string]any) {
	t.Helper()
	from, to := strings.IndexByte(line, '{'), strings.LastIndexByte(line, '}')
	if from < 0 || to < from {
		t.Fatalf("not an INFO line: %q", line)
	}
	if err := json.Unmarshal([]byte(line[from:to+1]), &fields); err != nil {
		t.Fatalf("%q: %v", line, err)
	}
	return line[:from] + "{...}" + line[to+1:], fields
}

func TestInfo(t *testing.T) {
	p := startPair(t)
	ref1, ref2 := infoLines(t, p.ref)
	got1, got2 := infoLines(t, p.got)
	t.Run("on connect", func(t *testing.T) { compareInfo(t, p, ref1, got1) })
	t.Run("after CONNECT and PING", func(t *testing.T) { compareInfo(t, p, ref2, got2) })

	_, a := parseInfo(t, got1)
	_, b := parseInfo(t, got2)
	third, _ := infoLines(t, p.got)
	_, c := parseInfo(t, third)
	for _, k := range []string{"client_id", "server_id", "server_name"} {
		if a[k] != b[k] {
			t.Errorf("%s changes within a connection: %v, then %v", k, a[k], b[k])
		}
	}
	if x, _ := a["client_id"].(float64); x < 1 || a["client_id"] == c["client_id"] {
		t.Errorf("client_id: %v, then %v for the next connection", a["client_id"], c["client_id"])
	}
	if a["server_id"] != c["server_id"] {
		t.Errorf("server_id changes between connections: %v, then %v", a["server_id"], c["server_id"])
	}
}

func compareInfo(t *testing.T, p *pair, refLine, gotLine string) {
	refFrame, ref := parseInfo(t, refLine)
	gotFrame, got := parseInfo(t, gotLine)
	if refFrame != gotFrame {
		t.Errorf("the line around the JSON is %q, the reference has %q", gotFrame, refFrame)
	}
	for _, k := range slices.Sorted(maps.Keys(ref)) {
		v, ok := got[k]
		switch {
		case !ok && slices.Contains(optional, k):
			t.Logf("no %q (the reference has %v)", k, ref[k])
		case !ok:
			t.Errorf("no %q (the reference has %v)", k, ref[k])
		case slices.Contains(varying, k):
			if fmt.Sprintf("%T", v) != fmt.Sprintf("%T", ref[k]) || v == "" {
				t.Errorf("%q is %#v, the reference has %#v", k, v, ref[k])
			}
		case fmt.Sprint(v) != fmt.Sprint(ref[k]):
			t.Errorf("%q is %v, the reference has %v", k, v, ref[k])
		}
	}
	for _, k := range slices.Sorted(maps.Keys(got)) {
		if _, ok := ref[k]; !ok {
			t.Errorf("%q: %v is not in the reference", k, got[k])
		}
	}
	if got["port"] != float64(p.got.Port) {
		t.Errorf("port is %v, the server listens on %d", got["port"], p.got.Port)
	}
	minor := func(v any) string {
		n := strings.SplitN(fmt.Sprint(v), ".", 3)
		return strings.Join(n[:min(2, len(n))], ".")
	}
	if minor(got["version"]) != minor(ref["version"]) {
		t.Errorf("version is %v, the reference has %v", got["version"], ref["version"])
	}
	if (ref["server_name"] == ref["server_id"]) != (got["server_name"] == got["server_id"]) {
		t.Errorf("server_name is %v with server_id %v, unlike the reference", got["server_name"], got["server_id"])
	}
}

// TestIdlePing compares when a silent client gets its first PING. The Go server waits 2 to 2.4 s
// at random; one more second is allowed for a server that looks at its clients once a second.
func TestIdlePing(t *testing.T) {
	t.Parallel()
	p := startPair(t)
	for name, sent := range map[string]string{
		"nothing sent":     "",
		"CONNECT":          connect(quietOpts),
		"CONNECT and PING": connect(quietOpts) + ping,
		"SUB":              "SUB foo 1\r\n",
		"PING":             ping,
		"CONNECT and SUB":  connect(quietOpts) + "SUB foo 1\r\n",
		"CONNECT and PUB":  connect(quietOpts) + pub("foo", "x"),
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			results := make(chan string, 1)
			watch := func(c *raw) string {
				fmt.Fprint(c, sent)
				begin := time.Now()
				c.SetDeadline(begin.Add(4 * time.Second))
				for {
					l, err := c.r.ReadString('\n')
					if err != nil {
						return "no PING"
					}
					if l == ping {
						if d := time.Since(begin); d < 1700*time.Millisecond || d > 3600*time.Millisecond {
							return fmt.Sprintf("PING after %v", d)
						}
						return "PING after 2 to 3.4 s"
					}
				}
			}
			one, two := dialRaw(t, p.ref), dialRaw(t, p.got)
			go func() { results <- watch(one) }()
			other := watch(two)
			want := <-results
			t.Logf("reference: %s", want)
			if other != want {
				t.Errorf("%s, the reference: %s", other, want)
			}
		})
	}
}
