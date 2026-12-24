package conformance

import (
	"bufio"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/pki"
	"nats-blood/conformance/internal/tls13"
)

var (
	certsOnce sync.Once
	certs     *pki.PKI
	certsErr  error
	certsDir  string // removed by TestMain
)

// throwaway gives the certificates of this run.
func throwaway(t *testing.T) *pki.PKI {
	t.Helper()
	certsOnce.Do(func() {
		if certsDir, certsErr = os.MkdirTemp("", "conformance-pki-"); certsErr == nil {
			certsDir, _ = filepath.EvalSymlinks(certsDir)
			certs, certsErr = pki.New(certsDir)
		}
	})
	must(t, certsErr)
	return certs
}

// tap is a connection that remembers every byte from the server, with the time of each arrival.
type tap struct {
	net.Conn
	begin time.Time

	mu     sync.Mutex
	bytes  []byte
	marks  []mark
	ended  time.Duration
	ending string
	wake   chan struct{}
	taken  int // bytes given to Read
	limit  time.Time
}

type mark struct {
	at   int // first byte of this arrival
	when time.Duration
}

func tapTo(t *testing.T, s *natsd.Server) *tap {
	t.Helper()
	nc, err := net.DialTimeout("tcp", s.Addr(), 20*time.Second)
	must(t, err)
	t.Cleanup(func() { nc.Close() })
	c := &tap{Conn: nc, begin: time.Now(), wake: make(chan struct{}, 1)}
	go func() {
		b := make([]byte, 64<<10)
		for {
			n, err := nc.Read(b)
			c.mu.Lock()
			if n > 0 {
				c.marks = append(c.marks, mark{len(c.bytes), time.Since(c.begin)})
				c.bytes = append(c.bytes, b[:n]...)
			}
			if err != nil {
				c.ended, c.ending = time.Since(c.begin), "(closed)"
			}
			c.mu.Unlock()
			select {
			case c.wake <- struct{}{}:
			default:
			}
			if err != nil {
				return
			}
		}
	}()
	return c
}

func (c *tap) SetReadDeadline(t time.Time) error { c.mu.Lock(); c.limit = t; c.mu.Unlock(); return nil }
func (c *tap) SetDeadline(t time.Time) error     { return c.SetReadDeadline(t) }

func (c *tap) Read(b []byte) (int, error) {
	for {
		c.mu.Lock()
		if n := copy(b, c.bytes[c.taken:]); n > 0 {
			c.taken += n
			c.mu.Unlock()
			return n, nil
		}
		ending, limit := c.ending, c.limit
		c.mu.Unlock()
		if ending != "" {
			return 0, io.EOF
		}
		if !limit.IsZero() && time.Now().After(limit) {
			return 0, os.ErrDeadlineExceeded
		}
		select {
		case <-c.wake:
		case <-time.After(5 * time.Millisecond):
		}
	}
}

// clear reads the line that the server sends in clear text, or nothing within d.
func (c *tap) clear(d time.Duration) string {
	c.SetReadDeadline(time.Now().Add(d))
	defer c.SetReadDeadline(time.Time{})
	var line []byte
	b := make([]byte, 1)
	for {
		if n, err := c.Read(b); n == 0 || err != nil {
			return string(line)
		}
		if line = append(line, b[0]); b[0] == '\n' {
			return string(line)
		}
	}
}

// quiet waits until the server has said nothing for d, or has closed.
func (c *tap) quiet(d time.Duration) {
	began := time.Since(c.begin)
	for {
		c.mu.Lock()
		last := began
		if len(c.marks) > 0 {
			last = max(began, c.marks[len(c.marks)-1].when)
		}
		ending := c.ending
		c.mu.Unlock()
		if ending != "" || time.Since(c.begin)-last > d {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
}

var recordNames = map[byte]string{20: "change cipher spec", 21: "alert", 22: "handshake", 23: "encrypted"}

type seen struct {
	what string
	when time.Duration
}

// story tells what the server sent on the wire: lines in clear text and kinds of records. Records of
// one kind in a row count as one, how they are cut is the server's choice, unless time passed between.
func (c *tap) story() (out []seen) {
	c.mu.Lock()
	defer c.mu.Unlock()
	when := func(at int) time.Duration {
		i, found := slices.BinarySearchFunc(c.marks, at, func(m mark, at int) int { return m.at - at })
		if !found {
			i--
		}
		return c.marks[i].when
	}
	var last time.Duration
	add := func(at int, what string) {
		if len(out) == 0 || out[len(out)-1].what != what || strings.HasPrefix(what, "clear") || when(at)-last > 200*time.Millisecond {
			out = append(out, seen{what, when(at)})
		}
		last = when(at)
	}
	for at := 0; at < len(c.bytes); {
		b := c.bytes[at:]
		if name := recordNames[b[0]]; name != "" && len(b) > 5 && b[1] == 3 {
			n := 5 + int(b[3])<<8 + int(b[4])
			if n > len(b) {
				add(at, "unfinished record: "+name)
				break
			}
			if b[0] == 21 && n == 7 {
				name = fmt.Sprintf("alert %d in clear text", b[6])
			}
			add(at, name)
			at += n
			continue
		}
		end := strings.IndexByte(string(b), '\n') + 1
		if end == 0 {
			end = len(b)
		}
		line := string(b[:end])
		if strings.HasPrefix(line, "INFO ") {
			line = tlsInfo(line)
		}
		add(at, fmt.Sprintf("clear text: %s", strings.TrimSpace(line)))
		at += end
	}
	if c.ending != "" {
		out = append(out, seen{c.ending, c.ended})
	}
	return out
}

// tlsInfo shows the fields of INFO that TLS and authentication change.
func tlsInfo(line string) string {
	text := "INFO"
	for _, f := range regexp.MustCompile(`"(tls_required|tls_available|tls_verify|auth_required|connect_info)":(true|false)|"nonce":`).FindAllString(line, -1) {
		text += " " + strings.ReplaceAll(strings.TrimSuffix(f, ":true"), `"`, "")
	}
	return text
}

// talk runs what a NATS client says after the handshake, and tells the answer.
func talk(c net.Conn, send string) (out []string) {
	pong, again := false, strings.Contains(send, `"protocol":1`)
	if _, err := io.WriteString(c, send); err != nil {
		return []string{"cannot write"}
	}
	c.SetReadDeadline(time.Now().Add(6 * time.Second))
	r := bufio.NewReader(c)
	for {
		line, err := r.ReadString('\n')
		if line != "" {
			if strings.HasPrefix(line, "INFO ") {
				line = tlsInfo(line)
			}
			out = append(out, "got "+strings.TrimSpace(line))
		}
		if err != nil {
			return append(out, failure(err))
		}
		pong = pong || line == "PONG\r\n"
		again = again && !strings.Contains(line, "connect_info")
		if pong && !again {
			return out
		}
	}
}

func failure(err error) string {
	var alert tls.AlertError
	var mine tls13.AlertError
	var ne net.Error
	switch {
	case errors.As(err, &mine):
		return mine.Error()
	case err == io.EOF:
		return "end"
	case errors.As(err, &alert):
		return "alert: " + alert.Error()
	case errors.Is(err, os.ErrDeadlineExceeded):
		return "nothing"
	case errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed):
		return "end"
	case errors.As(err, &ne) && !ne.Timeout() && !strings.Contains(err.Error(), "tls"):
		return "end"
	}
	text, _, _ := strings.Cut(err.Error(), ": current time ")
	return strings.Replace(text, "remote error: tls: ", "alert: ", 1)
}

const hello = `CONNECT {"verbose":false,"pedantic":false}` + "\r\n" + ping

// secure does a handshake with crypto/tls on the tap and then talks. It offers groups that both servers
// have: by default a Go client offers shares of others first, which costs the Blood server a retry.
func secure(c *tap, send string, change ...func(*tls.Config)) []string {
	conf := &tls.Config{InsecureSkipVerify: true, CurvePreferences: []tls.CurveID{tls.X25519, tls.CurveP256}}
	for _, f := range change {
		f(conf)
	}
	x := tls.Client(c, conf)
	c.SetReadDeadline(time.Now().Add(6 * time.Second))
	if err := x.Handshake(); err != nil {
		return []string{"handshake: " + failure(err)}
	}
	return append([]string{"handshake done, " + tls.VersionName(x.ConnectionState().Version)}, talk(x, send)...)
}

// helloBytes is a ClientHello as crypto/tls would send it.
func helloBytes() []byte {
	out, _ := tls13.New(nil, tls13.Options{ServerName: "localhost"}).Hello()
	return out
}

const long = 700 * time.Millisecond // longer than every handshake_first delay in the tests

type orderCase struct {
	name string
	play func(c *tap) []string
}

func (oc orderCase) String() string { return oc.name }

var orderCases = []orderCase{
	{"usual", func(c *tap) []string { c.clear(long); return secure(c, hello) }},
	{"handshake at once", func(c *tap) []string { return secure(c, hello) }},
	{"handshake after 170 ms", func(c *tap) []string {
		time.Sleep(170 * time.Millisecond)
		c.taken = skipClear(c)
		return secure(c, hello)
	}},
	{"handshake after 700 ms", func(c *tap) []string { time.Sleep(long); c.taken = skipClear(c); return secure(c, hello) }},
	{"clear text at once", func(c *tap) []string { return talk(c, hello) }},
	{"clear text after INFO", func(c *tap) []string { c.clear(long); return talk(c, hello) }},
	{"clear text after 700 ms", func(c *tap) []string { time.Sleep(long); return talk(c, hello) }},
	{"clear text, short", func(c *tap) []string { return talk(c, "PING\r\n") }},
	{"clear text, one byte then the rest", func(c *tap) []string {
		io.WriteString(c, "C")
		time.Sleep(100 * time.Millisecond)
		return talk(c, hello[1:])
	}},
	{"clear text, five bytes", func(c *tap) []string { c.clear(long); return talk(c, "PING\n") }},
	{"handshake after 1600 ms", func(c *tap) []string {
		time.Sleep(1600 * time.Millisecond)
		c.taken = skipClear(c)
		return secure(c, hello)
	}},
	{"clear text after 1600 ms", func(c *tap) []string { time.Sleep(1600 * time.Millisecond); return talk(c, hello) }},
	{"clear text, one byte", func(c *tap) []string { io.WriteString(c, "C"); c.quiet(1600 * time.Millisecond); return nil }},
	{"first byte of the hello, then the rest", func(c *tap) []string {
		c.clear(long)
		h := helloBytes()
		c.Write(h[:1])
		time.Sleep(100 * time.Millisecond)
		c.Write(h[1:])
		c.quiet(300 * time.Millisecond)
		return nil
	}},
	{"half a hello, then nothing", func(c *tap) []string {
		c.clear(long)
		c.Write(helloBytes()[:50])
		c.quiet(1600 * time.Millisecond)
		return nil
	}},
	{"half a hello, then the end", func(c *tap) []string {
		c.clear(long)
		c.Write(helloBytes()[:50])
		c.Conn.(*net.TCPConn).CloseWrite()
		c.quiet(long)
		return nil
	}},
	{"hello, then nothing", func(c *tap) []string {
		c.clear(long)
		c.Write(helloBytes())
		c.quiet(1600 * time.Millisecond)
		return nil
	}},
	{"no Finished, listening", func(c *tap) []string {
		c.clear(long)
		x := tls13.New(c, tls13.Options{})
		h, finish := x.Hello()
		c.Write(h)
		if err := finish(); err != nil {
			return []string{failure(err)}
		}
		return talk(x, "")
	}},
	{"handshake record of garbage", func(c *tap) []string {
		c.clear(long)
		c.Write([]byte("\x16\x03\x01\x00\x08garbage!"))
		c.quiet(long)
		return nil
	}},
	{"garbage", func(c *tap) []string {
		c.clear(long)
		c.Write([]byte("\x00\x01\x02\x03\x04\x05\x06\x07\r\n"))
		c.quiet(long)
		return nil
	}},
	{"record too long", func(c *tap) []string {
		c.clear(long)
		c.Write([]byte("\x16\x03\x01\xff\xff\x01\x00\x00"))
		c.quiet(long)
		return nil
	}},
	{"data record first", func(c *tap) []string {
		c.clear(long)
		c.Write([]byte("\x17\x03\x03\x00\x05hello"))
		c.quiet(long)
		return nil
	}},
	{"alert first", func(c *tap) []string {
		c.clear(long)
		c.Write([]byte("\x15\x03\x01\x00\x02\x02\x28"))
		c.quiet(long)
		return nil
	}},
	{"HTTP", func(c *tap) []string { c.Write([]byte("GET / HTTP/1.1\r\nHost: a\r\n\r\n")); c.quiet(long); return nil }},
	{"silence", func(c *tap) []string { c.quiet(1700 * time.Millisecond); return nil }},
	{"end at once", func(c *tap) []string { c.Conn.(*net.TCPConn).CloseWrite(); c.quiet(long); return nil }},
	{"end after INFO", func(c *tap) []string { c.clear(long); c.Conn.(*net.TCPConn).CloseWrite(); c.quiet(long); return nil }},
	{"wrong Finished", func(c *tap) []string {
		c.clear(long)
		x := tls13.New(c, tls13.Options{})
		h, finish := x.Hello()
		c.Write(h)
		if err := finish(); err != nil {
			return []string{failure(err)}
		}
		c.Write(x.Finished(true))
		return talk(x, "")
	}},
	{"Finished, CONNECT and PING in one segment", func(c *tap) []string {
		c.clear(long)
		x := tls13.New(c, tls13.Options{})
		h, finish := x.Hello()
		c.Write(h)
		if err := finish(); err != nil {
			return []string{failure(err)}
		}
		c.Write(append(x.Finished(false), x.Seal(tls13.Data, []byte(hello), 0)...))
		return talk(x, "")
	}},
	{"clear text after the hello", func(c *tap) []string {
		c.clear(long)
		c.Write(append(helloBytes(), hello...))
		c.quiet(long)
		return nil
	}},
	{"clear text after the handshake", func(c *tap) []string {
		c.clear(long)
		x := tls13.New(c, tls13.Options{})
		if err := x.Handshake(); err != nil {
			return []string{failure(err)}
		}
		c.Write([]byte(hello))
		return talk(x, "")
	}},
}

// skipClear returns the end of the text the server has sent in clear.
func skipClear(c *tap) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return strings.LastIndexByte(string(c.bytes), '\n') + 1
}

var orderConfigs = []struct{ name, block, top string }{
	{"usual", "", ""},
	{"first", "handshake_first: true", ""},
	{"auto", "handshake_first: auto", ""},
	{"300ms", "handshake_first: \"300ms\"", ""},
	{"allow", "", "allow_non_tls: true"},
	{"allow, first", "handshake_first: true", "allow_non_tls: true"},
	{"allow, auto", "handshake_first: auto", "allow_non_tls: true"},
	{"allow, 300ms", "handshake_first: \"300ms\"", "allow_non_tls: true"},
}

// TestTLSOrder compares every byte in clear text and every kind of record, in order, for clients that
// do what they should and for others.
func TestTLSOrder(t *testing.T) {
	t.Parallel()
	for _, conf := range orderConfigs {
		t.Run(conf.name, func(t *testing.T) {
			t.Parallel()
			p := startPair(t, "-c", configFile(t, throwaway(t).Block("p256", "timeout: 1\n  "+conf.block)+conf.top+"\n"))
			atOnce(t, orderCases, orderCase.String, func(t *testing.T, oc orderCase) { compareOrder(t, p, oc) })
		})
	}
}

type orderResult struct {
	heard []string
	story []seen
}

func compareOrder(t *testing.T, p *pair, oc orderCase) {
	early, isEarly := intendedEarly[t.Name()]
	play := func(s *natsd.Server) chan orderResult {
		c := tapTo(t, s)
		out := make(chan orderResult, 1)
		go func() {
			heard := oc.play(c)
			c.quiet(60 * time.Millisecond)
			out <- orderResult{heard, c.story()}
		}()
		return out
	}
	alone := p.got == p.ref
	both := func() (orderResult, orderResult) {
		one, two := play(p.ref), play(p.got)
		return <-one, <-two
	}
	ref, got := both()
	for attempt := 1; ; attempt++ {
		if isEarly && !alone {
			// The same answer, without the wait.
			last := len(got.story) - 1
			if last >= 0 && len(ref.story) > 0 && ref.story[len(ref.story)-1].when-got.story[last].when > 700*time.Millisecond {
				got.story[last].when = ref.story[len(ref.story)-1].when
			}
			if ref.equal(got) {
				t.Logf("intended difference: %s", early)
				break
			}
		} else if ref.equal(got) {
			break
		}
		t.Logf("attempt %d\ngo:    %s\n%s: %s", attempt, ref, gotName(), got)
		words := ref.missing(got)
		if words == nil && alone {
			words = got.missing(ref)
		}
		if words != nil && attempt == 10 {
			if neverHeard(t, words) {
				break
			}
		} else if words != nil && alone {
			ref, got = both()
			continue
		} else if words != nil {
			ref = <-play(p.ref)
			continue
		} else if attempt < 10 && got.missing(ref) == nil && !ref.equal(<-play(p.ref)) {
			// On a busy machine the reference may have been late: only then does the other server get a
			// second try.
			ref, got = both()
			continue
		}
		t.Errorf("different")
		return
	}
	t.Logf("go: %s", ref)
	if p.got != p.ref {
		t.Logf("blood: %s", got)
	}
}

// missing is like the function, for what the client heard and for what came on the wire.
func (r orderResult) missing(full orderResult) []string {
	a, b := r.whats(), full.whats()
	heard, wire := missing(r.heard, full.heard), missing(a, b)
	if heard == nil && !sameAnswers(r.heard, full.heard) || wire == nil && !sameAnswers(a, b) {
		return nil
	}
	if len(wire) > 0 && (len(heard) == 0 || !strings.HasPrefix(heard[0], "-ERR ")) {
		return wire
	}
	return heard
}

func (r orderResult) whats() (out []string) {
	for _, s := range r.story {
		out = append(out, s.what)
	}
	return out
}

func (r orderResult) equal(o orderResult) bool {
	return sameAnswers(r.heard, o.heard) && slices.EqualFunc(r.story, o.story, func(a, b seen) bool {
		return alertCode.ReplaceAllString(a.what, "alert") == alertCode.ReplaceAllString(b.what, "alert") && (a.when-b.when).Abs() < 800*time.Millisecond
	})
}

func (r orderResult) String() string {
	var sb strings.Builder
	for _, s := range r.story {
		fmt.Fprintf(&sb, "[%d ms] %s | ", s.when.Milliseconds(), s.what)
	}
	return sb.String() + "client: " + strings.Join(r.heard, ", ")
}
