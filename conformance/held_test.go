package conformance

import (
	"bufio"
	"bytes"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
)

// A server may stop reading from a client that sends faster than its requests can be done. These tests
// check each server by itself: what such a client sent is done, also when it is gone already.

// peer is a client without a library, so that it can close at any moment.
type peer struct {
	net.Conn
	in *bufio.Reader
}

func meet(t *testing.T, s *natsd.Server, secure bool) *peer {
	t.Helper()
	c, err := net.Dial("tcp", s.Addr())
	must(t, err)
	t.Cleanup(func() { c.Close() })
	c.SetDeadline(time.Now().Add(5 * time.Minute))
	for b := []byte{0}; b[0] != '\n'; { // not one byte of what follows INFO
		_, err := io.ReadFull(c, b)
		must(t, err)
	}
	if secure {
		c = tls.Client(c, &tls.Config{RootCAs: throwaway(t).Pool, ServerName: "localhost"})
	}
	p := &peer{c, bufio.NewReader(c)}
	p.send(t, "CONNECT {\"verbose\":false}\r\nPING\r\n")
	p.until(t, "PONG")
	return p
}

func (p *peer) send(t *testing.T, text string) {
	t.Helper()
	_, err := io.WriteString(p, text)
	must(t, err)
}

// next is the next line that is not PING, and the body if it is a message.
func (p *peer) next() (string, []byte, error) {
	for {
		line, err := p.in.ReadString('\n')
		if err != nil {
			return "", nil, err
		}
		line = strings.TrimSpace(line)
		if line == "PING" {
			if _, err := io.WriteString(p, "PONG\r\n"); err != nil {
				return "", nil, err
			}
			continue
		}
		if !strings.HasPrefix(line, "MSG ") {
			return line, nil, nil
		}
		var size int
		fmt.Sscan(line[strings.LastIndexByte(line, ' ')+1:], &size)
		body := make([]byte, size+2)
		_, err = io.ReadFull(p.in, body)
		return line, body[:size], err
	}
}

func (p *peer) until(t *testing.T, want string) {
	t.Helper()
	for {
		line, _, err := p.next()
		must(t, err)
		if line == want {
			return
		}
	}
}

// leave ends the connection without waiting for anything.
func (p *peer) leave(half bool) error {
	if half {
		return p.Conn.(interface{ CloseWrite() error }).CloseWrite()
	}
	return p.Close()
}

// heldServers runs a test in clear text and over TLS, on each server.
func heldServers(t *testing.T, more string, js bool, test func(t *testing.T, s *natsd.Server, secure bool)) {
	t.Parallel()
	keys := throwaway(t)
	for _, b := range []struct{ name, path string }{{"go", *goPath}, {"blood", *bloodPath}} {
		for _, secure := range []bool{false, true} {
			if b.path == "" {
				continue
			}
			name, conf := b.name+"/clear", more
			if secure {
				name, conf = b.name+"/tls", more+keys.Block("p256", "")
			}
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				if js {
					test(t, startJS(t, b.path, conf), secure)
				} else {
					test(t, start(t, b.path, "-c", configFile(t, conf)), secure)
				}
			})
		}
	}
}

// creates asks for many streams, with a long description so that they do not fit in one read.
func creates(n int, tag, reply string) (all []string) {
	for i := range n {
		body := fmt.Sprintf(`{"name":"%s%d","subjects":["%s.%d"],"description":"%s"}`, tag, i, tag, i, strings.Repeat("d", 900))
		all = append(all, fmt.Sprintf("PUB $JS.API.STREAM.CREATE.%s%d %s%d\r\n%s\r\n", tag, i, reply, len(body), body))
	}
	return all
}

// total asks until the answer has the number that is wanted, or stays the same for 30 seconds.
func (p *peer) total(t *testing.T, call, field string, want int) int {
	t.Helper()
	p.send(t, "SUB answer 1\r\n")
	last, since := -1, time.Now()
	for {
		p.send(t, "PUB $JS.API."+call+" answer 0\r\n\r\n")
		_, body, err := p.next()
		must(t, err)
		var answer map[string]any
		must(t, json.Unmarshal(body, &answer))
		if state, ok := answer["state"].(map[string]any); ok {
			answer = state
		}
		n, _ := answer[field].(float64)
		if int(n) != last {
			last, since = int(n), time.Now()
		}
		if last >= want || time.Since(since) > 30*time.Second {
			return last
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestJSHeldClose has clients that ask for no answers. The first PING of the server comes two seconds after
// CONNECT, and must not make the system of a client that is gone reset the connection.
func TestJSHeldClose(t *testing.T) {
	many := 200
	if *allOfJS { // longer than two seconds, also on a fast disk
		many = 800
	}
	for _, half := range []bool{false, true} {
		t.Run(map[bool]string{false: "close", true: "half close"}[half], func(t *testing.T) {
			heldServers(t, "", true, func(t *testing.T, s *natsd.Server, secure bool) {
				look := meet(t, s, secure)
				a := meet(t, s, secure)
				a.send(t, strings.Join(creates(many, "A", ""), ""))
				must(t, a.leave(half))
				if n := look.total(t, "STREAM.NAMES", "total", many); n != many {
					t.Errorf("%d of %d streams were made", n, many)
				}
				// Creates and messages in turn, on another connection.
				b := meet(t, s, secure)
				b.send(t, strings.Join(creates(200, "B", ""), "")+strings.Repeat("PUB A.0 4\r\nlast\r\n", 5000))
				must(t, b.leave(half))
				if n := look.total(t, "STREAM.INFO.A0", "messages", 5000); n != 5000 {
					t.Errorf("%d of 5000 messages were stored", n)
				}
			})
		})
	}
}

func TestJSHeldPing(t *testing.T) {
	const many = 400
	heldServers(t, "ping_interval: \"300ms\"\nping_max: 2\n", true, func(t *testing.T, s *natsd.Server, secure bool) {
		p := meet(t, s, secure)
		p.send(t, "SUB answer 1\r\n")
		go func() { // one by one, so that a PONG can go between two of them
			for _, one := range creates(many, "A", "answer ") {
				if _, err := io.WriteString(p, one); err != nil {
					return
				}
			}
		}()
		begin := time.Now()
		for n := range many {
			line, body, err := p.next()
			if err != nil || !strings.HasPrefix(line, "MSG ") || bytes.Contains(body, []byte(`"error"`)) {
				t.Fatalf("after %d of %d answers and %v: %q %s %v", n, many, time.Since(begin).Round(time.Millisecond), line, body, err)
			}
		}
		t.Logf("took %v", time.Since(begin).Round(time.Millisecond))
	})
}

// TestHeldPublisher has a subscriber that does not read for a second.
func TestHeldPublisher(t *testing.T) {
	// Servers hold a publisher from three quarters of max_pending on, 48 MB. With many subscriptions the
	// Blood server also stops in the middle of what it has read.
	const subs, count, size = 20, 280, 10000
	for _, half := range []bool{false, true} {
		t.Run(map[bool]string{false: "close", true: "half close"}[half], func(t *testing.T) {
			heldServers(t, "", false, func(t *testing.T, s *natsd.Server, secure bool) {
				slow := meet(t, s, secure)
				for i := range subs {
					slow.send(t, fmt.Sprintf("SUB x %d\r\n", i))
				}
				slow.send(t, "PING\r\n")
				slow.until(t, "PONG")
				a := meet(t, s, secure)
				one := fmt.Sprintf("PUB x %d\r\n%s\r\n", size, strings.Repeat("m", size))
				left := make(chan error, 1)
				go func() {
					_, err := io.WriteString(a, strings.Repeat(one, count))
					if err == nil {
						err = a.leave(half)
					}
					left <- err
				}()
				time.Sleep(time.Second)
				for n := range subs * count {
					if _, body, err := slow.next(); err != nil || len(body) != size {
						t.Fatalf("after %d of %d messages: %d bytes, %v", n, subs*count, len(body), err)
					}
				}
				must(t, <-left)
			})
		})
	}
}

// TestHeldEcho has a publisher that gets its own messages many times and reads none of them.
func TestHeldEcho(t *testing.T) {
	const subs, count, size = 20, 2900, 1000
	heldServers(t, "", false, func(t *testing.T, s *natsd.Server, secure bool) {
		other := meet(t, s, secure)
		other.send(t, "SUB x 1\r\nPING\r\n")
		other.until(t, "PONG")
		a := meet(t, s, secure)
		for i := range subs {
			a.send(t, fmt.Sprintf("SUB x %d\r\n", i))
		}
		a.send(t, "PING\r\n")
		a.until(t, "PONG")
		a.send(t, strings.Repeat(fmt.Sprintf("PUB x %d\r\n%s\r\n", size, strings.Repeat("m", size)), count))
		must(t, a.leave(true))
		other.SetDeadline(time.Now().Add(30 * time.Second))
		for n := range count {
			if _, body, err := other.next(); err != nil || len(body) != size {
				t.Fatalf("after %d of %d messages: %d bytes, %v", n, count, len(body), err)
			}
		}
	})
}
