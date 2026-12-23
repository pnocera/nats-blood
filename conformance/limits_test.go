package conformance

import (
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/wire"
)

func leave(conn string) wire.Step { return wire.Step{Conn: conn, Close: true} }

func limitGroups() []*group {
	var all []*group
	add := func(name, config string, fill func(l *list, g string)) {
		x := &group{name: name, config: config}
		fill(&x.list, name+"/")
		all = append(all, x)
	}
	body := func(n int) string { return strings.Repeat("x", n) }

	add("max_payload 20", "max_payload: 20", func(l *list, g string) {
		for _, n := range []int{0, 19, 20, 21, 1000} {
			l.alone(g+fmt.Sprintf("PUB %d", n), quietOpts, "SUB foo 1\r\n", pub("foo", body(n)))
		}
		for _, n := range []int{8, 9, 100} {
			l.alone(g+fmt.Sprintf("HPUB 12+%d", n), hdrOpts, "SUB foo 1\r\n", hpub("foo", "NATS/1.0\r\n\r\n", body(n)))
		}
		l.alone(g+"announced only", quietOpts, "PUB foo 21\r\n")
		l.alone(g+"verbose", `"verbose":true`, pub("foo", body(20)), pub("foo", body(21)))
		l.alone(g+"no responders message is longer", noResp, "SUB in 1\r\nPUB a.long.subject.of.a.request in 0\r\n\r\n")
	})
	// The Blood server refuses this file, see intendedConfig.
	add("max_payload -1", "max_payload: -1", func(l *list, g string) {
		for _, n := range []int{0, 1, 1<<20 + 1} {
			l.alone(g+fmt.Sprintf("PUB %d", n), quietOpts, "SUB foo 1\r\n", pub("foo", body(n)))
		}
	})
	all[len(all)-1].goOnly = true
	add("max_control_line 100", "max_control_line: 100", func(l *list, g string) {
		// The limit is on what follows the verb, whatever the pieces the line comes in.
		for n := 98; n <= 103; n++ {
			sub, publ, unsub := body(n-2)+" 1\r\n", body(n-2)+" 0\r\n\r\n", body(n)+"\r\n"
			l.alone(g+fmt.Sprintf("SUB of %d", n), quietOpts, "SUB "+sub)
			l.alone(g+fmt.Sprintf("PUB of %d", n), quietOpts, "PUB "+publ)
			l.alone(g+fmt.Sprintf("HPUB of %d", n), hdrOpts, "HPUB "+body(n-6)+" 12 12\r\nNATS/1.0\r\n\r\n\r\n")
			l.alone(g+fmt.Sprintf("UNSUB of %d", n), quietOpts, "UNSUB "+unsub)
			l.add(g+fmt.Sprintf("SUB of %d in two parts", n), a(connect(quietOpts)+ping), part("a", "SUB "+sub[:40]), a(sub[40:]), a(ping))
			short := len(connect(quietOpts+`,"name":""`)) - len("CONNECT \r\n")
			l.add(g+fmt.Sprintf("CONNECT of %d", n), a(connect(quietOpts+`,"name":"`+body(n-short)+`"`)+ping))
			l.add(g+fmt.Sprintf("spaces before a SUB of %d", n), a(connect(quietOpts)+ping), a("SUB      "+sub), a(ping))
		}
		l.alone(g+"no end", quietOpts, "SUB "+body(200))
	})
	add("max_control_line 0", "max_control_line: 0", func(l *list, g string) {
		l.alone(g+"SUB line of 4000", quietOpts, "SUB "+body(4000)+" 1\r\n")
		l.alone(g+"SUB line of 5000", quietOpts, "SUB "+body(5000)+" 1\r\n")
	})
	add("max_control_line 10k", "max_control_line: 10k", func(l *list, g string) {
		l.alone(g+"SUB line of 9000", quietOpts, "SUB "+body(9000)+" 1\r\n")
		l.alone(g+"SUB line of 11000", quietOpts, "SUB "+body(11000)+" 1\r\n")
		l.add(g+"CONNECT line of 9000", a(connect(quietOpts+`,"name":"`+body(9000)+`"`)+ping))
	})
	add("subscription limits", `max_subscriptions: 3
max_sub_tokens: 3
authorization { users: [{user: root, password: p}, {user: low, password: p, permissions: {subscribe: "a.>"}}] }`, func(l *list, g string) {
		root := as("root")
		three := "SUB a 1\r\nSUB b 2\r\nSUB c 3\r\n"
		l.add(g+"fourth", a(root+three+ping), a("SUB d 4\r\n"), a(pub("a", "x")+pub("d", "x")+ping))
		l.add(g+"fourth, verbose", a(connect(`"user":"root","pass":"p"`)+three+ping), a("SUB d 4\r\n"), a(ping))
		l.add(g+"fourth on a used sid", a(root+three+ping), a("SUB d 3\r\n"), a(pub("c", "x")+pub("d", "x")+ping))
		l.add(g+"room after UNSUB", a(root+three+ping), a("UNSUB 2\r\nSUB d 4\r\n"+ping), a(pub("b", "x")+pub("d", "x")+ping))
		l.add(g+"room after UNSUB with a count", a(root+three+"UNSUB 1 1\r\n"+ping), a("SUB d 4\r\n"+ping), a(pub("a", "x")+"SUB d 4\r\n"+pub("d", "x")+ping))
		l.add(g+"queue subscriptions count", a(root+"SUB a q 1\r\nSUB a q 2\r\nSUB a r 3\r\nSUB a q 4\r\n"+ping))
		l.add(g+"refused ones do not count", a(as("low")+"SUB x 1\r\nSUB a.b.c.d 2\r\nSUB a.b 3\r\nSUB a.c 4\r\nSUB a.d 5\r\nSUB a.e 6\r\n"+ping))
		l.add(g+"per connection", a(root+three+ping), b(root+three+ping))
		l.add(g+"after a second CONNECT", a(root+three+ping), a(root+three+ping), a("SUB d 4\r\n"+ping))
		for _, s := range []string{"a.b.c", "a.b.c.d", "a.b.>", "a.b.c.>", "*.*.*", "*.*.*.*", ">", "a.b.c.d q"} {
			l.add(g+"tokens/"+s, a(root+ping), a("SUB "+s+" 1\r\n"), a(pub("a.b.c", "x")+pub("a.b.c.d", "x")+ping))
		}
		l.add(g+"tokens and an invalid subject", a(root+ping), a("SUB a..b.c 1\r\n"), a("SUB a..b 1\r\n"), a(ping))
		l.add(g+"tokens and a refused subject", a(as("low")+ping), a("SUB x.b.c.d 1\r\n"), a("SUB a.b.c.d 1\r\n"), a(ping))
		l.add(g+"tokens at the subscription limit", a(root+three+ping), a("SUB a.b.c.d 4\r\n"), a(ping))
	})
	add("no subscription limit", "max_subscriptions: 0", func(l *list, g string) {
		l.add(g+"five", a(connect(quietOpts)+"SUB a 1\r\nSUB b 2\r\nSUB c 3\r\nSUB d 4\r\nSUB e 5\r\n"+ping))
	})
	add("max_connections 2", "max_connections: 2", func(l *list, g string) {
		hello := connect(quietOpts) + ping
		l.add(g+"third", a(hello), b(hello), c(hello), a(ping))
		l.add(g+"third says nothing", a(hello), b(hello), c(""), a(ping))
		l.add(g+"room after one leaves", a(hello), b(hello), c(hello), leave("b"), d(hello), d(roundTrip))
		l.add(g+"clients that did not say CONNECT count", a(""), b(""), c(hello))
	})
	add("max_connections 0", "max_connections: 0", func(l *list, g string) {
		l.add(g+"first", a(connect(quietOpts)+ping))
	})
	return all
}

// timeline tells what a silent connection receives, with the time in whole seconds from the start.
func timeline(t *testing.T, s *natsd.Server, send string, pongs int, limit time.Duration) (lines []string, times []time.Duration) {
	c := dialRaw(t, s)
	begin := time.Now()
	fmt.Fprint(c, send)
	c.SetDeadline(begin.Add(limit))
	for {
		line, err := c.r.ReadString('\n')
		if err != nil {
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				line = "(still open)"
			} else {
				line = "(closed)"
			}
		}
		if strings.HasPrefix(line, "INFO ") {
			continue
		}
		lines, times = append(lines, line), append(times, time.Since(begin))
		if err != nil {
			return lines, times
		}
		if line == ping && pongs > 0 {
			fmt.Fprint(c, "PONG\r\n")
			pongs--
		}
	}
}

// sameTimeline compares the lines, and the moments with `slack`.
func sameTimeline(t *testing.T, p *pair, send string, pongs int, limit, slack time.Duration) {
	type result struct {
		lines []string
		times []time.Duration
	}
	watch := func(s *natsd.Server) chan result {
		ch := make(chan result, 1)
		go func() {
			lines, times := timeline(t, s, send, pongs, limit)
			ch <- result{lines, times}
		}()
		return ch
	}
	one, two := watch(p.ref), watch(p.got)
	ref, got := <-one, <-two
	t.Logf("go: %q at %v", ref.lines, ref.times)
	if p.got != p.ref {
		t.Logf("blood: %q at %v", got.lines, got.times)
	}
	if fmt.Sprint(got.lines) != fmt.Sprint(ref.lines) {
		t.Fatalf("%q at %v\nreference: %q at %v", got.lines, got.times, ref.lines, ref.times)
	}
	for i := range ref.times {
		if d := (got.times[i] - ref.times[i]).Abs(); d > slack {
			t.Errorf("%q after %v, on the reference after %v", got.lines[i], got.times[i], ref.times[i])
		}
	}
}

// TestPingsFromFile reads ping_interval and ping_max from the file.
func TestPingsFromFile(t *testing.T) {
	t.Parallel()
	for _, config := range []string{
		"ping_interval: \"1s\"\nping_max: 1", "ping_interval: \"1s\"\nping_max: 3", "ping_interval: 1", "ping_interval: \"600ms\"\nping_max: 2",
	} {
		t.Run(config, func(t *testing.T) {
			t.Parallel()
			p := startPair(t, "-c", configFile(t, config))
			t.Run("no PONG", func(t *testing.T) {
				t.Parallel()
				sameTimeline(t, p, connect(quietOpts)+ping, 0, 9*time.Second, 1500*time.Millisecond)
			})
			t.Run("one PONG", func(t *testing.T) {
				t.Parallel()
				sameTimeline(t, p, connect(quietOpts)+ping, 1, 9*time.Second, 1500*time.Millisecond)
			})
		})
	}
}

func TestAuthTimeout(t *testing.T) {
	t.Parallel()
	for _, value := range []string{"1", "1.5", "\"2s\"", "0"} {
		t.Run(value, func(t *testing.T) {
			t.Parallel()
			p := startPair(t, "-c", configFile(t, "authorization { user: ann, password: p, timeout: "+value+" }"))
			sameTimeline(t, p, "", 0, 4*time.Second, 1200*time.Millisecond)
		})
	}
}

// TestSlowConsumerFromFile stops reading and expects the server to give up on that client only.
func TestSlowConsumerFromFile(t *testing.T) {
	eachServer(t, func(t *testing.T, s *natsd.Server) {
		slow, fast := dialRaw(t, s), dialRaw(t, s)
		for _, c := range []*raw{slow, fast} {
			fmt.Fprint(c, connect(quietOpts)+"SUB big 1\r\n"+ping)
			c.line(t)
			if l := c.line(t); l != "PONG\r\n" {
				t.Fatalf("%q", l)
			}
		}
		const count, size = 400, 60 << 10
		received := make(chan int64, 1)
		go func() {
			n, _ := io.Copy(io.Discard, io.LimitReader(fast.r, count*(size+int64(len("MSG big 1 61440\r\n\r\n")))))
			received <- n
		}()
		sender := dialRaw(t, s)
		sender.line(t)
		fmt.Fprint(sender, connect(quietOpts))
		message := pub("big", strings.Repeat("x", size))
		for range count {
			if _, err := io.WriteString(sender, message); err != nil {
				t.Fatalf("the publisher was cut: %v", err)
			}
		}
		fmt.Fprint(sender, ping)
		if l := sender.line(t); l != "PONG\r\n" {
			t.Errorf("the publisher got %q", l)
		}
		if n := <-received; n != count*(size+19) {
			t.Errorf("the fast client got %d bytes instead of %d", n, count*(size+19))
		}
		eventually(t, "the slow client to be dropped", func() bool { return strings.Contains(s.FullLog(), "Slow Consumer") })
		n, err := io.Copy(io.Discard, slow.r)
		t.Logf("the slow client got %d bytes, then: %v", n, err)
		if ne, ok := err.(net.Error); ok && ne.Timeout() {
			t.Error("the slow client is still connected")
		}
		if n >= count*size {
			t.Error("the slow client got everything")
		}
	}, "-c", configFile(t, "max_pending: 2mb\nmax_payload: 64kb"))
}
