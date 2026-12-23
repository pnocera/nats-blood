package conformance

import (
	"bytes"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math/rand/v2"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"nats-blood/conformance/internal/natsd"
)

const wait = 10 * time.Second

func dial(t *testing.T, s *natsd.Server, opts ...nats.Option) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(s.URL(), append(append(transport(s), nats.Timeout(wait)), opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// transport gives the options to reach the server the way it was started.
func transport(s *natsd.Server) []nats.Option {
	if s.TLS == nil {
		return nil
	}
	return []nats.Option{nats.Secure(s.TLS.Clone())}
}

// bothWays runs a test in clear text and over TLS.
func bothWays(t *testing.T, test func(t *testing.T, s *natsd.Server)) {
	t.Parallel()
	t.Run("clear text", func(t *testing.T) { eachServer(t, test) })
	pki := throwaway(t)
	t.Run("tls", func(t *testing.T) {
		eachServer(t, func(t *testing.T, s *natsd.Server) {
			s.TLS = &tls.Config{RootCAs: pki.Pool, MinVersion: tls.VersionTLS13}
			test(t, s)
		}, "--tls", "--tlscert", pki.Cert("p256"), "--tlskey", pki.Key("p256"))
	})
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func eventually(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(wait); !ok(); time.Sleep(2 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("not within %v: %s", wait, what)
		}
	}
}

func unlimited(t *testing.T, sub *nats.Subscription) *nats.Subscription {
	t.Helper()
	must(t, sub.SetPendingLimits(-1, -1))
	return sub
}

func TestPublishSubscribe(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		pubc, subc := dial(t, s), dial(t, s)
		subs := map[string]*nats.Subscription{}
		for _, f := range []string{"a.b", "a.*", "a.>", ">"} {
			sub, err := subc.SubscribeSync(f)
			must(t, err)
			subs[f] = sub
		}
		must(t, subc.Flush())
		for _, subject := range []string{"a.b", "a.c", "a.b.c", "z"} {
			must(t, pubc.PublishRequest(subject, "back", []byte("to "+subject)))
		}
		must(t, pubc.Flush())
		must(t, subc.Flush())
		for f, want := range map[string][]string{"a.b": {"a.b"}, "a.*": {"a.b", "a.c"}, "a.>": {"a.b", "a.c", "a.b.c"}, ">": {"a.b", "a.c", "a.b.c", "z"}} {
			for _, subject := range want {
				m, err := subs[f].NextMsg(wait)
				if err != nil {
					t.Fatalf("%s: waiting for %s: %v", f, subject, err)
				}
				if m.Subject != subject || m.Reply != "back" || string(m.Data) != "to "+subject {
					t.Fatalf("%s: got %s %s %q, want %s", f, m.Subject, m.Reply, m.Data, subject)
				}
			}
			if n, _, _ := subs[f].Pending(); n != 0 {
				t.Errorf("%s: %d messages too many", f, n)
			}
		}
	})
}

func TestQueueGroups(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		const members, messages = 5, 5000
		type group struct {
			got   [members]atomic.Int64
			times [messages]atomic.Int32
		}
		groups := map[string]*group{"red": {}, "blue": {}}
		for name, g := range groups {
			for i := range members {
				nc := dial(t, s)
				sub, err := nc.QueueSubscribe("work.*", name, func(m *nats.Msg) {
					g.got[i].Add(1)
					g.times[binary.BigEndian.Uint32(m.Data)].Add(1)
				})
				must(t, err)
				unlimited(t, sub)
				must(t, nc.Flush())
			}
		}
		nc := dial(t, s)
		for i := range messages {
			must(t, nc.Publish("work.x", binary.BigEndian.AppendUint32(nil, uint32(i))))
		}
		must(t, nc.Flush())
		for name, g := range groups {
			total := func() (n int64) {
				for i := range members {
					n += g.got[i].Load()
				}
				return n
			}
			eventually(t, name+" gets every message", func() bool { return total() >= messages })
			for i := range messages {
				if n := g.times[i].Load(); n != 1 {
					t.Fatalf("%s: message %d came %d times", name, i, n)
				}
			}
			for i := range members {
				if n := g.got[i].Load(); n < messages/members/2 {
					t.Errorf("%s: member %d got %d messages of %d, the group is not balanced", name, i, n, messages)
				}
			}
		}
	})
}

func TestRequestReply(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		svc := dial(t, s)
		_, err := svc.QueueSubscribe("svc.echo", "q", func(m *nats.Msg) { m.Respond(append([]byte("re:"), m.Data...)) })
		must(t, err)
		must(t, svc.Flush())
		for name, opts := range map[string][]nats.Option{"one inbox": nil, "an inbox per request": {nats.UseOldRequestStyle()}} {
			nc := dial(t, s, opts...)
			var wg sync.WaitGroup
			for g := range 10 {
				wg.Go(func() {
					for i := range 100 {
						q := fmt.Sprintf("%d-%d", g, i)
						m, err := nc.Request("svc.echo", []byte(q), wait)
						if err != nil || string(m.Data) != "re:"+q {
							t.Errorf("%s: %s: %v %v", name, q, m, err)
							return
						}
					}
				})
			}
			wg.Wait()
		}
		if _, err := svc.Request("svc.nobody", nil, wait); !errors.Is(err, nats.ErrNoResponders) {
			t.Errorf("a request nobody answers gives %v", err)
		}
		// Somebody listens but does not reply.
		_, err = svc.SubscribeSync("svc.mute")
		must(t, err)
		if _, err := svc.Request("svc.mute", nil, 100*time.Millisecond); !errors.Is(err, nats.ErrTimeout) {
			t.Errorf("a request left without answer gives %v", err)
		}
	})
}

func TestHeaders(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		nc := dial(t, s)
		if !nc.HeadersSupported() {
			t.Fatal("INFO does not announce headers")
		}
		sub, err := nc.SubscribeSync("h")
		must(t, err)
		m := nats.NewMsg("h")
		m.Header.Add("Key", "one")
		m.Header.Add("Key", "two")
		m.Header.Set("Empty", "")
		m.Header.Set("Accent", "déjà vu")
		m.Data = []byte("body\r\n")
		must(t, nc.PublishMsg(m))
		got, err := sub.NextMsg(wait)
		must(t, err)
		if fmt.Sprint(got.Header) != fmt.Sprint(m.Header) || !bytes.Equal(got.Data, m.Data) {
			t.Errorf("sent %v %q, got %v %q", m.Header, m.Data, got.Header, got.Data)
		}
	})
}

func TestDrain(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		pubc := dial(t, s)
		closed := make(chan struct{})
		subc := dial(t, s, nats.ClosedHandler(func(*nats.Conn) { close(closed) }))
		var n atomic.Int64
		sub, err := subc.Subscribe("d", func(*nats.Msg) {
			time.Sleep(100 * time.Microsecond)
			n.Add(1)
		})
		must(t, err)
		unlimited(t, sub)
		must(t, subc.Flush())
		const messages = 500
		for range messages {
			must(t, pubc.Publish("d", nil))
		}
		must(t, pubc.Flush())
		must(t, subc.Flush())
		must(t, subc.Drain())
		select {
		case <-closed:
		case <-time.After(wait):
			t.Fatal("drain does not end")
		}
		if n.Load() != messages {
			t.Errorf("%d messages of %d handled before the connection closed", n.Load(), messages)
		}
		if _, err := pubc.Request("d", nil, wait); !errors.Is(err, nats.ErrNoResponders) {
			t.Errorf("the subscription outlives the drain: %v", err)
		}
	})
}

func TestAutoUnsubscribe(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		nc := dial(t, s)
		var n atomic.Int64
		sub, err := nc.Subscribe("au", func(*nats.Msg) { n.Add(1) })
		must(t, err)
		must(t, sub.AutoUnsubscribe(10))
		for range 100 {
			must(t, nc.Publish("au", nil))
		}
		must(t, nc.Flush())
		eventually(t, "the subscription ends", func() bool { return !sub.IsValid() })
		if n.Load() != 10 {
			t.Errorf("%d messages instead of 10", n.Load())
		}
		if _, err := nc.Request("au", nil, wait); !errors.Is(err, nats.ErrNoResponders) {
			t.Errorf("the server still has the subscription: %v", err)
		}
	})
}

func TestReconnect(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		back := make(chan struct{}, 10)
		opts := []nats.Option{nats.ReconnectWait(20 * time.Millisecond), nats.ReconnectJitter(0, 0), nats.MaxReconnects(-1),
			nats.ReconnectHandler(func(*nats.Conn) { back <- struct{}{} })}
		subc, pubc := dial(t, s, opts...), dial(t, s, opts...)
		plain, err := subc.SubscribeSync("r.*")
		must(t, err)
		queue, err := subc.QueueSubscribeSync("r.*", "q")
		must(t, err)
		must(t, subc.Flush())
		s.Kill()
		eventually(t, "both clients see the end", func() bool { return !subc.IsConnected() && !pubc.IsConnected() })
		must(t, s.Restart())
		for range 2 {
			select {
			case <-back:
			case <-time.After(wait):
				t.Fatalf("no reconnection\n%s", s.Log())
			}
		}
		must(t, subc.Flush())
		must(t, pubc.Publish("r.x", []byte("again")))
		for _, sub := range []*nats.Subscription{plain, queue} {
			if m, err := sub.NextMsg(wait); err != nil || string(m.Data) != "again" {
				t.Errorf("after the restart: %v %v", m, err)
			}
		}
	})
}

func TestLargePayloads(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		pubc, subc := dial(t, s), dial(t, s)
		if n := pubc.MaxPayload(); n != maxBody {
			t.Fatalf("max_payload is %d", n)
		}
		sub, err := subc.SubscribeSync("big")
		must(t, err)
		unlimited(t, sub)
		must(t, subc.Flush())
		var sums []uint32
		for i := range 16 {
			b := make([]byte, maxBody-i%2)
			for j := 0; j+8 <= len(b); j += 8 {
				binary.LittleEndian.PutUint64(b[j:], rand.Uint64())
			}
			sums = append(sums, crc32.ChecksumIEEE(b))
			must(t, pubc.Publish("big", b))
		}
		must(t, pubc.Flush())
		for i, sum := range sums {
			m, err := sub.NextMsg(wait)
			must(t, err)
			if len(m.Data) != maxBody-i%2 || crc32.ChecksumIEEE(m.Data) != sum {
				t.Fatalf("message %d is damaged (%d bytes)", i, len(m.Data))
			}
		}
	})
}

func TestManyConnections(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		const clients = 500
		conns := make([]*nats.Conn, clients)
		subs := make([]*nats.Subscription, clients)
		var wg sync.WaitGroup
		for w := range 20 {
			wg.Go(func() {
				for i := w; i < clients; i += 20 {
					nc, err := nats.Connect(s.URL(), append(transport(s), nats.Timeout(wait))...)
					if err != nil {
						t.Errorf("connection %d: %v", i, err)
						return
					}
					conns[i] = nc
					nc.SubscribeSync(fmt.Sprintf("own.%d", i))
					subs[i], _ = nc.SubscribeSync("all")
					if err := nc.Flush(); err != nil {
						t.Errorf("connection %d: %v", i, err)
					}
				}
			})
		}
		wg.Wait()
		defer func() {
			for _, nc := range conns {
				if nc != nil {
					nc.Close()
				}
			}
		}()
		if t.Failed() {
			return
		}
		for i := range 10 {
			must(t, conns[i*37].Publish("all", []byte{byte(i)}))
		}
		for i, sub := range subs {
			seen := map[byte]bool{}
			for range 10 {
				m, err := sub.NextMsg(wait)
				if err != nil {
					t.Fatalf("connection %d has %d messages of 10: %v", i, len(seen), err)
				}
				seen[m.Data[0]] = true
			}
			if len(seen) != 10 {
				t.Fatalf("connection %d got a message twice", i)
			}
		}
		for i := range clients / 2 {
			conns[i].Close()
		}
		last := conns[clients-1]
		eventually(t, "the closed clients are forgotten", func() bool {
			_, err := last.Request("own.0", nil, time.Second)
			return errors.Is(err, nats.ErrNoResponders)
		})
		m, err := subs[clients-1].NextMsg(20 * time.Millisecond)
		if err == nil {
			t.Errorf("one message too many: %v", m)
		}
	})
}

// TestLoad has several publishers and subscribers at work: nothing is lost or changed, and each
// subscriber sees each publisher's messages in order.
func TestLoad(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		const pubs, subs, messages = 8, 6, 5000
		type state struct {
			next  [pubs]uint32
			count atomic.Int64
			bad   atomic.Pointer[string]
		}
		states := make([]*state, subs)
		for i := range subs {
			st := &state{}
			states[i] = st
			nc := dial(t, s)
			sub, err := nc.Subscribe([]string{"load.>", "load.*.x", "*.*.*"}[i%3], func(m *nats.Msg) {
				st.count.Add(1)
				from, seq := m.Data[0], binary.BigEndian.Uint32(m.Data[1:])
				sum := binary.BigEndian.Uint32(m.Data[5:])
				if seq != st.next[from] || crc32.ChecksumIEEE(m.Data[9:]) != sum {
					s := fmt.Sprintf("publisher %d: message %d instead of %d, or a wrong checksum", from, seq, st.next[from])
					st.bad.CompareAndSwap(nil, &s)
				}
				st.next[from] = seq + 1
			})
			must(t, err)
			unlimited(t, sub)
			must(t, nc.Flush())
		}
		var wg sync.WaitGroup
		for p := range pubs {
			nc := dial(t, s)
			wg.Go(func() {
				rnd := rand.New(rand.NewPCG(uint64(p), 1))
				noise := make([]byte, 6000)
				for i := range noise {
					noise[i] = byte(rnd.Uint32())
				}
				for i := range messages {
					n := rnd.IntN(200)
					if i%50 == 0 {
						n = rnd.IntN(len(noise))
					}
					b := binary.BigEndian.AppendUint32([]byte{byte(p)}, uint32(i))
					b = binary.BigEndian.AppendUint32(b, crc32.ChecksumIEEE(noise[:n]))
					if err := nc.Publish(fmt.Sprintf("load.%d.x", p), append(b, noise[:n]...)); err != nil {
						t.Error(err)
						return
					}
				}
				if err := nc.FlushTimeout(3 * wait); err != nil {
					t.Error(err)
				}
			})
		}
		wg.Wait()
		for i, st := range states {
			eventually(t, fmt.Sprintf("subscriber %d gets %d messages", i, pubs*messages), func() bool { return st.count.Load() >= pubs*messages })
			if bad := st.bad.Load(); bad != nil {
				t.Errorf("subscriber %d: %s", i, *bad)
			}
		}
	})
}

// TestSlowConsumer has one subscriber that stops reading. The server drops it, and the others get
// everything.
func TestSlowConsumer(t *testing.T) {
	eachServer(t, func(t *testing.T, s *natsd.Server) {
		slow := dialRaw(t, s)
		slow.Conn.(*net.TCPConn).SetReadBuffer(64 << 10)
		slow.line(t)
		fmt.Fprint(slow, connect(quietOpts)+"SUB slow 1\r\n"+ping)
		if l := slow.line(t); l != "PONG\r\n" {
			t.Fatalf("got %q", l)
		}
		const messages = 130 // of 1 MiB, twice the default max_pending
		var n atomic.Int64
		healthy, pubc := dial(t, s), dial(t, s)
		sub, err := healthy.Subscribe("slow", func(*nats.Msg) { n.Add(1) })
		must(t, err)
		unlimited(t, sub)
		must(t, healthy.Flush())
		body := make([]byte, maxBody)
		for i := range messages {
			must(t, pubc.Publish("slow", body))
			eventually(t, "the healthy subscriber keeps up", func() bool { return n.Load() >= int64(i-4) })
		}
		must(t, pubc.Flush())
		eventually(t, "the healthy subscriber gets everything", func() bool { return n.Load() == messages })
		must(t, healthy.Flush())
		slow.SetDeadline(time.Now().Add(wait))
		got, err := io.Copy(io.Discard, slow.r)
		if err != nil && errors.Is(err, net.ErrClosed) {
			t.Fatal(err)
		}
		var timeout net.Error
		if got >= messages*maxBody || errors.As(err, &timeout) && timeout.Timeout() {
			t.Errorf("the slow subscriber was not dropped: read %d bytes, %v", got, err)
		}
		t.Logf("dropped after reading %d KiB", got>>10)
	})
}

// TestAbruptDisconnects leaves in the middle of everything, then checks the server is well.
func TestAbruptDisconnects(t *testing.T) {
	bothWays(t, func(t *testing.T, s *natsd.Server) {
		watch := dial(t, s)
		stop := make(chan struct{})
		var wg sync.WaitGroup
		wg.Go(func() { // keeps deliveries going to the clients that leave
			nc, err := nats.Connect(s.URL(), transport(s)...)
			if err != nil {
				return
			}
			defer nc.Close()
			for {
				select {
				case <-stop:
					return
				default:
					nc.Publish("gone.x", make([]byte, 2000))
					nc.Flush()
				}
			}
		})
		halves := []string{"", "CONN", "CONNECT {", "PUB foo 10", "PUB foo 10\r\n", "PUB foo 10\r\nabc", "SUB gone.* 1\r\n", "SUB gone.> q 1\r\nPUB gone.x 5\r\nab", "BAD\r\n"}
		for w := range 8 {
			wg.Go(func() {
				for i := range 50 {
					nc, err := net.Dial("tcp", s.Addr())
					for try := 0; err != nil && try < 50; try++ { // Windows refuses when the backlog is full
						time.Sleep(20 * time.Millisecond)
						nc, err = net.Dial("tcp", s.Addr())
					}
					if err != nil {
						t.Error(err)
						return
					}
					fmt.Fprint(nc, connect(quietOpts)+halves[(w+i)%len(halves)])
					if i%2 == 0 {
						time.Sleep(time.Millisecond)
						nc.(*net.TCPConn).SetLinger(0) // reset instead of a clean end
					}
					nc.Close()
				}
			})
		}
		time.Sleep(200 * time.Millisecond)
		close(stop)
		wg.Wait()
		eventually(t, "the clients that left are forgotten", func() bool {
			_, err := watch.Request("gone.x", nil, time.Second)
			return errors.Is(err, nats.ErrNoResponders)
		})
	})
}
