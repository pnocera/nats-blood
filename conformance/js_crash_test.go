package conformance

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"nats-blood/conformance/internal/natsd"
)

// ledger is what a server has confirmed about one stream.
type ledger struct {
	mu        sync.Mutex
	stored    map[uint64]string // sequence -> subject and body, from a PubAck
	gone      map[uint64]bool   // removed, and the server said so
	uncertain map[uint64]bool   // removal asked for, no answer seen
	done      map[uint64]bool   // acknowledged by the consumer, and confirmed
	asked     map[uint64]bool   // acknowledged, no answer seen
}

func newLedger() *ledger {
	return &ledger{stored: map[uint64]string{}, gone: map[uint64]bool{}, uncertain: map[uint64]bool{}, done: map[uint64]bool{}, asked: map[uint64]bool{}}
}

func (l *ledger) with(f func()) { l.mu.Lock(); defer l.mu.Unlock(); f() }

// letter is a body that proves by itself that it is whole.
func letter(rest string) []byte { return fmt.Appendf(nil, "%x %s", sha256.Sum256([]byte(rest)), rest) }

func whole(body []byte) bool {
	sum, rest, ok := strings.Cut(string(body), " ")
	return ok && sum == fmt.Sprintf("%x", sha256.Sum256([]byte(rest)))
}

// TestJSCrash kills the server in the middle of the work, again and again on the same store. What it
// confirmed before must be there after each start. It is not parallel to other tests: it keeps the disk busy.
func TestJSCrash(t *testing.T) {
	rounds := 2
	if *allOfJS {
		rounds = 25
	}
	for _, path := range []string{*goPath, *bloodPath} {
		if path == "" {
			continue
		}
		name := "blood"
		if path == *goPath {
			name = "go"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			s := startJS(t, path, "")
			c := &crash{s: s, strictAcks: name == "blood", keep: newLedger(), work: newLedger(), del: newLedger(), ids: map[string]uint64{}}
			for round := 1; round <= rounds && !t.Failed(); round++ {
				if round > 1 {
					must(t, s.Restart())
					if round%3 == 0 { // killed again just after the start
						s.Kill()
						must(t, s.Restart())
					}
					c.check(t, round)
				}
				d := time.Duration(100+rand.IntN(900)) * time.Millisecond
				if round%4 == 0 {
					d = time.Duration(rand.IntN(60)) * time.Millisecond
				}
				c.live(t, round, d)
				if t.Failed() {
					t.Logf("round %d\n%s", round, s.Log())
				}
			}
			t.Logf("%d kills; confirmed: %d messages kept, %d consumer acks, %d work items finished of %d, %d deletions of %d", rounds,
				len(c.keep.stored), len(c.keep.done), len(c.work.gone), len(c.work.stored), len(c.del.gone), len(c.del.stored))
		})
	}
}

type crash struct {
	s               *natsd.Server
	strictAcks      bool // the Go server writes the state of consumers later
	keep, work, del *ledger
	ids             map[string]uint64 // message id -> sequence, of the last round
	idBody          map[string]string
}

func (c *crash) open(t *testing.T) (*nats.Conn, jetstream.JetStream) {
	t.Helper()
	nc, err := nats.Connect(c.s.URL(), nats.NoReconnect(), nats.Timeout(wait), nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))
	must(t, err)
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(300))
	must(t, err)
	return nc, js
}

// live works until the server is killed, `d` after the start of the work.
func (c *crash) live(t *testing.T, round int, d time.Duration) {
	nc, js := c.open(t)
	defer nc.Close()
	ctx, cancel := soon()
	defer cancel()
	for _, cfg := range []jetstream.StreamConfig{
		{Name: "KEEP", Subjects: []string{"keep.>"}},
		{Name: "WORK", Subjects: []string{"work.>"}, Retention: jetstream.WorkQueuePolicy},
		{Name: "DEL", Subjects: []string{"del.>"}},
	} {
		_, err := js.CreateOrUpdateStream(ctx, cfg)
		must(t, err)
		if cfg.Name != "DEL" {
			_, err = js.CreateOrUpdateConsumer(ctx, cfg.Name, jetstream.ConsumerConfig{Durable: "C", AckPolicy: jetstream.AckExplicitPolicy, AckWait: time.Second, MaxAckPending: 5000})
			must(t, err)
		}
	}
	clear(c.ids)
	c.idBody = map[string]string{}
	work, stop := context.WithCancel(context.Background())
	defer stop()
	var wg sync.WaitGroup
	publish := func(l *ledger, prefix string, who, pace int) {
		wg.Go(func() {
			type sent struct {
				f             jetstream.PubAckFuture
				id, key, body string
			}
			line := make(chan sent, 1000)
			wg.Go(func() {
				for m := range line {
					select {
					case a := <-m.f.Ok():
						l.with(func() {
							if old, ok := l.stored[a.Sequence]; ok && !a.Duplicate {
								t.Errorf("sequence %d of %s given twice: %.60s, then %.60s", a.Sequence, a.Stream, old, m.body)
							}
							l.stored[a.Sequence] = m.key + " " + m.body
							if l == c.keep {
								c.ids[m.id], c.idBody[m.id] = a.Sequence, m.key
							}
						})
					case <-m.f.Err():
					case <-work.Done():
					}
				}
			})
			defer close(line)
			for k := 0; work.Err() == nil; k++ {
				size := []int{0, 10, 100, 1000}[rand.IntN(4)]
				if rand.IntN(200) == 0 {
					size = 200_000
				}
				name := fmt.Sprintf("%d-%d-%d", round, who, k)
				m := nats.NewMsg(fmt.Sprintf("%s.%d.%d", prefix, who, k%5))
				m.Data = letter(name + strings.Repeat("x", size))
				m.Header.Set("Nats-Msg-Id", "id-"+name)
				f, err := js.PublishMsgAsync(m)
				if err != nil {
					return
				}
				line <- sent{f, "id-" + name, m.Subject, string(m.Data)}
				if k%pace == 0 {
					time.Sleep(time.Millisecond)
				}
			}
		})
	}
	publish(c.keep, "keep", 1, 20)
	publish(c.keep, "keep", 2, 1)
	publish(c.work, "work", 1, 4)
	publish(c.del, "del", 1, 4)

	consume := func(stream string, l *ledger, finished map[uint64]bool, asked map[uint64]bool) {
		for range 4 {
			wg.Go(func() {
				con, err := js.Consumer(work, stream, "C")
				for err == nil && work.Err() == nil {
					var b jetstream.MessageBatch
					if b, err = con.Fetch(10, jetstream.FetchMaxWait(500*time.Millisecond)); err != nil {
						return
					}
					for m := range b.Messages() {
						meta, _ := m.Metadata()
						seq := meta.Sequence.Stream
						l.with(func() {
							if finished[seq] {
								t.Errorf("%s: message %d comes again after its confirmed ack", stream, seq)
							}
							asked[seq] = true
						})
						if m.DoubleAck(work) == nil {
							l.with(func() { finished[seq] = true })
						}
					}
				}
			})
		}
	}
	consume("KEEP", c.keep, c.keep.done, c.keep.asked)
	consume("WORK", c.work, c.work.gone, c.work.uncertain)

	wg.Go(func() {
		st, err := js.Stream(work, "DEL")
		if err != nil {
			return
		}
		for n := 1; work.Err() == nil; n++ {
			var some []uint64
			c.del.with(func() {
				for seq := range c.del.stored {
					if !c.del.gone[seq] && !c.del.uncertain[seq] {
						if some = append(some, seq); len(some) == 40 {
							break
						}
					}
				}
			})
			if n%25 == 0 && len(some) > 0 { // all before one of them
				limit := some[0]
				before := func(m map[uint64]bool) {
					c.del.with(func() {
						for seq := range c.del.stored {
							if seq < limit {
								m[seq] = true
							}
						}
					})
				}
				before(c.del.uncertain)
				if st.Purge(work, jetstream.WithPurgeSequence(limit)) == nil {
					before(c.del.gone)
				}
				continue
			}
			for _, seq := range some[:min(3, len(some))] {
				c.del.with(func() { c.del.uncertain[seq] = true })
				if st.DeleteMsg(work, seq) == nil {
					c.del.with(func() { c.del.gone[seq] = true })
				}
			}
			time.Sleep(time.Millisecond)
		}
	})

	time.Sleep(d)
	c.s.Kill()
	time.Sleep(20 * time.Millisecond) // for what the server had sent
	stop()
	nc.Close()
	wg.Wait()
}

// check compares the streams with the ledgers after a new start.
func (c *crash) check(t *testing.T, round int) {
	t.Helper()
	nc, js := c.open(t)
	defer nc.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*wait)
	defer cancel()
	for _, x := range []struct {
		name string
		l    *ledger
	}{{"KEEP", c.keep}, {"WORK", c.work}, {"DEL", c.del}} {
		st, err := js.Stream(ctx, x.name)
		if err != nil {
			t.Errorf("round %d: stream %s: %v", round, x.name, err)
			continue
		}
		info := st.CachedInfo().State
		there := map[uint64]string{}
		if info.Msgs > 0 && x.name != "WORK" {
			con, err := st.CreateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckNonePolicy, MemoryStorage: true})
			must(t, err)
			for uint64(len(there)) < info.Msgs {
				b, err := con.Fetch(500, jetstream.FetchMaxWait(3*time.Second))
				must(t, err)
				n := 0
				for m := range b.Messages() {
					meta, _ := m.Metadata()
					there[meta.Sequence.Stream] = m.Subject() + " " + string(m.Data())
					n++
				}
				if n == 0 {
					t.Errorf("round %d: %s says it has %d messages and delivers %d", round, x.name, info.Msgs, len(there))
					break
				}
			}
			must(t, st.DeleteConsumer(ctx, con.CachedInfo().Name))
		} else if info.Msgs > 0 { // a work queue takes no second consumer
			for seq := info.FirstSeq; seq <= info.LastSeq; seq++ {
				m, err := st.GetMsg(ctx, seq)
				if errors.Is(err, jetstream.ErrMsgNotFound) {
					continue
				}
				must(t, err)
				there[seq] = m.Subject + " " + string(m.Data)
			}
			if uint64(len(there)) != info.Msgs {
				t.Errorf("round %d: %s says it has %d messages, and %d can be read", round, x.name, info.Msgs, len(there))
			}
		}
		lost, back, other, torn, high := 0, 0, 0, 0, uint64(0)
		example := ""
		note := func(n *int, what string, seq uint64) {
			if *n++; example == "" {
				example = fmt.Sprintf("%s: %d", what, seq)
			}
		}
		for seq, want := range x.l.stored {
			high = max(high, seq)
			have, ok := there[seq]
			switch {
			case ok && have != want:
				note(&other, "other content", seq)
			case ok && x.l.gone[seq]:
				if x.name != "WORK" || c.strictAcks {
					note(&back, "removed and back", seq)
				}
			case !ok && !x.l.gone[seq] && !x.l.uncertain[seq]:
				note(&lost, "lost", seq)
			}
		}
		for seq, have := range there {
			if _, body, _ := strings.Cut(have, " "); !whole([]byte(body)) {
				note(&torn, "damaged", seq)
			}
		}
		if info.LastSeq < high {
			t.Errorf("round %d: %s ends at %d, %d was confirmed", round, x.name, info.LastSeq, high)
		}
		if lost+back+other+torn > 0 {
			t.Errorf("round %d: %s, of %d confirmed messages: %d lost, %d removed and back, %d with other content, %d damaged (%s). The stream has %d to %d, %d messages",
				round, x.name, len(x.l.stored), lost, back, other, torn, example, info.FirstSeq, info.LastSeq, info.Msgs)
		}
		if x.name == "KEEP" {
			c.drain(t, ctx, js, round, there)
		}
	}
	// The same message again, while the server must still know its id.
	n := 0
	for id, seq := range c.ids {
		if n++; n > 50 {
			break
		}
		m := nats.NewMsg(c.idBody[id])
		m.Data = letter("again")
		m.Header.Set("Nats-Msg-Id", id)
		a, err := js.PublishMsg(ctx, m)
		must(t, err)
		if !a.Duplicate || a.Sequence != seq {
			t.Errorf("round %d: message %s, sequence %d, is stored a second time as %d", round, id, seq, a.Sequence)
			break
		}
	}
}

// drain reads what the consumer has not had confirmed: all of that, and nothing else.
func (c *crash) drain(t *testing.T, ctx context.Context, js jetstream.JetStream, round int, there map[uint64]string) {
	t.Helper()
	con, err := js.Consumer(ctx, "KEEP", "C")
	if err != nil {
		t.Errorf("round %d: consumer: %v", round, err)
		return
	}
	left := map[uint64]bool{}
	for seq := range there {
		if !c.keep.done[seq] && !c.keep.asked[seq] {
			left[seq] = true
		}
	}
	again := 0
	for {
		b, err := con.Fetch(500, jetstream.FetchMaxWait(1500*time.Millisecond))
		must(t, err)
		var wg sync.WaitGroup
		n := 0
		for m := range b.Messages() {
			n++
			meta, _ := m.Metadata()
			seq := meta.Sequence.Stream
			if c.keep.done[seq] {
				again++
			}
			delete(left, seq)
			wg.Go(func() {
				if err := m.DoubleAck(ctx); err != nil {
					t.Errorf("round %d: ack of %d: %v", round, seq, err)
				}
				c.keep.with(func() { c.keep.asked[seq] = true })
			})
			c.keep.with(func() { c.keep.done[seq] = true })
		}
		wg.Wait()
		if n == 0 {
			break
		}
	}
	if again > 0 {
		if c.strictAcks {
			t.Errorf("round %d: %d messages come again after a confirmed ack", round, again)
		} else {
			t.Logf("round %d: %d messages come again after a confirmed ack", round, again)
		}
	}
	if len(left) > 0 {
		t.Errorf("round %d: %d messages are never delivered", round, len(left))
	}
}
