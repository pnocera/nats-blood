// Command crash tests the promise of JetStream: what the server has confirmed survives its death at
// any instant.
//
//	go run ./crash -server PATH [-time 1m] [-seed N] [-always] [-all] [-keep]
//
// Clients publish, consume, and make and remove streams, while the server is killed again and again
// and started on the same folder. Then everything it has ever confirmed is compared with what it
// holds. The exit status is 1 if a promise was broken; the folder with the store and the server's
// log is then kept. A seed gives the same messages and the same moments of death again, as far as
// the timing of the processes allows.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"sync"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

var (
	path   = flag.String("server", "", "`path` of the server to test")
	length = flag.Duration("time", time.Minute, "how long to kill it")
	seed   = flag.Uint64("seed", 0, "seed to repeat a run, 0 for a new one")
	port   = flag.Int("port", 14220, "client port, on 127.0.0.1; monitoring takes the next one")
	always = flag.Bool("always", false, "with sync_interval: always")
	keep   = flag.Bool("keep", false, "keep the folder even if all is well")
	dir    = flag.String("dir", "", "`folder` for the store, a new temporary one by default")
	all    = flag.Bool("all", false, "go on after any number of broken promises")
	rate   = flag.Int("rate", 1500, "messages per second and publisher, at most")
)

func main() {
	flag.Parse()
	if *path == "" || flag.NArg() > 0 {
		flag.Usage()
		os.Exit(2)
	}
	if *seed == 0 {
		*seed = uint64(time.Now().UnixNano()) % 1_000_000_000
	}
	broken, err := run()
	if err != nil {
		fmt.Fprintln(os.Stderr, "crash:", err)
		os.Exit(2)
	}
	if broken {
		os.Exit(1)
	}
}

// job is one of the main streams with its consumers.
type job struct {
	book       *book
	config     jetstream.StreamConfig
	consumers  []*receipts
	total      int  // it keeps the newest `total`
	perSubject int  // or so many of each subject
	taken      bool // it is empty once its consumers are done
	removals   bool // a client deletes and purges in it
}

func run() (broken bool, err error) {
	folder := *dir
	if folder == "" {
		if folder, err = os.MkdirTemp("", "crash-"); err != nil {
			return false, err
		}
	} else if err := os.MkdirAll(folder, 0o700); err != nil {
		return false, err
	}
	bad := &findings{}
	defer func() {
		if broken || err != nil || *keep {
			fmt.Println("store and log are in", folder)
		} else {
			os.RemoveAll(folder)
		}
	}()
	srv, err := newServer(*path, folder, *port, *always)
	if err != nil {
		return false, err
	}
	fmt.Printf("seed %d\n", *seed)

	over, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	w := &world{seed: *seed, rate: *rate, bad: bad, url: srv.url(), next: make(chan struct{}), moments: make(chan struct{}), over: over}
	if err := srv.start(); err != nil {
		return false, err
	}
	defer srv.kill()
	if err := srv.waitReady(10 * time.Second); err != nil {
		return false, err
	}
	end := w.born()
	defer func() { end() }()

	nc, js, err := w.connect("control")
	if err != nil {
		return false, err
	}
	defer nc.Close()
	jobs, err := makeJobs(over, w, js)
	if err != nil {
		return false, err
	}

	var publishers, others sync.WaitGroup
	launch := func(g *sync.WaitGroup, f func() error) {
		g.Go(func() {
			if err := f(); err != nil {
				bad.add("client", "%v", err)
			}
		})
	}
	for _, j := range jobs {
		launch(&publishers, func() error { return w.publisher(j.book.stream+"-sync", j.book, 1) })
		launch(&publishers, func() error { return w.publisher(j.book.stream+"-async", j.book, 200) })
		if j.removals {
			launch(&others, func() error { return w.remover(j.book) })
		}
		for _, c := range j.consumers {
			// Two clients share each consumer.
			for i := range 2 {
				launch(&others, func() error { return w.consume(fmt.Sprintf("%s-%s-%d", j.book.stream, c.name, i), c) })
			}
		}
	}
	var made [2][]facts
	var steps [2]int
	for i := range made {
		launch(&others, func() (err error) {
			made[i], steps[i], err = w.churn(fmt.Sprintf("CHURN%d", i))
			return err
		})
	}

	lives := &lives{w: w, srv: srv, js: js, jobs: jobs, r: w.random("deaths"), end: &end}
	if err := lives.run(*length); err != nil {
		bad.add("restart", "%v", err)
		stop()
	}
	w.draining.Store(true)
	fmt.Printf("killed %d times (%d before it was ready, %d during a request to change something, %d while it replaced files); slowest start %v; finishing\n",
		lives.kills, lives.early, lives.aimed, lives.replacing, lives.slowest.Round(time.Millisecond))
	finished := make(chan struct{})
	go func() {
		// A slow disk may take long with what is left. Only standing still is wrong.
		for last := -1; ; {
			select {
			case <-finished:
				return
			case <-time.After(standstill):
			}
			now := progress(jobs)
			if now == last {
				bad.add("no end", "clients have not finished, and nothing new was confirmed for %v", standstill)
				stop()
				return
			}
			last = now
		}
	}()
	publishers.Wait()
	w.published.Store(true)
	others.Wait()
	close(finished)

	// Once more at rest: what is only in memory now would be missing.
	if over.Err() == nil {
		if err := lives.again(0); err != nil {
			bad.add("restart", "%v", err)
			return true, nil
		}
		for _, j := range jobs {
			w.audit(js, j)
		}
		for _, list := range made {
			for _, f := range list {
				w.verify(js, f)
			}
		}
	}
	for _, j := range jobs {
		fmt.Printf("%-9s %7d messages (%d MB) acknowledged", j.book.stream, j.book.count(), j.book.size>>20)
		if j.removals {
			fmt.Printf("; %d deletes and purges", j.book.removals)
		}
		for _, c := range j.consumers {
			n, again, confirmed := c.numbers()
			fmt.Printf("; %s: %d deliveries, %d of them again, %d confirmed", c.name, n, again, confirmed)
		}
		fmt.Println()
	}
	fmt.Printf("%d streams made and changed in %d steps\n", len(made[0])+len(made[1]), steps[0]+steps[1])
	if n := bad.total(); n > 0 {
		fmt.Printf("BROKEN: %d findings, seed %d\n", n, *seed)
		for kind, n := range bad.counts {
			fmt.Printf("  %6d %s\n", n, kind)
		}
		return true, nil
	}
	if over.Err() != nil {
		return false, errors.New("interrupted")
	}
	fmt.Println("ok: everything confirmed is there")
	return false, nil
}

// progress counts what is acknowledged and confirmed, each message once.
func progress(jobs []*job) int {
	n := 0
	for _, j := range jobs {
		n += j.book.count()
		for _, c := range j.consumers {
			_, _, confirmed := c.numbers()
			n += confirmed
		}
	}
	return n
}

func makeJobs(ctx context.Context, w *world, js jetstream.JetStream) ([]*job, error) {
	jobs := []*job{
		{config: jetstream.StreamConfig{Name: "LIMITS"}},
		// MaxBytes is never reached. It makes the server use smaller files, so that there are more changes of them.
		{config: jetstream.StreamConfig{Name: "NEWEST", MaxMsgs: 1000, MaxBytes: 16 << 20}, total: 1000},
		{config: jetstream.StreamConfig{Name: "KEYS", MaxMsgsPerSubject: 3, MaxBytes: 16 << 20}, perSubject: 3},
		{config: jetstream.StreamConfig{Name: "GAPS", MaxBytes: 32 << 20}, removals: true},
		{config: jetstream.StreamConfig{Name: "QUEUE", Retention: jetstream.WorkQueuePolicy}, taken: true},
		{config: jetstream.StreamConfig{Name: "INTEREST", Retention: jetstream.InterestPolicy}, taken: true},
	}
	names := map[string][]string{"LIMITS": {"a"}, "QUEUE": {"a"}, "INTEREST": {"a", "b"}}
	for _, j := range jobs {
		j.config.Subjects = []string{strings.ToLower(j.config.Name) + ".*"}
		j.config.Storage = jetstream.FileStorage
		if _, err := js.CreateStream(ctx, j.config); err != nil {
			return nil, fmt.Errorf("create %s: %w", j.config.Name, err)
		}
		j.book = newBook(j.config.Name, w.seed, w.bad)
		for _, name := range names[j.config.Name] {
			if _, err := js.CreateConsumer(ctx, j.config.Name, jetstream.ConsumerConfig{
				Durable: name, AckPolicy: jetstream.AckExplicitPolicy, AckWait: 2 * time.Second,
			}); err != nil {
				return nil, fmt.Errorf("create the consumer %s of %s: %w", name, j.config.Name, err)
			}
			j.consumers = append(j.consumers, newReceipts(j.book, name))
		}
	}
	return jobs, nil
}

// audit reads a whole stream and compares it with what was acknowledged.
func (w *world) audit(js jetstream.JetStream, j *job) {
	for _, c := range j.consumers {
		c.complete()
	}
	name := j.book.stream
	var info *jetstream.StreamInfo
	err, ok := w.insist("stream info", func(ctx context.Context) error {
		s, err := js.Stream(ctx, name)
		if err == nil {
			info = s.CachedInfo()
		}
		return err
	})
	if err != nil || !ok {
		w.bad.add("stream lost", "%s: %v", name, err)
		return
	}
	if last := j.book.lastAcknowledged(); info.State.LastSeq < last {
		w.bad.add("sequences lost", "%s: ends at %d, acknowledged up to %d", name, info.State.LastSeq, last)
	}
	if j.taken {
		if info.State.Msgs != 0 {
			w.bad.add("left over", "%s: %d messages after all were confirmed", name, info.State.Msgs)
		}
		return
	}
	found, err := w.readAll(js, j.book, int(info.State.Msgs))
	if err != nil {
		w.bad.add("unreadable", "%s: %v", name, err)
		return
	}
	want := j.book.expected(j.total, j.perSubject)
	for seq, id := range want {
		if found[seq] != id {
			w.bad.add("lost", "%s: %d (%s) was acknowledged, the stream has %q there", name, seq, id, found[seq])
		}
	}
	for seq, id := range found {
		if want[seq] == "" {
			w.bad.add("unexpected", "%s: %d (%s) should not be there", name, seq, id)
		}
	}
}

func (w *world) readAll(js jetstream.JetStream, b *book, n int) (map[uint64]string, error) {
	ctx, cancel := context.WithTimeout(w.over, time.Minute)
	defer cancel()
	found := map[uint64]string{}
	c, err := js.CreateConsumer(ctx, b.stream, jetstream.ConsumerConfig{AckPolicy: jetstream.AckNonePolicy, InactiveThreshold: time.Minute})
	if err != nil {
		return nil, err
	}
	for len(found) < n {
		batch, err := c.Fetch(min(500, n-len(found)), jetstream.FetchMaxWait(5*time.Second))
		if err != nil {
			return nil, err
		}
		got := 0
		for m := range batch.Messages() {
			got++
			md, err := m.Metadata()
			if err != nil {
				return nil, err
			}
			seq, id := md.Sequence.Stream, m.Headers().Get(jetstream.MsgIDHeader)
			if _, ok := found[seq]; ok {
				w.bad.add("listed twice", "%s: %d", b.stream, seq)
			}
			found[seq] = id
			b.delivered(id, m.Subject(), seq, m.Data(), "final read")
		}
		if got == 0 {
			return nil, fmt.Errorf("%d of %d messages, then nothing: %v", len(found), n, batch.Error())
		}
	}
	return found, nil
}

// standstill is how long the clients may be without progress after the last death.
const standstill = time.Minute

// lives ends the server and starts it again.
type lives struct {
	w    *world
	srv  *server
	js   jetstream.JetStream
	jobs []*job
	r    *rand.Rand
	end  *context.CancelFunc

	kills, early, aimed, replacing int
	slowest                        time.Duration
}

func (l *lives) run(length time.Duration) error {
	for deadline := time.Now().Add(length); time.Now().Before(deadline) && l.w.over.Err() == nil; {
		switch k := l.r.IntN(10); {
		case k < 2:
			time.Sleep(time.Duration(l.r.IntN(100_000)) * time.Microsecond)
		case k < 4:
			time.Sleep(time.Duration(300+l.r.IntN(1_500)) * time.Millisecond)
		case k < 7:
			time.Sleep(time.Duration(l.r.IntN(400)) * time.Millisecond)
			if l.srv.replacing(2 * time.Second) {
				l.replacing++
			}
			time.Sleep(time.Duration(l.r.IntN(10_000)) * time.Microsecond)
		default:
			time.Sleep(time.Duration(l.r.IntN(400)) * time.Millisecond)
			select {
			case <-l.w.moments:
				l.aimed++
			case <-time.After(time.Second):
			}
			time.Sleep(time.Duration(l.r.IntN(1_500)) * time.Microsecond)
		}
		tries := 0
		if l.r.IntN(4) == 0 {
			tries = 1 + l.r.IntN(3)
		}
		if err := l.again(tries); err != nil {
			return err
		}
		if l.w.bad.total() > 200 && !*all {
			return errors.New("too many findings")
		}
	}
	return nil
}

// again kills the server and starts it, `tries` times without letting it get ready.
func (l *lives) again(tries int) error {
	if !l.srv.running() {
		return errors.New("the server ended by itself")
	}
	l.srv.kill()
	(*l.end)()
	l.kills++
	for ; tries > 0; tries-- {
		if err := l.srv.start(); err != nil {
			return err
		}
		select {
		case <-l.srv.exited:
			return errors.New("the server ended while starting")
		case <-time.After(time.Duration(l.r.IntN(60_000)) * time.Microsecond):
		}
		l.srv.kill()
		l.kills++
		l.early++
	}
	last := map[*job]uint64{}
	for _, j := range l.jobs {
		last[j] = j.book.lastAcknowledged()
	}
	begin := time.Now()
	if err := l.srv.start(); err != nil {
		return err
	}
	if err := l.srv.waitReady(30 * time.Second); err != nil {
		return err
	}
	l.slowest = max(l.slowest, time.Since(begin))
	*l.end = l.w.born()
	if err := l.srv.healthy(l.w.over); err != nil {
		l.w.bad.add("unhealthy", "%v", err)
	}
	// Cheap, and it tells after which death something went missing.
	for _, j := range l.jobs {
		err, ok := l.w.insist("stream info", func(ctx context.Context) error {
			s, err := l.js.Stream(ctx, j.book.stream)
			if err == nil && s.CachedInfo().State.LastSeq < last[j] {
				l.w.bad.add("sequences lost", "%s: ends at %d after death %d, acknowledged up to %d", j.book.stream, s.CachedInfo().State.LastSeq, l.kills, last[j])
			}
			return err
		})
		if err != nil && ok {
			l.w.bad.add("stream lost", "%s after death %d: %v", j.book.stream, l.kills, err)
		}
	}
	return nil
}
