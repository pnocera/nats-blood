package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// answerLimit is how long a living server may take for any answer.
const answerLimit = 15 * time.Second

// world is what the workers share: the current life of the server, and when to stop.
type world struct {
	seed uint64
	rate int // messages per second and publisher
	bad  *findings
	url  string

	mu   sync.Mutex
	life context.Context // ends with the server
	next chan struct{}   // closed when the next life begins

	draining  atomic.Bool   // no new messages, everything is confirmed
	published atomic.Bool   // every message is acknowledged
	moments   chan struct{} // something is about to be asked that a kill should interrupt
	over      context.Context
}

func (w *world) born() context.CancelFunc {
	w.mu.Lock()
	defer w.mu.Unlock()
	life, end := context.WithCancel(w.over)
	w.life = life
	close(w.next)
	w.next = make(chan struct{})
	return end
}

// alive waits for a server that is ready. Nil when the run is over.
func (w *world) alive() context.Context {
	for {
		w.mu.Lock()
		life, next := w.life, w.next
		w.mu.Unlock()
		if life != nil && life.Err() == nil {
			return life
		}
		select {
		case <-next:
		case <-w.over.Done():
			return nil
		}
	}
}

func (w *world) moment() {
	select {
	case w.moments <- struct{}{}:
	default:
	}
}

func (w *world) random(name string) *rand.Rand {
	h := uint64(14695981039346656037)
	for _, c := range []byte(name) {
		h = (h ^ uint64(c)) * 1099511628211
	}
	return rand.New(rand.NewPCG(w.seed, h))
}

func (w *world) connect(name string) (*nats.Conn, jetstream.JetStream, error) {
	nc, err := nats.Connect(w.url, nats.Name(name), nats.MaxReconnects(-1), nats.ReconnectWait(5*time.Millisecond), nats.ReconnectJitter(0, 0),
		nats.ReconnectBufSize(-1), nats.RetryOnFailedConnect(true), nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {}))
	if err != nil {
		return nil, nil, err
	}
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncTimeout(answerLimit))
	return nc, js, err
}

// insist repeats `ask` in life after life until the server gives an answer: nil or an error of its API.
// False when the run is over.
func (w *world) insist(what string, ask func(context.Context) error) (error, bool) {
	for {
		life := w.alive()
		if life == nil {
			return nil, false
		}
		ctx, cancel := context.WithTimeout(life, answerLimit)
		err := ask(ctx)
		late := ctx.Err() != nil && life.Err() == nil
		cancel()
		var api *jetstream.APIError
		// nats.go gives the server's refusal of a delete as this error, without the APIError.
		if err == nil || errors.As(err, &api) || errors.Is(err, jetstream.ErrMsgDeleteUnsuccessful) {
			return err, true
		}
		if late {
			w.bad.add("no answer", "%s: nothing for %v from a server that is ready", what, answerLimit)
			return err, false
		}
		if errors.Is(err, jetstream.ErrNoStreamResponse) && life.Err() == nil {
			w.bad.add("nobody answers", "%s: no responders in a server that is ready", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

func message(w *world, id, subject string) *nats.Msg {
	return &nats.Msg{Subject: subject, Data: payload(w.seed, id), Header: nats.Header{jetstream.MsgIDHeader: {id}}}
}

// publish sends one message until it is acknowledged.
func (w *world) publish(js jetstream.JetStream, b *book, id, subject string) bool {
	m := message(w, id, subject)
	err, ok := w.insist("publish to "+b.stream, func(ctx context.Context) error {
		ack, err := js.PublishMsg(ctx, m)
		if err == nil {
			b.acknowledged(id, subject, ack.Sequence)
		}
		return err
	})
	if err != nil && ok {
		w.bad.add("publish refused", "%s: %v", b.stream, err)
	}
	return ok && err == nil
}

// publisher sends messages of its own to the `subjects` first ones of the stream's, one at a time
// or, with `window`, many before it looks at the answers.
func (w *world) publisher(name string, b *book, window int) error {
	nc, js, err := w.connect(name)
	if err != nil {
		return err
	}
	defer nc.Close()
	r := w.random(name)
	begin, sent := time.Now(), 0
	type item struct {
		id, subject string
		ack         jetstream.PubAckFuture
	}
	var open []item
	for {
		if !w.draining.Load() {
			n := 1
			if window > 1 {
				n = 1 + r.IntN(window)
			}
			for range n {
				sent++
				open = append(open, item{id: fmt.Sprintf("%s-%d", name, sent), subject: subject(b.stream, r)})
			}
			if ahead := time.Duration(sent)*time.Second/time.Duration(w.rate) - time.Since(begin); ahead > 0 {
				time.Sleep(ahead)
			}
		} else if len(open) == 0 {
			return nil
		}
		if window <= 1 {
			for _, it := range open {
				if !w.publish(js, b, it.id, it.subject) {
					return nil
				}
			}
			open = open[:0]
			continue
		}

		life := w.alive()
		if life == nil {
			return nil
		}
		limit := time.After(answerLimit)
		var again []item
		for i := range open {
			if open[i].ack, err = js.PublishMsgAsync(message(w, open[i].id, open[i].subject)); err != nil {
				open[i].ack = nil
			}
		}
		for _, it := range open {
			ok := false
			if it.ack != nil {
				select {
				case ack := <-it.ack.Ok():
					b.acknowledged(it.id, it.subject, ack.Sequence)
					ok = true
				case err := <-it.ack.Err():
					var api *jetstream.APIError
					if errors.As(err, &api) {
						w.bad.add("publish refused", "%s: %v", b.stream, err)
					}
				case <-life.Done():
					// It may still have come.
					select {
					case ack := <-it.ack.Ok():
						b.acknowledged(it.id, it.subject, ack.Sequence)
						ok = true
					default:
					}
				case <-limit:
					w.bad.add("no answer", "publish to %s: nothing for %v from a server that is ready", b.stream, answerLimit)
					return nil
				}
			}
			if !ok {
				again = append(again, it)
			}
		}
		if len(again) > 0 {
			time.Sleep(2 * time.Millisecond)
		}
		open = again
	}
}

// consume takes messages for `rec.name` until the publishers are done and nothing is left.
func (w *world) consume(worker string, rec *receipts) error {
	nc, js, err := w.connect(worker)
	if err != nil {
		return err
	}
	defer nc.Close()
	r := w.random(worker)
	var c jetstream.Consumer
	err, ok := w.insist("consumer "+rec.name, func(ctx context.Context) (err error) {
		c, err = js.Consumer(ctx, rec.stream, rec.name)
		return err
	})
	if err != nil {
		w.bad.add("consumer lost", "%s > %s: %v", rec.stream, rec.name, err)
	}
	if err != nil || !ok {
		return nil
	}
	for {
		life := w.alive()
		if life == nil {
			return nil
		}
		asked := time.Now()
		batch, err := c.Fetch(1+r.IntN(100), jetstream.FetchMaxWait(300*time.Millisecond))
		if err != nil {
			time.Sleep(2 * time.Millisecond)
			continue
		}
		n := 0
		for m := range batch.Messages() {
			n++
			w.handle(life, r, rec, m, asked)
		}
		// Asked before the state of the consumer: a message that comes later would be missed.
		if n > 0 || !w.published.Load() {
			continue
		}
		var info *jetstream.ConsumerInfo
		err, ok := w.insist("consumer info", func(ctx context.Context) (err error) {
			info, err = c.Info(ctx)
			return err
		})
		if err != nil {
			w.bad.add("consumer lost", "%s > %s: %v", rec.stream, rec.name, err)
		}
		if err != nil || !ok || (info.NumPending == 0 && info.NumAckPending == 0) {
			return nil
		}
	}
}

func (w *world) handle(life context.Context, r *rand.Rand, rec *receipts, m jetstream.Msg, asked time.Time) {
	md, err := m.Metadata()
	if err != nil {
		w.bad.add("bad reply subject", "%s > %s: %v", rec.stream, rec.name, err)
		return
	}
	seq := md.Sequence.Stream
	rec.received(m.Headers().Get(jetstream.MsgIDHeader), m.Subject(), seq, m.Data(), asked)
	k := r.IntN(100)
	if w.draining.Load() {
		k = 0
	}
	switch {
	case k < 75:
		ctx, cancel := context.WithTimeout(life, answerLimit)
		defer cancel()
		if m.DoubleAck(ctx) == nil {
			rec.confirm(seq)
		}
	case k < 90:
		m.Ack()
	case k < 95:
		m.Nak()
	}
}

const (
	subjects = 20
	// Messages on one of these stay long where the others go fast. They keep old files in use until
	// the server merges them.
	rareSubjects = 200
)

func subject(stream string, r *rand.Rand) string {
	n := r.IntN(subjects)
	if r.IntN(50) == 0 {
		n = subjects + r.IntN(rareSubjects)
	}
	return fmt.Sprintf("%s.%d", strings.ToLower(stream), n)
}

// remover deletes and purges in a stream while others publish to it. It only ever names sequences up
// to the last one acknowledged, so what must be left does not depend on the timing.
func (w *world) remover(b *book) error {
	nc, js, err := w.connect(b.stream + "-remover")
	if err != nil {
		return err
	}
	defer nc.Close()
	r := w.random(b.stream + "-remover")
	for ; !w.draining.Load(); time.Sleep(time.Duration(r.IntN(10)) * time.Millisecond) {
		last := b.lastAcknowledged()
		if last < 100 {
			continue
		}
		w.moment()
		tries := 0
		on := func(ask func(context.Context, jetstream.Stream) error) (error, bool) {
			return w.insist("removal in "+b.stream, func(ctx context.Context) error {
				s, err := js.Stream(ctx, b.stream)
				if err != nil {
					return err
				}
				tries++
				return ask(ctx, s)
			})
		}
		var ok bool
		if k := r.IntN(500); k < 200 {
			seq := b.victim(r)
			if seq == 0 {
				continue
			}
			err, ok = on(func(ctx context.Context, s jetstream.Stream) error { return s.DeleteMsg(ctx, seq) })
			if tries > 1 && errors.Is(err, jetstream.ErrMsgDeleteUnsuccessful) {
				err = nil // An attempt without an answer had removed it.
			}
			if ok && err == nil {
				b.remove(seq)
			}
		} else {
			filter, below := fmt.Sprintf("%s.%d", strings.ToLower(b.stream), r.IntN(subjects)), last
			options := []jetstream.StreamPurgeOpt{jetstream.WithPurgeSequence(below), jetstream.WithPurgeSubject(filter)}
			if k == 499 {
				filter, options = "", options[:1]
			}
			err, ok = on(func(ctx context.Context, s jetstream.Stream) error { return s.Purge(ctx, options...) })
			if ok && err == nil {
				b.purge(filter, below)
			}
		}
		if !ok {
			return nil
		}
		if err != nil {
			w.bad.add("refused", "removal in %s: %v", b.stream, err)
		}
	}
	return nil
}

// facts is what the server has confirmed about a stream made by `churn`.
type facts struct {
	name, description string
	maxMsgs           int64
	consumer          string // empty when it has none
	gone              bool
	messages          int
	last              uint64
}

// verify compares the server's answer with what it has confirmed.
func (w *world) verify(js jetstream.JetStream, f facts) {
	var info *jetstream.StreamInfo
	err, ok := w.insist("stream info", func(ctx context.Context) error {
		s, err := js.Stream(ctx, f.name)
		if err == nil {
			info = s.CachedInfo()
		}
		return err
	})
	switch {
	case !ok:
		return
	case f.gone:
		if !errors.Is(err, jetstream.ErrStreamNotFound) {
			w.bad.add("deleted stream is back", "%s: %v", f.name, err)
		}
		return
	case err != nil:
		w.bad.add("stream lost", "%s: %v", f.name, err)
		return
	}
	if c := info.Config; c.Description != f.description || c.MaxMsgs != f.maxMsgs {
		w.bad.add("stream settings lost", "%s: %q %d instead of %q %d", f.name, c.Description, c.MaxMsgs, f.description, f.maxMsgs)
	}
	if s := info.State; s.Msgs != uint64(f.messages) || s.LastSeq != f.last {
		w.bad.add("wrong state", "%s: %d messages, last %d, instead of %d and %d", f.name, s.Msgs, s.LastSeq, f.messages, f.last)
	}
	err, ok = w.insist("consumer info", func(ctx context.Context) error {
		_, err := js.Consumer(ctx, f.name, "c")
		return err
	})
	if !ok {
		return
	}
	if f.consumer != "" && err != nil {
		w.bad.add("consumer lost", "%s > c: %v", f.name, err)
	}
	if f.consumer == "" && !errors.Is(err, jetstream.ErrConsumerNotFound) {
		w.bad.add("deleted consumer is back", "%s > c: %v", f.name, err)
	}
}

// churn makes, changes and removes streams and consumers. It returns what must be true at the end.
func (w *world) churn(name string) ([]facts, int, error) {
	nc, js, err := w.connect(name)
	if err != nil {
		return nil, 0, err
	}
	defer nc.Close()
	r := w.random(name)
	var all []facts
	steps := 0
	// do asks for a change until it is confirmed. `done` are answers that say it already was: right only
	// after an attempt without an answer. At the first one, something was lost.
	do := func(what string, ask func(context.Context) error, done ...error) bool {
		w.moment()
		steps++
		tries := 0
		err, ok := w.insist(what, func(ctx context.Context) error {
			tries++
			return ask(ctx)
		})
		if err != nil && ok && (tries == 1 || !slices.ContainsFunc(done, func(d error) bool { return errors.Is(err, d) })) {
			w.bad.add("refused", "%s: %v", what, err)
			return false
		}
		return ok
	}
	for i := 1; !w.draining.Load(); i++ {
		f := facts{name: fmt.Sprintf("%s-%d", name, i), description: "first", maxMsgs: int64(1000 + r.IntN(1000))}
		subject := strings.ToLower(f.name)
		storage := jetstream.FileStorage
		cfg := jetstream.StreamConfig{Name: f.name, Subjects: []string{subject + ".*"}, Description: f.description, MaxMsgs: f.maxMsgs, Storage: storage}
		b := newBook(f.name, w.seed, w.bad)
		if !do("create "+f.name, func(ctx context.Context) error { _, err := js.CreateStream(ctx, cfg); return err }) {
			continue
		}
		w.verify(js, f)
		send := func(from, to int) bool {
			for n := from; n < to; n++ {
				if !w.publish(js, b, fmt.Sprintf("%s-%d", f.name, n), fmt.Sprintf("%s.%d", subject, n%3)) {
					return false
				}
			}
			f.messages, f.last = f.messages+to-from, b.lastAcknowledged()
			return true
		}
		if !send(0, 3+r.IntN(20)) {
			continue
		}
		f.consumer = "c"
		if !do("create a consumer of "+f.name, func(ctx context.Context) error {
			_, err := js.CreateConsumer(ctx, f.name, jetstream.ConsumerConfig{Durable: "c", AckPolicy: jetstream.AckExplicitPolicy})
			return err
		}) {
			continue
		}
		w.verify(js, f)
		cfg.Description, f.description = "second", "second"
		if !do("update "+f.name, func(ctx context.Context) error { _, err := js.UpdateStream(ctx, cfg); return err }) {
			continue
		}
		w.verify(js, f)
		if r.IntN(2) == 0 {
			seq := b.lastAcknowledged() - 1
			remove := func(ctx context.Context) error {
				s, err := js.Stream(ctx, f.name)
				if err != nil {
					return err
				}
				return s.DeleteMsg(ctx, seq)
			}
			// The server says so when an unconfirmed attempt has already removed it.
			if !do("delete a message of "+f.name, remove, jetstream.ErrMsgDeleteUnsuccessful, jetstream.ErrMsgNotFound) {
				continue
			}
			f.messages--
			w.verify(js, f)
		}
		if r.IntN(2) == 0 {
			if !do("purge "+f.name, func(ctx context.Context) error {
				s, err := js.Stream(ctx, f.name)
				if err != nil {
					return err
				}
				return s.Purge(ctx)
			}) {
				continue
			}
			f.messages = 0
			w.verify(js, f)
			before := f.last
			if !send(100, 101+r.IntN(3)) {
				continue
			}
			if seq := b.seqOf[f.name+"-100"]; seq <= before {
				w.bad.add("sequence reused", "%s: %d after a purge that had reached %d", f.name, seq, before)
			}
			w.verify(js, f)
		}
		if r.IntN(3) > 0 {
			f.consumer = ""
			if !do("delete the consumer of "+f.name, func(ctx context.Context) error { return js.DeleteConsumer(ctx, f.name, "c") }, jetstream.ErrConsumerNotFound) {
				continue
			}
			w.verify(js, f)
		}
		if r.IntN(4) > 0 || len(all) > 200 {
			f.gone = true
			if !do("delete "+f.name, func(ctx context.Context) error { return js.DeleteStream(ctx, f.name) }, jetstream.ErrStreamNotFound) {
				continue
			}
			w.verify(js, f)
		}
		all = append(all, f)
	}
	return all, steps, nil
}
