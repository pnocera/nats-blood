package conformance

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"nats-blood/conformance/internal/natsd"
)

// story runs a test on both servers and compares what it says about them.
func story(t *testing.T, name string, test func(t *testing.T, nc *nats.Conn, say func(string, ...any))) {
	t.Run(name, func(t *testing.T) {
		t.Parallel()
		p := startJSPair(t, "")
		tell := func(s *natsd.Server) (said []string) {
			var mu sync.Mutex
			nc := dial(t, s)
			defer nc.Close()
			begin := time.Now()
			test(t, nc, func(format string, args ...any) {
				mu.Lock()
				said = append(said, serverVersion.ReplaceAllString(fmt.Sprintf(format, args...), "_nats.ver:VERSION"))
				mu.Unlock()
			})
			t.Logf("  %s took %d ms", filepath.Base(s.Path), time.Since(begin).Milliseconds())
			return said
		}
		ref := tell(p.ref)
		got := tell(p.got)
		for i := range max(len(ref), len(got)) {
			a, b := "(nothing)", "(nothing)"
			if i < len(ref) {
				a = ref[i]
			}
			if i < len(got) {
				b = got[i]
			}
			if a != b {
				t.Errorf("- %s\n+ %s", a, b)
			} else if testing.Verbose() {
				t.Log("  " + a)
			}
		}
	})
}

// serverVersion is what a server writes into the metadata of streams and consumers.
var serverVersion = regexp.MustCompile(`_nats\.ver:[\w.-]+`)

func soon() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), wait)
}

func TestJSClient(t *testing.T) {
	t.Parallel()
	story(t, "old API, streams", oldStreams)
	story(t, "old API, subscriptions", oldSubscriptions)
	story(t, "streams", newStreams)
	story(t, "consumers", newConsumers)
	story(t, "asynchronous publishing", asyncPublishing)
	story(t, "ordered consumer", orderedConsumers)
	story(t, "key value", keyValue)
	story(t, "key value, watchers", keyValueWatchers)
	story(t, "key value, old API", oldKeyValue)
	story(t, "object store", objects)
	story(t, "object store, large objects", largeObjects)
}

// TestJSOutOfScope asks for calls that the Blood server does not have: the client must learn it at once.
func TestJSOutOfScope(t *testing.T) {
	t.Parallel()
	if *bloodPath == "" {
		t.Skip("no Blood server")
	}
	nc := dial(t, startJS(t, *bloodPath, ""))
	js, err := jetstream.New(nc)
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "S", Subjects: []string{"s"}})
	must(t, err)
	_, err = s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "C", AckPolicy: jetstream.AckExplicitPolicy})
	must(t, err)
	quick := func(what string, ask func() error) {
		begin := time.Now()
		err := ask()
		if d := time.Since(begin); err == nil || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, nats.ErrTimeout) || d > time.Second {
			t.Errorf("%s: %v after %v", what, err, d)
		} else {
			t.Logf("%s: %v", what, err)
		}
	}
	for call, body := range map[string]string{
		"STREAM.SNAPSHOT.S": `{"deliver_subject":"to"}`, "STREAM.RESTORE.R": `{"config":{"name":"R","subjects":["r"]},"state":{}}`,
		"CONSUMER.RESET.S.C": `{}`, "CONSUMER.UNPIN.S.C": `{"group":"g"}`,
	} {
		quick(call, func() error {
			m, err := nc.RequestWithContext(ctx, "$JS.API."+call, []byte(body))
			if err != nil {
				return err
			}
			var a struct{ Error *jetstream.APIError }
			if err := json.Unmarshal(m.Data, &a); err != nil || a.Error == nil {
				return err
			}
			return a.Error
		})
	}
	quick("ResetConsumer", func() error { _, err := js.ResetConsumer(ctx, "S", "C"); return err })
	quick("CreateKeyValue with LimitMarkerTTL", func() error {
		_, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "B", LimitMarkerTTL: time.Second})
		return err
	})
	quick("UnpinConsumer", func() error { return s.UnpinConsumer(ctx, "C", "g") })
	for _, c := range []jetstream.StreamConfig{{Replicas: 3}, {Mirror: &jetstream.StreamSource{Name: "S"}}, {Sources: []*jetstream.StreamSource{{Name: "S"}}}, {AllowMsgTTL: true},
		{Compression: jetstream.S2Compression}, {AllowMsgCounter: true}, {AllowAtomicPublish: true}, {AllowMsgSchedules: true}, {RePublish: &jetstream.RePublish{Destination: "re.>"}}} {
		c.Name = "X"
		quick(fmt.Sprintf("CreateStream %+v", c), func() error { _, err := js.CreateStream(ctx, c); return err })
	}
	quick("CreateConsumer with a priority group", func() error {
		_, err := s.CreateConsumer(ctx, jetstream.ConsumerConfig{Name: "P", PriorityPolicy: jetstream.PriorityPolicyOverflow, PriorityGroups: []string{"g"}})
		return err
	})
}

func oldStreams(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := nc.JetStream(nats.MaxWait(wait))
	must(t, err)
	account := func() {
		a, err := js.AccountInfo()
		must(t, err)
		say("account: %d streams, %d consumers, %d bytes", a.Streams, a.Consumers, a.Store+a.Memory)
	}
	account()
	si, err := js.AddStream(&nats.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}, MaxMsgs: 100})
	must(t, err)
	say("added %+v", si.Config)
	_, err = js.AddStream(&nats.StreamConfig{Name: "ORDERS", Subjects: []string{"other"}})
	say("again: %v", err)
	for i := range 10 {
		ack, err := js.Publish(fmt.Sprintf("orders.%d", i%3), []byte("x"), nats.MsgId(fmt.Sprint(i/2)))
		must(t, err)
		say("ack %+v", *ack)
	}
	_, err = js.Publish("orders.1", nil, nats.ExpectLastSequence(77))
	say("wrong sequence: %v", err)
	_, err = js.Publish("orders.1", nil, nats.ExpectStream("X"))
	say("wrong stream: %v", err)
	_, err = js.Publish("nowhere", nil)
	say("no stream: %v", err)
	name, err := js.StreamNameBySubject("orders.1")
	say("name %q %v", name, err)
	m, err := js.GetMsg("ORDERS", 2)
	must(t, err)
	say("message %d %s %q %v", m.Sequence, m.Subject, m.Data, m.Header)
	_, err = js.GetMsg("ORDERS", 99)
	say("missing: %v", err)
	must(t, js.DeleteMsg("ORDERS", 2))
	say("deleted twice: %v", js.DeleteMsg("ORDERS", 2))
	si, err = js.StreamInfo("ORDERS", &nats.StreamInfoRequest{SubjectsFilter: ">", DeletedDetails: true})
	must(t, err)
	say("info %d %d %d %v %v", si.State.Msgs, si.State.FirstSeq, si.State.LastSeq, si.State.Subjects, si.State.Deleted)
	_, err = js.UpdateStream(&nats.StreamConfig{Name: "ORDERS", Subjects: []string{"orders.>"}, MaxMsgs: 2})
	must(t, err)
	must(t, js.PurgeStream("ORDERS", &nats.StreamPurgeRequest{Keep: 1}))
	for s := range js.Streams() {
		say("stream %s with %d", s.Config.Name, s.State.Msgs)
	}
	account()
	must(t, js.DeleteStream("ORDERS"))
	say("gone: %v", js.DeleteStream("ORDERS"))
	account()
}

func oldSubscriptions(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := nc.JetStream(nats.MaxWait(wait))
	must(t, err)
	_, err = js.AddStream(&nats.StreamConfig{Name: "S", Subjects: []string{"s.*"}})
	must(t, err)
	for i := range 20 {
		_, err := js.Publish(fmt.Sprintf("s.%d", i%2), fmt.Append(nil, i))
		must(t, err)
	}
	read := func(name string, sub *nats.Subscription, n int) {
		t.Helper()
		for range n {
			m, err := sub.NextMsg(wait)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			meta, err := m.Metadata()
			must(t, err)
			say("%s: %s %q %+v pending %d, delivered %d", name, m.Subject, m.Data, meta.Sequence, meta.NumPending, meta.NumDelivered)
			must(t, m.AckSync())
		}
	}
	sub, err := js.SubscribeSync("s.*", nats.Durable("push"), nats.AckExplicit())
	must(t, err)
	read("push", sub, 20)
	ci, err := sub.ConsumerInfo()
	must(t, err)
	say("push consumer: %d pending acks, floor %d, bound %v", ci.NumAckPending, ci.AckFloor.Stream, ci.PushBound)
	must(t, sub.Unsubscribe())
	sub, err = js.SubscribeSync("s.1", nats.OrderedConsumer(), nats.DeliverLast())
	must(t, err)
	m, err := sub.NextMsg(wait)
	must(t, err)
	say("ordered: %q", m.Data)
	sub, err = js.QueueSubscribeSync("s.*", "workers", nats.Durable("queue"), nats.StartSequence(18), nats.AckExplicit())
	must(t, err)
	read("queue", sub, 3)
	_, err = js.QueueSubscribeSync("s.*", "others", nats.Durable("queue"))
	say("other queue: %v", err)

	pull, err := js.PullSubscribe("s.0", "pull", nats.AckExplicit(), nats.AckWait(200*time.Millisecond), nats.MaxDeliver(2))
	must(t, err)
	msgs, err := pull.Fetch(4, nats.MaxWait(wait))
	must(t, err)
	for i, m := range msgs {
		say("fetched %q", m.Data)
		switch i {
		case 0:
			must(t, m.AckSync())
		case 1:
			must(t, m.Term())
		case 2:
			must(t, m.NakWithDelay(50*time.Millisecond))
		}
	}
	must(t, nc.Flush())
	time.Sleep(500 * time.Millisecond)
	msgs, err = pull.Fetch(2, nats.MaxWait(wait))
	must(t, err)
	for _, m := range msgs {
		meta, _ := m.Metadata()
		say("again %q %d", m.Data, meta.NumDelivered)
		must(t, m.AckSync())
	}
	msgs, err = pull.Fetch(50, nats.MaxWait(300*time.Millisecond))
	say("rest: %d %v", len(msgs), err)
	_, err = pull.Fetch(1, nats.MaxWait(100*time.Millisecond))
	say("none: %v", err)
	batch, err := pull.FetchBatch(1, nats.MaxWait(100*time.Millisecond))
	must(t, err)
	<-batch.Done()
	if err := batch.Error(); err != nil && !errors.Is(err, nats.ErrTimeout) { // the client or the server ends it
		say("batch: %v", err)
	}
	var names []string
	for n := range js.ConsumerNames("S") {
		if len(n) != 8 { // made up by the server or the client
			names = append(names, n)
		}
	}
	slices.Sort(names)
	say("consumers %v", names)
	say("deleted: %v, %v", js.DeleteConsumer("S", "pull"), js.DeleteConsumer("S", "pull"))
}

func newStreams(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := jetstream.New(nc)
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	config := jetstream.StreamConfig{Name: "S", Subjects: []string{"s.>"}, Storage: jetstream.MemoryStorage, AllowDirect: true, MaxMsgsPerSubject: 3, Metadata: map[string]string{"a": "b"}}
	s, err := js.CreateStream(ctx, config)
	must(t, err)
	say("created %+v", s.CachedInfo().Config)
	_, err = js.CreateStream(ctx, config)
	say("again: %v", err)
	config.Subjects = []string{"s.>", "t"}
	s, err = js.CreateOrUpdateStream(ctx, config)
	must(t, err)
	config.Storage = jetstream.FileStorage
	_, err = js.UpdateStream(ctx, config)
	say("other storage: %v", err)
	_, err = js.UpdateStream(ctx, jetstream.StreamConfig{Name: "NONE"})
	say("no stream: %v, %v", err, errors.Is(err, jetstream.ErrStreamNotFound))
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: "R", Replicas: 3})
	say("replicas: %v", err)
	_, err = js.CreateStream(ctx, jetstream.StreamConfig{Name: "bad name"})
	say("name: %v", err)
	for i := range 12 {
		m := nats.NewMsg(fmt.Sprintf("s.%d", i%3))
		m.Header.Set("I", fmt.Sprint(i))
		ack, err := js.PublishMsg(ctx, m, jetstream.WithExpectLastSequence(uint64(i)))
		must(t, err)
		say("ack %+v", *ack)
	}
	_, err = js.Publish(ctx, "s.1", nil, jetstream.WithExpectLastSequencePerSubject(1))
	var api *jetstream.APIError
	say("wrong sequence: %v, %v", err, errors.As(err, &api) && api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence)
	_, err = js.Publish(ctx, "none", nil, jetstream.WithRetryAttempts(1))
	say("no stream: %v", err)
	for _, seq := range []uint64{4, 1, 99} {
		m, err := s.GetMsg(ctx, seq)
		if err != nil {
			say("message %d: %v", seq, err)
			continue
		}
		m.Header.Del("Nats-Time-Stamp")
		say("message %d: %s %v", m.Sequence, m.Subject, m.Header)
	}
	m, err := s.GetLastMsgForSubject(ctx, "s.1")
	must(t, err)
	say("last %d", m.Sequence)
	_, err = s.GetLastMsgForSubject(ctx, "s.9")
	say("last of none: %v", err)
	m, err = s.GetMsg(ctx, 5, jetstream.WithGetMsgSubject("s.0"))
	must(t, err)
	say("next %d", m.Sequence)
	must(t, s.DeleteMsg(ctx, 5))
	must(t, s.SecureDeleteMsg(ctx, 6))
	must(t, s.Purge(ctx, jetstream.WithPurgeSubject("s.0"), jetstream.WithPurgeKeep(1)))
	info, err := s.Info(ctx, jetstream.WithDeletedDetails(true), jetstream.WithSubjectFilter("s.*"))
	must(t, err)
	say("info %d %d %d %v %v", info.State.Msgs, info.State.FirstSeq, info.State.LastSeq, info.State.Subjects, info.State.Deleted)
	name, err := js.StreamNameBySubject(ctx, "s.1")
	say("name %q %v", name, err)
	for n := range js.StreamNames(ctx).Name() {
		say("listed %s", n)
	}
	account, err := js.AccountInfo(ctx)
	must(t, err)
	say("account %d %d %+v", account.Streams, account.Consumers, account.Limits)
	say("deleted %v %v", js.DeleteStream(ctx, "S"), js.DeleteStream(ctx, "S"))
}

// deliveries checks the messages of one consumer: each comes once, in the order of the stream, and
// again only after a NAK, with the next count.
type deliveries struct {
	begin        time.Time
	count, again uint64
	last         uint64            // the last message that came for the first time
	nak          map[uint64]uint64 // the count of a refused message
	wrong        []string
}

func (d *deliveries) add(m *jetstream.MsgMetadata) {
	if d.count++; d.count == 1 {
		d.begin = time.Now()
	}
	next := d.last + 1
	ok := m.Sequence.Consumer == d.count
	if m.NumDelivered == 1 {
		ok = ok && m.Sequence.Stream == next
		d.last = max(d.last, m.Sequence.Stream)
	} else {
		d.again++
		ok = ok && d.nak[m.Sequence.Stream] == m.NumDelivered-1
		delete(d.nak, m.Sequence.Stream)
	}
	if !ok && len(d.wrong) < 10 {
		d.wrong = append(d.wrong, fmt.Sprintf("delivery %d after %v: message %d, consumer sequence %d, count %d, pending %d; the next new message is %d",
			d.count, time.Since(d.begin).Round(time.Microsecond), m.Sequence.Stream, m.Sequence.Consumer, m.NumDelivered, m.NumPending, next))
	}
}

func (d *deliveries) refused(m *jetstream.MsgMetadata) {
	if d.nak == nil {
		d.nak = map[uint64]uint64{}
	}
	d.nak[m.Sequence.Stream] = m.NumDelivered
}

func newConsumers(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := jetstream.New(nc)
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "S", Subjects: []string{"s.>"}})
	must(t, err)
	const total = 1200
	for i := range total {
		_, err := js.PublishAsync(fmt.Sprintf("s.%d", i%4), fmt.Append(nil, i))
		must(t, err)
	}
	<-js.PublishAsyncComplete()
	c, err := s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "C", AckPolicy: jetstream.AckExplicitPolicy})
	must(t, err)
	_, err = s.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "C", AckPolicy: jetstream.AckAllPolicy})
	say("create again: %v, %v", err, errors.Is(err, jetstream.ErrConsumerExists))
	_, err = s.UpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "D"})
	say("update none: %v", err)

	// Consume in three ways, one after the other, each from where the last one stopped.
	var mu sync.Mutex
	seen := map[string]int{}
	var order deliveries
	enough := make(chan struct{})
	cc, err := c.Consume(func(m jetstream.Msg) {
		mu.Lock()
		defer mu.Unlock()
		meta, _ := m.Metadata()
		order.add(meta)
		if seen[string(m.Data())]++; len(seen) == 700 {
			close(enough)
		}
		if len(seen) <= 700 {
			m.Ack()
		} else {
			m.Nak() // comes again, perhaps before the end of Consume
			order.refused(meta)
		}
	}, jetstream.PullMaxMessages(100))
	must(t, err)
	select {
	case <-enough:
	case <-time.After(wait):
		t.Fatalf("Consume got %d messages", len(seen))
	}
	cc.Drain()
	<-cc.Closed()
	must(t, nc.Flush())
	mu.Lock()
	say("consumed at least 700: %v, in order %v", len(seen) >= 700, order.wrong == nil)
	t.Logf("%d deliveries, %d of them again after a NAK", order.count, order.again)
	for _, w := range order.wrong {
		t.Log(w)
	}
	mu.Unlock()
	info, err := c.Info(ctx)
	must(t, err)
	say("floor %d", info.AckFloor.Stream)

	it, err := c.Messages(jetstream.PullMaxMessages(50))
	must(t, err)
	got := map[string]bool{}
	for len(got) < 300 {
		m, err := it.Next()
		must(t, err)
		got[string(m.Data())] = true
		must(t, m.DoubleAck(ctx))
	}
	it.Stop()
	_, err = it.Next()
	say("iterator stopped: %v", err)

	batch, err := c.Fetch(50, jetstream.FetchMaxWait(wait))
	must(t, err)
	n := 0
	for m := range batch.Messages() {
		n++
		must(t, m.Ack())
	}
	say("fetch %d %v", n, batch.Error())
	batch, err = c.FetchBytes(1000, jetstream.FetchMaxWait(500*time.Millisecond))
	must(t, err)
	size := 0
	for m := range batch.Messages() {
		size += len(m.Data())
		must(t, m.Ack())
	}
	say("fetch by size: some %v, less than asked %v, %v", size > 0, size < 1000, batch.Error())

	f, err := s.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Name: "F", FilterSubjects: []string{"s.1", "s.3"}, AckPolicy: jetstream.AckExplicitPolicy, MaxAckPending: 5, BackOff: []time.Duration{100 * time.Millisecond, 200 * time.Millisecond}, MaxDeliver: 3})
	must(t, err)
	say("filters %+v", f.CachedInfo().Config)
	for range 3 {
		batch, err = f.Fetch(5, jetstream.FetchMaxWait(wait))
		must(t, err)
		for m := range batch.Messages() {
			meta, _ := m.Metadata()
			say("try %d of %s", meta.NumDelivered, m.Data())
		}
	}
	batch, err = f.FetchNoWait(5)
	must(t, err)
	n = 0
	for range batch.Messages() {
		n++
	}
	say("no wait: %d %v", n, batch.Error())
	p, err := s.PauseConsumer(ctx, "F", time.Now().Add(time.Hour))
	must(t, err)
	say("paused %v", p.Paused)
	p, err = s.ResumeConsumer(ctx, "F")
	must(t, err)
	say("paused %v", p.Paused)
	push, err := s.CreatePushConsumer(ctx, jetstream.ConsumerConfig{Durable: "P", DeliverSubject: "to.p", FilterSubject: "s.0", AckPolicy: jetstream.AckExplicitPolicy, IdleHeartbeat: time.Second, FlowControl: true})
	must(t, err)
	var pushed sync.WaitGroup
	pushed.Add(total / 4)
	pc, err := push.Consume(func(m jetstream.Msg) { m.Ack(); pushed.Done() })
	must(t, err)
	pushed.Wait()
	pc.Stop()
	say("pushed all")
	names := []string{}
	for n := range s.ConsumerNames(ctx).Name() {
		names = append(names, n)
	}
	slices.Sort(names)
	say("names %v", names)

	// A consumer that goes away while it is read.
	it, err = c.Messages()
	must(t, err)
	time.AfterFunc(300*time.Millisecond, func() { s.DeleteConsumer(ctx, "C") })
	for err == nil {
		_, err = it.Next()
	}
	say("consumer deleted: %v", err)
	_, err = s.Consumer(ctx, "C")
	say("no consumer: %v", err)
}

func asyncPublishing(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(500))
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "S", Subjects: []string{"s"}, MaxMsgs: 5000, Discard: jetstream.DiscardNew})
	must(t, err)
	var acks []jetstream.PubAckFuture
	for i := range 6000 {
		f, err := js.PublishAsync("s", fmt.Append(nil, i), jetstream.WithStallWait(wait))
		must(t, err)
		acks = append(acks, f)
	}
	good, bad, inOrder := 0, map[string]int{}, true
	for i, f := range acks {
		select {
		case a := <-f.Ok():
			good++
			inOrder = inOrder && a.Sequence == uint64(i+1)
		case err := <-f.Err():
			bad[err.Error()]++
		case <-ctx.Done():
			t.Fatalf("no answer to message %d", i)
		}
	}
	say("%d stored, in order %v, errors %v", good, inOrder, bad)
	info, err := s.Info(ctx)
	must(t, err)
	say("stream has %d, last %d", info.State.Msgs, info.State.LastSeq)
}

func orderedConsumers(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := jetstream.New(nc)
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	s, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "S", Subjects: []string{"s.>"}})
	must(t, err)
	for i := range 3000 {
		_, err := js.PublishAsync(fmt.Sprintf("s.%d", i%2), fmt.Append(nil, i))
		must(t, err)
	}
	<-js.PublishAsyncComplete()
	c, err := s.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{FilterSubjects: []string{"s.1"}, DeliverPolicy: jetstream.DeliverByStartSequencePolicy, OptStartSeq: 100})
	must(t, err)
	it, err := c.Messages()
	must(t, err)
	want := 99
	for i := 0; want < 3000; i++ {
		m, err := it.Next()
		must(t, err)
		if string(m.Data()) != fmt.Sprint(want) {
			t.Fatalf("got %s, want %d", m.Data(), want)
		}
		if want += 2; i == 500 { // the client makes another consumer and goes on
			must(t, js.DeleteConsumer(ctx, "S", c.CachedInfo().Name))
		}
	}
	it.Stop()
	say("all in order")
	f, err := c.Fetch(10, jetstream.FetchMaxWait(300*time.Millisecond))
	say("fetch after the iterator: %v", err)
	if err == nil {
		for range f.Messages() {
		}
	}
}

func keyValue(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := jetstream.New(nc)
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "B", History: 5, Description: "d", MaxValueSize: 100})
	must(t, err)
	status := func() {
		st, err := kv.Status(ctx)
		must(t, err)
		say("%s: %d values, %d bytes, history %d, ttl %v, %s", st.Bucket(), st.Values(), st.Bytes(), st.History(), st.TTL(), st.BackingStore())
	}
	entry := func(what string, e jetstream.KeyValueEntry, err error) {
		if err != nil {
			say("%s: %v", what, err)
			return
		}
		say("%s: %s %q revision %d, %s, delta %d", what, e.Key(), e.Value(), e.Revision(), e.Operation(), e.Delta())
	}
	rev := func(what string, r uint64, err error) { say("%s: %d %v", what, r, err) }
	r, err := kv.Put(ctx, "a", []byte("1"))
	rev("put", r, err)
	r, err = kv.Create(ctx, "a", []byte("2"))
	rev("create", r, err)
	say("exists %v", errors.Is(err, jetstream.ErrKeyExists))
	r, err = kv.Update(ctx, "a", []byte("2"), 1)
	rev("update", r, err)
	r, err = kv.Update(ctx, "a", []byte("3"), 1)
	rev("stale update", r, err)
	r, err = kv.PutString(ctx, "b.c", "x")
	rev("put", r, err)
	r, err = kv.Put(ctx, "big", make([]byte, 200))
	rev("too big", r, err)
	e, err := kv.Get(ctx, "a")
	entry("get", e, err)
	e, err = kv.Get(ctx, "none")
	entry("get", e, err)
	e, err = kv.GetRevision(ctx, "a", 1)
	entry("get revision", e, err)
	e, err = kv.GetRevision(ctx, "b.c", 1)
	entry("get revision of another key", e, err)
	must(t, kv.Delete(ctx, "a"))
	e, err = kv.Get(ctx, "a")
	entry("deleted", e, err)
	say("stale delete: %v", kv.Delete(ctx, "b.c", jetstream.LastRevision(1)))
	r, err = kv.Create(ctx, "a", []byte("again"))
	rev("create after delete", r, err)
	history := func(key string) {
		h, err := kv.History(ctx, key)
		if err != nil {
			say("history of %s: %v", key, err)
		}
		for _, e := range h {
			entry("history", e, nil)
		}
	}
	history("a")
	history("none")
	for i := range 8 {
		_, err := kv.Put(ctx, "h", fmt.Append(nil, i))
		must(t, err)
	}
	history("h")
	keys, err := kv.Keys(ctx)
	say("keys %v %v", keys, err)
	lister, err := kv.ListKeysFiltered(ctx, "b.*", "h")
	must(t, err)
	for k := range lister.Keys() {
		say("filtered %s", k)
	}
	status()
	must(t, kv.Purge(ctx, "h"))
	history("h")
	must(t, kv.Delete(ctx, "b.c"))
	must(t, kv.PurgeDeletes(ctx, jetstream.DeleteMarkersOlderThan(-1)))
	status()
	keys, err = kv.Keys(ctx)
	say("keys %v %v", keys, err)
	_, err = js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "B", History: 2})
	say("create again: %v", err)
	_, err = js.UpdateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "B", History: 2})
	say("update: %v", err)
	_, err = js.KeyValue(ctx, "NONE")
	say("no bucket: %v", err)
	for n := range js.KeyValueStoreNames(ctx).Name() {
		say("bucket %s", n)
	}
	young, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "Y", TTL: 300 * time.Millisecond, Storage: jetstream.MemoryStorage})
	must(t, err)
	_, err = young.Put(ctx, "a", nil)
	must(t, err)
	time.Sleep(700 * time.Millisecond)
	e, err = young.Get(ctx, "a")
	entry("expired", e, err)
	say("deleted %v %v", js.DeleteKeyValue(ctx, "B"), js.DeleteKeyValue(ctx, "B"))
}

func keyValueWatchers(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := jetstream.New(nc)
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	kv, err := js.CreateKeyValue(ctx, jetstream.KeyValueConfig{Bucket: "B", History: 3})
	must(t, err)
	put := func(k, v string) {
		_, err := kv.PutString(ctx, k, v)
		must(t, err)
	}
	put("a.x", "1")
	put("a.x", "2")
	put("a.y", "1")
	put("b", "1")
	must(t, kv.Delete(ctx, "b"))
	type watcher struct {
		name string
		w    jetstream.KeyWatcher
		err  error
	}
	open := func(name string, w jetstream.KeyWatcher, err error) watcher { return watcher{name, w, err} }
	var ws []watcher
	w, err := kv.WatchAll(ctx)
	ws = append(ws, open("all", w, err))
	w, err = kv.Watch(ctx, "a.*")
	ws = append(ws, open("a.*", w, err))
	w, err = kv.WatchAll(ctx, jetstream.IncludeHistory())
	ws = append(ws, open("history", w, err))
	w, err = kv.WatchAll(ctx, jetstream.UpdatesOnly())
	ws = append(ws, open("updates", w, err))
	w, err = kv.WatchAll(ctx, jetstream.IgnoreDeletes(), jetstream.MetaOnly())
	ws = append(ws, open("meta", w, err))
	w, err = kv.Watch(ctx, "none")
	ws = append(ws, open("none", w, err))
	w, err = kv.WatchAll(ctx, jetstream.ResumeFromRevision(4))
	ws = append(ws, open("resume", w, err))
	w, err = kv.WatchFiltered(ctx, []string{"a.x", "b"})
	ws = append(ws, open("filtered", w, err))
	read := func(w watcher, n int) {
		t.Helper()
		for range n {
			select {
			case e := <-w.w.Updates():
				if e == nil {
					say("%s: up to date", w.name)
				} else {
					say("%s: %s %q %d %s delta %d", w.name, e.Key(), e.Value(), e.Revision(), e.Operation(), e.Delta())
				}
			case <-time.After(300 * time.Millisecond):
				return
			}
		}
	}
	for _, w := range ws {
		must(t, w.err)
		read(w, 20)
	}
	put("a.x", "3")
	must(t, kv.Purge(ctx, "a.y"))
	put("b", "2")
	for _, w := range ws {
		read(w, 20)
		must(t, w.w.Stop())
	}
	for i := range 2000 {
		_, err := js.PublishAsync(fmt.Sprintf("$KV.B.many.%d", i), []byte("x"))
		must(t, err)
	}
	<-js.PublishAsyncComplete()
	keys, err := kv.Keys(ctx)
	must(t, err)
	say("%d keys", len(keys))
}

func oldKeyValue(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := nc.JetStream(nats.MaxWait(wait))
	must(t, err)
	kv, err := js.CreateKeyValue(&nats.KeyValueConfig{Bucket: "B", History: 2})
	must(t, err)
	for i := range 3 {
		r, err := kv.PutString("k", fmt.Sprint(i))
		say("put %d %v", r, err)
	}
	r, err := kv.Update("k", nil, 1)
	say("stale %d %v", r, err)
	h, err := kv.History("k")
	must(t, err)
	for _, e := range h {
		say("history %d %q", e.Revision(), e.Value())
	}
	must(t, kv.Delete("k"))
	_, err = kv.Get("k")
	say("deleted: %v", err)
	_, err = kv.Keys()
	say("no keys: %v", err)
	must(t, js.DeleteKeyValue("B"))
}

func objects(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := jetstream.New(nc)
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	o, err := js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "O", Description: "d"})
	must(t, err)
	w, err := o.Watch(ctx)
	must(t, err)
	show := func(what string, i *jetstream.ObjectInfo, err error) {
		if err != nil {
			say("%s: %v", what, err)
			return
		}
		say("%s: %s %d bytes, %d chunks, %s, deleted %v, %v %v", what, i.Name, i.Size, i.Chunks, i.Digest, i.Deleted, i.Headers, i.Metadata)
	}
	i, err := o.PutString(ctx, "hello", "world")
	show("put", i, err)
	i, err = o.PutBytes(ctx, "empty", nil)
	show("put", i, err)
	i, err = o.Put(ctx, jetstream.ObjectMeta{Name: "dir/file é", Description: "x", Headers: nats.Header{"A": {"1"}}, Metadata: map[string]string{"m": "1"}, Opts: &jetstream.ObjectMetaOptions{ChunkSize: 10}}, strings.NewReader(strings.Repeat("abc", 33)))
	show("put", i, err)
	b, err := o.GetBytes(ctx, "dir/file é")
	say("get %q %v", b, err)
	b, err = o.GetBytes(ctx, "none")
	say("get %q %v", b, err)
	i, err = o.PutString(ctx, "hello", "new world")
	show("replace", i, err)
	s, err := o.GetString(ctx, "hello")
	say("get %q %v", s, err)
	must(t, o.UpdateMeta(ctx, "hello", jetstream.ObjectMeta{Name: "hi", Description: "renamed"}))
	i, err = o.GetInfo(ctx, "hi")
	show("info", i, err)
	link, err := o.AddLink(ctx, "link", i)
	show("link", link, err)
	s, err = o.GetString(ctx, "link")
	say("through the link %q %v", s, err)
	must(t, o.Delete(ctx, "empty"))
	i, err = o.GetInfo(ctx, "empty")
	show("deleted", i, err)
	i, err = o.GetInfo(ctx, "empty", jetstream.GetObjectInfoShowDeleted())
	show("deleted", i, err)
	list, err := o.List(ctx)
	must(t, err)
	for _, i := range list {
		show("list", i, nil)
	}
	for {
		select {
		case i := <-w.Updates():
			if i == nil {
				say("watch: up to date")
			} else {
				show("watch", i, nil)
			}
			continue
		case <-time.After(300 * time.Millisecond):
		}
		break
	}
	must(t, w.Stop())
	st, err := o.Status(ctx)
	must(t, err)
	say("%s: %d bytes, sealed %v", st.Bucket(), st.Size(), st.Sealed())
	must(t, o.Seal(ctx))
	_, err = o.PutString(ctx, "x", "x")
	say("sealed: failed %v", err != nil)
	say("deleted %v %v", js.DeleteObjectStore(ctx, "O"), js.DeleteObjectStore(ctx, "O"))
}

func largeObjects(t *testing.T, nc *nats.Conn, say func(string, ...any)) {
	js, err := jetstream.New(nc)
	must(t, err)
	ctx, cancel := soon()
	defer cancel()
	o, err := js.CreateObjectStore(ctx, jetstream.ObjectStoreConfig{Bucket: "O"})
	must(t, err)
	sizes := []int{128<<10 - 1, 128 << 10, 3<<20 + 7}
	if *allOfJS {
		sizes = append(sizes, 64<<20)
	}
	for _, size := range sizes {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i * i >> 7)
		}
		i, err := o.PutBytes(ctx, "large", data)
		must(t, err)
		say("%d bytes in %d chunks, %s", i.Size, i.Chunks, i.Digest)
		r, err := o.Get(ctx, "large")
		must(t, err)
		back, err := io.ReadAll(r)
		must(t, err)
		must(t, r.Close())
		say("same %v", bytes.Equal(back, data))
	}
	st, err := o.Status(ctx)
	must(t, err)
	say("%d bytes", st.Size())
}

func TestDeliveries(t *testing.T) {
	t.Parallel()
	type one struct{ stream, consumer, count uint64 }
	for _, c := range []struct {
		name  string
		came  []one // the third one is refused
		wrong int
	}{
		{"in order", []one{{1, 1, 1}, {2, 2, 1}, {3, 3, 1}, {4, 4, 1}}, 0},
		{"again after a NAK", []one{{1, 1, 1}, {2, 2, 1}, {3, 3, 1}, {4, 4, 1}, {3, 5, 2}, {5, 6, 1}}, 0},
		{"again twice after one NAK", []one{{1, 1, 1}, {2, 2, 1}, {3, 3, 1}, {3, 4, 2}, {3, 5, 3}}, 1},
		{"again without a NAK", []one{{1, 1, 1}, {2, 2, 1}, {3, 3, 1}, {1, 4, 2}}, 1},
		{"twice as new", []one{{1, 1, 1}, {2, 2, 1}, {3, 3, 1}, {3, 4, 1}}, 1},
		{"swapped", []one{{1, 1, 1}, {3, 2, 1}, {2, 3, 1}, {4, 4, 1}}, 2},
		{"one lost on the way", []one{{1, 1, 1}, {2, 3, 1}, {3, 4, 1}}, 2},
		{"one left out", []one{{1, 1, 1}, {3, 2, 1}, {4, 3, 1}}, 1},
	} {
		var d deliveries
		for i, o := range c.came {
			m := &jetstream.MsgMetadata{Sequence: jetstream.SequencePair{Stream: o.stream, Consumer: o.consumer}, NumDelivered: o.count}
			if d.add(m); i == 2 {
				d.refused(m)
			}
		}
		if len(d.wrong) != c.wrong {
			t.Errorf("%s: %d wrong instead of %d: %q", c.name, len(d.wrong), c.wrong, d.wrong)
		}
	}
}
