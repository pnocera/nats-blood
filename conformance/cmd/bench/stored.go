package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"nats-blood/conformance/internal/natsd"
)

const (
	asyncRate   = "async"
	consumeRate = "consume"
	oneByOne    = "one by one"

	onTheWay = 1000
	patience = 30 * time.Second
)

// storedCase is a case on a stream that is made for it, and deleted after it.
type storedCase struct {
	metric  string
	storage jetstream.StorageType
	acks    jetstream.AckPolicy // of the consumer
}

func storedCases() (all []*benchCase) {
	storages := []jetstream.StorageType{jetstream.FileStorage, jetstream.MemoryStorage}
	if *always { // it changes nothing for memory
		storages = storages[:1]
	}
	name := map[jetstream.StorageType]string{jetstream.FileStorage: "file", jetstream.MemoryStorage: "memory"}
	add := func(what string, callers int, c storedCase) {
		for _, size := range []int{16, 128, 4096} {
			all = append(all, &benchCase{name: what + ", " + name[c.storage], callers: callers, size: size, store: &c})
		}
	}
	for _, s := range storages {
		add("Publish", 0, storedCase{metric: asyncRate, storage: s})
	}
	for _, s := range storages {
		add("No acks", 0, storedCase{metric: consumeRate, storage: s, acks: jetstream.AckNonePolicy})
		add("Explicit acks", 0, storedCase{metric: consumeRate, storage: s, acks: jetstream.AckExplicitPolicy})
	}
	for _, s := range storages {
		for _, n := range []int{1, 16} {
			add(plural(n, "publisher"), n, storedCase{metric: oneByOne, storage: s})
		}
	}
	return all
}

func storeConfig(dir string) (string, error) {
	sync := ""
	if *always {
		sync = ", sync_interval: always"
	}
	text := fmt.Sprintf("jetstream { store_dir: %q, max_mem: 4GB, max_file: 20GB%s }\n", filepath.ToSlash(dir), sync)
	path := filepath.Join(dir, "server.conf")
	return path, os.WriteFile(path, []byte(text), 0o600)
}

// with runs f on a new stream.
func (c *storedCase) with(s *natsd.Server, f func(context.Context, jetstream.JetStream, jetstream.Stream) error) error {
	nc, err := nats.Connect(s.URL(), client...)
	if err != nil {
		return err
	}
	defer nc.Close()
	js, err := jetstream.New(nc, jetstream.WithPublishAsyncMaxPending(onTheWay))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), patience+3**duration)
	defer cancel()
	st, err := js.CreateStream(ctx, jetstream.StreamConfig{Name: "BENCH", Subjects: []string{"bench"}, Storage: c.storage})
	if err != nil {
		return err
	}
	return errors.Join(f(ctx, js, st), js.DeleteStream(ctx, "BENCH"))
}

// stream measures one flow of messages, into the stream or out of it.
func (c *storedCase) stream(s *natsd.Server, size int) (persec float64, err error) {
	return persec, c.with(s, func(ctx context.Context, js jetstream.JetStream, st jetstream.Stream) error {
		body := make([]byte, size)
		begin := time.Now()
		n := 0
		for end := begin.Add(*duration); time.Now().Before(end); n++ {
			if _, err := js.PublishAsync("bench", body, jetstream.WithStallWait(time.Minute)); err != nil {
				return err
			}
		}
		select {
		case <-js.PublishAsyncComplete():
		case <-ctx.Done():
			return errors.New("some messages were never acknowledged")
		}
		persec = float64(n) / time.Since(begin).Seconds()
		info, err := st.Info(ctx)
		if err != nil {
			return err
		}
		if info.State.Msgs != uint64(n) {
			return fmt.Errorf("the stream has %d messages of %d", info.State.Msgs, n)
		}
		if c.metric == asyncRate {
			return nil
		}

		con, err := st.CreateConsumer(ctx, jetstream.ConsumerConfig{Durable: "C", AckPolicy: c.acks, MaxAckPending: 10 * onTheWay})
		if err != nil {
			return err
		}
		done := make(chan struct{})
		got := 0
		var once sync.Once
		begin = time.Now()
		cc, err := con.Consume(func(m jetstream.Msg) {
			if c.acks != jetstream.AckNonePolicy {
				m.Ack()
			}
			if got++; got == n {
				once.Do(func() { close(done) })
			}
		}, jetstream.PullMaxMessages(onTheWay))
		if err != nil {
			return err
		}
		defer cc.Stop()
		select {
		case <-done:
			persec = float64(n) / time.Since(begin).Seconds()
			return nil
		case <-ctx.Done():
			return fmt.Errorf("the consumer did not get all of %d messages", n)
		}
	})
}

// publish has publishers wait for each acknowledgement.
func (c *storedCase) publish(s *natsd.Server, publishers, size int) (persec float64, times []time.Duration, err error) {
	body := make([]byte, size)
	err = c.with(s, func(context.Context, jetstream.JetStream, jetstream.Stream) (err error) {
		persec, times, err = repeat(s, publishers, func(nc *nats.Conn) error {
			m, err := nc.Request("bench", body, 5*time.Second)
			if err == nil && string(m.Data[:min(9, len(m.Data))]) != `{"stream"` {
				err = fmt.Errorf("not acknowledged: %q", m.Data)
			}
			return err
		})
		return err
	})
	return persec, times, err
}
