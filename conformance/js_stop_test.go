package conformance

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"nats-blood/conformance/internal/natsd"
)

// TestStop asks servers with streams and clients to stop, the way an operator does. They must close the
// connections and end with the exit status 0 in good time, and what they confirmed must be there after
// the next start. Several rounds: which thread gets a signal is up to the system.
func TestStop(t *testing.T) {
	t.Parallel()
	const rounds, soonEnough = 6, 5 * time.Second
	for _, b := range []struct{ name, path string }{{"go", *goPath}, {"blood", *bloodPath}} {
		if b.path == "" {
			continue
		}
		for _, sig := range natsd.StopSignals {
			for _, state := range []string{"idle", "publishing", "refused clients"} {
				t.Run(fmt.Sprintf("%s/%v/%s", b.name, sig, state), func(t *testing.T) {
					t.Parallel()
					s := startJS(t, b.path, "")
					confirmed := map[string]uint64{} // the last sequence of each stream
					var slowest time.Duration
					for round := 1; round <= rounds; round++ {
						if round > 1 {
							must(t, s.Restart())
						}
						took, err := stopOnce(t, s, sig, state, confirmed)
						if err != nil {
							t.Fatalf("round %d: %v", round, err)
						}
						slowest = max(slowest, took)
					}
					if slowest > soonEnough {
						t.Errorf("a stop took %v", slowest)
					}
					t.Logf("%d stops, the slowest took %v, confirmed %v", rounds, slowest.Round(time.Millisecond), confirmed)
				})
			}
		}
	}
}

func stopOnce(t *testing.T, s *natsd.Server, sig os.Signal, state string, confirmed map[string]uint64) (time.Duration, error) {
	t.Helper()
	ctx, cancel := soon()
	defer cancel()
	var clients []*nats.Conn
	var closed sync.WaitGroup
	for range 5 {
		closed.Add(1)
		nc, err := nats.Connect(s.URL(), nats.NoReconnect(), nats.Timeout(wait), nats.ClosedHandler(func(*nats.Conn) { closed.Done() }))
		must(t, err)
		defer nc.Close()
		clients = append(clients, nc)
		_, err = nc.SubscribeSync("in.*")
		must(t, err)
	}
	js, err := jetstream.New(clients[0])
	must(t, err)
	for i, storage := range []jetstream.StorageType{jetstream.FileStorage, jetstream.FileStorage, jetstream.MemoryStorage} {
		name := fmt.Sprintf("S%d", i)
		st, err := js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{Name: name, Subjects: []string{fmt.Sprintf("in.%d", i)}, Storage: storage})
		must(t, err)
		_, err = st.CreateOrUpdateConsumer(ctx, jetstream.ConsumerConfig{Durable: "C", AckPolicy: jetstream.AckExplicitPolicy})
		must(t, err)
		if have := st.CachedInfo().State; storage == jetstream.FileStorage && (have.LastSeq < confirmed[name] || have.Msgs != have.LastSeq) {
			t.Errorf("%s has %d messages up to %d after a clean stop, %d was confirmed", name, have.Msgs, have.LastSeq, confirmed[name])
		}
	}
	work, stop := context.WithCancel(context.Background())
	defer stop()
	var mu sync.Mutex
	var publishers sync.WaitGroup
	publish := func(nc *nats.Conn, i, messages int) {
		for n := 0; (messages == 0 || n < messages) && work.Err() == nil; n++ {
			js, err := jetstream.New(nc)
			if err != nil {
				return
			}
			ack, err := js.Publish(work, fmt.Sprintf("in.%d", i), make([]byte, 1000))
			if err != nil {
				return
			}
			mu.Lock()
			if i < 2 {
				confirmed[ack.Stream] = max(confirmed[ack.Stream], ack.Sequence)
			}
			mu.Unlock()
		}
	}
	for i := range 3 {
		publish(clients[i], i, 5)
	}
	switch state {
	case "publishing":
		for i, nc := range clients {
			publishers.Go(func() { publish(nc, i%3, 0) })
		}
		time.Sleep(150 * time.Millisecond)
	case "refused clients": // they have read why, and do not close: the Blood server waits for that
		for range 20 {
			c := dialRaw(t, s)
			c.line(t)
			fmt.Fprint(c, connect(quietOpts)+"NONSENSE\r\n")
			if l := c.line(t); l != "-ERR 'Unknown Protocol Operation'\r\n" {
				t.Errorf("%q instead of a refusal", l)
			}
		}
	}
	begin := time.Now()
	err = s.End(sig)
	took := time.Since(begin)
	stop()
	if err != nil {
		s.Kill()
	}
	publishers.Wait()
	closed.Wait() // by the server: the clients do not close before
	return took, err
}
