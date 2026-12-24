package conformance

import (
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// TestJSTimes checks rules of time that hold on a busy machine too, on each server by itself. Nothing
// may come before its time, counted from before the request was sent, and everything must come: each
// delivery once, with the right count. How late it may be is only logged.
//
// Each server is measured with the clock that it counts with, so that no tolerance is needed. On Windows
// that is time.Now for the Go server: it moves on at each tick of the system only, about 1 ms, and by the
// performance counter that server was up to 0.41 ms early. The Blood server counts with the performance
// counter, see clock.
func TestJSTimes(t *testing.T) {
	t.Parallel()
	for _, path := range []string{*goPath, *bloodPath} {
		if path == "" {
			continue
		}
		name, now := "blood", clock
		if path == *goPath {
			name, now = "go", time.Now
		}
		for _, storage := range storages() {
			// The requests of one connection wait for each other, those of others need not.
			for _, own := range []bool{false, true} {
				busy := "busy on the same connection"
				if own {
					busy = "busy on others"
				}
				t.Run(name+"/"+storage+"/"+busy, func(t *testing.T) {
					t.Parallel()
					times(t, startJS(t, path, ""), storage, own, now)
				})
			}
		}
	}
}

// arrival is a message as the client saw it. For a delivery, count says how often it was delivered.
type arrival struct {
	at    time.Time
	seq   uint64
	count uint64
	head  string
}

func times(t *testing.T, s interface{ URL() string }, storage string, own bool, now func() time.Time) {
	nc, err := nats.Connect(s.URL())
	must(t, err)
	defer nc.Close()
	api := func(call, body string) {
		m, err := nc.Request("$JS.API."+call, []byte(body), 30*time.Second)
		must(t, err)
		if strings.Contains(string(m.Data), `"error"`) {
			t.Fatalf("%s %s: %s", call, body, m.Data)
		}
	}
	stop := make(chan struct{})
	var busy sync.WaitGroup
	for i := range 4 { // others make and delete streams all the time
		other := nc
		if own {
			other, err = nats.Connect(s.URL())
			must(t, err)
			defer other.Close()
		}
		busy.Go(func() {
			for n := 0; ; n++ {
				select {
				case <-stop:
					return
				default:
				}
				name := fmt.Sprintf("BUSY%d", i)
				other.Request("$JS.API.STREAM.CREATE."+name, fmt.Appendf(nil, `{"name":%q,"subjects":["busy.%d"]}`, name, i), 30*time.Second)
				other.Request("$JS.API.STREAM.DELETE."+name, nil, 30*time.Second)
			}
		})
	}
	defer func() { close(stop); busy.Wait() }()

	const messages = 20
	var mu sync.Mutex
	var worst time.Duration
	// run makes a stream and a consumer, pulls, and hands every arrival to `each` until `want` came.
	run := func(name, config, pull string, want int, each func(m *nats.Msg, a arrival)) (time.Time, []arrival) {
		api("STREAM.CREATE."+name, fmt.Sprintf(`{"name":%q,"subjects":["%s.>"],"storage":%q}`, name, name, storage))
		for i := range messages {
			_, err := nc.Request(name+".x", fmt.Append(nil, i), 30*time.Second)
			must(t, err)
		}
		api("CONSUMER.CREATE."+name+".C", fmt.Sprintf(`{"stream_name":%q,"config":{"durable_name":"C","ack_policy":"explicit",%s}}`, name, config))
		var list []arrival
		full := make(chan struct{})
		in := nats.NewInbox()
		sub, err := nc.Subscribe(in, func(m *nats.Msg) {
			a := arrival{at: now(), head: m.Header.Get("Status")}
			if meta, err := m.Metadata(); err == nil {
				a.seq, a.count = meta.Sequence.Stream, meta.NumDelivered
			}
			mu.Lock()
			defer mu.Unlock()
			list = append(list, a)
			if each != nil {
				each(m, a)
			}
			if len(list) == want {
				close(full)
			}
		})
		must(t, err)
		defer sub.Unsubscribe()
		must(t, nc.Flush())
		begin := now()
		must(t, nc.PublishRequest("$JS.API.CONSUMER.MSG.NEXT."+name+".C", in, []byte(pull)))
		select {
		case <-full:
			time.Sleep(300 * time.Millisecond) // for one too many
		case <-time.After(20 * time.Second):
		}
		mu.Lock()
		defer mu.Unlock()
		return begin, slices.Clone(list)
	}
	// check compares deliveries with the earliest moment for each count.
	check := func(t *testing.T, list []arrival, counts int, earliest func(a arrival) time.Time) {
		seen := map[[2]uint64]bool{}
		for i, a := range list {
			if a.head != "" {
				continue
			}
			if seen[[2]uint64{a.seq, a.count}] {
				t.Errorf("message %d came twice with the count %d", a.seq, a.count)
			}
			seen[[2]uint64{a.seq, a.count}] = true
			if a.count > 1 && !seen[[2]uint64{a.seq, a.count - 1}] {
				t.Errorf("message %d has the count %d without the one before", a.seq, a.count)
			}
			if early := earliest(a).Sub(a.at); early > 0 {
				t.Errorf("message %d, count %d, came %v too early", a.seq, a.count, early)
			} else {
				worst = max(worst, -early)
			}
			if i > 0 && list[i-1].count == a.count && list[i-1].seq > a.seq {
				t.Errorf("message %d came after message %d, both with the count %d", a.seq, list[i-1].seq, a.count)
			}
		}
		for seq := uint64(1); seq <= messages; seq++ {
			for n := uint64(1); n <= uint64(counts); n++ {
				if !seen[[2]uint64{seq, n}] {
					t.Errorf("message %d never came with the count %d", seq, n)
				}
			}
		}
	}
	round := func(name string, f func(t *testing.T)) {
		worst = 0
		t.Run(name, func(t *testing.T) { f(t); t.Logf("%s: at most %v late", name, worst.Round(time.Millisecond)) })
	}

	round("ack_wait", func(t *testing.T) {
		const wait = 400 * time.Millisecond
		begin, list := run("W", `"ack_wait":400000000,"max_deliver":4`, `{"batch":200,"expires":25000000000}`, 4*messages, nil)
		check(t, list, 4, func(a arrival) time.Time { return begin.Add(time.Duration(a.count-1) * wait) })
	})
	round("backoff", func(t *testing.T) {
		sum := []time.Duration{0, 0, 200 * time.Millisecond, 800 * time.Millisecond, 1700 * time.Millisecond}
		begin, list := run("B", `"backoff":[200000000,600000000,900000000],"max_deliver":4`, `{"batch":200,"expires":25000000000}`, 4*messages, nil)
		check(t, list, 4, func(a arrival) time.Time { return begin.Add(sum[a.count]) })
	})
	round("nak with a delay", func(t *testing.T) {
		const delay = 300 * time.Millisecond
		sent := map[[2]uint64]time.Time{}
		begin, list := run("N", `"max_deliver":3`, `{"batch":200,"expires":25000000000}`, 3*messages, func(m *nats.Msg, a arrival) {
			sent[[2]uint64{a.seq, a.count}] = now()
			m.Respond([]byte(`-NAK {"delay":300000000}`))
		})
		check(t, list, 3, func(a arrival) time.Time {
			if a.count == 1 {
				return begin
			}
			return sent[[2]uint64{a.seq, a.count - 1}].Add(delay)
		})
	})
	round("in progress", func(t *testing.T) {
		const wait = 500 * time.Millisecond
		sent := map[uint64]time.Time{}
		begin, list := run("P", `"ack_wait":500000000,"max_deliver":2`, `{"batch":200,"expires":25000000000}`, 2*messages, func(m *nats.Msg, a arrival) {
			if a.count == 1 {
				sent[a.seq] = now()
				m.Respond([]byte("+WPI"))
			}
		})
		check(t, list, 2, func(a arrival) time.Time {
			if a.count == 1 {
				return begin
			}
			return begin.Add(wait) // an answer that came too late may not count
		})
	})
	round("expiry and heartbeats", func(t *testing.T) {
		begin, list := run("E", `"max_ack_pending":20`, `{"batch":21,"expires":1500000000,"idle_heartbeat":400000000}`, messages+4, nil)
		check(t, list, 1, func(arrival) time.Time { return begin })
		beats := 0
		for _, a := range list {
			switch a.head {
			case "100":
				beats++
				if early := begin.Add(time.Duration(beats) * 400 * time.Millisecond).Sub(a.at); early > 0 {
					t.Errorf("heartbeat %d came %v too early", beats, early)
				}
			case "408":
				if early := begin.Add(1500 * time.Millisecond).Sub(a.at); early > 0 {
					t.Errorf("the request expired %v too early", early)
				}
			}
		}
		if last := list[len(list)-1]; last.head != "408" {
			t.Errorf("the request did not end with a 408: %+v", last)
		}
	})
}
