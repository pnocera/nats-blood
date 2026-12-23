// Command bench measures a NATS server through nats.go.
//
//	go run ./cmd/bench -server PATH [-tls] [-time 1500ms] [-run "1:1 4096"]
//
// The clients run in this one process on the same machine as the server, and take most of the
// CPU. The figures compare two servers under the same load, they are not the maximum of either:
// see the note printed under the table.
package main

import (
	"crypto/tls"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/pki"
)

var (
	duration = flag.Duration("time", 1500*time.Millisecond, "how long each case publishes")
	secure   = flag.Bool("tls", false, "encrypt all connections")
	only     = flag.String("run", "", "regular expression on \"case payload\", such as \"1:1 4096\"")
)

var client []nats.Option // for every connection

func skipped(name string, size int) bool {
	return !regexp.MustCompile(*only).MatchString(fmt.Sprintf("%s %d", name, size))
}

func main() {
	log.SetFlags(0)
	path := flag.String("server", "", "server binary to start")
	flag.Parse()
	if *path == "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(*path); err != nil {
		log.Fatal(err)
	}
}

type shape struct {
	name       string
	pubs, subs int
}

func run(path string) error {
	began := time.Now()
	var args []string
	mode := "clear text"
	if *secure {
		dir, err := os.MkdirTemp("", "bench-pki-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		keys, err := pki.New(dir)
		if err != nil {
			return err
		}
		args = []string{"--tls", "--tlscert", keys.Cert("p256"), "--tlskey", keys.Key("p256")}
		client = append(client, nats.Secure(&tls.Config{RootCAs: keys.Pool, MinVersion: tls.VersionTLS13}))
		mode = "TLS 1.3"
	}
	s, err := natsd.Start(path, args...)
	if err != nil {
		return err
	}
	defer s.Stop()
	fmt.Printf("%s, %s   %s/%s, %d CPUs, %s, %v per case\n\n", filepath.Base(path), mode, runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version(), *duration)
	fmt.Printf("%-18s %8s %14s %14s %10s  %s\n", "case", "payload", "published/s", "delivered/s", "MB/s", "")
	for _, sh := range []shape{{"publish only", 1, 0}, {"1:1", 1, 1}, {"1:8 fan-out", 1, 8}, {"4:4", 4, 4}} {
		for _, size := range []int{16, 128, 4096} {
			if skipped(sh.name, size) {
				continue
			}
			r, err := throughput(s, sh, size)
			if err != nil {
				return fmt.Errorf("%s, %d B: %w\n%s", sh.name, size, err, s.Log())
			}
			fmt.Printf("%-18s %6d B %14s %14s %10.0f  %s\n", sh.name, size, group(r.pubRate), group(r.subRate), r.mb, r.note)
		}
	}
	fmt.Printf("\n%-18s %8s %14s %10s %10s %10s\n", "request/reply", "payload", "requests/s", "p50", "p99", "max")
	for _, callers := range []int{1, 16} {
		for _, size := range []int{16, 128, 4096} {
			if skipped(fmt.Sprintf("%d callers", callers), size) {
				continue
			}
			if err := latency(s, callers, size); err != nil {
				return fmt.Errorf("request/reply, %d callers, %d B: %w\n%s", callers, size, err, s.Log())
			}
		}
	}
	fmt.Printf("\nTook %.0f s. Clients share the %d CPUs with the server. Publishers batch many messages per\n"+
		"write; each subscriber handles its messages in one goroutine. Small-payload rates are often\n"+
		"limited by these clients. A publisher waits when a subscriber is 32 MiB behind.\n", time.Since(began).Seconds(), runtime.NumCPU())
	return nil
}

type result struct {
	pubRate, subRate, mb float64
	note                 string
}

// throughput publishes for a while, then waits for the last delivery. Rates cover the whole time.
func throughput(s *natsd.Server, sh shape, size int) (result, error) {
	var dropped atomic.Int64
	connect := func() (*nats.Conn, error) {
		return nats.Connect(s.URL(), append(slices.Clone(client), nats.NoReconnect(),
			nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) { dropped.Add(1) }),
			nats.DisconnectErrHandler(func(_ *nats.Conn, err error) {
				if err != nil {
					dropped.Add(1)
				}
			}))...)
	}
	received := make([]atomic.Int64, sh.subs)
	var conns []*nats.Conn
	defer func() {
		for _, nc := range conns {
			nc.Close()
		}
	}()
	for i := range sh.subs {
		nc, err := connect()
		if err != nil {
			return result{}, err
		}
		conns = append(conns, nc)
		sub, err := nc.Subscribe("bench", func(*nats.Msg) { received[i].Add(1) })
		if err != nil {
			return result{}, err
		}
		sub.SetPendingLimits(-1, -1)
		if err := nc.Flush(); err != nil {
			return result{}, err
		}
	}
	slowest := func() int64 {
		low := received[0].Load()
		for i := range received {
			low = min(low, received[i].Load())
		}
		return low
	}

	var sent, waits atomic.Int64
	var firstErr atomic.Pointer[error]
	window := int64(32<<20) / int64(size+32)
	begin := time.Now()
	end := begin.Add(*duration)
	var wg sync.WaitGroup
	for range sh.pubs {
		nc, err := connect()
		if err != nil {
			return result{}, err
		}
		conns = append(conns, nc)
		wg.Go(func() {
			body := make([]byte, size)
			for time.Now().Before(end) {
				for range 100 {
					if err := nc.Publish("bench", body); err != nil {
						firstErr.CompareAndSwap(nil, &err)
						return
					}
				}
				total := sent.Add(100)
				if sh.subs == 0 {
					continue
				}
				for stalled := false; total-slowest() > window && dropped.Load() == 0; time.Sleep(200 * time.Microsecond) {
					if !stalled {
						stalled = true
						waits.Add(1)
						nc.Flush()
					}
				}
			}
			if err := nc.FlushTimeout(20 * time.Second); err != nil {
				firstErr.CompareAndSwap(nil, &err)
			}
		})
	}
	wg.Wait()
	published := time.Since(begin)
	if e := firstErr.Load(); e != nil {
		return result{}, *e
	}
	if sh.subs > 0 {
		for limit := time.Now().Add(20 * time.Second); slowest() < sent.Load() && dropped.Load() == 0; time.Sleep(200 * time.Microsecond) {
			if time.Now().After(limit) {
				return result{}, fmt.Errorf("a subscriber has %d messages of %d", slowest(), sent.Load())
			}
		}
	}
	elapsed := time.Since(begin)
	var got int64
	for i := range received {
		got += received[i].Load()
	}
	r := result{pubRate: float64(sent.Load()) / published.Seconds(), subRate: float64(got) / elapsed.Seconds()}
	r.mb = (r.pubRate + r.subRate) * float64(size) / 1e6
	var notes []string
	if n := waits.Load(); n > 0 {
		notes = append(notes, fmt.Sprintf("publishers waited %d times", n))
	}
	if n := dropped.Load(); n > 0 {
		notes = append(notes, fmt.Sprintf("%d CLIENTS DROPPED, figures not valid", n))
	}
	r.note = strings.Join(notes, ", ")
	return r, nil
}

func latency(s *natsd.Server, callers, size int) error {
	svc, err := nats.Connect(s.URL(), client...)
	if err != nil {
		return err
	}
	defer svc.Close()
	if _, err := svc.Subscribe("svc", func(m *nats.Msg) { m.Respond(m.Data) }); err != nil {
		return err
	}
	if err := svc.Flush(); err != nil {
		return err
	}
	all := make([][]time.Duration, callers)
	errs := make([]error, callers)
	begin := time.Now()
	end := begin.Add(*duration)
	var wg sync.WaitGroup
	for i := range callers {
		nc, err := nats.Connect(s.URL(), client...)
		if err != nil {
			return err
		}
		defer nc.Close()
		wg.Go(func() {
			body := make([]byte, size)
			for time.Now().Before(end) {
				t := now()
				if _, err := nc.Request("svc", body, 5*time.Second); err != nil {
					errs[i] = err
					return
				}
				all[i] = append(all[i], now()-t)
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(begin)
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	times := slices.Concat(all...)
	slices.Sort(times)
	at := func(q float64) time.Duration {
		return times[int(q*float64(len(times)-1))].Round(time.Microsecond)
	}
	fmt.Printf("%-18s %6d B %14s %10v %10v %10v\n", fmt.Sprintf("%d callers", callers), size, group(float64(len(times))/elapsed.Seconds()), at(0.5), at(0.99), at(1))
	return nil
}

func group(f float64) string {
	if f == 0 {
		return "-"
	}
	s := fmt.Sprintf("%.0f", f)
	for i := len(s) - 3; i > 0; i -= 3 {
		s = s[:i] + " " + s[i:]
	}
	return s
}
