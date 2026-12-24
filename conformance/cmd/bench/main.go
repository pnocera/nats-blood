// Command bench compares NATS servers through nats.go.
//
//	go run ./cmd/bench -server Go=PATH -server Blood=PATH [-rounds 5] [-markdown] [-tls]
//	    [-config FILE [-user NAME:PASSWORD]] [-js [-sync-always]] [-time 700ms] [-run "1:1 4 KiB"]
//
// The first server is the one the others are compared with. The clients run in this one process on the
// same machine as the servers, and take most of the CPU. The figures compare servers under the same
// load, they are not the maximum of any.
package main

import (
	"crypto/tls"
	"errors"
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
	rounds   = flag.Int("rounds", 1, "how many times to measure each case, on one server after the other")
	markdown = flag.Bool("markdown", false, "print the tables of PERFORMANCE.md")
	secure   = flag.Bool("tls", false, "encrypt all connections, with a P-256 certificate made for the occasion")
	config   = flag.String("config", "", "configuration file for all servers, without a port or a tls block")
	user     = flag.String("user", "", "NAME:PASSWORD of the clients, for a configuration that asks for one")
	only     = flag.String("run", "", "regular expression on \"case payload\", such as \"1:1 4 KiB\"")

	stored = flag.Bool("js", false, "measure JetStream instead, each server with a store in a temporary folder")
	always = flag.Bool("sync-always", false, "with -js: bring every message to the disk before its acknowledgement")
)

// server is one column of the tables.
type server struct {
	name, path string
	*natsd.Server
}

type servers []*server

func (l *servers) String() string { return "" }

func (l *servers) Set(v string) error {
	name, path, ok := strings.Cut(v, "=")
	if !ok {
		name, path = strings.TrimSuffix(filepath.Base(v), ".exe"), v
	}
	if name == "" || path == "" {
		return errors.New("expected PATH or NAME=PATH")
	}
	for _, s := range *l {
		if s.name == name {
			return fmt.Errorf("two servers are named %s, use NAME=PATH", name)
		}
	}
	*l = append(*l, &server{name: name, path: path})
	return nil
}

func main() {
	log.SetFlags(0)
	var list servers
	flag.Var(&list, "server", "`[NAME=]PATH` of a server to start, may be repeated")
	flag.Parse()
	if len(list) == 0 || *rounds < 1 || flag.NArg() > 0 || *always && !*stored || *stored && *config != "" {
		flag.Usage()
		os.Exit(2)
	}
	if err := run(list); err != nil {
		log.Fatal(err)
	}
}

var client []nats.Option // for every connection

func run(list servers) error {
	pattern, err := regexp.Compile(*only)
	if err != nil {
		return err
	}
	var cases []*benchCase
	all := allCases()
	if *stored {
		all = storedCases()
	}
	for _, c := range all {
		if pattern.MatchString(c.name + " " + c.payload()) {
			cases = append(cases, c)
		}
	}
	if len(cases) == 0 {
		return errors.New("no case matches -run")
	}
	var args []string
	mode := "clear text"
	if *config != "" {
		args = append(args, "-c", *config)
		mode += ", " + filepath.Base(*config)
	}
	if *user != "" {
		name, password, _ := strings.Cut(*user, ":")
		client = append(client, nats.UserInfo(name, password))
	}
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
		args = append(args, "--tls", "--tlscert", keys.Cert("p256"), "--tlskey", keys.Key("p256"))
		client = append(client, nats.Secure(&tls.Config{RootCAs: keys.Pool, MinVersion: tls.VersionTLS13}))
		mode = strings.Replace(mode, "clear text", "TLS 1.3", 1)
	}
	if *stored {
		mode += ", JetStream"
		if *always {
			mode += " with sync_interval: always"
		}
	}
	for _, s := range list {
		args := args
		if *stored {
			dir, err := os.MkdirTemp("", "bench-store-")
			if err != nil {
				return err
			}
			defer os.RemoveAll(dir)
			file, err := storeConfig(dir)
			if err != nil {
				return err
			}
			args = append(slices.Clone(args), "-c", file)
		}
		if s.Server, err = natsd.Start(s.path, args...); err != nil {
			return err
		}
		defer func() {
			if err := s.Stop(); err != nil {
				log.Print(err)
			}
		}()
	}
	for round := range *rounds {
		for _, c := range cases {
			order := slices.Clone(list)
			if round%2 == 1 { // nobody always goes first
				slices.Reverse(order)
			}
			for _, s := range order {
				log.Printf("round %d of %d: %s, %s, %s", round+1, *rounds, c.name, c.payload(), s.name)
				if err := c.measure(s); err != nil {
					return fmt.Errorf("%s, %s, %s: %w\n%s", s.name, c.name, c.payload(), err, s.Log())
				}
			}
		}
	}
	fmt.Printf("%s/%s, %d CPUs, clients built with %s, %s, %s of %v for each case.\n",
		runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), runtime.Version(), mode, plural(*rounds, "round"), *duration)
	print(os.Stdout, list, cases)
	return nil
}

func plural(n int, what string) string {
	if n == 1 {
		return "1 " + what
	}
	return fmt.Sprintf("%d %ss", n, what)
}

type benchCase struct {
	name string
	shape
	callers int // of requests, 0 for a throughput case
	store   *storedCase
	size    int
	samples map[string]map[string][]float64 // metric, server name
	notes   []string
}

// The metrics. Rates are in thousands of messages, or requests, per second, and delays in microseconds.
const (
	rate     = "rate"
	requests = "requests"
	p50      = "p50"
	p99      = "p99"
	longest  = "max"
)

type shape struct{ pubs, subs int }

func allCases() (all []*benchCase) {
	for _, sh := range []struct {
		name string
		shape
	}{{"Publish only", shape{1, 0}}, {"1:1", shape{1, 1}}, {"1:8", shape{1, 8}}, {"4:4", shape{4, 4}}} {
		for _, size := range []int{16, 128, 4096} {
			all = append(all, &benchCase{name: sh.name, shape: sh.shape, size: size})
		}
	}
	for _, callers := range []int{1, 16} {
		for _, size := range []int{16, 128, 4096} {
			all = append(all, &benchCase{name: plural(callers, "caller"), callers: callers, size: size})
		}
	}
	return all
}

func (c *benchCase) payload() string {
	if c.size >= 1024 {
		return fmt.Sprintf("%d KiB", c.size/1024)
	}
	return fmt.Sprintf("%d B", c.size)
}

func (c *benchCase) measure(s *server) error {
	add := func(metric string, v float64) {
		if c.samples == nil {
			c.samples = map[string]map[string][]float64{}
		}
		if c.samples[metric] == nil {
			c.samples[metric] = map[string][]float64{}
		}
		c.samples[metric][s.name] = append(c.samples[metric][s.name], v)
	}
	if c.store != nil && c.callers == 0 {
		persec, err := c.store.stream(s.Server, c.size)
		if err != nil {
			return err
		}
		add(c.store.metric, persec/1000)
		return nil
	}
	if c.callers > 0 {
		measure := latency
		if c.store != nil {
			measure = c.store.publish
		}
		persec, times, err := measure(s.Server, c.callers, c.size)
		if err != nil {
			return err
		}
		add(requests, persec)
		for metric, q := range map[string]float64{p50: 0.5, p99: 0.99, longest: 1} {
			add(metric, float64(times[int(q*float64(len(times)-1))].Microseconds()))
		}
		return nil
	}
	r, err := throughput(s.Server, c.shape, c.size)
	if err != nil {
		return err
	}
	v := r.subRate
	if c.subs == 0 {
		v = r.pubRate
	}
	add(rate, v/1000)
	if r.note != "" {
		c.notes = append(c.notes, s.name+": "+r.note)
	}
	return nil
}

type result struct {
	pubRate, subRate float64
	note             string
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

// latency has callers send one request after the other. It gives the requests per second and all the
// delays, sorted.
func latency(s *natsd.Server, callers, size int) (float64, []time.Duration, error) {
	body := make([]byte, size)
	svc, err := nats.Connect(s.URL(), client...)
	if err != nil {
		return 0, nil, err
	}
	defer svc.Close()
	if _, err := svc.Subscribe("svc", func(m *nats.Msg) { m.Respond(m.Data) }); err != nil {
		return 0, nil, err
	}
	if err := svc.Flush(); err != nil {
		return 0, nil, err
	}
	return repeat(s, callers, func(nc *nats.Conn) error {
		_, err := nc.Request("svc", body, 5*time.Second)
		return err
	})
}

// repeat has callers, each on its connection, call one time after the other.
func repeat(s *natsd.Server, callers int, call func(*nats.Conn) error) (float64, []time.Duration, error) {
	all := make([][]time.Duration, callers)
	errs := make([]error, callers)
	begin := time.Now()
	end := begin.Add(*duration)
	var wg sync.WaitGroup
	for i := range callers {
		nc, err := nats.Connect(s.URL(), client...)
		if err != nil {
			return 0, nil, err
		}
		defer nc.Close()
		wg.Go(func() {
			for time.Now().Before(end) {
				t := now()
				if err := call(nc); err != nil {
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
			return 0, nil, err
		}
	}
	times := slices.Concat(all...)
	slices.Sort(times)
	if len(times) == 0 {
		return 0, nil, errors.New("no request was answered")
	}
	return float64(len(times)) / elapsed.Seconds(), times, nil
}
