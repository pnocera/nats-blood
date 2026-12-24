// Package conformance checks NATS server binaries from outside.
//
//	go test ./... -go PATH -blood PATH
//
// The Go server is the oracle of the wire scenarios: nothing they expect is written down here.
// With -go alone the suite runs the Go server against itself.
package conformance

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/wire"
)

var (
	goPath    = flag.String("go", os.Getenv("NATS_GO"), "path of the Go nats-server (or NATS_GO)")
	withJS    = flag.Bool("with-js", false, "switch JetStream on in the tests that do not care")
	bloodPath = flag.String("blood", os.Getenv("NATS_BLOOD"), "path of the server under test (or NATS_BLOOD)")
)

const (
	quiet = 40 * time.Millisecond // the silence that ends a step without PING
)

func TestMain(m *testing.M) {
	flag.Parse()
	if *goPath == "" {
		fmt.Fprintln(os.Stderr, "the Go server is needed: -go PATH or NATS_GO")
		os.Exit(2)
	}
	for name, value := range environment {
		os.Setenv(name, value)
	}
	code := m.Run()
	printAccepted()
	printUnheard()
	for _, s := range natsd.Ill() {
		fmt.Println(s)
		code = max(code, 1)
	}
	if certsDir != "" {
		os.RemoveAll(certsDir)
	}
	os.Exit(code)
}

// pair is a reference server and the server compared with it, the same one with -go alone.
type pair struct{ ref, got *natsd.Server }

// clear starts a reference without TLS.
func (p *pair) clear(t *testing.T) *natsd.Server { return start(t, *goPath) }

// servers lists each process once: with -go alone the reference plays both parts.
func (p *pair) servers() []*natsd.Server {
	if p.got == p.ref {
		return []*natsd.Server{p.ref}
	}
	return []*natsd.Server{p.ref, p.got}
}

// atOnce runs one subtest for each item, all together. With t.Parallel this test would give up its turn
// while its servers keep their ports, and enough of those would leave no port to anybody.
func atOnce[T any](t *testing.T, items []T, name func(T) string, test func(*testing.T, T)) {
	var wg sync.WaitGroup
	for _, item := range items {
		wg.Go(func() { t.Run(name(item), func(t *testing.T) { test(t, item) }) })
	}
	wg.Wait()
}

func gotName() string {
	if *bloodPath == "" {
		return "go, second run"
	}
	return "blood"
}

func startPair(t *testing.T, args ...string) *pair {
	t.Helper()
	p := &pair{ref: start(t, *goPath, args...)}
	p.got = p.ref
	if *bloodPath != "" {
		p.got = start(t, *bloodPath, args...)
	}
	return p
}

// start runs a server until the end of the test.
func start(t *testing.T, path string, args ...string) *natsd.Server {
	t.Helper()
	if *withJS && !settled(args) {
		args = append(slices.Clone(args), "-js", "-sd", t.TempDir())
	}
	s, err := natsd.Start(path, args...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := s.Stop(); err != nil {
			t.Error(err)
		}
	})
	return s
}

// settled is true for arguments that say something about JetStream, or that exclude it: the Go server
// has no JetStream without its system account.
func settled(args []string) bool {
	for i, a := range args {
		if a == "-js" || a == "-sd" {
			return true
		}
		if a == "-c" && i+1 < len(args) {
			if text, err := os.ReadFile(args[i+1]); err == nil && (strings.Contains(string(text), "jetstream") || strings.Contains(string(text), "no_system_account")) {
				return true
			}
		}
	}
	return false
}

// configFile writes a configuration in a temporary folder and returns its path.
func configFile(t *testing.T, text string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "server.conf")
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// eachServer runs a test against every binary given, each with its own process.
func eachServer(t *testing.T, test func(t *testing.T, s *natsd.Server), args ...string) {
	t.Parallel()
	for _, b := range []struct{ name, path string }{{"go", *goPath}, {"blood", *bloodPath}} {
		if b.path == "" {
			continue
		}
		t.Run(b.name, func(t *testing.T) {
			t.Parallel()
			s := start(t, b.path, args...)
			t.Cleanup(func() {
				if s.Dead() {
					t.Errorf("the server exited:\n%s", s.Log())
				}
			})
			test(t, s)
		})
	}
}

// group is a list of scenarios for servers started with the same arguments and configuration.
type group struct {
	name   string
	config string
	args   []string
	goOnly bool // the Blood server does not start with this configuration, on purpose
	list
}

// shard is the number of scenarios one pair of servers plays. Shards run in parallel, a pair plays
// one scenario at a time.
const shard = 40

func TestWire(t *testing.T) {
	names := map[string]bool{}
	for _, g := range groups() {
		for _, sc := range g.all {
			if names[sc.Name] {
				t.Fatalf("two scenarios are named %q", sc.Name)
			}
			names[sc.Name] = true
		}
		for i := 0; i < len(g.all); i += shard {
			t.Run(fmt.Sprintf("%s %d", g.name, i/shard+1), func(t *testing.T) {
				t.Parallel()
				playAll(t, g, g.all[i:min(i+shard, len(g.all))], compare)
			})
		}
	}
	for name := range intended {
		if !names[name] {
			t.Errorf("the intended difference %q names no scenario", name)
		}
	}
	t.Logf("%d scenarios, %d of them with an intended difference", len(names), len(intended))
}

// TestWireWithJetStream plays one in ten of the scenarios on servers with JetStream.
func TestWireWithJetStream(t *testing.T) {
	for _, g := range groups() {
		var all []*wire.Scenario
		for i := 3; i < len(g.all); i += 10 {
			all = append(all, g.all[i])
		}
		for i := 0; i < len(all); i += shard {
			t.Run(fmt.Sprintf("%s %d", g.name, i/shard+1), func(t *testing.T) {
				t.Parallel()
				some := *g
				some.args = append(slices.Clone(g.args), "-js", "-sd", t.TempDir())
				playAll(t, &some, all[i:min(i+shard, len(all))], compare)
			})
		}
	}
}

func playAll(t *testing.T, g *group, all []*wire.Scenario, compare func(*testing.T, *pair, *wire.Scenario)) {
	var p *pair
	for _, sc := range all {
		t.Run(sc.Name, func(sub *testing.T) {
			if p == nil { // not before a scenario passes the -run filter
				args := g.args
				if g.config != "" {
					args = append([]string{"-c", configFile(t, g.config)}, args...)
				}
				if g.goOnly {
					s := start(t, *goPath, args...)
					p = &pair{s, s}
				} else {
					p = startPair(t, args...)
				}
			}
			compare(sub, p, sc)
			if p.got.Dead() {
				sub.Errorf("the server exited during this scenario:\n%s", p.got.Log())
				if err := p.got.Restart(); err != nil {
					sub.Fatal(err)
				}
			}
		})
	}
}

func compare(t *testing.T, p *pair, sc *wire.Scenario) {
	compareOver(t, p, sc, false, func(s *natsd.Server) wire.Dial { return wire.Clear(s.Addr()) })
}

func compareOver(t *testing.T, p *pair, sc *wire.Scenario, secure bool, dial func(*natsd.Server) wire.Dial) {
	play := func(s *natsd.Server, quiet time.Duration, want *wire.Transcript) *wire.Transcript {
		tr, err := wire.Run(dial(s), sc, quiet, want)
		if err != nil {
			t.Fatalf("%s: %v\n%s", s.Path, err, s.Log())
		}
		return tr
	}
	ref := play(p.ref, quiet, nil)
	if diff := intended[sc.Name]; diff != nil && p.got != p.ref {
		want := diff.transcript()
		got := play(p.got, quiet, want)
		switch {
		case secure && got.Equal(ref):
			t.Logf("the reference answers like this too when the bytes come in pieces")
		case !got.Equal(want):
			t.Errorf("the answer is not the one recorded in intended_test.go\n%s", wire.SideBySide(sc, "recorded", gotName(), want, got))
		case got.Equal(ref):
			t.Error("the reference answers like this too, remove the entry from intended_test.go")
		default:
			t.Logf("intended difference: %s\n%s", diff.reason, wire.SideBySide(sc, "go", gotName(), ref, got))
		}
		return
	}
	got := play(p.got, quiet, ref)
	alone := p.got == p.ref
	for range 5 { // only the Go server is asked again: see last_words_test.go
		byGo, byGot, ok := wire.Lost(ref, got)
		mute := runtime.GOOS == "windows" && !alone && ref.Wordless() // perhaps both lost them
		if !ok || len(byGo) == 0 && !mute && (len(byGot) == 0 || !alone) {
			break
		}
		if len(byGo)+len(byGot) > 0 {
			t.Logf("the last words of the Go server got lost:\n%s", wire.SideBySide(sc, "go", gotName(), ref, got))
		}
		ref = play(p.ref, quiet, nil)
		if alone {
			got = play(p.got, quiet, ref)
		}
	}
	if why := intendedCut[sc.Name]; secure && why != "" && !got.Equal(ref) {
		clear, err := wire.Run(wire.Clear(p.clear(t).Addr()), sc, quiet, nil)
		must(t, err)
		if got.Equal(clear) {
			t.Logf("intended difference: %s\n%s", why, wire.SideBySide(sc, "go", gotName(), ref, got))
			return
		}
	}
	if secure && !got.Equal(ref) && got.Equal(ref.Once(twice)) {
		t.Logf("intended difference: %s\n%s", whyTwice, wire.SideBySide(sc, "go", gotName(), ref, got))
		return
	}
	if byGo, byGot, ok := wire.Lost(ref, got); ok && len(byGo)+len(byGot) > 0 {
		if len(byGot) > 0 && !alone || !neverHeard(t, append(byGo, byGot...)) {
			t.Errorf("last words got lost\n%s", wire.SideBySide(sc, "go", gotName(), ref, got))
		}
		return
	}
	if !got.Equal(ref) {
		// On a busy machine the reference may have been slower than `quiet`. Listen to it again
		// for longer: only a changed reference gives the other server a second try.
		if again := play(p.ref, 25*quiet, nil); !again.Equal(ref) {
			t.Logf("the reference gave two answers, using the second:\n%s",
				wire.SideBySide(sc, "go, first run", "go, slow run", ref, again))
			ref = again
			got = play(p.got, 25*quiet, ref)
		}
	}
	if !got.Equal(ref) {
		t.Errorf("\n%s", wire.SideBySide(sc, "go", gotName(), ref, got))
	} else if testing.Verbose() {
		t.Logf("\n%s", wire.SideBySide(sc, "go", gotName(), ref, got))
	}
}
