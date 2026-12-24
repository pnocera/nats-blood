package conformance

import (
	"flag"
	"fmt"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/wire"
)

var allOfJS = flag.Bool("js-all", false, "play the JetStream scenarios with file and memory storage, and the long cases")

// js is a step of a JetStream scenario. In every text "§" is the name of the scenario's stream and the
// start of its subjects, and {F} its storage.
type js struct {
	conn    string // "a" when empty
	subject string // publish to it, with a reply subject unless cast is set
	head    string // header lines, each ending with \r\n
	body    string
	raw     string // sent before anything else
	cast    bool
	want    int
	wait    time.Duration
	timed   bool
	status  bool
	restart bool
}

// api sends a request to the JetStream API and waits for its answer.
func api(call, body string) js { return js{subject: "$JS.API." + call, body: body, want: 1} }

// put publishes to the stream and waits for the PubAck.
func put(subject, body string, head ...string) js {
	return js{subject: subject, body: body, head: lines(head), want: 1}
}

// cast publishes without a reply subject.
func cast(subject, body string, head ...string) js {
	return js{subject: subject, body: body, head: lines(head), cast: true}
}

func lines(head []string) string {
	if len(head) == 0 {
		return ""
	}
	return strings.Join(head, "\r\n") + "\r\n"
}

// say sends protocol lines on a connection and waits for messages.
func say(conn, text string, want int) js { return js{conn: conn, raw: text, want: want} }

// on listens on a connection for more messages.
func on(conn string, want int) js { return js{conn: conn, want: want} }

// silence listens for d, and shows whatever comes.
func silence(conn string, d time.Duration) js { return js{conn: conn, want: wire.Silent, wait: d} }

func (s js) by(conn string) js         { s.conn = conn; return s }
func (s js) gets(n int) js             { s.want = n; return s }
func (s js) during(d time.Duration) js { s.wait = d; return s }
func (s js) onTime() js                { s.timed = true; return s }
func pause(d time.Duration) js         { return js{want: 0, wait: d} }
func stream(more string) js            { return api("STREAM.CREATE.§", streamConfig(more)) }
func streamConfig(more string) string {
	return `{"name":"§","subjects":["§.>"],"storage":"{F}"` + comma(more) + `}`
}

func comma(more string) string {
	if more == "" {
		return ""
	}
	return "," + more
}

// consumer creates a durable one called C.
func consumer(config string) js {
	return api("CONSUMER.CREATE.§.C", `{"stream_name":"§","config":{"durable_name":"C"`+comma(config)+`}}`)
}

func info() js  { return api("STREAM.INFO.§", "") }
func cinfo() js { return api("CONSUMER.INFO.§.C", "") }

// fill stores n messages in §.1, §.2, §.3, §.1 and so on.
func fill3(n int) js {
	s := js{want: n}
	for i := range n {
		body := fmt.Sprintf("m%d", i+1)
		s.raw += fmt.Sprintf("PUB §.%d {r}.%d %d\r\n%s\r\n", i%3+1, i+1, len(body), body)
	}
	return s
}

type jsList struct {
	file, memory string
	all          []*wire.JSScenario
	prefix       string
	timing       bool // a scenario may fail because an answer came late
}

func (l *jsList) add(name string, steps ...js) {
	storage := "file"
	if l.memory != "" && (l.file == "" || len(l.all)%2 == 1) {
		storage = "memory"
	}
	id := fmt.Sprintf("%s%04d", l.prefix, len(l.all))
	sc := &wire.JSScenario{Name: name, ID: id}
	fix := strings.NewReplacer("§", id, "{F}", storage)
	for i, s := range steps {
		if s.conn == "" {
			s.conn = "a"
		}
		reply := fmt.Sprintf("_I.%s.%s.%d", id, s.conn, i+1)
		data := strings.ReplaceAll(fix.Replace(s.raw), "{r}", reply)
		if s.subject != "" {
			subject, body := fix.Replace(s.subject), fix.Replace(s.body)
			if !s.cast {
				subject += " " + reply
			}
			if s.head != "" {
				data += hpub(subject, "NATS/1.0\r\n"+fix.Replace(s.head)+"\r\n", body)
			} else {
				data += pub(subject, body)
			}
		}
		sc.Steps = append(sc.Steps, wire.JSStep{Conn: s.conn, Data: data, Want: s.want, Wait: s.wait, Timed: s.timed, Status: s.status, Restart: s.restart})
	}
	l.all = append(l.all, sc)
}

// startJS runs a server with JetStream on its own store. `more` is configuration besides that; one that
// has a jetstream block uses DIR for the store.
func startJS(t *testing.T, path, more string) *natsd.Server {
	dir := filepath.ToSlash(t.TempDir())
	if strings.Contains(more, "jetstream") {
		return start(t, path, "-c", configFile(t, "server_name: one\n"+strings.ReplaceAll(more, "DIR", dir)))
	}
	return start(t, path, "-js", "-sd", dir, "-c", configFile(t, "server_name: one\n"+more))
}

func startJSPair(t *testing.T, more string) *pair {
	p := &pair{ref: startJS(t, *goPath, more)}
	p.got = startJS(t, or(*bloodPath, *goPath), more)
	return p
}

func or(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func jsServer(s *natsd.Server, id string) wire.JSServer {
	return wire.JSServer{
		Addr: s.Addr(),
		Hello: func(conn string) string {
			opts := noResp
			if name, ok := strings.CutPrefix(conn, "as-"); ok {
				opts = user(name, "p") + `,"headers":true,"no_responders":true`
			}
			return connect(opts) + fmt.Sprintf("SUB _I.%s.%s.> 1\r\n", id, conn)
		},
		Restart: func() error { return s.Bounce() },
	}
}

// playJS plays scenarios on one pair of servers, many at once: most of their time is waiting.
func playJS(t *testing.T, l *jsList, config string, together int) {
	t.Parallel()
	names := map[string]bool{}
	for _, sc := range l.all {
		if names[sc.Name] {
			t.Fatalf("two scenarios are named %q", sc.Name)
		}
		names[sc.Name] = true
	}
	var p *pair
	var mu sync.Mutex
	broken := false
	servers := func() *pair { // not before a scenario passes the -run filter
		mu.Lock()
		defer mu.Unlock()
		if broken {
			return nil
		}
		if p == nil {
			broken = true // unless this returns
			p = startJSPair(t, config)
			broken = false
		}
		if p.got.Dead() {
			t.Errorf("the server exited:\n%s", p.got.Log())
			must(t, p.got.Restart())
		}
		return p
	}
	all := l.all
	if !*allOfJS && len(all) > 60 { // the default run takes one in three
		all = nil
		for i := 0; i < len(l.all); i += 3 {
			all = append(all, l.all[i])
		}
	}
	turns := make(chan struct{}, together)
	atOnce(t, all, func(sc *wire.JSScenario) string { return sc.Name }, func(t *testing.T, sc *wire.JSScenario) {
		turns <- struct{}{}
		defer func() { <-turns }()
		p := servers()
		if p == nil {
			t.Skip("a server did not start")
		}
		alone.RLock()
		late := compareJS(t, p, sc, l.timing)
		alone.RUnlock()
		if late {
			alone.Lock()
			defer alone.Unlock()
			compareJS(t, p, sc, false)
		}
	})
}

// alone is locked for a scenario that is played while no other one is.
var alone sync.RWMutex

// repeats counts the deliveries in a transcript that came more than once with the same count.
func repeats(tr *wire.JSTranscript) int {
	seen, n := map[string]bool{}, 0
	for _, l := range slices.Concat(tr.Lines...) {
		if m := ackOf.FindString(l); m != "" {
			if seen[m] {
				n++
			}
			seen[m] = true
		}
	}
	return n
}

var ackOf = regexp.MustCompile(`\$JS\.ACK\.\S+\.\d+\.\d+\.\d+\.<now>`)

// compareJS answers true, instead of an error, when `timing` and lateness may explain the difference.
func compareJS(t *testing.T, p *pair, sc *wire.JSScenario, timing bool) bool {
	clean := func(s *natsd.Server) {
		wire.RunJS(jsServer(s, sc.ID), &wire.JSScenario{ID: sc.ID, Steps: []wire.JSStep{
			{Conn: "z", Want: 1, Data: fmt.Sprintf("PUB $JS.API.STREAM.DELETE.%s _I.%s.z.1 0\r\n\r\n", sc.ID, sc.ID)}}}, 0, nil)
	}
	play := func(s *natsd.Server, quiet time.Duration, ref *wire.JSTranscript) *wire.JSTranscript {
		tr, err := wire.RunJS(jsServer(s, sc.ID), sc, quiet, ref)
		if err != nil {
			t.Fatalf("%s: %v\n%s", s.Path, err, s.Log())
		}
		clean(s)
		return tr
	}
	ref := play(p.ref, 2*quiet, nil)
	got := play(p.got, 2*quiet, ref)
	want := func() *wire.JSTranscript { // Go's answers, but for the intended differences
		if p.got.Path != p.ref.Path && !got.Equal(ref, sc) {
			if w := accept(t, sc, ref, got, func(sc *wire.JSScenario) *wire.JSTranscript {
				tr, err := wire.RunJS(jsServer(p.ref, sc.ID), sc, 2*quiet, got)
				must(t, err)
				clean(p.ref)
				return tr
			}); w != nil {
				return w
			}
		}
		return ref
	}
	for try := 0; ; try++ {
		if w := want(); try == 3 || got.Equal(w, sc) {
			ref = w
			break
		}
		// A busy machine is late: the other server gets a second try only when the reference
		// contradicts itself.
		again := play(p.ref, 10*quiet, nil)
		if again.Equal(ref, sc) {
			ref = want()
			break
		}
		t.Logf("the reference gave two answers:\n%s", ref.Diff(again, sc, false))
		ref = again
		got = play(p.got, 10*quiet, ref)
	}
	if !got.Equal(ref, sc) {
		if timing && repeats(got) <= repeats(ref) {
			t.Logf("played again alone, for this may be lateness: - go, + %s\n%s", gotName(), ref.Diff(got, sc, false))
			return true
		}
		t.Errorf("- go, + %s\n%s", gotName(), ref.Diff(got, sc, false))
	} else if testing.Verbose() {
		t.Logf("\n%s", ref.Diff(got, sc, true))
	}
	return false
}
