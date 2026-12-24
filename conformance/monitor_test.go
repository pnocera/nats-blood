package conformance

import (
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
)

// credentials are all the secrets the monitoring test uses. None may show up anywhere.
var credentials = []string{"conf-pass-ann", "conf-pass-bob", "conf-wrong-pass", "conf-wrong-token", "conf-unused-pass", "conf-good-token"}

const monitored = `
max_connections: 50
max_subscriptions: 40
ping_interval: "50s"
ping_max: 4
max_control_line: 2k
max_payload: 512kb
max_pending: 32mb
debug: true
trace: true
authorization {
  timeout: 3
  users: [
    {user: ann, password: "conf-pass-ann"}
    {user: bob, password: "conf-pass-bob", permissions: {publish: "in.>", subscribe: "out.>"}}
    {user: eve, password: "conf-unused-pass"}
    {nkey: %s}
  ]
}
`

type site struct {
	*natsd.Server
	http  string
	names map[float64]string // cid -> name of the client
}

// monitor starts a server with its monitoring port, on loopback.
func monitor(t *testing.T, path, config string) *site {
	t.Helper()
	if path == *goPath {
		// The system account of the Go server has its own subscriptions, which would be counted.
		config += "\nno_system_account: true\n"
	}
	port, free, err := natsd.Port()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(free)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	if *withJS { // the pages would show it, and the Go server has none without a system account
		config += "\njetstream: false\n"
	}
	s := &site{Server: start(t, path, "-c", configFile(t, fmt.Sprintf("http: %q\n%s", addr, config))), http: "http://" + addr}
	return s
}

type answer struct {
	status int
	kind   string
	body   string
}

func (s *site) fetch(t *testing.T, method, path string) answer {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, s.http+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	// The first /varz of the Go server on a busy Windows waits for the performance counters.
	c := http.Client{Timeout: 40 * time.Second}
	res, err := c.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	return answer{res.StatusCode, res.Header.Get("Content-Type"), string(body)}
}

func (s *site) object(t *testing.T, path string) map[string]any {
	t.Helper()
	a := s.fetch(t, "GET", path)
	var m map[string]any
	if err := json.Unmarshal([]byte(a.body), &m); err != nil || a.status != 200 {
		t.Fatalf("%s: status %d, %v\n%s", path, a.status, err, a.body)
	}
	return m
}

// load connects the same clients in the same order and makes them talk.
func (s *site) load(t *testing.T) {
	t.Helper()
	open := func(fields func(nonce string) string, lines string) *raw {
		time.Sleep(50 * time.Millisecond) // no two clients of one age: the clock of Windows has coarse ticks
		c := dialRaw(t, s.Server)
		_, info := parseInfo(t, c.line(t))
		nonce, _ := info["nonce"].(string)
		fmt.Fprint(c, connect(quietOpts+fields(nonce))+lines+ping)
		return c
	}
	settle := func(c *raw) {
		for {
			if l := c.line(t); l == "PONG\r\n" {
				return
			} else if strings.HasPrefix(l, "-ERR") {
				t.Logf("%q", l)
			}
		}
	}
	plain := func(text string) func(string) string { return func(string) string { return text } }
	ann := open(plain(`,"user":"ann","pass":"conf-pass-ann","name":"alpha","lang":"go","version":"1.2.3"`), "SUB in.> 1\r\nSUB in.a workers 2\r\nSUB gone 3\r\nUNSUB 3\r\nSUB few 4\r\nUNSUB 4 9\r\n")
	settle(ann)
	bob := open(plain(`,"user":"bob","pass":"conf-pass-bob","name":"beta \"<&>\" é","lang":"c"`), "SUB out.x 1\r\nSUB secret 2\r\n")
	settle(bob)
	key := open(func(nonce string) string {
		return fmt.Sprintf(`,"nkey":%q,"sig":%q,"name":"gamma"`, pubA, rawURL(sign(keyA, nonce)))
	}, "SUB out.* 77\r\n")
	settle(key)
	for _, creds := range []string{`,"user":"ann","pass":"conf-wrong-pass","name":"wrong"`, `,"auth_token":"conf-wrong-token","name":"no token"`} {
		c := open(plain(creds), "")
		io.Copy(io.Discard, c.r)
	}
	left := open(plain(`,"user":"ann","pass":"conf-pass-ann","name":"left"`), "SUB x 1\r\n"+pub("in.b", "bye"))
	settle(left)
	left.Close()
	for n := range 7 {
		fmt.Fprint(bob, pub("in.a", strings.Repeat("x", n)))
	}
	fmt.Fprint(bob, pub("no.permission", "12345")+ping)
	settle(bob)
	fmt.Fprint(ann, pub("out.x", "1234567890")+pub("out.y", "123")+pub("few", "")+pub("nobody", "abc")+ping)
	settle(ann)
	fmt.Fprint(key, ping)
	settle(key)
	fmt.Fprint(bob, ping)
	settle(bob)
	eventually(t, "the closed clients to be forgotten", func() bool { return s.object(t, "/connz")["num_connections"] == 3.0 })
	s.names = map[float64]string{}
	for _, c := range s.object(t, "/connz?state=open")["connections"].([]any) {
		c := c.(map[string]any)
		s.names[c["cid"].(float64)], _ = c["name"].(string)
	}
}

func (s *site) cid(t *testing.T, name string) string {
	for cid, n := range s.names {
		if n == name {
			return fmt.Sprint(int(cid))
		}
	}
	t.Fatalf("no client %q in %v", name, s.names)
	return ""
}

// volatile fields depend on the moment, the machine or the insides of the server: only their form
// is compared.
var volatile = regexp.MustCompile(`(^|\.)(server_id|server_name|version|git_commit|go|now|start|stop|last_activity|uptime|idle|mem|cores|cpu|gomaxprocs|gomemlimit|port|http_port|pending_bytes|config_load_time|config_digest|num_cache|rtt|num_inserts|num_removes|num_matches|cache_hit_rate|max_fanout|avg_fanout|total_connections|http_req_stats\..*)$`)

var forms = []struct {
	name string
	re   *regexp.Regexp
}{
	{"round trip", regexp.MustCompile(`^(0s|\d+(\.\d+)?(ns|µs|ms|s))$`)},
	{"time", regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)$`)},
	{"uptime", regexp.MustCompile(`^(\d+y)?(\d+d)?(\d+h)?(\d+m)?\d+s$`)},
	{"id", regexp.MustCompile(`^N[A-Z2-7]{55}$`)},
	{"hash", regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)},
}

func form(v any) string {
	if text, ok := v.(string); ok {
		for _, f := range forms {
			if f.re.MatchString(text) {
				return "<" + f.name + ">"
			}
		}
	}
	return fmt.Sprintf("<%T>", v)
}

// flatten turns an answer into path -> value, hiding what may differ.
func (s *site) flatten(path string, v any, out map[string]string) {
	switch v := v.(type) {
	case map[string]any:
		if len(v) == 0 {
			out[path] = "{}"
		}
		for k, x := range v {
			s.flatten(strings.TrimPrefix(path+"."+k, "."), x, out)
		}
	case []any:
		if len(v) == 0 {
			out[path] = "[]"
		}
		for i, x := range v {
			s.flatten(fmt.Sprintf("%s[%d]", path, i), x, out)
		}
	default:
		text, _ := json.Marshal(v)
		out[path] = string(text)
		if volatile.MatchString(path) {
			out[path] = form(v)
		}
		if strings.HasSuffix(path, "uptime") || strings.HasSuffix(path, "idle") {
			out[path] = strings.Replace(out[path], "round trip", "uptime", 1)
		}
		if n, ok := v.(float64); ok && strings.HasSuffix(path, "cid") {
			out[path] = fmt.Sprintf("client %q", s.names[n])
		}
	}
}

// show gives the lines to compare for one request.
func (s *site) show(t *testing.T, a answer) map[string]string {
	out := map[string]string{"(status)": fmt.Sprint(a.status), "(content type)": a.kind}
	if strings.Contains(a.body, `"memstats"`) {
		return out // the insides of a Go process
	}
	var v any
	if json.Unmarshal([]byte(a.body), &v) != nil {
		text := a.body
		if strings.HasPrefix(a.kind, "text/html") {
			text = "a page"
		}
		text, _, _ = strings.Cut(text, ": strconv.") // the rest is the text of the Go library
		out["(body)"] = text
		return out
	}
	// The order of subscriptions, streams and consumers is not defined.
	order(v)
	s.flatten("", v, out)
	return out
}

func order(v any) {
	switch v := v.(type) {
	case map[string]any:
		for k, x := range v {
			if l, ok := x.([]any); ok && (strings.HasPrefix(k, "subscriptions_list") || k == "stream_detail" || k == "consumer_detail") {
				slices.SortFunc(l, func(a, b any) int { return strings.Compare(sortKey(a), sortKey(b)) })
			}
			order(x)
		}
	case []any:
		for _, x := range v {
			order(x)
		}
	}
}

func sortKey(v any) string {
	if m, ok := v.(map[string]any); ok && m["name"] != nil {
		return fmt.Sprint(m["name"])
	} else if ok {
		return fmt.Sprint(m["subject"], " ", m["sid"], " ", m["cid"])
	}
	return fmt.Sprint(v)
}

var requests = []string{
	"/varz", "/connz", "/connz?subs=1", "/connz?subs=true", "/connz?subs=detail", "/connz?subs=0", "/connz?subs=x", "/connz?auth=1", "/connz?auth=true&subs=1", "/connz?auth=x",
	"/connz?sort=cid", "/connz?sort=start", "/connz?sort=subs", "/connz?sort=msgs_to", "/connz?sort=msgs_from", "/connz?sort=bytes_to", "/connz?sort=bytes_from", "/connz?sort=pending", "/connz?sort=uptime", "/connz?sort=stop", "/connz?sort=reason", "/connz?sort=foo", "/connz?sort=CID", "/connz?sort=",
	"/connz?limit=1", "/connz?limit=2", "/connz?limit=0", "/connz?limit=-1", "/connz?limit=x", "/connz?limit=5000", "/connz?limit=99999999999999999999", "/connz?offset=1", "/connz?offset=2&limit=1", "/connz?offset=3", "/connz?offset=10", "/connz?offset=-1", "/connz?offset=x", "/connz?limit=1&sort=msgs_from", "/connz?limit=1&offset=1&sort=subs",
	"/connz?cid=ALPHA", "/connz?cid=ALPHA&subs=1", "/connz?cid=GAMMA&auth=1", "/connz?cid=999999", "/connz?cid=0", "/connz?cid=-1", "/connz?cid=x",
	"/connz?state=open", "/connz?state=OPEN", "/connz?state=closed", "/connz?state=closed&auth=1", "/connz?state=closed&sort=reason", "/connz?state=any", "/connz?state=all&limit=2", "/connz?state=foo",
	"/connz?user=ann", "/connz?user=ann&auth=1", "/connz?user=nobody", "/connz?acc=$G", "/connz?acc=nobody", "/connz?foo=1", "/connz?&&", "/connz?limit=1&limit=2", "/connz?limit=%31", "/connz?limit=%zz", "/connz?limit=+1",
	"/subsz", "/subz", "/subscriptionsz", "/subsz?subs=1", "/subsz?subs=x", "/subsz?subs=1&limit=2", "/subsz?subs=1&offset=100", "/subsz?subs=1&limit=0", "/subsz?subs=1&limit=-1", "/subsz?limit=x", "/subsz?subs=1&test=in.a", "/subsz?subs=1&test=out.x", "/subsz?subs=1&test=nothing", "/subsz?subs=1&test=in.*", "/subsz?subs=1&test=a..b", "/subsz?test=in.a", "/subsz?subs=1&acc=$G", "/subsz?subs=1&acc=nobody",
	"/accountz", "/accountz?acc=$G", "/accountz?acc=nobody", "/accstatz", "/raftz", "/debug/vars",
	"/healthz", "/healthz?js-enabled-only=x", "/healthz?details=1", "/healthz?foo=1",
	"/", "/foo", "/varz/", "/varz/x", "/VARZ", "//varz", "/connz/", "/varz?x=1", "/%76arz", "/../varz",
}

// TestMonitoring fetches the same pages on both servers after the same traffic.
func TestMonitoring(t *testing.T) {
	t.Parallel()
	config := fmt.Sprintf(monitored, pubA)
	ref := monitor(t, *goPath, config)
	got := ref
	if *bloodPath != "" {
		got = monitor(t, *bloodPath, config)
	}
	ref.load(t)
	if got != ref {
		got.load(t)
	}
	ask := func(s *site, method, path string) (answer, map[string]string) {
		path = strings.NewReplacer("ALPHA", s.cid(t, "alpha"), "GAMMA", s.cid(t, "gamma")).Replace(path)
		a := s.fetch(t, method, path)
		for _, secret := range credentials {
			if strings.Contains(a.body, secret) {
				t.Errorf("%s %s shows the credential %q", s.Path, path, secret)
			}
		}
		return a, s.show(t, a)
	}
	check := func(method, path string) {
		t.Run(method+" "+path, func(t *testing.T) {
			_, want := ask(ref, method, path)
			a, have := ask(got, method, path)
			if got != ref {
				allow(t, path, want, have)
			}
			for _, k := range slices.Sorted(maps.Keys(want)) {
				t.Logf("%s = %s", k, want[k])
				if h, ok := have[k]; !ok {
					t.Errorf("%s is missing, the reference: %s", k, want[k])
				} else if h != want[k] {
					t.Errorf("%s = %s, the reference: %s", k, h, want[k])
				}
			}
			for _, k := range slices.Sorted(maps.Keys(have)) {
				if _, ok := want[k]; !ok {
					t.Errorf("%s = %s, the reference does not have it", k, have[k])
				}
			}
			if t.Failed() {
				t.Logf("whole answer: %s", a.body)
			}
		})
	}
	for _, path := range requests {
		check("GET", path)
	}
	for _, method := range []string{"HEAD", "POST", "PUT", "DELETE", "OPTIONS"} {
		check(method, "/varz")
		check(method, "/healthz")
	}
	t.Run("http_req_stats", func(t *testing.T) {
		one, two := ref.object(t, "/varz")["http_req_stats"], got.object(t, "/varz")["http_req_stats"]
		for _, m := range []any{one, two} {
			before, _ := m.(map[string]any)["/varz"].(float64)
			if before < 1 {
				t.Errorf("/varz was not counted: %v", m)
			}
		}
	})
	t.Run("many connections at once", func(t *testing.T) {
		for _, s := range []*site{ref, got} {
			errs := make(chan error, 40)
			for range 40 {
				go func() {
					res, err := http.Get(s.http + "/connz?subs=1")
					if err == nil {
						_, err = io.Copy(io.Discard, res.Body)
						res.Body.Close()
					}
					errs <- err
				}()
			}
			for range 40 {
				if err := <-errs; err != nil {
					t.Error(err)
				}
			}
		}
	})
	t.Run("log", func(t *testing.T) {
		for _, s := range []*site{ref, got} {
			noSecret(t, s.Server, credentials)
		}
	})
}

// allow takes the intended differences out of the reference, after checking that they are as recorded.
func allow(t *testing.T, path string, want, have map[string]string) {
	if o, ok := otherPages[path]; ok {
		if s := fmt.Sprint(o.status); have["(status)"] != s || want["(status)"] == s {
			t.Errorf("status %s, the reference %s, recorded as %s", have["(status)"], want["(status)"], s)
		}
		t.Logf("intended difference: %s", o.reason)
		clear(want)
		maps.Copy(want, have)
		return
	}
	for field, value := range otherFields[path] {
		if have[field] != value || want[field] == value {
			t.Errorf("%s = %s, the reference %s, recorded as %s", field, have[field], want[field], value)
		}
		t.Logf("intended difference: %s", field)
		want[field] = have[field]
	}
	for _, a := range absent {
		if !a.page.MatchString(path) || a.windows && runtime.GOOS != "windows" {
			continue
		}
		for field := range want {
			if !a.field.MatchString(field) {
				continue
			}
			if v, ok := have[field]; ok {
				t.Errorf("%s = %s, recorded as absent", field, v)
			} else {
				t.Logf("intended difference: no %s. %s", field, a.reason)
				delete(want, field)
			}
		}
	}
}

func noSecret(t *testing.T, s *natsd.Server, secrets []string) {
	t.Helper()
	for line := range strings.Lines(s.FullLog()) {
		for _, secret := range secrets {
			if strings.Contains(line, secret) {
				t.Errorf("the log of %s shows %q: %s", s.Path, secret, line)
			}
		}
	}
}

// TestTokenIsNotShown does the same with a token, which is the name of its user for the server.
func TestTokenIsNotShown(t *testing.T) {
	t.Parallel()
	for _, path := range []string{*goPath, *bloodPath} {
		if path == "" {
			continue
		}
		s := monitor(t, path, "debug: true\ntrace: true\nauthorization { token: conf-good-token }\n")
		c := dialRaw(t, s.Server)
		c.line(t)
		fmt.Fprint(c, connect(token("conf-good-token"))+ping)
		if l := c.line(t); l != "PONG\r\n" {
			t.Fatalf("%q", l)
		}
		bad := dialRaw(t, s.Server)
		fmt.Fprint(bad, connect(token("conf-wrong-token"))+ping)
		io.Copy(io.Discard, bad.r)
		for _, page := range []string{"/varz", "/connz?auth=1&subs=detail", "/connz?state=all&auth=1", "/subsz?subs=1"} {
			a := s.fetch(t, "GET", page)
			for _, secret := range credentials {
				if strings.Contains(a.body, secret) {
					t.Errorf("%s%s shows the credential %q:\n%s", path, page, secret, a.body)
				}
			}
			if page == "/connz?auth=1&subs=detail" {
				t.Logf("%s: %v", path, regexp.MustCompile(`"authorized_user".*`).FindString(a.body))
			}
		}
		noSecret(t, s.Server, credentials)
	}
}

// TestMonitoringSpeed checks that a slow or silent HTTP client does not hold the server.
func TestMonitoringSpeed(t *testing.T) {
	t.Parallel()
	for _, path := range []string{*goPath, *bloodPath} {
		if path == "" {
			continue
		}
		s := monitor(t, path, "")
		for _, sent := range []string{"", "GET /va", "GET /varz HTTP/1.1\r\nHost: a\r\n", "\x00\x01\x02\r\n\r\n", "GET /connz HTTP/1.1\r\nHost: a\r\nX: " + strings.Repeat("x", 100000)} {
			dialTo(t, strings.TrimPrefix(s.http, "http://"), sent)
		}
		c := dialRaw(t, s.Server)
		c.line(t)
		begin := time.Now()
		fmt.Fprint(c, connect(quietOpts)+ping)
		if l := c.line(t); l != "PONG\r\n" {
			t.Errorf("%q", l)
		}
		s.object(t, "/connz")
		if d := time.Since(begin); d > 3*time.Second {
			t.Errorf("%s took %v", path, d)
		}
	}
}
