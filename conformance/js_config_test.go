package conformance

import (
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
)

// jsFiles are judged by both servers with -t. DIR is a new folder.
func jsFiles() []string {
	all := []string{
		"jetstream: true", "jetstream: false", "jetstream: enabled", "jetstream: enable", "jetstream: ENABLED", "jetstream: disabled", "jetstream: disable", "jetstream: on", "jetstream: yes", `jetstream: "true"`, "jetstream: 1", "jetstream: other", "jetstream: []", "jetstream", "JetStream: true", "jetstream {}", "jetstream { }\njetstream: false",
		"store_dir: \"DIR\"", "storedir: \"DIR\"", "store_dir: \"DIR\"\njetstream: true", "store_dir: 1", "store_dir: \"DIR\"\njetstream { store_dir: \"DIR/other\" }", "store_dir: \"DIR\"\njetstream { store_dir: \"DIR\" }", "store_dir: \"\"",
	}
	for _, s := range []string{
		`enabled: true`, `enabled: false`, `enable: true`, `enabled: 1`, `enabled: yes`, `store: "DIR"`, `storedir: "DIR"`, `store_dir: 1`, `store_dir: ""`, `store_dir: "DIR", store: "DIR"`,
		`max_mem: 1`, `max_mem: 1GB`, `max_mem: 1mb`, `max_mem: "1GB"`, `max_mem: "1G"`, `max_mem: "1 GB"`, `max_mem: "x"`, `max_mem: 0`, `max_mem: -1`, `max_mem: "-1"`, `max_mem: ""`, `max_mem: true`, `max_mem: 1.5`, `max_mem: "1024"`, `max_mem: "1KB"`, `max_mem: "1kb"`, `max_mem: "1T"`, `max_mem: "1TiB"`, `max_mem: "1B"`,
		`max_memory_store: 1GB`, `max_mem_store: 1GB`, `max_memory: 1GB`, `max_file_store: 1GB`, `max_file: 1GB`, `max_file: "20GB"`, `max_file: 0`, `max_file: -1`, `max_file: x`, `max_storage: 1GB`,
		`sync_interval: always`, `sync: always`, `sync_interval: "always"`, `sync_interval: Always`, `sync_interval: "10s"`, `sync_interval: 10`, `sync_interval: "2m"`, `sync_interval: x`, `sync_interval: 0`, `sync_interval: "0s"`, `sync_interval: "-1s"`, `sync_interval: true`,
		`foo: 1`, `max_mem: 1GB, max_mem: 2GB`, `STORE_DIR: "DIR"`, `strict: true`, `strict: false`, `strict: 1`,
	} {
		all = append(all, "jetstream { "+s+" }")
	}
	return all
}

const whyJSOption = "Out of scope. It would be ignored, and the operator would not know."

// jsOptions are valid for the Go server, and out of scope here.
var jsOptions = map[string]string{
	"key": `key: "a-key-for-tests"`, "cipher": `cipher: aes, key: "a-key-for-tests"`, "domain": `domain: hub`, "unique tag": `unique_tag: az`, "limits": `limits { max_ack_pending: 10 }`,
}

func TestJSConfig(t *testing.T) {
	t.Parallel()
	for _, text := range jsFiles() {
		t.Run(short(text), func(t *testing.T) {
			t.Parallel()
			file := configFile(t, strings.ReplaceAll(text, "DIR", strings.ReplaceAll(t.TempDir(), `\`, "/")))
			want, said := parses(t, *goPath, file)
			t.Logf("go: %s %s", verdict(want), said)
			if *bloodPath != "" {
				got, said2 := parses(t, *bloodPath, file)
				judge(t, text, want, got, said, said2)
			}
		})
	}
	for name, option := range jsOptions {
		t.Run("out of scope/"+name, func(t *testing.T) {
			t.Parallel()
			file := configFile(t, "jetstream { "+option+" }")
			if ok, said := parses(t, *goPath, file); !ok {
				t.Errorf("the Go server refuses it too: %s", said)
			}
			if *bloodPath == "" {
				return
			}
			ok, said := parses(t, *bloodPath, file)
			if ok || strings.Contains(said, "a-key-for-tests") {
				t.Errorf("%s, it should be refused without showing the key: %s", verdict(ok), said)
			}
			t.Logf("intended difference: %s\n%s", whyJSOption, said)
		})
	}
}

// TestJSStart compares what a client learns from servers that were started in different ways.
func TestJSStart(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ config, args string }{
		{"", "-js -sd DIR"}, {"", "--jetstream --store_dir DIR"}, {"", "--js --sd DIR"}, {"", "-js=true -sd=DIR"}, {"", "-js=false -sd DIR"}, {"", "-sd DIR"}, {"", "-js -sd"}, {"", "-js=x -sd DIR"}, {"", ""},
		{"store_dir: \"DIR\"\njetstream: true", ""}, {"jetstream { store_dir: \"DIR\" }", ""}, {"store_dir: \"DIR\"\njetstream: false", ""}, {"store_dir: \"DIR\"\njetstream: disabled", ""}, {"jetstream { store_dir: \"DIR\", enabled: false }", ""},
		{"store_dir: \"DIR\"", "-js"}, {"jetstream { max_mem: 5MB }", "-sd DIR"}, {"jetstream: false", "-js -sd DIR"}, {"jetstream { store_dir: \"DIR/a\" }", "-sd DIR/b"}, {"jetstream { store_dir: \"DIR/a\" }", "-sd DIR/a"}, {"store_dir: \"DIR/a\"", "-js -sd DIR/b"},
		{"jetstream { store_dir: \"DIR\", max_mem: 1MB, max_file: 2MB }", ""}, {"jetstream { store_dir: \"DIR\", max_mem: \"1G\", max_file: 1000 }", ""}, {"jetstream { store_dir: \"DIR\", max_mem: 0, max_file: 0 }", ""},
		{"jetstream { store_dir: \"DIR\", sync_interval: always }", ""}, {"jetstream { store_dir: \"DIR/new/deep\" }", ""},
	} {
		t.Run(strings.TrimSpace(short(c.config)+" "+c.args), func(t *testing.T) {
			t.Parallel()
			tell := func(path string) string {
				dir := strings.ReplaceAll(t.TempDir(), `\`, "/")
				fill := func(s string) string { return strings.ReplaceAll(s, "DIR", dir) }
				args := strings.Fields(fill(c.args))
				if c.config != "" {
					args = append([]string{"-c", configFile(t, fill(c.config))}, args...)
				}
				s, err := natsd.Start(path, args...)
				if err != nil {
					return "refused"
				}
				defer s.Stop()
				_, info := parseInfo(t, dialRaw(t, s).line(t))
				out := fmt.Sprintf("jetstream in INFO %v", info["jetstream"])
				nc := dial(t, s)
				defer nc.Close()
				for _, body := range []string{`{"name":"M","storage":"memory","max_bytes":1500000}`, `{"name":"F","max_bytes":1500000}`, `{"name":"G","max_bytes":1000}`} {
					name := body[9:10]
					m, err := nc.Request("$JS.API.STREAM.CREATE."+name, []byte(body), 10*time.Second)
					if err != nil {
						return out + ", " + err.Error()
					}
					kind := "created"
					if i := strings.Index(string(m.Data), `"error"`); i >= 0 {
						kind = string(m.Data[i:])
					}
					out += ", " + name + ": " + kind
				}
				return out
			}
			want := tell(*goPath)
			t.Log(want)
			if *bloodPath != "" {
				if got := tell(*bloodPath); got != want {
					t.Errorf("go:    %s\nblood: %s", want, got)
				}
			}
		})
	}
}

var jsPages = []string{
	"/jsz", "/jsz?accounts=1", "/jsz?streams=1", "/jsz?consumers=1", "/jsz?streams=1&config=1", "/jsz?consumers=1&config=1", "/jsz?config=1", "/jsz?acc=$G", "/jsz?acc=$G&streams=1", "/jsz?acc=nobody", "/jsz?accounts=x", "/jsz?streams=x",
	"/jsz?accounts=1&limit=1", "/jsz?accounts=1&offset=1", "/jsz?accounts=1&offset=9", "/jsz?limit=x", "/jsz?offset=x", "/jsz?direct-consumers=1", "/jsz?raft=1&streams=1", "/jsz?leader-only=1", "/jsz?stream-leader-only=1&streams=1", "/jsz?foo=1",
	"/healthz", "/healthz?js-enabled=1", "/healthz?js-enabled-only=1", "/healthz?js-server-only=1", "/healthz?js-meta-only=1", "/healthz?js-enabled-only=x", "/healthz?details=1",
	"/healthz?account=$G", "/healthz?account=$G&stream=ONE", "/healthz?account=$G&stream=NONE", "/healthz?account=$G&stream=ONE&consumer=C", "/healthz?account=$G&stream=ONE&consumer=NONE", "/healthz?account=$G&stream=NONE&details=1", "/healthz?stream=ONE", "/healthz?consumer=C", "/healthz?account=nobody", "/healthz?account=nobody&details=1",
	"/varz",
}

// jsVolatile are fields whose value belongs to one process or one moment.
var jsVolatile = regexp.MustCompile(`(^|\.)(server_id|now|created|first_ts|last_ts|ts|last_active|store_dir|reserved_\w+|max_memory|max_storage|start|updated|\w*memory|\w*ver)$`)

// jsAbsent are the fields of /jsz, and of jetstream in /varz, that only the Go server shows.
var jsAbsent = regexp.MustCompile(`^((jetstream\.)?config\.compress_ok|streams_leader|consumers_leader)$`)

const whyJSAbsent = "It describes compression or a cluster, which this server does not have."

// TestJSMonitoring compares the pages that say something about JetStream.
func TestJSMonitoring(t *testing.T) {
	t.Parallel()
	open := func(path string) *site {
		port, free, err := natsd.Port()
		must(t, err)
		t.Cleanup(free)
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		s := startJS(t, path, fmt.Sprintf("http: %q\njetstream { store_dir: \"DIR\", max_mem: 100MB, max_file: 200MB }", addr))
		nc := dial(t, s)
		defer nc.Close()
		for _, r := range []string{
			`STREAM.CREATE.ONE {"name":"ONE","subjects":["one.>"],"max_bytes":1000000}`, `STREAM.CREATE.TWO {"name":"TWO","subjects":["two"],"storage":"memory"}`,
			`CONSUMER.CREATE.ONE.C {"stream_name":"ONE","config":{"durable_name":"C","ack_policy":"explicit"}}`, `CONSUMER.CREATE.ONE.D {"stream_name":"ONE","config":{"durable_name":"D","filter_subject":"one.a"}}`,
			`STREAM.INFO.NONE `,
		} {
			call, body, _ := strings.Cut(r, " ")
			_, err := nc.Request("$JS.API."+call, []byte(body), 10*time.Second)
			must(t, err)
		}
		for _, subject := range []string{"one.a", "one.b", "two", "one.a"} {
			_, err := nc.Request(subject, []byte("hello"), 10*time.Second)
			must(t, err)
		}
		return &site{Server: s, http: "http://" + addr}
	}
	ref := open(*goPath)
	got := open(or(*bloodPath, *goPath))
	for _, path := range jsPages {
		t.Run(path, func(t *testing.T) {
			ask := func(s *site) (answer, map[string]string) {
				a := s.fetch(t, http.MethodGet, path)
				out := s.show(t, a)
				for k := range out {
					if jsVolatile.MatchString(k) && !strings.HasPrefix(path, "/varz") {
						out[k] = "<value>"
					}
					if strings.HasPrefix(path, "/varz") && !strings.HasPrefix(k, "jetstream") || strings.HasSuffix(k, "store_dir") {
						delete(out, k)
					}
				}
				return a, out
			}
			_, want := ask(ref)
			a, have := ask(got)
			for _, k := range slices.Sorted(maps.Keys(want)) {
				if h, ok := have[k]; !ok && jsAbsent.MatchString(k) {
					t.Logf("intended difference: %s", whyJSAbsent)
				} else if !ok {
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
}

// TestJSManyConsumers finds how many consumers a stream may have when nothing sets a limit.
func TestJSManyConsumers(t *testing.T) {
	t.Parallel()
	count := func(path string) string {
		s := startJS(t, path, "")
		nc := dial(t, s)
		defer nc.Close()
		ask := func(call, body string) string {
			m, err := nc.Request("$JS.API."+call, []byte(body), 10*time.Second)
			must(t, err)
			_, text, _ := strings.Cut(string(m.Data), `"error":`)
			return text
		}
		ask("STREAM.CREATE.S", `{"name":"S","subjects":["s"],"storage":"memory"}`)
		for n := range 1010 {
			if text := ask(fmt.Sprintf("CONSUMER.CREATE.S.c%d", n), fmt.Sprintf(`{"stream_name":"S","config":{"name":"c%d","ack_policy":"explicit","mem_storage":true,"inactive_threshold":600000000000}}`, n)); text != "" {
				return fmt.Sprintf("%d consumers, then %s", n, text)
			}
		}
		return "no limit up to 1010"
	}
	want := count(*goPath)
	t.Log(want)
	if *bloodPath != "" {
		if got := count(*bloodPath); got != want {
			t.Errorf("go:    %s\nblood: %s", want, got)
		}
	}
}
