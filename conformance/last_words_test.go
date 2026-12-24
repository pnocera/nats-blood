package conformance

import (
	"crypto/tls"
	"fmt"
	"io"
	"maps"
	"net"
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

// A server that closes with bytes left to read, or that gets some later, resets the connection. Windows
// then drops what the client has not read yet, so the client never learns why it was refused. The Go
// server loses its last words like this most of the time. The Blood server waits for the client to
// close, so it is asked once and must always be heard.

// lastWords are the last words of the Go server that its client may miss on Windows, whatever the
// number of attempts. TestLastWords checks the texts of the errors against the Go server.
var lastWords = []string{
	"-ERR 'Authorization Violation'",
	"-ERR 'Authentication Timeout'",
	"-ERR 'maximum connections exceeded'",
	"-ERR 'Unknown Protocol Operation'",
	"-ERR 'maximum control line exceeded'",
	"-ERR 'Maximum Payload Violation'",
}

var unheard struct {
	sync.Mutex
	count map[string]int
}

func printUnheard() {
	for _, words := range slices.Sorted(maps.Keys(unheard.count)) {
		fmt.Printf("accepted in %d cases, the Go server never got heard: %s\n", unheard.count[words], words)
	}
}

func isBlood(s *natsd.Server) bool {
	path, err := filepath.Abs(*bloodPath)
	return err == nil && *bloodPath != "" && s.Path == path
}

// missing returns the words that a client heard in `full` just before the end, if they are all that
// `short` lacks.
func missing(short, full []string) []string {
	n := len(short) - 1
	if n >= 0 && n < len(full) && short[n] == "handshake: end" {
		if text, ok := strings.CutPrefix(full[n], "handshake: "); ok && text != "end" && sameAnswers(short[:n], full[:n]) {
			return []string{text}
		}
	}
	if n < 0 || len(full) <= n || !slices.Contains([]string{"end", "wsa", "(closed)"}, short[n]) || !sameAnswers(short[:n], full[:n]) {
		return nil
	}
	var words []string
	for i, w := range full[n:] {
		if n+i == len(full)-1 && i > 0 && slices.Contains([]string{"end", "wsa", "close_notify", "(closed)"}, w) {
			break
		}
		for _, before := range []string{"got ", "clear text: "} {
			w = strings.TrimPrefix(w, before)
		}
		if text, ok := strings.CutPrefix(w, "refused: nats: "); ok {
			w = "-ERR '" + text + "'"
		}
		words = append(words, w)
	}
	return words
}

// neverHeard accepts that the Go server lost `words` in every attempt.
func neverHeard(t *testing.T, words []string) bool {
	t.Helper()
	if runtime.GOOS != "windows" || len(words) == 0 {
		return false
	}
	for _, w := range words {
		if !slices.Contains(lastWords, w) {
			t.Logf("not in lastWords: %s", w)
			return false
		}
	}
	t.Logf("accepted: the Go server lost its last words in every attempt: %s", strings.Join(words, ", "))
	unheard.Lock()
	defer unheard.Unlock()
	if unheard.count == nil {
		unheard.count = map[string]int{}
	}
	for _, w := range words {
		unheard.count[w]++
	}
	return true
}

// TestLastWords refuses clients that go on sending without listening, 1 ms after what gets them refused.
// On Windows many of them never hear the Go server.
func TestLastWords(t *testing.T) {
	t.Parallel()
	const good, wrong = `CONNECT {"verbose":false,"user":"ann","pass":"p"}` + "\r\n", `CONNECT {"verbose":false,"user":"ann","pass":"q"}` + "\r\n"
	const users = "authorization { user: ann, password: p, timeout: 1 }\n"
	for _, c := range []struct {
		name, conf, first string
		pause             time.Duration
		then, words       string
	}{
		{"wrong password", users, wrong, 0, ping, "-ERR 'Authorization Violation'"},
		{"no CONNECT in time", users, "", 1300 * time.Millisecond, good + ping, "-ERR 'Authentication Timeout'"},
		{"one client too many", "max_connections: 1\n", "", 0, good + ping, "-ERR 'maximum connections exceeded'"},
		{"unknown operation", users, good + "NONSENSE\r\n", 0, ping, "-ERR 'Unknown Protocol Operation'"},
		{"line too long", users, good + "PUB " + strings.Repeat("x", 5000), 0, strings.Repeat("y", 3000) + "\r\n", "-ERR 'maximum control line exceeded'"},
		{"payload too large", users, good + "PUB a 9000000\r\n", 0, strings.Repeat("z", 200_000), "-ERR 'Maximum Payload Violation'"},
	} {
		for _, over := range []string{"clear text", "TLS"} {
			t.Run(c.name+"/"+over, func(t *testing.T) {
				t.Parallel()
				conf := c.conf
				if over == "TLS" {
					conf += throwaway(t).Block("p256", "timeout: 10")
				}
				// enter returns what came in clear text, and the connection after the handshake.
				enter := func(s *natsd.Server) (string, net.Conn) {
					nc, err := net.DialTimeout("tcp", s.Addr(), 20*time.Second)
					must(t, err)
					t.Cleanup(func() { nc.Close() })
					nc.SetDeadline(time.Now().Add(20 * time.Second))
					info := ""
					for b := make([]byte, 1); !strings.HasSuffix(info, "\n"); info += string(b) {
						_, err := io.ReadFull(nc, b)
						must(t, err)
					}
					if over == "TLS" && c.name != "one client too many" {
						x := tls.Client(nc, &tls.Config{InsecureSkipVerify: true})
						must(t, x.Handshake())
						return info, x
					}
					return info, nc
				}
				// The refusal of one client too many comes before any handshake.
				hear := func(s *natsd.Server) string {
					_, nc := enter(s)
					defer nc.Close()
					io.WriteString(nc, c.first)
					// A sleep would be too coarse on Windows.
					for begin := time.Now(); time.Since(begin) < max(c.pause, time.Millisecond); {
						if c.pause > 0 {
							time.Sleep(10 * time.Millisecond)
						}
					}
					io.WriteString(nc, c.then)
					heard, _ := io.ReadAll(nc)
					return strings.TrimSpace(string(heard))
				}
				p := startPair(t, "-c", configFile(t, conf))
				for _, s := range p.servers() {
					if c.name == "one client too many" {
						// The connection that saw the server start may still count.
						for try := 0; ; try++ {
							_, nc := enter(s)
							nc.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
							if _, err := nc.Read(make([]byte, 1)); err != nil && isLate(err) {
								break
							}
							if nc.Close(); try == 20 {
								t.Fatal("no first client")
							}
						}
					}
					isGo, lost := !isBlood(s), 0
					rounds := 10
					if c.pause > 0 {
						rounds = 3
					}
					for range rounds {
						switch heard := hear(s); {
						case heard == c.words:
						case heard == "" && isGo && runtime.GOOS == "windows":
							lost++
						default:
							t.Errorf("%s: heard %.200q instead of %q", s.Path, heard, c.words)
						}
					}
					if isGo {
						t.Logf("go: lost %d of %d", lost, rounds)
					}
				}
			})
		}
	}
}

func TestMissing(t *testing.T) {
	t.Parallel()
	for _, c := range []struct{ short, full, want string }{
		{"a|end", "a|got -ERR 'x'|end", "-ERR 'x'"},
		{"a|end", "a|got -ERR 'x'|close_notify", "-ERR 'x'"},
		{"wsa", "refused: nats: No", "-ERR 'No'"},
		{"a|end", "a|close_notify", "close_notify"},
		{"a|end", "b|got -ERR 'x'|end", ""},
		{"a|got -ERR 'x'|end", "a|end", ""},
		{"a|got -ERR 'x'|end", "a|got -ERR 'y'|end", ""},
		{"handshake: end", "handshake: alert: x", "alert: x"},
		{"a|nothing", "a|got -ERR 'x'|end", ""},
	} {
		if got := strings.Join(missing(strings.Split(c.short, "|"), strings.Split(c.full, "|")), "|"); got != c.want {
			t.Errorf("%s, %s: %q instead of %q", c.short, c.full, got, c.want)
		}
	}
	tr := func(lines string) *wire.Transcript {
		return &wire.Transcript{Steps: [][]string{{"INFO"}, strings.Split(lines, "|")}}
	}
	for _, c := range []struct{ a, b, inA, inB string }{
		{`"PONG"|(closed)`, `"PONG"|"-ERR 'x'"|(closed)`, "-ERR 'x'", ""},
		{`"PONG"|"-ERR 'x'"|(closed)`, `"PONG"|(closed)`, "", "-ERR 'x'"},
		{`"-ERR 'y'"|(closed)`, `"-ERR 'x'"|(closed)`, "different", ""},
		{`"PONG"`, `"PONG"|"-ERR 'x'"`, "different", ""},
		{`(closed)`, `"PONG"|"-ERR 'x'"|(closed)`, "different", ""},
	} {
		inA, inB, ok := wire.Lost(tr(c.a), tr(c.b))
		if !ok {
			inA = []string{"different"}
		}
		if strings.Join(inA, "|") != c.inA || strings.Join(inB, "|") != c.inB {
			t.Errorf("%s, %s: %q, %q, %v", c.a, c.b, inA, inB, ok)
		}
	}
}
