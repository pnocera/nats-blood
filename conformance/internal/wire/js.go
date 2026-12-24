package wire

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// JSStep sends bytes and waits for messages. JetStream answers when it likes, after the PONG too, so a
// step says how many messages it expects.
type JSStep struct {
	Conn string
	Data string // a PING is added; {(name)} is the last name that a server made up, {ack:N}
	// the reply subject of the Nth message that had one of JetStream
	Want int // messages that end the step. Silent: listen until nothing comes
	Wait time.Duration
	// Timed compares when each message came too.
	Timed   bool
	Status  bool // a message with a status, such as 404, ends the step too
	Restart bool // stop and start the server, every connection ends
}

// Silent is a Want: the step ends after a silence.
const Silent = -1

// JSScenario is a script for a server with JetStream. Its streams and subjects start with ID, which
// transcripts show as "S": scenarios share a server.
type JSScenario struct {
	Name  string
	ID    string
	Steps []JSStep
}

// JSTranscript has the lines and the arrival times of the messages, for each step.
type JSTranscript struct {
	Lines [][]string
	Times [][]time.Duration
}

// JSServer is what a scenario needs of a server.
type JSServer struct {
	Addr    string
	Hello   func(conn string) string // the CONNECT line and subscriptions of a connection
	Restart func() error
}

const (
	jsPatience = 700 * time.Millisecond // for a message that the reference may never send
	jsLate     = 5 * time.Second        // for a message that the reference sent, or one that a busy disk delays
)

// RunJS plays a scenario. With `ref`, it waits for as many lines as ref has.
func RunJS(s JSServer, sc *JSScenario, quiet time.Duration, ref *JSTranscript) (*JSTranscript, error) {
	t := &JSTranscript{}
	conns := map[string]*conn{}
	finish := func() {
		for _, c := range conns {
			c.nc.Close()
		}
		clear(conns)
	}
	defer finish()
	name := ""
	var acks []string
	for i, st := range sc.Steps {
		if st.Restart {
			finish()
			if err := s.Restart(); err != nil {
				return nil, err
			}
			t.Lines, t.Times = append(t.Lines, nil), append(t.Times, nil)
			continue
		}
		c := conns[st.Conn]
		hello := ""
		if c == nil {
			var err error
			if c, err = open(Clear(s.Addr), st.Conn); err != nil {
				return nil, err
			}
			conns[st.Conn] = c
			hello = s.Hello(st.Conn)
		}
		begin := time.Now()
		c.nc.SetWriteDeadline(begin.Add(5 * time.Second))
		c.nc.Write([]byte(hello + ackPlace.ReplaceAllStringFunc(strings.ReplaceAll(st.Data, "{(name)}", name), func(s string) string {
			if n, _ := strconv.Atoi(s[5 : len(s)-1]); n >= 1 && n <= len(acks) {
				return acks[n-1]
			}
			return "NO.SUCH.MESSAGE"
		}) + "PING\r\n"))
		patience, silence := jsPatience, quiet
		if onDisk.MatchString(st.Data) {
			patience, silence = jsLate, jsPatience
		}
		var frames []frame
		var times []time.Duration
		pong := false
		for {
			c.mu.Lock()
			more, rest := parse(c.buf)
			c.buf = bytes.Clone(rest)
			last, closed := c.last, c.closed
			c.mu.Unlock()
			for _, f := range more {
				switch {
				case f.line == "PONG":
					pong = true
				case f.line == "PING":
					c.nc.Write([]byte("PONG\r\n"))
				case strings.HasPrefix(f.line, "INFO "):
				default:
					frames = append(frames, f)
					if f.msg {
						times = append(times, time.Since(begin))
					}
				}
			}
			idle := min(time.Since(last), time.Since(begin))
			done := closed
			switch enough := st.Want >= 0 && len(times) >= st.Want; {
			case time.Since(begin) < st.Wait:
			case ref != nil && len(times) < len(ref.Times[i]):
				done = done || idle > jsLate
			case enough, st.Status && len(frames) > 0 && status.Match(frames[len(frames)-1].body):
				done = done || pong || idle > jsLate
			case ref != nil && st.Want >= 0: // the reference never got them either
				done = done || pong && idle > silence
			case st.Want == Silent:
				done = done || pong && idle > silence
			default:
				done = done || idle > patience
			}
			if done {
				break
			}
			select {
			case <-c.wake:
			case <-time.After(2 * time.Millisecond):
			}
		}
		var lines []string
		for _, f := range frames {
			lines = append(lines, jsLines(f, sc.ID, &name)...)
			if p := strings.Fields(f.line); f.msg && len(p) > 4 && strings.HasPrefix(p[3], "$JS.") {
				acks = append(acks, p[3])
			}
		}
		if c.closed {
			lines = append(lines, "(closed)")
			delete(conns, st.Conn)
		}
		t.Lines, t.Times = append(t.Lines, lines), append(t.Times, times)
	}
	return t, nil
}

var (
	onDisk    = regexp.MustCompile(`^PUB \$JS\.API\.(STREAM|CONSUMER)\.(CREATE|UPDATE|DELETE|PURGE|MSG\.DELETE|RESET)\b`)
	status    = regexp.MustCompile(`^NATS/1\.0 4\d\d`)
	madeUp    = regexp.MustCompile(`^[A-Za-z0-9]{8}$`)
	stamp     = regexp.MustCompile(`^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d*[1-9])?(Z|[+-]\d\d:\d\d)$`)
	ackToken  = regexp.MustCompile(`\$JS\.ACK\.[^ "\r]*`)
	flowToken = regexp.MustCompile(`\$JS\.FC\.[^ "\r]*`)
	ackPlace  = regexp.MustCompile(`\{ack:\d+\}`)
	identity  = regexp.MustCompile(`(Nats-Stream-Identity: )[A-Za-z0-9]{8}`)
	version   = regexp.MustCompile(`^\d+\.\d+\.\d+(-\w+)?$`)
	hdrStamp  = regexp.MustCompile(`(Nats-Time-Stamp: )([^\r]*)`)
)

const zeroTime = "0001-01-01T00:00:00Z"

// now hides a moment, which no two servers share, but not its form.
func now(s string) string {
	switch {
	case s == zeroTime:
		return s
	case !stamp.MatchString(s):
		return "NOT A TIME " + s
	case strings.HasSuffix(s, "Z"):
		return "<now>"
	}
	return "<now, local time>"
}

// jsLines shows a frame in lines that can be compared: one per field when the body is JSON.
func jsLines(f frame, id string, name *string) []string {
	mine := func(s string) string {
		if *name != "" {
			s = strings.ReplaceAll(s, *name, "<name>")
		}
		return strings.ReplaceAll(s, id, "S")
	}
	if !f.msg {
		return []string{mine(strconv.Quote(ackToken.ReplaceAllStringFunc(f.line, ackForm)))}
	}
	var fields []string
	isJSON := len(f.body) > 0 && f.body[0] == '{'
	if isJSON {
		fields, isJSON = flatten(f.body, name)
	}
	p := strings.Fields(f.line)
	sizes := 1
	if p[0] == "HMSG" {
		sizes = 2
	}
	head := strings.Join(p[:len(p)-sizes], " ")
	head = ackToken.ReplaceAllStringFunc(head, ackForm)
	head = flowToken.ReplaceAllStringFunc(head, flowForm)
	body := f.body
	if p[0] == "HMSG" {
		n, _ := strconv.Atoi(p[len(p)-2])
		n = min(max(n, 0), len(body))
		h := hdrStamp.ReplaceAllStringFunc(string(body[:n]), func(s string) string {
			_, v, _ := strings.Cut(s, ": ")
			return "Nats-Time-Stamp: " + now(v)
		})
		h = identity.ReplaceAllString(h, "$1<random>")
		h = ackToken.ReplaceAllStringFunc(h, ackForm)
		h = flowToken.ReplaceAllStringFunc(h, flowForm)
		head += " " + strconv.Quote(h)
		body = body[n:]
		if len(body) > 0 && body[0] == '{' {
			fields, isJSON = flatten(body, name)
		}
	}
	if !isJSON {
		return []string{mine(head + " " + quote(body))}
	}
	lines := []string{mine(head)}
	for _, l := range fields {
		lines = append(lines, "  "+mine(l))
	}
	return lines
}

// ackForm hides the time in $JS.ACK.<stream>.<consumer>.<delivered>.<sseq>.<cseq>.<time>.<pending>.
func ackForm(s string) string {
	p := strings.Split(s, ".")
	if i := len(p) - 2; len(p) >= 9 && len(p[i]) == 19 {
		p[i] = "<now>"
	}
	return strings.Join(p, ".")
}

// flowForm hides the random end of a flow control subject.
func flowForm(s string) string {
	p := strings.Split(s, ".")
	last := p[len(p)-1]
	p[len(p)-1] = fmt.Sprintf("<%d characters>", len(last))
	return strings.Join(p, ".")
}

// moments are the fields that hold the time of something that just happened.
var moments = []string{"created", "ts", "first_ts", "last_ts", "last_active", "time"}

// flatten gives one "path = value" line for each value of a JSON object, in the order of the text.
func flatten(b []byte, name *string) ([]string, bool) {
	d := json.NewDecoder(bytes.NewReader(b))
	d.UseNumber()
	var out []string
	var value func(path, key string) error
	value = func(path, key string) error {
		tok, err := d.Token()
		if err != nil {
			return err
		}
		switch v := tok.(type) {
		case json.Delim:
			n := 0
			for ; d.More(); n++ {
				if v == '[' {
					err = value(fmt.Sprintf("%s[%d]", path, n), "")
				} else {
					var k json.Token
					if k, err = d.Token(); err != nil {
						return err
					}
					err = value(strings.TrimPrefix(path+"."+k.(string), "."), k.(string))
				}
				if err != nil {
					return err
				}
			}
			if n == 0 {
				out = append(out, path+" = "+map[json.Delim]string{'[': "[]", '{': "{}"}[v])
			}
			_, err = d.Token()
			return err
		case string:
			switch {
			case slices.Contains(moments, key):
				v = now(v)
			case key == "_nats.ver" && version.MatchString(v):
				v = "<version>"
			case key == "name" && madeUp.MatchString(v):
				*name = v
			case strings.HasPrefix(v, "$JS.SNAPSHOT.RESTORE."):
				v = flowForm(v)
			}
			out = append(out, path+" = "+shorten(v))
		case json.Number:
			s := v.String()
			if key == "pause_remaining" && len(s) > 6 {
				s = "<time left>"
			}
			out = append(out, path+" = "+s)
		default:
			out = append(out, fmt.Sprintf("%s = %v", path, v))
		}
		return nil
	}
	if err := value("", ""); err != nil || d.InputOffset() != int64(len(b)) {
		return nil, false
	}
	return out, true
}

func shorten(s string) string {
	if len(s) > 1000 {
		return quote([]byte(s))
	}
	return strconv.Quote(s)
}

// Slack is how far apart the arrival times of a Timed step may be.
const Slack = 120 * time.Millisecond

// Equal compares the lines, and the times of the steps that ask for it.
func (t *JSTranscript) Equal(o *JSTranscript, sc *JSScenario) bool {
	return slices.EqualFunc(t.Lines, o.Lines, slices.Equal) && len(t.late(o, sc)) == 0
}

func (t *JSTranscript) late(o *JSTranscript, sc *JSScenario) (out []string) {
	for i, st := range sc.Steps {
		if !st.Timed || len(t.Times[i]) != len(o.Times[i]) {
			continue
		}
		for j, a := range t.Times[i] {
			if b := o.Times[i][j]; (a - b).Abs() > Slack {
				out = append(out, fmt.Sprintf("step %d, message %d: after %d ms and %d ms", i+1, j+1, a.Milliseconds(), b.Milliseconds()))
			}
		}
	}
	return out
}

// Diff shows the steps, with the lines that only one server sent.
func (t *JSTranscript) Diff(o *JSTranscript, sc *JSScenario, all bool) string {
	var sb strings.Builder
	for i, st := range sc.Steps {
		a, b := t.Lines[i], o.Lines[i]
		if !all && slices.Equal(a, b) && !st.Restart {
			fmt.Fprintf(&sb, "%s >> %s\n", st.Conn, brief(st.Data, sc.ID, 160))
			continue
		}
		what := st.Conn + " >> " + brief(st.Data, sc.ID, 1000)
		if st.Restart {
			what = "(restart)"
		}
		sb.WriteString(what + "\n")
		for _, l := range diffLines(a, b) {
			if all || l[0] != ' ' || strings.HasPrefix(l[2:], "MSG") || strings.HasPrefix(l[2:], "HMSG") {
				sb.WriteString("   " + l + "\n")
			}
		}
	}
	for _, l := range t.late(o, sc) {
		sb.WriteString("times differ: " + l + "\n")
	}
	return sb.String()
}

// Hide writes "S" for the name of the scenario, as in transcripts.
func Hide(s, id string) string { return strings.ReplaceAll(s, id, "S") }

func brief(s, id string, n int) string {
	s = Hide(s, id)
	if len(s) > n {
		s = s[:n] + "..."
	}
	return strconv.Quote(s)
}

// diffLines marks the lines of a alone with "-" and those of b alone with "+".
func diffLines(a, b []string) (out []string) {
	n, m := len(a), len(b)
	if n*m > 4_000_000 {
		return append([]string{fmt.Sprintf("- %d lines", n)}, fmt.Sprintf("+ %d lines", m))
	}
	lcs := make([][]int32, n+1)
	for i := range lcs {
		lcs[i] = make([]int32, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			if a[i] == b[j] {
				lcs[i][j] = lcs[i+1][j+1] + 1
			} else {
				lcs[i][j] = max(lcs[i+1][j], lcs[i][j+1])
			}
		}
	}
	i, j := 0, 0
	for i < n || j < m {
		switch {
		case i < n && j < m && a[i] == b[j]:
			out = append(out, "  "+a[i])
			i, j = i+1, j+1
		case j == m || i < n && lcs[i+1][j] >= lcs[i][j+1]:
			out = append(out, "- "+a[i])
			i++
		default:
			out = append(out, "+ "+b[j])
			j++
		}
	}
	return out
}
