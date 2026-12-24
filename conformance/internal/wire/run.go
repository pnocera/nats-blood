// Package wire plays byte scripts against a NATS server and records what comes back.
package wire

import (
	"bytes"
	"fmt"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// Step sends bytes on one connection, then waits for the server to have nothing more to say.
type Step struct {
	Conn string
	Data []byte
	// Part sends the bytes as their own segment and goes on without looking at the reply.
	Part bool
	// Make computes the bytes from the nonce of the connection's INFO. Data is then only what reports show.
	Make func(nonce string) []byte
	// Wait is the silence to observe before the step ends, when it is longer than usual.
	Wait time.Duration
	// Close ends the connection and waits for the server to notice.
	Close bool
}

// Scenario is a script. A connection opens at its first step.
type Scenario struct {
	Name  string
	Steps []Step
	// Pool lists connections whose messages are compared together, without order: the members of a
	// queue group, one of which is picked at random.
	Pool []string
	// Class renames subscription ids, for a queue group within one connection.
	Class map[string]string
}

// Transcript is what the server sent at each step, then after the last one.
type Transcript struct {
	Steps [][]string
	Tail  []string
	Pool  []string
}

func (t *Transcript) Equal(o *Transcript) bool {
	return slices.EqualFunc(t.Steps, o.Steps, slices.Equal) &&
		slices.Equal(t.Tail, o.Tail) && slices.Equal(t.Pool, o.Pool)
}

// Once leaves out the repetitions of a line right after itself.
func (t *Transcript) Once(line string) *Transcript {
	c := &Transcript{Tail: t.Tail, Pool: t.Pool}
	for _, lines := range t.Steps {
		var kept []string
		for i, l := range lines {
			if l != line || i == 0 || lines[i-1] != line {
				kept = append(kept, l)
			}
		}
		c.Steps = append(c.Steps, kept)
	}
	return c
}

// Lost compares two transcripts that may lack the error right before a close: a server that closes with
// bytes left to read resets the connection, and what it sent last may get lost. It returns the errors
// that a lacks and those that b lacks, and false if anything else is different.
func Lost(a, b *Transcript) (inA, inB []string, ok bool) {
	if len(a.Steps) != len(b.Steps) || !slices.Equal(a.Pool, b.Pool) {
		return nil, nil, false
	}
	compare := func(x, y []string) bool {
		for len(x) > 0 || len(y) > 0 {
			switch {
			case len(x) > 0 && len(y) > 0 && x[0] == y[0]:
				x, y = x[1:], y[1:]
			case lastWords(x, y) != "":
				inB = append(inB, lastWords(x, y))
				x = x[1:]
			case lastWords(y, x) != "":
				inA = append(inA, lastWords(y, x))
				y = y[1:]
			default:
				return false
			}
		}
		return true
	}
	for i := range a.Steps {
		if !compare(a.Steps[i], b.Steps[i]) {
			return nil, nil, false
		}
	}
	return inA, inB, compare(a.Tail, b.Tail)
}

// lastWords returns the error at the start of `full` if `short` goes on with the close after it.
func lastWords(full, short []string) string {
	if len(full) < 2 || len(short) == 0 || full[1] != short[0] || !strings.HasSuffix(full[1], "(closed)") {
		return ""
	}
	i := strings.Index(full[0], "\"-ERR ")
	if i < 0 {
		return ""
	}
	return strings.Trim(full[0][i:], "\"")
}

// Wordless tells whether a server closed a connection without saying why.
func (t *Transcript) Wordless() bool {
	for _, lines := range append(slices.Clone(t.Steps), t.Tail) {
		for i, l := range lines {
			if strings.HasSuffix(l, "(closed)") && (i == 0 || !strings.Contains(lines[i-1], "\"-ERR ")) {
				return true
			}
		}
	}
	return false
}

const (
	patience = 500 * time.Millisecond // for the reply to a PING, which some scenarios never get
	late     = 2 * time.Second        // for a line the reference has
)

type conn struct {
	name  string
	nc    net.Conn
	nonce string

	mu     sync.Mutex
	buf    []byte
	closed bool
	last   time.Time // of the last byte in either direction
	wake   chan struct{}

	sent         []byte // the last bytes sent, fewer than a PING
	pings, pongs int
	pinged       bool // the last step ended with PING, so a PONG ends the answer
	wantsInfo    bool // CONNECT asked for protocol 1, the second INFO has not come yet
	closeShown   bool
	pooled       bool
}

// Dial opens the connection called `name` of a scenario.
type Dial func(name string) (net.Conn, error)

// Clear connects without TLS.
func Clear(addr string) Dial {
	return func(string) (net.Conn, error) { return net.DialTimeout("tcp", addr, 20*time.Second) }
}

func open(dial Dial, name string) (*conn, error) {
	nc, err := dial(name)
	if err != nil {
		return nil, err
	}
	c := &conn{name: name, nc: nc, last: time.Now(), wake: make(chan struct{}, 1)}
	go c.read()
	return c, nil
}

func (c *conn) read() {
	b := make([]byte, 64<<10)
	for {
		n, err := c.nc.Read(b)
		c.mu.Lock()
		c.buf = append(c.buf, b[:n]...)
		c.last = time.Now()
		c.closed = err != nil
		c.mu.Unlock()
		select {
		case c.wake <- struct{}{}:
		default:
		}
		if err != nil {
			return
		}
	}
}

func (c *conn) send(b []byte) {
	seen := append(c.sent, b...) // a PING may be split between two steps
	c.pings += bytes.Count(bytes.ToUpper(seen), []byte("PING\r\n"))
	c.sent = bytes.Clone(seen[max(0, len(seen)-5):])
	c.pinged = bytes.HasSuffix(b, []byte("PING\r\n"))
	if bytes.Contains(b, []byte(`"protocol":1`)) {
		c.wantsInfo = true
	}
	c.mu.Lock()
	c.last = time.Now()
	c.mu.Unlock()
	c.nc.SetWriteDeadline(time.Now().Add(5 * time.Second))
	c.nc.Write(b) // a closed connection shows in the transcript
}

// look renders the bytes received since the last take.
func (c *conn) look(class map[string]string, final bool) (lines []string, frames []frame, idle time.Duration, closed bool, rest int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	frames, tail := parse(c.buf)
	idle, closed, rest = time.Since(c.last), c.closed, len(tail)
	shown := frames
	if c.pooled {
		shown = slices.DeleteFunc(slices.Clone(frames), func(f frame) bool { return f.msg })
	}
	lines = render(shown, class)
	if closed && !c.closeShown {
		final = true
	}
	if final && len(tail) > 0 {
		lines = append(lines, "unfinished: "+quote(tail))
	}
	if closed && !c.closeShown {
		lines = append(lines, "(closed)")
	}
	return lines, frames, idle, closed, rest
}

// settle waits until the server has answered. The end is known when the connection closes or when a
// final PING has its PONG; otherwise it is a silence, of `quiet` when no answer is due and longer when
// one is: the PONG, or the lines the reference holds.
func (c *conn) settle(class map[string]string, quiet time.Duration, want *[]string, final bool, wait time.Duration) ([]string, []frame) {
	for {
		lines, frames, idle, closed, rest := c.look(class, final)
		pongs, info := c.pongs, !c.wantsInfo
		for _, f := range frames {
			if f.line == "PONG" {
				pongs++
			} else if strings.HasPrefix(f.line, "INFO ") && strings.Contains(f.line, `"connect_info":true`) {
				info = true
			}
		}
		answered := closed || !final && c.pinged && pongs >= c.pings && info
		same := want == nil || slices.Equal(lines, *want)
		limit := quiet
		if !same {
			limit = max(quiet, late)
		} else if want == nil && c.pinged && !final {
			limit = max(quiet, patience)
		}
		limit = max(limit, wait)
		if same && answered && wait == 0 || closed || idle >= limit {
			c.mu.Lock()
			c.buf = c.buf[len(c.buf)-rest:]
			if closed || final {
				c.buf = nil
			}
			c.mu.Unlock()
			c.wantsInfo = !info && pongs == c.pongs
			c.pongs = pongs
			c.pings = pongs // start even: "PING \r\n" gets a PONG too, and one inside a payload gets none
			if closed {
				c.closeShown = true
			}
			return lines, frames
		}
		select {
		case <-c.wake:
		case <-time.After(2 * time.Millisecond):
		}
	}
}

// Run plays the scenario. `quiet` is the silence taken as "nothing more comes"; `ref`, when given,
// is the transcript to wait for.
func Run(dial Dial, sc *Scenario, quiet time.Duration, ref *Transcript) (*Transcript, error) {
	t := &Transcript{}
	var conns []*conn
	defer func() {
		for _, c := range conns {
			c.finish()
		}
	}()
	byName := map[string]*conn{}
	var pool []string
	take := func(c *conn, frames []frame) {
		if !c.pooled {
			return
		}
		for _, f := range frames {
			if f.msg {
				_, subject, _, rest := splitHead(f.line)
				pool = append(pool, subject+" "+rest+" "+quote(f.body))
			}
		}
	}
	for i, st := range sc.Steps {
		var want *[]string
		if ref != nil {
			want = &ref.Steps[i]
		}
		c := byName[st.Conn]
		if c == nil {
			var err error
			if c, err = open(dial, st.Conn); err != nil {
				return nil, fmt.Errorf("connection %s: %w", st.Conn, err)
			}
			c.pooled = slices.Contains(sc.Pool, st.Conn)
			byName[st.Conn] = c
			conns = append(conns, c)
			for end := time.Now().Add(5 * late); time.Now().Before(end); { // for INFO, on a busy machine
				if _, f, _, closed, _ := c.look(nil, false); len(f) > 0 || closed {
					if len(f) > 0 {
						c.nonce = nonceOf(f[0].line)
					}
					break
				}
				<-time.After(time.Millisecond)
			}
		}
		if st.Close {
			c.finish()
			c.closeShown = true
			t.Steps = append(t.Steps, nil)
			continue
		}
		data := st.Data
		if st.Make != nil {
			data = st.Make(c.nonce)
		}
		c.send(data)
		if st.Part {
			time.Sleep(1500 * time.Microsecond)
			t.Steps = append(t.Steps, nil)
			continue
		}
		lines, frames := c.settle(sc.Class, quiet, want, false, st.Wait)
		take(c, frames)
		t.Steps = append(t.Steps, lines)
	}
	for _, c := range conns {
		if c.closeShown {
			continue
		}
		var want *[]string
		if ref != nil {
			want = new([]string)
			for _, l := range ref.Tail {
				if rest, ok := strings.CutPrefix(l, c.name+": "); ok {
					*want = append(*want, rest)
				}
			}
		}
		lines, frames := c.settle(sc.Class, quiet/2, want, true, 0)
		take(c, frames)
		for _, l := range lines {
			t.Tail = append(t.Tail, c.name+": "+l)
		}
	}
	sort.Strings(pool)
	t.Pool = pool
	return t, nil
}

// finish ends the connection and waits for the server to do the same, so that the next scenario
// does not meet old subscriptions.
func (c *conn) finish() {
	if half, ok := c.nc.(interface{ CloseWrite() error }); ok {
		half.CloseWrite()
	}
	for end := time.Now().Add(patience); time.Now().Before(end); {
		c.mu.Lock()
		closed := c.closed
		c.mu.Unlock()
		if closed {
			break
		}
		select {
		case <-c.wake:
		case <-time.After(5 * time.Millisecond):
		}
	}
	c.nc.Close()
}

// SideBySide shows two transcripts of the scenario, marking the lines that differ.
func SideBySide(sc *Scenario, leftName, rightName string, left, right *Transcript) string {
	var sb strings.Builder
	const width = 62
	row := func(mark, a, b string) {
		for a != "" || b != "" {
			var x, y string
			x, a = cut(a, width)
			y, b = cut(b, width)
			fmt.Fprintf(&sb, "%s %-*s | %s\n", mark, width, x, y)
			mark = " "
		}
	}
	block := func(a, b []string) {
		for i := range max(len(a), len(b)) {
			var x, y string
			if i < len(a) {
				x = a[i]
			}
			if i < len(b) {
				y = b[i]
			}
			mark := " "
			if x != y {
				mark = "!"
			}
			row(mark, x, y)
		}
	}
	row(" ", leftName, rightName)
	for i, st := range sc.Steps {
		note := ""
		if st.Part {
			note = "   (not waiting)"
		} else if st.Close {
			note = "   (disconnects)"
		}
		fmt.Fprintf(&sb, "%s >> %s%s\n", st.Conn, quote(st.Data), note)
		block(left.Steps[i], right.Steps[i])
	}
	if len(left.Tail)+len(right.Tail) > 0 {
		sb.WriteString("-- after the last step\n")
		block(left.Tail, right.Tail)
	}
	if len(left.Pool)+len(right.Pool) > 0 {
		fmt.Fprintf(&sb, "-- messages received by %s together, sorted\n", strings.Join(sc.Pool, ", "))
		block(left.Pool, right.Pool)
	}
	return sb.String()
}

func cut(s string, n int) (string, string) {
	if len(s) <= n {
		return s, ""
	}
	return s[:n], s[n:]
}
