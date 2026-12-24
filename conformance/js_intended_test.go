package conformance

import (
	"fmt"
	"maps"
	"math"
	"math/big"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"nats-blood/conformance/internal/wire"
)

// jsRule is one kind of request that the Blood server answers unlike Go on purpose. Everything else in a
// scenario with such a request is still compared.
type jsRule struct {
	reason  string
	request *regexp.Regexp
	// answer is what the Blood server says, all of it but the line with the subject and the "type" of
	// an API answer. {1} is the first group of the request.
	answer []string
}

const (
	whyScope   = "Out of scope for this server. It refuses the setting by name, instead of accepting and ignoring it."
	whyUnknown = "Nobody listens to this subject, and the client learns it at once. The Go server says nothing, and the client waits for its timeout."
	whyLong    = "A name is at most 255 bytes long. The Go server checks it only for a durable consumer, and then the file system refuses the folder."
	whyLast    = "No message could follow. The Go server accepts the first one, and goes on with sequence 0."
	whyBeat    = "The heartbeat is longer than the request. The Go server overflows when it compares them, and waits for the end of the request."
	whyCall    = "The call is out of scope, and refused before its body is read."
)

func apiError(code, number, text string) []string {
	return []string{"error.code = " + code, "error.err_code = " + number, `error.description = "` + text + `"`}
}

func unsupported(code, field string) []string {
	return apiError("500", code, `field \"`+field+`\" is not supported by this server`)
}

func setting(call, fields string) *regexp.Regexp {
	return regexp.MustCompile(`(?s)^H?PUB \$JS\.API\.` + call + `\.\S+ .*(?:` + fields + `)`)
}

var jsRules = []jsRule{
	{whyScope, setting(`STREAM\.(?:CREATE|UPDATE)`, `"(mirror|sources|placement|compression|subject_transform|republish|allow_msg_ttl|subject_delete_marker_ttl|allow_msg_counter|allow_atomic|allow_batched|allow_msg_schedules|persist_mode)":`), unsupported("10052", "{1}")},
	{whyScope, setting(`CONSUMER\.CREATE`, `"(priority_policy)":`), unsupported("10012", "{1}")},
	{whyScope, setting(`CONSUMER\.CREATE`, `"(priority_groups|priority_timeout|direct|sourcing)":`), unsupported("10012", "config.{1}")},
	{whyScope, setting(`CONSUMER\.CREATE`, `"ack_policy":"flow_control"`), unsupported("10012", "ack_policy: flow_control")},
	{whyLast, setting(`STREAM\.CREATE`, `"first_seq":18446744073709551615\b`), apiError("500", "10052", "first sequence is too large")},
	{whyLong, regexp.MustCompile(`^PUB \$JS\.API\.CONSUMER\.CREATE\.S\.n{256} `), apiError("400", "10102", "consumer name is too long, maximum allowed is 255")},
	{whyBeat, regexp.MustCompile(`(?s)^PUB \$JS\.API\.CONSUMER\.MSG\.NEXT\.\S+ .*"expires":500000000,"idle_heartbeat":922337203685477580[67]\}`), []string{`HMSG "NATS/1.0 400 Bad Request - heartbeat value too large\r\n\r\n" ""`}},
	{whyCall, setting(`STREAM\.SNAPSHOT`, ``), apiError("400", "10003", "bad request")},
	{whyCall, setting(`STREAM\.RESTORE`, ``), append(apiError("400", "10003", "bad request"), `deliver_subject = ""`)},
	{whyCall, setting(`CONSUMER\.RESET`, ``), append([]string{`type = "io.nats.jetstream.api.v1.consumer_reset_response"`}, apiError("400", "10003", "bad request")...)},
	{whyCall, setting(`CONSUMER\.UNPIN`, ``), apiError("404", "10014", "consumer not found")},
	{whyUnknown, regexp.MustCompile(`^PUB (\$JS\.API\.(?:INFO\.x|stream\.info\.S)) `), []string{`HMSG "NATS/1.0 503\r\nNats-Subject: {1}\r\n\r\n" ""`}},
}

// jsInstead is what to ask the Go server instead, in scenarios whose request it refuses on purpose.
// `shown` is how the Blood server shows the value, when that is not as it was sent.
var jsInstead = map[string]struct{ value, other, shown, reason string }{
	`create/"max_bytes":9223372036854775807`:         {"9223372036854775807", "1000000            ", "", whyFree},
	"max_bytes 9223372036854775807":                  {"9223372036854775807", "1000000            ", "", whyFree},
	"max_bytes 9223372036854775806":                  {"9223372036854775806", "1000000            ", "", whyFree},
	"pull batch -9223372036854775808":                {"-9223372036854775808", "-1                  ", "-1", whyLeast},
	"pull batch with max_batch -9223372036854775808": {"-9223372036854775808", "-1                  ", "-1", whyLeast},
	"opt_start_time 2262-04-11T23:47:17Z":            {`"2262-04-11T23:47:17Z"`, `"2262-04-11T23:47:16Z"`, `"` + lastTime + `"`, whyFuture},
	"opt_start_time 9999-12-31T23:59:59Z":            {`"9999-12-31T23:59:59Z"`, `"2262-04-11T23:47:16Z"`, `"` + lastTime + `"`, whyFuture},
	"opt_start_time 1677-09-21T00:12:43Z":            {`"1677-09-21T00:12:43Z"`, `"0001-01-01T00:00:00Z"`, `"0001-01-01T00:00:00Z"`, whyPast},
	"opt_start_time 0000-01-01T00:00:00Z":            {`"0000-01-01T00:00:00Z"`, `"0001-01-01T00:00:00Z"`, `"0001-01-01T00:00:00Z"`, whyPast},
	"pause_until 1677-09-21T00:12:43Z":               {`"1677-09-21T00:12:43Z"`, `"0001-01-01T00:00:00Z"`, `"0001-01-01T00:00:00Z"`, whyPast},
	"pause_until 0000-01-01T00:00:00Z":               {`"0000-01-01T00:00:00Z"`, `"0001-01-01T00:00:00Z"`, `"0001-01-01T00:00:00Z"`, whyPast},
}

const (
	whyFree    = "Without max_file there is no limit here. The Go server takes three quarters of the free disk space as the limit, and refuses."
	whyLeast   = "This batch counts as one message, like every other negative batch. The Go server overflows, delivers all messages and passes max_batch."
	whyFuture  = "Times end in 2262. Nothing is delivered before then, as the date asks for. The Go server overflows and starts at the first message."
	whyPast    = "Times begin in 1677, and an earlier one counts as none. No real client sends one."
	whyRange   = "Times are kept in nanoseconds since 1970, which end in 2262. The Go server shows a later one as it was sent."
	whyInstant = "The start time is kept as an instant, without the offset that the client wrote, and shown in UTC."
	whyBound   = "The Blood server looks at once who listens on a new deliver subject. The Go server looks later."
)

const lastTime = "2262-04-11T23:47:16.854775807Z"

var farAway = regexp.MustCompile(`^\s*((?:config\.)?pause_until) = "([^"]*)"$`)

// reconcile compares two answers line by line, and says why they may differ.
func reconcile(request string, ref, got []string) string {
	why := ""
	if i := slices.IndexFunc(got, func(l string) bool { return strings.TrimSpace(l) == "push_bound = true" }); i >= 0 && strings.Contains(request, `CONSUMER.CREATE.`) && len(got) == len(ref)+1 {
		got, why = slices.Delete(slices.Clone(got), i, i+1), whyBound
	}
	if len(got) != len(ref) {
		return ""
	}
	instant := func(l string) (time.Time, bool) {
		v, ok := strings.CutPrefix(strings.TrimSpace(l), "config.opt_start_time = ")
		if !ok {
			return time.Time{}, false
		}
		at, err := time.Parse(time.RFC3339Nano, strings.Trim(v, `"`))
		return at, err == nil
	}
	for i := range ref {
		if ref[i] == got[i] {
			continue
		}
		if a, b := farAway.FindStringSubmatch(ref[i]), farAway.FindStringSubmatch(got[i]); a != nil && b != nil && a[1] == b[1] && b[2] == lastTime {
			if at, err := time.Parse(time.RFC3339Nano, a[2]); err == nil && at.Year() >= 2262 {
				why = whyRange
				continue
			}
		}
		a, ok := instant(ref[i])
		b, ok2 := instant(got[i])
		if !ok || !ok2 || !a.Equal(b) || b.Location() != time.UTC {
			return ""
		}
		why = whyInstant
	}
	return why
}

// jsAccepted counts the scenarios with an accepted difference, by its kind.
var jsAccepted struct {
	sync.Mutex
	kinds map[string]int
}

func countAccepted(kind string) {
	jsAccepted.Lock()
	defer jsAccepted.Unlock()
	if jsAccepted.kinds == nil {
		jsAccepted.kinds = map[string]int{}
	}
	jsAccepted.kinds[kind]++
}

func printAccepted() {
	for _, kind := range slices.Sorted(maps.Keys(jsAccepted.kinds)) {
		fmt.Printf("accepted JetStream difference in %d scenarios: %s\n", jsAccepted.kinds[kind], kind)
	}
}

// replyLine is the first line of an answer to an API request, `kind` is MSG or HMSG.
func replyLine(kind, request string) string {
	head, _, _ := strings.Cut(request, "\r\n")
	p := strings.Fields(head)
	if len(p) < 3 {
		return ""
	}
	return kind + " " + p[2] + " 1"
}

// expected is the recorded answer to a request, or nil.
func (r *jsRule) expected(request string, ref []string) []string {
	m := r.request.FindStringSubmatch(request)
	if m == nil {
		return nil
	}
	out := []string{replyLine("MSG", request)}
	for _, l := range ref {
		if strings.HasPrefix(strings.TrimSpace(l), "type = ") {
			out = append(out, strings.TrimSpace(l))
		}
	}
	for _, l := range r.answer {
		if strings.HasPrefix(l, "HMSG") {
			out = nil
			l = replyLine("HMSG", request) + l[4:]
		}
		for i, v := range m[1:] {
			l = strings.ReplaceAll(l, "{"+string(rune('1'+i))+"}", v)
		}
		out = append(out, l)
	}
	return out
}

// accept takes the intended differences out: it gives what the Blood server must have said, and nil
// when no rule is about this scenario.
func accept(t *testing.T, sc *wire.JSScenario, ref, got *wire.JSTranscript, play func(*wire.JSScenario) *wire.JSTranscript) *wire.JSTranscript {
	refused := func(lines []string) bool {
		return slices.ContainsFunc(lines, func(l string) bool { return strings.HasPrefix(strings.TrimSpace(l), "error.code") })
	}
	taken := map[int]string{}
	onlyGo := false
	without := *sc
	without.Steps = slices.Clone(sc.Steps)
	for i, st := range sc.Steps {
		if slices.Equal(ref.Lines[i], got.Lines[i]) {
			continue
		}
		request := wire.Hide(st.Data, sc.ID)
		if why := reconcile(request, ref.Lines[i], got.Lines[i]); why != "" {
			taken[i] = why
			continue
		}
		for k := range jsRules {
			if want := jsRules[k].expected(request, ref.Lines[i]); want != nil && slices.Equal(want, trimmed(got.Lines[i])) {
				taken[i] = jsRules[k].reason
				if len(ref.Lines[i]) > 0 && !refused(ref.Lines[i]) {
					onlyGo = true
					without.Steps[i].Data, without.Steps[i].Want = "", 0
				}
				break
			}
		}
	}
	if seq, ok := jsFar[sc.Name]; ok {
		countAccepted(whyFar)
		t.Logf("intended difference: %s", whyFar)
		return farSequence(sc, seq, got, play)
	}
	if x, ok := jsUpTo[sc.Name]; ok {
		countAccepted(whyUpTo)
		t.Logf("intended difference: %s", whyUpTo)
		return upToLast(sc, x.seq, x.last, play)
	}
	if why, ok := jsKept[sc.Name]; ok {
		countAccepted(why)
		t.Logf("intended difference: %s", why)
		return withoutRestart(sc, play)
	}
	if o, ok := jsInstead[sc.Name]; ok {
		for i := range without.Steps {
			without.Steps[i].Data = strings.ReplaceAll(sc.Steps[i].Data, o.value, o.other)
		}
		want := play(&without)
		for i := range want.Lines {
			for k, l := range want.Lines[i] {
				want.Lines[i][k] = strings.ReplaceAll(l, " = "+strings.TrimSpace(o.other), " = "+or(o.shown, o.value))
			}
		}
		countAccepted(o.reason)
		t.Logf("intended difference: %s", o.reason)
		return want
	}
	if len(taken) == 0 {
		return nil
	}
	want := *ref
	if onlyGo { // what follows is as if nobody had asked
		want = *play(&without)
	}
	kinds := map[string]bool{}
	for i, why := range taken {
		if why == whyScope && refused(ref.Lines[i]) {
			why += " Go refuses this request too, for another reason."
		}
		kinds[why] = true
	}
	for why := range kinds {
		countAccepted(why)
	}
	want.Lines, want.Times = slices.Clone(want.Lines), slices.Clone(want.Times)
	for i, why := range taken {
		want.Lines[i], want.Times[i] = got.Lines[i], got.Times[i]
		t.Logf("intended difference in step %d: %s", i+1, why)
	}
	return &want
}

const (
	whyUpTo    = "The messages exist. The Go server finds none in a file stream when the number is past the last one, and finds them in memory."
	whyStart   = "The start is kept over a restart. The Go server forgets a start that lies ahead of the stream, or the consumer."
	whyRefused = "The consumer refused the message, and gets it again soon after a restart. The Go server forgets that, and waits for the end of ack_wait."
	whyFar     = "The Go server loses track of sequences from 2^63 - 1 on: messages, and consumers after a restart. This server keeps them, and refuses to store when no sequence is left, instead of going on with 0."
	near       = 5000000 // the sequence that the Go server is asked for instead
	exhausted  = `error.code = 503|error.err_code = 10077|error.description = "no sequence is left"|stream = "S"|seq = 0`
)

// jsUpTo are the direct gets up to a number past the last message of the stream.
var jsUpTo = map[string]struct{ seq, last string }{
	`direct get/batch {"multi_last":["§.>"],"up_to_seq":99}`: {"99", "9"},
}

// jsKept are the scenarios in which the Go server forgets something at a restart.
var jsKept = map[string]string{
	"consumer that starts ahead of the stream": whyStart,
	"consumer, refused":                        whyRefused,
}

// jsFar are the scenarios with such a sequence.
var jsFar = map[string]string{}

func init() {
	for _, seq := range []string{"9223372036854775807", "9223372036854775808", "18446744073709551613", "18446744073709551614"} {
		jsFar["first_seq "+seq] = seq
		jsFar["purge up to seq "+seq] = seq
	}
	jsFar["purge up to seq 18446744073709551615"] = "18446744073709551615"
	for _, seq := range []string{"9223372036854775807", "9223372036854775808", "18446744073709551613", "18446744073709551614", "18446744073709551615"} {
		jsUpTo["get up to seq "+seq] = struct{ seq, last string }{seq, "5"}
		jsKept["opt_start_seq "+seq] = whyStart
	}
}

var (
	nearby = regexp.MustCompile(`\b(?:4999\d{3}|5000\d{3})\b`)
	stored = regexp.MustCompile(`(?m)^\s*seq = (\d+)$`)
)

// farSequence is what the Go server answers around a sequence that it can handle, moved to `seq`.
// Where that would be the last number or more, the message must be refused.
func farSequence(sc *wire.JSScenario, seq string, got *wire.JSTranscript, play func(*wire.JSScenario) *wire.JSTranscript) *wire.JSTranscript {
	first, _ := new(big.Int).SetString(seq, 10)
	last := new(big.Int).SetUint64(math.MaxUint64)
	move := func(n string) *big.Int {
		at, _ := new(big.Int).SetString(n, 10)
		return at.Add(at, first).Sub(at, big.NewInt(near))
	}
	moved := *sc
	moved.Steps = slices.Clone(sc.Steps)
	for i := range moved.Steps {
		moved.Steps[i].Data = strings.ReplaceAll(moved.Steps[i].Data, seq, fmt.Sprintf("%-*d", len(seq), near))
	}
	refused := map[int]bool{}
	for i, lines := range play(&moved).Lines {
		publishes := strings.HasPrefix(moved.Steps[i].Data, "PUB "+sc.ID+".") || strings.HasPrefix(moved.Steps[i].Data, "HPUB "+sc.ID+".")
		if m := stored.FindStringSubmatch(strings.Join(lines, "\n")); publishes && m != nil && nearby.MatchString(m[1]) && move(m[1]).Cmp(last) >= 0 {
			refused[i] = true
		}
	}
	for i := range refused {
		moved.Steps[i].Data, moved.Steps[i].Want = "", 0
	}
	want := play(&moved)
	for i := range want.Lines {
		for k, l := range want.Lines[i] {
			want.Lines[i][k] = nearby.ReplaceAllStringFunc(l, func(n string) string { return move(n).String() })
		}
		if !refused[i] {
			continue
		}
		want.Lines[i] = append([]string{replyLine("MSG", wire.Hide(sc.Steps[i].Data, sc.ID))}, strings.Split(exhausted, "|")...)
		if slices.Equal(trimmed(got.Lines[i]), want.Lines[i]) {
			want.Lines[i] = got.Lines[i]
		}
	}
	return want
}

func trimmed(lines []string) (out []string) {
	for _, l := range lines {
		out = append(out, strings.TrimSpace(l))
	}
	return out
}

// upToLast is what the Go server answers when it is asked up to the last message.
func upToLast(sc *wire.JSScenario, seq, last string, play func(*wire.JSScenario) *wire.JSTranscript) *wire.JSTranscript {
	near := *sc
	near.Steps = slices.Clone(sc.Steps)
	for i := range near.Steps {
		near.Steps[i].Data = strings.ReplaceAll(near.Steps[i].Data, seq, fmt.Sprintf("%-*s", len(seq), last))
	}
	want := play(&near)
	for i := range want.Lines {
		for k, l := range want.Lines[i] {
			want.Lines[i][k] = strings.ReplaceAll(l, `Nats-UpTo-Sequence: `+last+`\r\n`, `Nats-UpTo-Sequence: `+seq+`\r\n`)
		}
	}
	return want
}

// withoutRestart is what the Go server answers when it goes on running.
func withoutRestart(sc *wire.JSScenario, play func(*wire.JSScenario) *wire.JSTranscript) *wire.JSTranscript {
	on := *sc
	on.Steps = slices.Clone(sc.Steps)
	for i := range on.Steps {
		on.Steps[i].Restart = false
	}
	return play(&on)
}
