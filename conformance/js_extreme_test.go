package conformance

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/wire"
)

const (
	i64 = "9223372036854775807"
	u64 = "18446744073709551615"
)

var (
	ofI64  = []string{i64, "9223372036854775806", "0", "1", "-1", "-9223372036854775808", "9223372036854775808"}
	ofU64  = []string{u64, "18446744073709551614", "18446744073709551613", i64, "9223372036854775808", "0", "1", "-1", "18446744073709551616"}
	ofI32  = []string{"2147483647", "2147483646", "0", "1", "-1", "-2147483648", "2147483648", i64}
	ofTime = []string{"2262-04-11T23:47:16Z", "2262-04-11T23:47:17Z", "9999-12-31T23:59:59Z", "1970-01-01T00:00:00Z", "1677-09-21T00:12:43Z", "0001-01-01T00:00:00Z", "0000-01-01T00:00:00Z"}
)

// extreme is one number that a client chooses, {V} in the steps.
type extreme struct {
	name   string
	values []string
	steps  []js
	loose  []string // values for which time decides the answers: the server must only live on
}

// extremes puts every number of a client at the ends of its range. After each, there is a publish, a
// delete and a restart.
func extremes() []extreme {
	restart := js{restart: true}
	all := next(`{"batch":9,"no_wait":true}`, 9)
	all.status = true
	gone := func(seq string) js { return api("STREAM.MSG.DELETE.§", `{"seq":`+seq+`}`) }
	ofStream := func(name, field, seq string, values []string) extreme {
		return extreme{name: name, values: values, steps: []js{stream(field), put("§.1", "a"), put("§.2", "b", "Nats-Msg-Id: x"), put("§.2", "b", "Nats-Msg-Id: x"), info(), api("STREAM.MSG.GET.§", `{"last_by_subj":"§.1"}`),
			consumer(explicit), next("1", 1), confirmed(1, ""), gone(seq), info(), cinfo(), restart, info(), cinfo(), put("§.1", "c"), pause(ms(100)), all, gone(seq), api("STREAM.PURGE.§", ""), put("§.1", "d"), info(), restart, info(), put("§.1", "e")}}
	}
	ofConsumer := func(name, field string, values []string, loose ...string) extreme {
		return extreme{name: name, values: values, loose: loose, steps: []js{stream(""), fill3(4), consumer(field), cinfo(), next(`{"batch":2,"no_wait":true}`, 2), confirmed(1, ""), ack(2, "-NAK"), cinfo(), next(`{"batch":1,"no_wait":true}`, 1), put("§.1", "a"), gone("3"),
			restart, info(), cinfo(), all, put("§.1", "b"), pause(ms(100)), cinfo(), api("CONSUMER.DELETE.§.C", ""), info()}}
	}
	ofPush := func(name, field string, values []string, loose ...string) extreme {
		return extreme{name: name, values: values, loose: loose, steps: []js{stream(""), fill3(2), hear(), consumer(push + "," + explicit + "," + field), on("p", 2), cinfo(), put("§.1", "a"), gone("1"), restart, info(), put("§.1", "b"), cinfo()}}
	}
	// ofRequest sends one request to a stream with five messages, two of them delivered.
	ofRequest := func(name string, values []string, loose []string, steps ...js) extreme {
		before := []js{stream(`"allow_direct":true`), fill3(5), consumer(explicit), next("2", 2)}
		after := []js{info(), cinfo(), put("§.1", "a"), gone("5"), restart, info(), cinfo(), put("§.1", "b")}
		return extreme{name, values, slices.Concat(before, steps, after), loose}
	}
	return []extreme{
		ofStream("max_age", `"max_age":{V}`, "1", ofI64),
		ofStream("duplicate_window", `"duplicate_window":{V}`, "1", ofI64),
		ofStream("max_age and duplicate_window", `"max_age":{V},"duplicate_window":{V}`, "1", ofI64),
		ofStream("first_seq", `"first_seq":{V}`, "{V}", ofU64),
		ofStream("max_bytes", `"max_bytes":{V}`, "1", ofI64),
		ofStream("max_msgs", `"max_msgs":{V}`, "1", ofI64),
		ofStream("max_msgs_per_subject", `"max_msgs_per_subject":{V}`, "1", ofI64),
		ofStream("max_msg_size", `"max_msg_size":{V}`, "1", ofI32),
		ofStream("max_consumers", `"max_consumers":{V}`, "1", ofI64),
		ofStream("consumer_limits", `"consumer_limits":{"inactive_threshold":{V},"max_ack_pending":5}`, "1", ofI64),
		{name: "update max_age", values: ofI64, steps: []js{stream(""), fill3(3), api("STREAM.UPDATE.§", streamConfig(`"max_age":{V}`)), put("§.1", "a"), gone("1"), info(), restart, info(), put("§.1", "b")}},

		ofConsumer("ack_wait", explicit+`,"ack_wait":{V}`, ofI64, "1"),
		ofConsumer("backoff", explicit+`,"max_deliver":5,"backoff":[{V}]`, ofI64, "1", "0", "-1", "-9223372036854775808"),
		ofConsumer("backoff, second", explicit+`,"max_deliver":5,"backoff":[60000000000,{V}]`, ofI64, "1", "0", "-1", "-9223372036854775808"),
		ofConsumer("inactive_threshold", explicit+`,"inactive_threshold":{V}`, ofI64, "1"),
		ofConsumer("opt_start_seq", explicit+`,"deliver_policy":"by_start_sequence","opt_start_seq":{V}`, ofU64),
		ofConsumer("opt_start_time", explicit+`,"deliver_policy":"by_start_time","opt_start_time":"{V}"`, ofTime),
		ofConsumer("max_deliver", explicit+`,"max_deliver":{V}`, ofI64),
		ofConsumer("max_ack_pending", explicit+`,"max_ack_pending":{V}`, ofI64, "1"),
		ofConsumer("max_waiting", explicit+`,"max_waiting":{V}`, ofI64),
		ofConsumer("max_batch", explicit+`,"max_batch":{V}`, ofI64),
		ofConsumer("max_expires", explicit+`,"max_expires":{V}`, ofI64),
		ofConsumer("consumer max_bytes", explicit+`,"max_bytes":{V}`, ofI64),
		ofPush("idle_heartbeat", `"idle_heartbeat":{V}`, ofI64),
		ofPush("rate_limit_bps", `"rate_limit_bps":{V}`, ofU64, "1"),

		ofRequest("expires", ofI64, []string{"1"}, next(`{"batch":2,"expires":{V}}`, 2), next(`{"batch":2,"expires":{V}}`, 1).by("b"), cinfo(), put("§.1", "late"), on("b", 1), cinfo()),
		ofRequest("pull batch", ofI64, nil, next(`{"batch":{V},"no_wait":true}`, 4)),
		ofRequest("pull batch with max_batch", ofI64, nil, consumer(explicit+`,"max_batch":2`), next(`{"batch":{V},"no_wait":true}`, 4)),
		ofRequest("pull max_bytes", ofI64, nil, next(`{"batch":9,"no_wait":true,"max_bytes":{V}}`, 4)),
		ofRequest("pull heartbeat", ofI64, []string{"1"}, next(`{"batch":9,"expires":{V},"idle_heartbeat":{V}}`, 1).by("b"), next(`{"batch":9,"expires":500000000,"idle_heartbeat":{V}}`, 1).by("c")),
		ofRequest("nak delay", ofI64, []string{"1"}, ack(1, `-NAK {"delay":{V}}`), cinfo(), next(`{"batch":9,"no_wait":true}`, 5), ack(2, `-NAK {"delay":{V}}`), cinfo()),
		ofRequest("next after ack", ofI64, nil, ack(1, `+NXT {"batch":{V},"no_wait":true}`)),
		ofRequest("get by seq", ofU64, nil, api("STREAM.MSG.GET.§", `{"seq":{V}}`), api("STREAM.MSG.GET.§", `{"seq":{V},"next_by_subj":"§.1"}`), api("DIRECT.GET.§", `{"seq":{V}}`), api("DIRECT.GET.§", `{"seq":{V},"next_by_subj":"§.1"}`)),
		ofRequest("get a batch", ofI64, nil, api("DIRECT.GET.§", `{"seq":1,"batch":{V}}`).gets(6), api("DIRECT.GET.§", `{"seq":1,"batch":9,"max_bytes":{V}}`).gets(6)),
		ofRequest("get up to seq", ofU64, nil, api("DIRECT.GET.§", `{"multi_last":["§.>"],"up_to_seq":{V}}`).gets(4)),
		ofRequest("delete by seq", ofU64, nil, gone("{V}")),
		ofRequest("purge up to seq", ofU64, nil, api("STREAM.PURGE.§", `{"seq":{V}}`)),
		ofRequest("purge keep", ofU64, nil, api("STREAM.PURGE.§", `{"keep":{V}}`)),
		ofRequest("purge a subject keep", ofU64, nil, api("STREAM.PURGE.§", `{"filter":"§.1","keep":{V}}`)),
		ofRequest("offset", ofI64, nil, api("CONSUMER.NAMES.§", `{"offset":{V}}`), api("CONSUMER.LIST.§", `{"offset":{V}}`), api("STREAM.INFO.§", `{"subjects_filter":">","offset":{V}}`)),
		ofRequest("expected sequence", ofU64, nil, put("§.1", "x", "Nats-Expected-Last-Sequence: {V}"), put("§.1", "x", "Nats-Expected-Last-Subject-Sequence: {V}")),
		ofRequest("ack subject", ofU64, nil, cast("$JS.ACK.§.C.{V}.{V}.{V}.{V}.{V}", ""), cast("$JS.ACK.§.C.1.1.{V}.1.0", ""), cast("$JS.ACK.§.C.1.{V}.1.1.0", "-NAK"), cast("$JS.ACK.§.C.{V}.1.1.1.0", "+WPI")),
		ofRequest("pause_until", ofTime, nil, api("CONSUMER.PAUSE.§.C", `{"pause_until":"{V}"}`), next(`{"batch":1,"no_wait":true}`, 1)),
	}
}

func TestJSExtremes(t *testing.T) {
	t.Parallel()
	for _, storage := range storages() {
		for _, x := range extremes() {
			t.Run(storage+"/"+x.name, func(group *testing.T) {
				group.Parallel()
				l := on1(storage, "X")
				values := x.values
				if !*allOfJS {
					values = values[:1]
				}
				for _, v := range values {
					var steps []js
					for _, s := range x.steps {
						for _, text := range []*string{&s.subject, &s.head, &s.body, &s.raw} {
							*text = strings.ReplaceAll(*text, "{V}", v)
						}
						steps = append(steps, s)
					}
					l.add(x.name+" "+v, steps...)
				}
				var ref, got *natsd.Server
				for i, sc := range l.all {
					group.Run(values[i], func(t *testing.T) { survive(t, group, sc, &ref, &got, slices.Contains(x.loose, values[i])) })
				}
			})
		}
	}
}

// survive plays a scenario that may kill a server. A server that died gets a successor with an empty store.
func survive(t, group *testing.T, sc *wire.JSScenario, ref, got **natsd.Server, loose bool) {
	play := func(s **natsd.Server, path string, sc *wire.JSScenario, like *wire.JSTranscript) (*wire.JSTranscript, error) {
		if *s == nil {
			started, err := natsd.Start(path, "-js", "-sd", group.TempDir(), "-c", configFile(group, "server_name: one\n"))
			must(t, err)
			group.Cleanup(func() { started.Stop() }) // TestMain tells if it ended before
			*s = started
		}
		tr, err := wire.RunJS(jsServer(*s, sc.ID), sc, 2*quiet, like)
		if err == nil {
			ask := wire.JSStep{Conn: "z", Want: 1, Data: fmt.Sprintf("PUB $JS.API.STREAM.DELETE.%s _I.%s.z.1 0\r\n\r\n", sc.ID, sc.ID)}
			var last *wire.JSTranscript
			if last, err = wire.RunJS(jsServer(*s, sc.ID), &wire.JSScenario{ID: sc.ID, Steps: []wire.JSStep{ask}}, 0, nil); err == nil && len(last.Times[0]) == 0 {
				err = fmt.Errorf("no answer to a last request")
			}
		}
		if err != nil {
			err = fmt.Errorf("%w\n%s", err, (*s).Log())
			(*s).MayEnd() // the caller judges
			(*s).Kill()
			*s = nil
		}
		return tr, err
	}
	want, err := play(ref, *goPath, sc, nil)
	if err != nil {
		t.Logf("the Go server does not survive this: %v", err)
	}
	if *bloodPath == "" {
		return
	}
	have, err2 := play(got, *bloodPath, sc, want)
	if err2 != nil {
		t.Fatalf("the Blood server does not survive this: %v", err2)
	}
	if err != nil || loose || have.Equal(want, sc) {
		return
	}
	if jsFar[sc.Name] != "" { // the store of the Go server is damaged by now
		(*ref).Kill()
		*ref = nil
	}
	if w := accept(t, sc, want, have, func(sc *wire.JSScenario) *wire.JSTranscript {
		tr, err := play(ref, *goPath, sc, have)
		must(t, err)
		return tr
	}); w != nil {
		want = w
	}
	if !have.Equal(want, sc) {
		t.Errorf("- go, + blood\n%s", want.Diff(have, sc, false))
	}
}
