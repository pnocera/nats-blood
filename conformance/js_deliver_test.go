package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestJSDelivery(t *testing.T) {
	for _, storage := range storages() {
		t.Run(storage, func(t *testing.T) {
			l := on1(storage, "V")
			l.timing = true
			pulls(l)
			pushes(l)
			acks(l)
			retentions(l)
			playJS(t, l, "", 16)
		})
	}
}

// next asks consumer C for messages, and waits for n of them, statuses included.
func next(body string, n int) js { return api("CONSUMER.MSG.NEXT.§.C", body).gets(n) }

// ack answers the nth message delivered in the scenario. confirmed asks for a reply.
func ack(n int, body string) js { return cast(fmt.Sprintf("{ack:%d}", n), body) }
func confirmed(n int, body string) js {
	return js{subject: fmt.Sprintf("{ack:%d}", n), body: body, want: 1}
}

const (
	explicit = `"ack_policy":"explicit"`
	push     = `"deliver_subject":"p.§"`
	hb       = `"idle_heartbeat":200000000`
)

// hear subscribes connection p to the delivery subject of a push consumer.
func hear() js { return say("p", "SUB p.§ 5\r\n", 0) }

func ms(n int) time.Duration { return time.Duration(n) * time.Millisecond }

func pulls(l *jsList) {
	one := func(name, config string, steps ...js) {
		l.add("pull/"+name, append([]js{stream(""), fill3(6), consumer(config)}, steps...)...)
	}
	for _, body := range []string{``, `1`, `3`, `0`, `-1`, `x`, `{}`, `null`, `[]`, `{"batch":1}`, `{"batch":3}`, `{"batch":0}`, `{"batch":-1}`, `{"batch":"3"}`, `{"no_wait":true}`, `{"batch":4,"no_wait":true}`, `{"batch":10,"no_wait":true}`, `{"batch":10,"expires":200000000}`,
		`{"batch":10,"expires":200000000,"no_wait":true}`, `{"batch":3,"expires":200000000}`, `{"expires":-1}`, `{"batch":2,"max_bytes":100}`, `{"batch":10,"max_bytes":100,"expires":200000000}`, `{"batch":10,"max_bytes":1}`, `{"batch":10,"max_bytes":1,"no_wait":true}`, `{"max_bytes":-1}`,
		`{"batch":10,"idle_heartbeat":100000000,"expires":250000000}`, `{"batch":10,"idle_heartbeat":100000000}`, `{"batch":10,"idle_heartbeat":200000000,"expires":250000000}`, `{"batch":10,"idle_heartbeat":-1,"expires":250000000}`, `{"other":1}`, `{"batch":1,"group":"g"}`, `{"batch":1,"min_pending":5}`, `{"batch":1,"id":"x"}`, `{"batch":1,"priority":1}`} {
		one("request "+body, explicit, silence("", ms(450)), js{subject: "$JS.API.CONSUMER.MSG.NEXT.§.C", body: body, want: -1, wait: ms(400)}, cinfo())
	}
	one("one after the other", explicit, next("", 1), next("2", 2), cinfo(), next("9", 3), cinfo(), next(`{"no_wait":true}`, 1), next(`{"expires":100000000}`, 1), cinfo())
	one("message comes later", explicit, next("6", 6), next(`{"batch":2,"expires":2000000000}`, 0), cinfo(), put("§.1", "late").by("b"), on("a", 1), put("§.1", "later").by("b"), on("a", 1), cinfo())
	one("no expiry", explicit, next("6", 6), next(`2`, 0), cinfo(), put("§.1", "late").by("b"), on("a", 1), cinfo())
	one("request without reply", explicit, cast("$JS.API.CONSUMER.MSG.NEXT.§.C", "1"), pause(ms(80)), cinfo())
	one("asker leaves", explicit, next("6", 6), say("b", "SUB in.§ 3\r\nPUB $JS.API.CONSUMER.MSG.NEXT.§.C in.§ 1\r\n5\r\n", 0), pause(ms(50)), cinfo(), say("b", "UNSUB 3\r\n", 0), pause(ms(50)), put("§.1", "late"), cinfo(), next("1", 1))
	one("nobody listens to the reply", explicit, say("b", "PUB $JS.API.CONSUMER.MSG.NEXT.§.C nobody.§ 1\r\n5\r\n", 0), pause(ms(50)), cinfo())
	one("two askers take turns", explicit, next("6", 6), next(`{"batch":2,"expires":2000000000}`, 0).by("b"), next(`{"batch":2,"expires":2000000000}`, 0).by("c"), put("§.1", "7"), on("b", 1), put("§.2", "8"), on("c", 1), put("§.3", "9"), on("b", 1), put("§.1", "10"), on("c", 1), cinfo())
	one("expiry frees the queue", explicit+`,"max_waiting":1`, next("6", 6), next(`{"expires":300000000}`, 0), next(`{"expires":300000000}`, 1).by("b"), on("a", 1).onTime(), next(`{"expires":300000000}`, 1).onTime())
	one("max_waiting", explicit+`,"max_waiting":2`, next("6", 6), next(`{"expires":1000000000}`, 0), next(`{"expires":1000000000}`, 0), next(`{"expires":1000000000}`, 1), cinfo())
	one("max_batch", explicit+`,"max_batch":2`, next("2", 2), next("3", 1), next(`{"batch":5,"no_wait":true}`, 1))
	one("max_expires", explicit+`,"max_expires":100000000`, next(`{"batch":10,"expires":100000000}`, 7), next(`{"expires":200000000}`, 1), next(`1`, 1))
	one("max_bytes", explicit+`,"max_bytes":100`, next(`{"batch":10,"max_bytes":100,"expires":100000000}`, -1).during(ms(250)), next(`{"max_bytes":200}`, 1), next(`1`, 1))
	one("max_ack_pending", explicit+`,"max_ack_pending":2`, next(`{"batch":5,"expires":2000000000}`, 2), cinfo(), ack(1, "+ACK").gets(1), cinfo(), ack(2, "+ACK").gets(1), ack(3, "+ACK").gets(1), next(`{"no_wait":true}`, 1))
	one("consumer deleted while waiting", explicit, next("6", 6), next(`{"batch":5,"expires":2000000000}`, 0), api("CONSUMER.DELETE.§.C", "").by("b"), on("a", 1))
	one("stream deleted while waiting", explicit, next("6", 6), next(`{"batch":5,"expires":2000000000}`, 0), api("STREAM.DELETE.§", "").by("b"), on("a", 1))
	one("heartbeats while waiting", explicit, next("6", 6), next(`{"batch":5,"expires":700000000,"idle_heartbeat":200000000}`, 4).onTime(), cinfo())
	one("heartbeats between messages", explicit, next("6", 6), next(`{"batch":5,"expires":900000000,"idle_heartbeat":300000000}`, 0), pause(ms(200)), put("§.1", "x").by("b"), on("a", 1), on("a", 2).onTime())
	one("rest of a batch at expiry", explicit, next(`{"batch":10,"expires":300000000}`, 7).onTime(), cinfo())
	one("headers", explicit, put("§.h", "body", "A: 1", "B: 2"), next("7", 7))
	one("headers_only", explicit+`,"headers_only":true`, put("§.h", "body", "A: 1"), next("7", 7))
	one("headers_only with max_bytes", explicit+`,"headers_only":true`, next(`{"batch":10,"max_bytes":150,"expires":100000000}`, -1).during(ms(200)))
	one("ack none", `"ack_policy":"none"`, next("3", 3), cinfo(), next("9", 3), cinfo())
	one("ack all", `"ack_policy":"all"`, next("5", 5), ack(3, "+ACK"), pause(ms(30)), cinfo(), ack(2, "+ACK"), pause(ms(30)), cinfo(), ack(5, ""), pause(ms(30)), cinfo())
	one("pull from a push consumer", push, say("p", "SUB p.§ 5\r\n", 6), next("1", 1))
	one("filter", explicit+`,"filter_subject":"§.1"`, cinfo(), next(`{"batch":9,"no_wait":true}`, 3), put("§.2", "no"), put("§.1", "yes"), cinfo(), next(`{"batch":9,"no_wait":true}`, 2))
	one("filter with a wildcard", explicit+`,"filter_subject":"§.*"`, cinfo(), next(`{"batch":9,"no_wait":true}`, 7))
	one("filters", explicit+`,"filter_subjects":["§.1","§.3"]`, cinfo(), next(`{"batch":9,"no_wait":true}`, 5), cinfo())
	one("filter that matches nothing", explicit+`,"filter_subject":"§.x"`, cinfo(), next(`{"batch":9,"no_wait":true}`, 1))

	for _, p := range []string{`"deliver_policy":"all"`, `"deliver_policy":"last"`, `"deliver_policy":"new"`, `"deliver_policy":"by_start_sequence","opt_start_seq":4`, `"deliver_policy":"by_start_sequence","opt_start_seq":40`, `"deliver_policy":"by_start_time","opt_start_time":"2000-01-01T00:00:00Z"`,
		`"deliver_policy":"by_start_time","opt_start_time":"2100-01-01T00:00:00Z"`, `"deliver_policy":"last_per_subject","filter_subject":"§.>"`, `"deliver_policy":"last_per_subject","filter_subject":"§.2"`, `"deliver_policy":"last","filter_subject":"§.2"`,
		`"deliver_policy":"by_start_sequence","opt_start_seq":3,"filter_subject":"§.1"`, `"deliver_policy":"last_per_subject","filter_subjects":["§.1","§.2"]`, `"deliver_policy":"last","filter_subjects":["§.1","§.2"]`} {
		one("start "+p, explicit+","+p, cinfo(), next(`{"batch":9,"no_wait":true}`, -1), put("§.2", "new"), put("§.1", "new"), next(`{"batch":9,"no_wait":true}`, -1), cinfo())
	}
	l.add("pull/last per subject changes while reading", stream(""), fill3(6), consumer(explicit+`,"deliver_policy":"last_per_subject","filter_subject":"§.>"`), next("1", 1), put("§.3", "newer"), next(`{"batch":9,"no_wait":true}`, -1), cinfo())
	l.add("pull/holes in the stream", stream(""), fill3(8), api("STREAM.MSG.DELETE.§", `{"seq":1}`), api("STREAM.MSG.DELETE.§", `{"seq":4}`), api("STREAM.MSG.DELETE.§", `{"seq":5}`), consumer(explicit), cinfo(), next("2", 2), api("STREAM.MSG.DELETE.§", `{"seq":6}`), cinfo(), next(`{"batch":9,"no_wait":true}`, -1), cinfo())
	l.add("pull/delivered message is deleted", stream(""), fill3(3), consumer(explicit+`,"ack_wait":300000000`), next("3", 3), api("STREAM.MSG.DELETE.§", `{"seq":2}`), cinfo(), next(`{"batch":9,"expires":450000000}`, 3), cinfo())
	l.add("pull/purge", stream(""), fill3(6), consumer(explicit), next("2", 2), cinfo(), api("STREAM.PURGE.§", ""), cinfo(), ack(1, "+ACK"), pause(ms(30)), cinfo(), put("§.1", "x"), next(`{"batch":9,"no_wait":true}`, -1), cinfo())
	l.add("pull/purge of a part", stream(""), fill3(6), consumer(explicit), next("2", 2), api("STREAM.PURGE.§", `{"seq":4}`), cinfo(), api("STREAM.PURGE.§", `{"filter":"§.1"}`), cinfo(), next(`{"batch":9,"no_wait":true}`, -1), cinfo())
	l.add("pull/limit removes unread messages", stream(`"max_msgs":3`), consumer(explicit), fill3(2), next("1", 1), fill3(5).by("b"), cinfo(), next(`{"batch":9,"no_wait":true}`, -1), cinfo())
	l.add("pull/many", stream(""), fill3(300), consumer(explicit), next("300", 300), cinfo(), next(`{"no_wait":true}`, 1))
	l.add("pull/consumer first, stream later", stream(""), consumer(explicit), cinfo(), next(`{"batch":3,"expires":2000000000}`, 0), put("§.1", "x").by("b"), on("a", 1), put("§.1", "y").by("b"), on("a", 1), cinfo())
	l.add("pull/original speed", stream(""), put("§.1", "a"), pause(ms(300)), put("§.1", "b"), pause(ms(200)), put("§.1", "c"), consumer(explicit+`,"replay_policy":"original"`), next(`{"batch":3,"expires":3000000000}`, 3).onTime(), cinfo())
	l.add("pull/pause", stream(""), fill3(3), consumer(explicit), api("CONSUMER.PAUSE.§.C", `{"pause_until":"2100-01-01T00:00:00Z"}`), next(`{"batch":2,"no_wait":true}`, -1), next(`{"batch":2,"expires":200000000}`, -1).during(ms(400)), next(`{"batch":2,"expires":3000000000}`, 0), cinfo(),
		api("CONSUMER.PAUSE.§.C", "").by("b"), on("a", 2), cinfo())
	l.add("pull/reply subject of the stream", stream(""), fill3(2), consumer(explicit), say("a", "PUB $JS.API.CONSUMER.MSG.NEXT.§.C §.loop 1\r\n1\r\n", 0), pause(ms(60)), info())
}

func pushes(l *jsList) {
	one := func(name, config string, steps ...js) {
		l.add("push/"+name, append([]js{stream(""), fill3(5), hear(), consumer(push + "," + config)}, steps...)...)
	}
	for _, a := range []string{"none", "all", "explicit"} {
		one("ack "+a, `"ack_policy":"`+a+`"`, on("p", 5), cinfo(), put("§.1", "x", "A: 1"), on("p", 1), ack(5, "+ACK"), pause(ms(30)), cinfo())
	}
	one("filter", explicit+`,"filter_subject":"§.2"`, on("p", 2), put("§.1", "no"), put("§.2", "yes"), on("p", 1), cinfo())
	one("headers_only", explicit+`,"headers_only":true`, on("p", 5))
	one("heartbeats", explicit+","+hb, on("p", 8).onTime(), put("§.1", "x"), on("p", 3).onTime(), cinfo())
	one("flow control", explicit+`,"flow_control":true,`+hb, on("p", 5), on("p", 2), cinfo())
	one("max_ack_pending", explicit+`,"max_ack_pending":2`, on("p", 2), cinfo(), ack(1, ""), on("p", 1), ack(2, ""), ack(3, ""), on("p", 2), cinfo())
	one("listener leaves", explicit, on("p", 5), say("p", "UNSUB 5\r\n", 0), pause(ms(50)), cinfo(), put("§.1", "x"), pause(ms(50)), cinfo(), say("p", "SUB p.§ 6\r\n", 1), cinfo())
	one("original speed", explicit+`,"replay_policy":"original"`, on("p", 5))
	one("rate limit", explicit+`,"rate_limit_bps":8000`, put("§.1", strings.Repeat("x", 300)), put("§.1", strings.Repeat("x", 300)), on("p", 7), cinfo())
	one("pause", explicit, on("p", 5), api("CONSUMER.PAUSE.§.C", `{"pause_until":"2100-01-01T00:00:00Z"}`), put("§.1", "x"), silence("p", ms(100)), api("CONSUMER.PAUSE.§.C", ""), on("p", 1))
	one("pause with heartbeats", explicit+","+hb, on("p", 5), api("CONSUMER.PAUSE.§.C", `{"pause_until":"2100-01-01T00:00:00Z"}`), put("§.1", "x"), on("p", 2), api("CONSUMER.PAUSE.§.C", ""), on("p", 1))
	one("redelivery", explicit+`,"ack_wait":300000000`, on("p", 5), ack(1, ""), ack(2, ""), ack(4, ""), on("p", 2).onTime(), cinfo())
	one("deleted", explicit+","+hb, on("p", 5), api("CONSUMER.DELETE.§.C", ""), silence("p", ms(400)))
	one("stream deleted", explicit+","+hb, on("p", 5), api("STREAM.DELETE.§", ""), silence("p", ms(400)))

	l.add("push/nobody listens", stream(""), fill3(3), consumer(push+","+explicit), cinfo(), pause(ms(50)), cinfo(), say("p", "SUB p.§ 5\r\n", 3), cinfo())
	l.add("push/listens with a wildcard", stream(""), fill3(3), say("p", "SUB p.§.> 5\r\n", 0), consumer(`"deliver_subject":"p.§.x",`+explicit), on("p", 3), cinfo())
	l.add("push/two listeners", stream(""), fill3(2), hear(), say("q", "SUB p.§ 5\r\n", 0), consumer(push+","+explicit), on("p", 2), on("q", 2), cinfo())
	l.add("push/deliver group", stream(""), fill3(3), say("p", "SUB p.§ g 5\r\n", 0), consumer(push+`,"deliver_group":"g",`+explicit), on("p", 3), cinfo())
	l.add("push/deliver group, plain listener", stream(""), fill3(3), hear(), consumer(push+`,"deliver_group":"g",`+explicit), silence("p", ms(150)), cinfo(), say("q", "SUB p.§ g 5\r\n", 3), silence("p", ms(100)), cinfo())
	l.add("push/deliver group, other group", stream(""), fill3(3), say("p", "SUB p.§ h 5\r\n", 0), consumer(push+`,"deliver_group":"g",`+explicit), silence("p", ms(150)), cinfo())
	l.add("push/no group, listener in a group", stream(""), fill3(3), say("p", "SUB p.§ g 5\r\n", 0), consumer(push+","+explicit), silence("p", ms(150)), cinfo())
	l.add("push/ephemeral goes when nobody listens", stream(""), hear(), api("CONSUMER.CREATE.§.C", `{"stream_name":"§","config":{`+push+`,"inactive_threshold":300000000}}`), cinfo(), say("p", "UNSUB 5\r\n", 0), pause(ms(150)), api("CONSUMER.NAMES.§", ""), pause(ms(600)), api("CONSUMER.NAMES.§", ""))
	l.add("push/ephemeral that nobody ever listened to", stream(""), api("CONSUMER.CREATE.§.C", `{"stream_name":"§","config":{`+push+`,"inactive_threshold":300000000}}`), pause(ms(800)), api("CONSUMER.NAMES.§", ""))
	l.add("push/durable with a threshold", stream(""), consumer(push+`,"inactive_threshold":300000000`), pause(ms(800)), api("CONSUMER.NAMES.§", ""))
	l.add("push/flow control on many messages", stream(""), hear(), js{conn: "b", raw: flood(60, 20_000), want: 60}, consumer(push+`,"flow_control":true,"idle_heartbeat":5000000000`), silence("p", ms(300)), cinfo())
	l.add("push/new subject", stream(""), fill3(2), hear(), consumer(push+","+explicit), on("p", 2), say("p", "UNSUB 5\r\nSUB q.§ 6\r\n", 0), pause(ms(50)), consumer(`"deliver_subject":"q.§",`+explicit), put("§.1", "x"), on("p", 1), cinfo())

	l.add("pull/ephemeral goes after a while", stream(""), fill3(2), api("CONSUMER.CREATE.§.C", `{"stream_name":"§","config":{`+explicit+`,"inactive_threshold":300000000}}`), next("1", 1), pause(ms(150)), next("1", 1), pause(ms(150)), api("CONSUMER.NAMES.§", ""), pause(ms(700)), api("CONSUMER.NAMES.§", ""), next("1", 1))
	l.add("pull/ephemeral waits for its requests", stream(""), api("CONSUMER.CREATE.§.C", `{"stream_name":"§","config":{`+explicit+`,"inactive_threshold":200000000}}`), next(`{"expires":900000000}`, 0), pause(ms(700)), api("CONSUMER.NAMES.§", ""))
}

// flood publishes n messages of the given size at once.
func flood(n, size int) string {
	var sb strings.Builder
	for i := range n {
		fmt.Fprintf(&sb, "PUB §.f {r}.%d %d\r\n%s\r\n", i+1, size, strings.Repeat("x", size))
	}
	return sb.String()
}

func acks(l *jsList) {
	one := func(name, config string, steps ...js) {
		l.add("ack/"+name, append([]js{stream(""), fill3(4), consumer(config)}, steps...)...)
	}
	slow, quick := explicit, explicit+`,"ack_wait":300000000`
	for _, body := range []string{"", "+ACK", "+OK", "ACK", "+ack", "-NAK", "+WPI", "+NXT", "+NXT 1", "+NXT 2", `+NXT {"batch":2}`, `+NXT {"batch":9,"no_wait":true}`, "+NXT x", "+TERM", "+TERM because", "-NAK x", `-NAK {"delay":300000000}`, `-NAK {"delay":-1}`, `-NAK {"delay":"1s"}`, `-NAK {}`, "nonsense", "\x00", "+ACK more"} {
		one(fmt.Sprintf("body %q", body), slow, next("2", 2), confirmed(1, body), pause(ms(60)), cinfo(), next(`{"batch":9,"no_wait":true}`, -1), cinfo())
		one(fmt.Sprintf("body %q without reply", body), slow, next("2", 2), ack(1, body), pause(ms(60)), cinfo())
	}
	one("twice", slow, next("1", 1), confirmed(1, "+ACK"), confirmed(1, "+ACK"), confirmed(1, "-NAK"), confirmed(1, "+TERM"), cinfo())
	one("in any order", slow, next("4", 4), ack(3, ""), pause(ms(20)), cinfo(), ack(1, ""), pause(ms(20)), cinfo(), ack(4, ""), pause(ms(20)), cinfo(), ack(2, ""), pause(ms(20)), cinfo())
	one("made up", slow, next("1", 1), js{subject: "$JS.ACK.§.C.1.2.2.1.0", want: 1}, js{subject: "$JS.ACK.§.C.1.99.99.1.0", want: 1}, js{subject: "$JS.ACK.§.C.9.1.1.1.0", want: 1}, js{subject: "$JS.ACK.§.C.x.1.1.1.0", want: 1}, js{subject: "$JS.ACK.§.C.1.0.0.1.0", want: 1}, js{subject: "$JS.ACK.§.C", want: 1}, js{subject: "$JS.ACK.§.D.1.1.1.1.0", want: 1}, cinfo())
	one("with headers", slow, next("1", 1), js{subject: "{ack:1}", head: "A: b\r\n", body: "+ACK", want: 1}, cinfo())
	one("by another connection", slow, next("1", 1), confirmed(1, "+ACK").by("b"), cinfo())

	// Redelivery.
	one("wait runs out", quick, next("2", 2), next(`{"batch":9,"expires":900000000}`, 4).onTime(), cinfo())
	one("in progress", quick, next("1", 1), pause(ms(200)), ack(1, "+WPI"), next(`{"batch":9,"expires":200000000}`, 4).onTime(), cinfo())
	one("max_deliver", quick+`,"max_deliver":2`, next("4", 4), next(`{"batch":9,"expires":800000000}`, 5), pause(ms(400)), cinfo(), next(`{"batch":9,"no_wait":true}`, 1), cinfo(), confirmed(1, "+ACK"), cinfo())
	one("max_deliver one", quick+`,"max_deliver":1`, next("4", 4), pause(ms(500)), cinfo(), next(`{"no_wait":true}`, 1))
	one("backoff", explicit+`,"backoff":[100000000,300000000,600000000]`, next("1", 1), next(`{"batch":7,"expires":2000000000}`, 6).onTime(), cinfo())
	one("backoff and max_deliver", explicit+`,"backoff":[100000000,300000000],"max_deliver":3`, next("4", 4), next(`{"batch":20,"expires":1200000000}`, 9).onTime(), pause(ms(400)), cinfo())
	one("nak", slow, next("2", 2), ack(1, "-NAK"), next("1", 1), cinfo(), ack(3, "-NAK"), next("4", 3).during(ms(50)), cinfo())
	one("nak with a delay", slow, next("2", 2), ack(2, `-NAK {"delay":300000000}`), ack(1, `-NAK {"delay":100000000}`), next(`{"batch":4,"expires":900000000}`, 4).onTime(), cinfo())
	one("nak and backoff", explicit+`,"backoff":[300000000,600000000]`, next("4", 4), ack(1, "-NAK"), next("1", 1).onTime(), cinfo())
	one("nak order", slow, next("4", 4), ack(3, "-NAK"), ack(1, "-NAK"), ack(2, "-NAK"), pause(ms(50)), next("3", 3), cinfo())
	one("term", quick, next("2", 2), ack(1, "+TERM"), next(`{"batch":9,"expires":600000000}`, 4).onTime(), cinfo())
	one("redelivery comes first", quick, next("1", 1), pause(ms(450)), next("9", 4), cinfo())
	one("consumer updated", slow, next("2", 2), consumer(explicit+`,"ack_wait":200000000`), next(`{"batch":6,"expires":700000000}`, 6))
	one("max_ack_pending lowered", slow, next("3", 3), consumer(explicit+`,"max_ack_pending":1`), next(`{"no_wait":true}`, 1), cinfo())
	l.add("ack/all with redelivery", stream(""), fill3(4), consumer(`"ack_policy":"all","ack_wait":300000000`), next("4", 4), ack(2, ""), next(`{"batch":9,"expires":450000000}`, 3).onTime(), cinfo())
	l.add("ack/pending count", stream(""), fill3(4), consumer(explicit), next("2", 2), put("§.1", "x"), next("1", 1), api("STREAM.PURGE.§", ""), put("§.1", "x"), next("1", 1))
}

func retentions(l *jsList) {
	wq := stream(`"retention":"workqueue"`)
	in := stream(`"retention":"interest"`)
	second := api("CONSUMER.CREATE.§.D", `{"stream_name":"§","config":{"durable_name":"D","ack_policy":"explicit"}}`)
	nextD := func(body string, n int) js { return api("CONSUMER.MSG.NEXT.§.D", body).gets(n) }
	l.add("workqueue/acked messages go", wq, fill3(4), consumer(explicit), next("3", 3), info(), confirmed(2, "+ACK"), api("STREAM.INFO.§", `{"deleted_details":true}`), confirmed(1, "+ACK"), confirmed(3, "+ACK"), info(), cinfo())
	l.add("workqueue/ack all", wq, fill3(4), consumer(`"ack_policy":"all"`), next("3", 3), confirmed(2, "+ACK"), info(), cinfo())
	l.add("workqueue/term, nak, max_deliver", wq, fill3(4), consumer(explicit+`,"max_deliver":1,"ack_wait":200000000`), next("3", 3), confirmed(1, "+TERM"), confirmed(2, "-NAK"), info(), pause(ms(500)), info(), cinfo())
	l.add("workqueue/filters", wq, fill3(6), consumer(explicit+`,"filter_subject":"§.1"`), next("2", 2), confirmed(1, ""), confirmed(2, ""), api("STREAM.INFO.§", `{"subjects_filter":">"}`))
	l.add("workqueue/consumer deleted", wq, fill3(4), consumer(explicit), next("2", 2), confirmed(1, ""), api("CONSUMER.DELETE.§.C", ""), info(), consumer(explicit), cinfo(), next("9", 3))
	l.add("workqueue/discard new", stream(`"retention":"workqueue","discard":"new","max_msgs":2`), fill3(3), consumer(explicit), next("1", 1), confirmed(1, ""), put("§.1", "x"), put("§.1", "x"), info())
	l.add("interest/two consumers", in, consumer(explicit), second, fill3(3), info(), next("3", 3), confirmed(1, ""), info(), nextD("3", 3), confirmed(4, ""), info(), confirmed(2, ""), confirmed(3, ""), confirmed(5, ""), confirmed(6, ""), info())
	l.add("interest/consumer deleted", in, consumer(explicit), second, fill3(3), next("3", 3), confirmed(1, ""), confirmed(2, ""), confirmed(3, ""), info(), api("CONSUMER.DELETE.§.D", ""), pause(ms(50)), info())
	l.add("interest/filters", in, consumer(explicit+`,"filter_subject":"§.1"`), fill3(3), info(), next("1", 1), confirmed(1, ""), info())
	l.add("interest/ack none", in, hear(), consumer(push+`,"ack_policy":"none"`), put("§.1", "x"), on("p", 1), pause(ms(50)), info(), cinfo())
	l.add("interest/added on a full stream", stream(""), fill3(3), consumer(explicit), next("1", 1), confirmed(1, ""), api("STREAM.UPDATE.§", streamConfig(`"retention":"interest"`)), pause(ms(100)), info(), put("§.1", "x"), info())
	l.add("interest/consumer that starts later", in, consumer(explicit+`,"deliver_policy":"new"`), fill3(2), second, info(), nextD(`{"batch":5,"no_wait":true}`, -1), info())
	l.add("interest/term and max_deliver", in, consumer(explicit+`,"max_deliver":1,"ack_wait":200000000`), fill3(3), next("2", 2), confirmed(1, "+TERM"), info(), pause(ms(500)), info(), cinfo())
}

func TestJSPermissions(t *testing.T) {
	l := on1("file", "U")
	users := map[string]string{
		"everything":    `{ }`,
		"no-api":        `{ publish: { deny: "$JS.API.>" } }`,
		"reader":        `{ publish: { allow: ["$JS.API.STREAM.INFO.*", "$JS.API.CONSUMER.INFO.*.*", "$JS.API.CONSUMER.MSG.NEXT.*.*", "$JS.ACK.>"] }, subscribe: "_I.>" }`,
		"no-ack":        `{ publish: { deny: "$JS.ACK.>" } }`,
		"narrow":        `{ publish: { allow: ["$JS.API.CONSUMER.CREATE.*.C.*.1", "$JS.API.STREAM.INFO.*"] }, subscribe: "_I.>" }`,
		"no-inbox":      `{ publish: ">", subscribe: { deny: "_I.>" } }`,
		"publisher":     `{ publish: "*.1", subscribe: "_I.>" }`,
		"answers":       `{ publish: "*.1", subscribe: ">", allow_responses: true }`,
		"no-deliveries": `{ publish: ">", subscribe: { allow: "_I.>", deny: "p.>" } }`,
	}
	var config strings.Builder
	config.WriteString("authorization { users: [\n{user: root, password: p}\n")
	for name, p := range users {
		fmt.Fprintf(&config, "{user: %s, password: p, permissions: %s}\n", name, p)
	}
	config.WriteString("] }")
	for name := range users {
		by := func(s js) js { return s.by("as-" + name) }
		few := func(s js) js { return by(s).gets(-1).during(ms(100)) }
		all := func(steps ...js) []js {
			steps = append([]js{stream("").by("as-root"), fill3(3).by("as-root"), consumer(explicit).by("as-root")}, steps...)
			return append(steps, info().by("as-root"), cinfo().by("as-root"), api("STREAM.DELETE.§", "").by("as-root"))
		}
		l.add(name+"/streams", all(few(info()), few(api("STREAM.NAMES", `{"subject":"§.1"}`)), few(api("STREAM.PURGE.§", "")), few(api("STREAM.UPDATE.§", streamConfig(`"description":"d"`))))...)
		l.add(name+"/consumers", all(few(cinfo()), few(next("1", 1)), few(ack(1, "+ACK")), few(confirmed(1, "+ACK")), few(api("CONSUMER.CREATE.§.C.§.1", `{"stream_name":"§","config":{"name":"C","filter_subject":"§.1","ack_policy":"explicit"}}`)), few(api("CONSUMER.DELETE.§.C", "")))...)
		l.add(name+"/publish", all(few(put("§.1", "x")), few(put("§.2", "x")))...)
		l.add(name+"/push", all(few(say("", "SUB p.§ 5\r\n", 0)), consumer(push+","+explicit).by("as-root"), few(api("CONSUMER.CREATE.§.E", `{"stream_name":"§","config":{"name":"E",`+push+`}}`)))...)
	}
	playJS(t, l, config.String(), 8)
}
