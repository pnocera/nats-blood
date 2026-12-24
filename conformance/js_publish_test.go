package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestJSPublish(t *testing.T) {
	for _, storage := range storages() {
		t.Run(storage, func(t *testing.T) { playJS(t, publishing(storage), "", 16) })
	}
}

// storages picks file storage, and memory too with -js-all.
func storages() []string {
	if *allOfJS {
		return []string{"file", "memory"}
	}
	return []string{"file"}
}

func on1(storage, prefix string) *jsList {
	if storage == "memory" {
		return &jsList{prefix: prefix, memory: "yes"}
	}
	return &jsList{prefix: prefix, file: "yes"}
}

func publishing(storage string) *jsList {
	l := on1(storage, "W")
	long := func(n int) string { return strings.Repeat("x", n) }
	id := func(s string) string { return "Nats-Msg-Id: " + s }
	last := func(s string) js { return api("STREAM.MSG.GET.§", `{"last_by_subj":"§.`+s+`"}`) }

	l.add("ack", stream(""), put("§.a", "x"), put("§.a", ""), put("§.b", "x", "A: 1"), info(), last("a"), last("b"))
	l.add("without reply", stream(""), cast("§.a", "x"), cast("§.b", "y"), info())
	l.add("no stream", put("§.a", "x"), cast("§.a", "x"))
	l.add("other subject", stream(`"max_msgs":5`), put("§x.a", "x"), put("§", "x"), info())
	l.add("a subscriber gets it too", stream(""), say("p", "SUB §.> 5\r\n", 0), put("§.a", "x", "A: 1"), on("p", 1), cast("§.b", "y"), on("p", 1))
	l.add("a subscriber answers too", stream(""), say("p", "SUB §.a 5\r\n", 0), put("§.a", "x").gets(1), say("p", "PUB _I.§.a.3 2\r\nhi\r\n", 1), on("a", 1))
	l.add("queue group gets it too", stream(""), say("p", "SUB §.a q 5\r\n", 0), put("§.a", "x"), on("p", 1), info())
	l.add("reply is the subject", stream(""), say("a", "PUB §.a §.b 1\r\nx\r\n", 0), pause(50*time.Millisecond), info(), last("b"))
	l.add("no_ack", stream(`"no_ack":true`), put("§.a", "x").gets(0), pause(100*time.Millisecond), put("§.a", "x", "Nats-Expected-Last-Sequence: 9").gets(0), pause(100*time.Millisecond), info())
	l.add("no_ack added", stream(""), put("§.a", "x"), api("STREAM.UPDATE.§", streamConfig(`"no_ack":true`)), put("§.a", "x").gets(0), pause(100*time.Millisecond), info())
	l.add("sizes", stream(""), put("§.a", long(1)), put("§.a", long(1000)), put("§.a", long(100_000)), put("§.a", long(maxBody)), put("§.a", long(1000), "A: "+long(3000)), info())
	l.add("large header", stream(""), put("§.a", "x", "A: "+long(65_000)), put("§.a", "x", "A: "+long(65_535)), put("§.a", "x", "A: "+long(70_000)), info())
	l.add("a hundred at once", stream(""), fill3(100), info(), api("STREAM.INFO.§", `{"subjects_filter":">"}`))
	l.add("first_seq", stream(`"first_seq":100`), info(), put("§.a", "x"), put("§.a", "y", "Nats-Expected-Last-Sequence: 100"), info(), api("STREAM.PURGE.§", ""), info(), put("§.a", "z"))
	l.add("two streams", stream(""), api("STREAM.CREATE.§2", `{"name":"§2","subjects":["x.§.>"],"storage":"memory"}`), put("§.a", "x"), put("x.§.a", "x"), put("x.§.a", "x"), info(), api("STREAM.INFO.§2", ""), api("STREAM.DELETE.§2", ""))

	// Expected headers.
	for _, h := range []string{
		"Nats-Expected-Stream: §", "Nats-Expected-Stream: other", "Nats-Expected-Stream: ", "nats-expected-stream: other", "Nats-Expected-Stream:§", "Nats-Expected-Stream:  other ",
		"Nats-Expected-Last-Sequence: 3", "Nats-Expected-Last-Sequence: 2", "Nats-Expected-Last-Sequence: 0", "Nats-Expected-Last-Sequence: x", "Nats-Expected-Last-Sequence: -1", "Nats-Expected-Last-Sequence: ", "Nats-Expected-Last-Sequence: 99999999999999999999",
		"Nats-Expected-Last-Subject-Sequence: 1", "Nats-Expected-Last-Subject-Sequence: 0", "Nats-Expected-Last-Subject-Sequence: 3", "Nats-Expected-Last-Subject-Sequence: x", "Nats-Expected-Last-Subject-Sequence: ",
		"Nats-Expected-Last-Msg-Id: three", "Nats-Expected-Last-Msg-Id: one", "Nats-Expected-Last-Msg-Id: ",
		"Nats-Rollup: sub", "Nats-Rollup: all", "Nats-Rollup: other", "Nats-Rollup: ",
		"Nats-TTL: 1s", "Nats-TTL: 5", "Nats-TTL: never", "Nats-TTL: x", "Nats-TTL: 0", "Nats-Incr: 1", "Nats-Incr: x", "Nats-Batch-Id: b", "Nats-Batch-Sequence: 1", "Nats-Schedule: @at 2100-01-01T00:00:00Z", "Nats-Scheduler: x", "Nats-Stream-Source: x",
		"Nats-Msg-Id: ", "Nats-Msg-Id: three", "nats-msg-id: three", "Nats-Msg-Id: four", "Nats-Required-Api-Level: 99", "Nats-Response-Type: x", "Nats-Marker-Reason: MaxAge",
	} {
		l.add("header/"+h, stream(""), put("§.1", "1", id("one")), put("§.2", "2", id("two")), put("§.3", "3", id("three")), put("§.1", "new", h), info(), last("1"))
	}
	for i, h := range [][]string{
		{"Nats-Expected-Last-Subject-Sequence: 3", "Nats-Expected-Last-Subject-Sequence-Subject: §.3"}, {"Nats-Expected-Last-Subject-Sequence: 1", "Nats-Expected-Last-Subject-Sequence-Subject: §.3"},
		{"Nats-Expected-Last-Subject-Sequence: 3", "Nats-Expected-Last-Subject-Sequence-Subject: §.*"}, {"Nats-Expected-Last-Subject-Sequence: 2", "Nats-Expected-Last-Subject-Sequence-Subject: §.*"},
		{"Nats-Expected-Last-Subject-Sequence: 0", "Nats-Expected-Last-Subject-Sequence-Subject: none"}, {"Nats-Expected-Last-Subject-Sequence-Subject: §.3"},
		{"Nats-Expected-Last-Sequence: 3", "Nats-Expected-Last-Subject-Sequence: 1", "Nats-Expected-Stream: §", "Nats-Expected-Last-Msg-Id: three", "Nats-Msg-Id: four"},
		{"Nats-Expected-Last-Sequence: 9", "Nats-Expected-Stream: other"}, {"Nats-Expected-Last-Sequence: 9", "Nats-Msg-Id: one"}, {"Nats-Expected-Last-Msg-Id: x", "Nats-Msg-Id: one"}, {"Nats-Expected-Last-Sequence: 3", "Nats-Expected-Last-Sequence: 9"},
		{"Nats-Batch-Id: b", "Nats-Batch-Sequence: 1", "Nats-Batch-Commit: 1"},
	} {
		l.add(fmt.Sprintf("headers together/%d %s", i+1, h[0]), stream(""), put("§.1", "1", id("one")), put("§.2", "2", id("two")), put("§.3", "3", id("three")), put("§.1", "new", h...), info())
	}
	l.add("expected on an empty stream", stream(""), put("§.a", "x", "Nats-Expected-Last-Sequence: 1"), put("§.a", "x", "Nats-Expected-Last-Subject-Sequence: 1"), put("§.a", "x", "Nats-Expected-Last-Msg-Id: x"), put("§.a", "x", "Nats-Expected-Last-Sequence: 0"), info())
	l.add("compare and set", stream(""), put("§.k", "1", "Nats-Expected-Last-Subject-Sequence: 0"), put("§.k", "2", "Nats-Expected-Last-Subject-Sequence: 0"), put("§.k", "2", "Nats-Expected-Last-Subject-Sequence: 1"), put("§.j", "1", "Nats-Expected-Last-Subject-Sequence: 0"),
		api("STREAM.MSG.DELETE.§", `{"seq":2}`), put("§.k", "3", "Nats-Expected-Last-Subject-Sequence: 1"), put("§.k", "3", "Nats-Expected-Last-Subject-Sequence: 0"), info())

	// Duplicates.
	l.add("duplicates", stream(""), put("§.a", "x", id("1")), put("§.a", "x", id("1")), put("§.b", "other", id("1")), put("§.a", "x", id("2")), api("STREAM.MSG.DELETE.§", `{"seq":1}`), put("§.a", "x", id("1")), api("STREAM.PURGE.§", ""), put("§.a", "x", id("2")), info())
	l.add("duplicates/window", stream(`"duplicate_window":300000000`), put("§.a", "x", id("1")), put("§.a", "x", id("1")), pause(600*time.Millisecond), put("§.a", "x", id("1")), put("§.a", "x", id("1")))
	l.add("duplicates/window changed", stream(""), put("§.a", "x", id("1")), api("STREAM.UPDATE.§", streamConfig(`"duplicate_window":200000000`)), pause(500*time.Millisecond), put("§.a", "x", id("1")))
	l.add("duplicates/refused message", stream(`"max_msg_size":10`), put("§.a", long(50), id("1")), put("§.a", "x", id("1"), "Nats-Expected-Last-Sequence: 7"), put("§.a", "x", id("1")), info())

	// Limits.
	many := func(n int, subject string, size int) js {
		s := js{want: n}
		for i := range n {
			s.raw += fmt.Sprintf("PUB §.%s {r}.%d %d\r\n%s\r\n", subject, i+1, size, long(size))
		}
		return s
	}
	for _, d := range []string{"old", "new"} {
		with := func(more string) js { return stream(`"discard":"` + d + `",` + more) }
		l.add("limits/max_msgs, discard "+d, with(`"max_msgs":3`), fill3(5), info(), api("STREAM.INFO.§", `{"subjects_filter":">"}`), put("§.1", "x"), api("STREAM.MSG.DELETE.§", `{"seq":3}`), put("§.1", "x"), info())
		l.add("limits/max_bytes, discard "+d, with(`"max_bytes":500`), many(8, "a", 50), info(), put("§.a", long(400)), info(), put("§.a", long(600)), info(), put("§.a", "x"), info())
		l.add("limits/max_msgs_per_subject, discard "+d, with(`"max_msgs_per_subject":2`), fill3(9), api("STREAM.INFO.§", `{"subjects_filter":">","deleted_details":true}`), put("§.1", "x"), put("§.new", "x"), info())
		l.add("limits/per subject and in total, discard "+d, with(`"max_msgs_per_subject":2,"max_msgs":4`), fill3(9), api("STREAM.INFO.§", `{"subjects_filter":">","deleted_details":true}`))
		l.add("limits/max_msg_size, discard "+d, with(`"max_msg_size":10`), put("§.a", long(10)), put("§.a", long(11)), put("§.a", "", "A: "+long(10)), put("§.a", "", "A: 1"), info())
		l.add("limits/max_age, discard "+d, with(`"max_age":1500000000`), put("§.a", "x"), pause(ms(1000)), put("§.b", "x"), info(), pause(ms(1150)), info(), pause(ms(1100)), info(), put("§.a", "x"), info())
		l.add("limits/lowered, discard "+d, with(`"max_msgs":-1`), fill3(9), api("STREAM.UPDATE.§", streamConfig(`"discard":"`+d+`","max_msgs":4`)), info(), api("STREAM.UPDATE.§", streamConfig(`"discard":"`+d+`","max_msgs":4,"max_msgs_per_subject":1`)), info(), put("§.1", "x"), info())
	}
	l.add("limits/discard new per subject", stream(`"discard":"new","discard_new_per_subject":true,"max_msgs_per_subject":1`), put("§.a", "1"), put("§.a", "2"), put("§.b", "1"), info(), api("STREAM.MSG.DELETE.§", `{"seq":1}`), put("§.a", "3"), info())
	l.add("limits/discard new per subject and rollup", stream(`"discard":"new","discard_new_per_subject":true,"max_msgs_per_subject":1,"allow_rollup_hdrs":true`), put("§.a", "1"), put("§.a", "2", "Nats-Rollup: sub"), info())
	l.add("limits/max_age added", stream(""), fill3(3), api("STREAM.UPDATE.§", streamConfig(`"max_age":700000000,"duplicate_window":700000000`)), pause(ms(1300)), info())
	l.add("limits/max_msgs one", stream(`"max_msgs":1`), fill3(5), info(), api("STREAM.INFO.§", `{"subjects_filter":">"}`))
	l.add("limits/no interest", stream(`"retention":"interest"`), fill3(3), info(), put("§.1", "x"))
	l.add("limits/workqueue", stream(`"retention":"workqueue"`), fill3(3), info())

	// Rollup.
	roll := stream(`"allow_rollup_hdrs":true`)
	l.add("rollup/subject", roll, fill3(6), put("§.1", "new", "Nats-Rollup: sub"), api("STREAM.INFO.§", `{"subjects_filter":">","deleted_details":true}`), last("1"))
	l.add("rollup/all", roll, fill3(6), put("§.1", "new", "Nats-Rollup: all"), info(), last("1"))
	l.add("rollup/unknown value", roll, fill3(2), put("§.1", "new", "Nats-Rollup: SUB"), put("§.1", "new", "Nats-Rollup: x"), info())
	l.add("rollup/with a wrong sequence", roll, fill3(6), put("§.1", "new", "Nats-Rollup: sub", "Nats-Expected-Last-Subject-Sequence: 1"), put("§.1", "new", "Nats-Rollup: sub", "Nats-Expected-Last-Subject-Sequence: 4"), info())
	l.add("rollup/duplicate", roll, put("§.1", "a", id("1")), put("§.1", "b"), put("§.1", "c", "Nats-Rollup: sub", id("1")), info())

	// The server uses its own answers to what clients send to stream subjects.
	l.add("subject with an unusual token", stream(""), put("§.é", "x"), put("§.a-b_c", "x"), put("§.$x", "x"), api("STREAM.INFO.§", `{"subjects_filter":">"}`), last("é"))
	l.add("subject with a wildcard", stream(""), put("§.*", "x"), put("§.>", "x"), info())
	l.add("verbose client", stream(""), say("v", `CONNECT {"verbose":true,"headers":true,"no_responders":true}`+"\r\nPUB §.a _I.§.v.1 1\r\nx\r\n", 1))
	return l
}
