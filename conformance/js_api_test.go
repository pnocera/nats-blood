package conformance

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"nats-blood/conformance/internal/wire"
)

func TestJSStreams(t *testing.T) { playJS(t, streamAPI(), "", 12) }

// TestJSAccount has what looks at all the streams of a server.
func TestJSAccount(t *testing.T) {
	l := &jsList{prefix: "R", memory: "yes"}
	account := api("INFO", "")
	l.add("info of an empty server", account, api("INFO", "{}"), api("INFO", "x"), api("STREAM.NAMES", ""), api("STREAM.LIST", ""), api("STREAM.INFO.NONE", ""), account)
	l.add("info counts", stream(`"max_bytes":1000000`), fill3(5), consumer(""), account, js{subject: "$JS.API.STREAM.CREATE.§f", body: `{"name":"§f","max_bytes":5000}`, want: 1}, put("§f", "x"), account, api("STREAM.DELETE.§f", ""), account)
	l.add("reservations", stream(`"max_bytes":200000000`), api("STREAM.CREATE.§2", `{"name":"§2","storage":"memory","max_bytes":200000000}`), api("STREAM.CREATE.§2", `{"name":"§2","storage":"file","max_bytes":2000000000}`), api("STREAM.UPDATE.§", streamConfig(`"max_bytes":300000000`)), account)
	l.add("everything", api("STREAM.CREATE.§", `{"name":"§","subjects":[">"],"no_ack":true}`), cast("x.y", "x"), pause(ms(50)), put("x.y", "z").gets(0), pause(ms(50)), api("STREAM.PURGE.§", `{"filter":"x.y"}`))
	l.add("the API itself", api("STREAM.CREATE.§", `{"name":"§","subjects":["$JS.API.>"],"no_ack":true}`), api("STREAM.INFO.NONE", ""))
	some := []js{}
	for _, n := range []string{"b", "a", "B", "10", "9"} {
		some = append(some, api("STREAM.CREATE."+n, `{"name":"`+n+`","storage":"memory","subjects":["`+n+`.x","s.`+n+`.*"]}`))
	}
	for _, body := range []string{``, `{}`, `null`, `x`, `[]`, `{"offset":2}`, `{"offset":5}`, `{"offset":99}`, `{"offset":-1}`, `{"offset":"1"}`, `{"subject":"a.x"}`, `{"subject":"s.*.y"}`, `{"subject":">"}`, `{"subject":"none"}`, `{"subject":"a..b"}`, `{"subject":""}`, `{"subject":1}`, `{"other":1}`, `{"subject":"*.x","offset":1}`} {
		some = append(some, api("STREAM.NAMES", body), api("STREAM.LIST", body))
	}
	for _, n := range []string{"b", "a", "B", "10", "9"} {
		some = append(some, api("STREAM.DELETE."+n, ""))
	}
	l.add("names and lists", some...)
	for _, sc := range l.all { // each on new servers, which count the requests
		t.Run(sc.Name, func(t *testing.T) {
			playJS(t, &jsList{all: []*wire.JSScenario{sc}}, `jetstream { store_dir: "DIR", max_mem: 256MB, max_file: 1GB }`, 1)
		})
	}
}

func TestJSConsumers(t *testing.T) { playJS(t, consumerAPI(), "", 12) }

// values are tried for one field of a configuration.
type values struct {
	field string
	list  []string
}

// Durations are in nanoseconds.
const (
	msec = 1_000_000
	sec  = 1000 * msec
)

func num(v int64) string { return fmt.Sprint(v) }

var streamValues = []values{
	{"description", []string{`"d"`, `""`, `"é \u0001 <&>\u2028"`, `null`, `1`, `"` + strings.Repeat("x", 4096) + `"`, `"` + strings.Repeat("x", 4097) + `"`}},
	{"subjects", []string{`["§.a"]`, `["§.a","§.b.*","§.c.>"]`, `[]`, `null`, `[""]`, `["§ a"]`, `["§..a"]`, `["§.a","§.a"]`,
		`["§.*","§.a"]`, `["§.>","§.a.b"]`, `[">"]`, `["$JS.API.§"]`, `["$JS.EVENT.§"]`, `["$SYS.§"]`, `["$SYS.ACCOUNT.§"]`, `["*.§"]`, `["§.a*"]`,
		`"§.a"`, `[1]`, `{}`, `[".§"]`, `["§."]`, `["§.>.a"]`, `["$KV.§.>"]`, `["_I.§.zz"]`}},
	{"retention", []string{`"limits"`, `"interest"`, `"workqueue"`, `"Limits"`, `""`, `"other"`, `0`, `null`}},
	{"discard", []string{`"old"`, `"new"`, `"NEW"`, `"other"`, `1`, `null`}},
	{"max_consumers", []string{`-2`, `-1`, `0`, `1`, `"1"`, `1.5`, `99999999999999999999`}},
	{"max_msgs", []string{`-5`, `-1`, `0`, `1`, `9223372036854775807`, `9223372036854775808`, `1e3`, `1.0`, `"x"`, `true`}},
	{"max_bytes", []string{`-5`, `-1`, `0`, `1`, `100`, `1000000`, `2147483648`, `9223372036854775807`}},
	{"max_age", []string{`-1`, `0`, `1`, `99999999`, `100000000`, num(sec), num(3600 * sec), `"1s"`}},
	{"max_msgs_per_subject", []string{`-5`, `-1`, `0`, `1`, `10`}},
	{"max_msg_size", []string{`-5`, `-1`, `0`, `1`, `1000`, `2147483647`, `2147483648`}},
	{"storage", []string{`"file"`, `"memory"`, `"disk"`, `0`, `null`, `""`}},
	{"num_replicas", []string{`-1`, `0`, `1`, `2`, `3`, `5`, `6`}},
	{"no_ack", []string{`true`, `false`, `"true"`}},
	{"duplicate_window", []string{`-1`, `0`, `1`, `99999999`, `100000000`, num(60 * sec), num(3600 * sec)}},
	{"first_seq", []string{`0`, `1`, `2`, `1000`, `-1`, `18446744073709551615`}},
	{"allow_direct", []string{`true`, `false`}},
	{"mirror_direct", []string{`true`, `false`}},
	{"sealed", []string{`true`, `false`}},
	{"deny_delete", []string{`true`, `false`}},
	{"deny_purge", []string{`true`, `false`}},
	{"allow_rollup_hdrs", []string{`true`, `false`}},
	{"discard_new_per_subject", []string{`true`, `false`}},
	{"consumer_limits", []string{`{}`, `null`, `{"inactive_threshold":1000000000}`, `{"max_ack_pending":5}`, `{"inactive_threshold":-1,"max_ack_pending":-1}`, `{"other":1}`, `1`}},
	{"metadata", []string{`{}`, `null`, `{"a":"b"}`, `{"z":"1","a":"2","m":""}`, `{"_nats.x":"y"}`, `{"_nats.level":"9","_nats.ver":"x","_nats.req.level":"7"}`, `{"a":1}`, `["a"]`,
		`{"a":"` + strings.Repeat("x", 128<<10) + `"}`}},
	{"template_owner", []string{`"x"`}},
	{"other", []string{`1`}},
	{"NAME", []string{`"§"`}},
	{"pedantic", []string{`true`, `false`, `1`}},
}

// Settings out of scope: the server refuses them, or changes nothing by them.
var streamExtras = []string{
	`"num_replicas":3`,
	`"mirror":{"name":"ORIGIN"},"subjects":[]`,
	`"mirror":{"name":"ORIGIN","filter_subject":"a"},"subjects":null`,
	`"mirror":{"name":"ORIGIN"}`,
	`"mirror":{}`, `"mirror":null`,
	`"mirror":{"name":"ORIGIN","external":{"api":"$JS.x.API","deliver":"d"}},"subjects":[]`,
	`"sources":[{"name":"ORIGIN"}]`, `"sources":[{"name":"ORIGIN"},{"name":"ORIGIN2","opt_start_seq":3}]`, `"sources":[]`, `"sources":null`, `"sources":[{}]`,
	`"placement":{"cluster":"c"}`, `"placement":{"tags":["t"]}`, `"placement":{}`, `"placement":null`, `"placement":{"preferred":"s"}`,
	`"compression":"s2"`, `"compression":"none"`, `"compression":"zip"`, `"compression":""`, `"compression":null`,
	`"subject_transform":{"src":"§.a","dest":"§.b"}`, `"subject_transform":{"src":"","dest":""}`, `"subject_transform":null`, `"subject_transform":{"src":"§.*","dest":"§.x.$1"}`,
	`"republish":{"src":"§.a","dest":"re.§.a"}`, `"republish":{"dest":"re.§.>"}`, `"republish":{"src":"§.a","dest":"§.b"}`, `"republish":null`, `"republish":{"src":">","dest":"re.§.>","headers_only":true}`,
	`"allow_msg_ttl":true`, `"allow_msg_ttl":false`, `"subject_delete_marker_ttl":` + num(10*sec), `"subject_delete_marker_ttl":0`, `"subject_delete_marker_ttl":-1`,
	`"allow_msg_counter":true`, `"allow_msg_counter":false`,
	`"allow_atomic":true`, `"allow_atomic":false`, `"allow_batched":true`, `"allow_batched":false`,
	`"allow_msg_schedules":true`, `"allow_msg_schedules":false`,
	`"persist_mode":"async"`, `"persist_mode":"default"`, `"persist_mode":""`, `"persist_mode":"other"`,
}

// badNames go with every request that has a stream name in its subject.
var badNames = []string{"NONE", "a*", "*", ">", "a b", "é", "a/b", `a\b`, strings.Repeat("n", 255), strings.Repeat("n", 256)}

func brief(s string) string {
	if len(s) > 60 {
		return fmt.Sprintf("%s... (%d)", s[:40], len(s))
	}
	return s
}

func streamAPI() *jsList {
	l := &jsList{prefix: "Q", file: "yes", memory: "yes"}
	bare := func(more string) string { return `{"name":"§"` + comma(more) + `}` }
	create := func(body string) js { return api("STREAM.CREATE.§", body) }

	l.add("create/name only", create(bare("")), info(), create(bare("")), put("§", "x"), info())
	l.add("create/again", stream(""), stream(""), stream(`"max_msgs":5`), stream(`"description":"other"`), info())
	l.add("create/subjects of another", stream(""), api("STREAM.CREATE.§2", `{"name":"§2","subjects":["§.a"]}`), api("STREAM.CREATE.§2", `{"name":"§2","subjects":["*.a.§"]}`), api("STREAM.DELETE.§2", ""))
	for _, body := range []string{``, ` `, `{}`, `[]`, `null`, `1`, `"x"`, `{`, `{"name":"§"`, `{"name":"§"}x`, `{"name":"§"} {"name":"§"}`, `{"name":"other"}`, `{"name":1}`, `{"name":null}`, `{"name":""}`,
		` {"name" : "§" , "storage":"memory"}  `, `{"name":"§","name":"§"}`, `{"name":"§","storage":"memory","storage":"file"}`, `{"name":"§",}`, `{'name':'§'}`, "\xff", `{"name":"§\ud800"}`, `{"Name":"§","Storage":"memory"}`} {
		l.add("create/body "+fmt.Sprintf("%q", body), create(body), info())
	}
	l.add("create/no reply", cast("$JS.API.STREAM.CREATE.§", bare("")), pause(50*time.Millisecond), info())
	l.add("create/with headers", js{subject: "$JS.API.STREAM.CREATE.§", head: "A: b\r\n", body: bare(""), want: 1}, info())
	for _, level := range []string{"0", "1", "2", "3", "4", "5", "99", "x", "-1", ""} {
		l.add("create/required api level "+level, js{subject: "$JS.API.STREAM.CREATE.§", head: "Nats-Required-Api-Level: " + level + "\r\n", body: bare(""), want: 1})
	}
	for _, f := range streamValues {
		for _, v := range f.list {
			field := fmt.Sprintf(`"%s":%s`, f.field, v)
			body := bare(field)
			if f.field != "subjects" {
				body = `{"name":"§","subjects":["§.>"]` + comma(field) + `}`
			}
			steps := []js{create(body), info(), api("STREAM.UPDATE.§", body), put("§.a", "x")}
			if field == `"max_age":100000000` { // a busy machine may ask before the message has gone, or after
				steps = append(steps, pause(ms(1000)))
			}
			l.add("create/"+brief(field), append(steps, info())...)
			if v[0] == '-' {
				l.add("create, pedantic/"+brief(field), create(strings.TrimSuffix(body, "}")+`,"pedantic":true}`))
			}
		}
	}
	for _, more := range []string{
		`"max_age":` + num(sec), `"max_age":` + num(sec) + `,"duplicate_window":` + num(2*sec), `"discard":"new","discard_new_per_subject":true`,
		`"discard":"new","discard_new_per_subject":true,"max_msgs_per_subject":1`, `"deny_purge":true,"allow_rollup_hdrs":true`, `"max_msgs":1,"max_bytes":1,"max_msg_size":1`, `"retention":"workqueue","discard":"new","max_msgs":2`,
	} {
		l.add("create/together "+more, create(`{"name":"§","subjects":["§.>"]`+comma(more)+`}`), info())
		l.add("create, pedantic/together "+more, create(`{"name":"§","pedantic":true,"subjects":["§.>"]`+comma(more)+`}`))
	}
	for _, more := range streamExtras {
		l.add("out of scope/create "+more, stream(more), info())
		l.add("out of scope/update "+more, stream(""), api("STREAM.UPDATE.§", streamConfig(more)), info())
	}
	for _, name := range badNames {
		calls := []string{"CREATE", "INFO", "UPDATE", "PURGE", "MSG.GET", "MSG.DELETE", "SNAPSHOT", "RESTORE", "LEADER.STEPDOWN", "PEER.REMOVE", "DELETE"}
		if strings.ContainsAny(name, " *>") {
			calls = calls[:2]
		}
		var steps []js
		for _, call := range calls {
			steps = append(steps, api("STREAM."+call+"."+name, fmt.Sprintf(`{"name":%q}`, name)), api("STREAM."+call+"."+name, ""))
		}
		l.add("names/"+brief(name), steps...)
	}
	for _, call := range []string{"", "NONE", "STREAM", "STREAM.CREATE", "STREAM.CREATE.§.x", "STREAM.INFO", "STREAM.INFO.§.x", "STREAM.NAMES.x", "STREAM.LIST.x", "STREAM.PURGE.§.x", "STREAM.TEMPLATE.NAMES", "STREAM.TEMPLATE.CREATE.x",
		"INFO.x", "DIRECT.GET", "META.LEADER.STEPDOWN", "SERVER.REMOVE", "ACCOUNT.PURGE.$G", "STREAM.CANCEL_MOVE.§", "stream.info.§", "CONSUMER", "CONSUMER.MSG.NEXT.§", "CONSUMER.UNPIN.§.C", "CONSUMER.RESET.§.C"} {
		l.add("no such call/"+call, stream(""), api(call, ""), api(call, "{}"))
	}
	l.add("no such call/other prefixes", stream(""), js{subject: "$JS.dom.API.STREAM.INFO.§", want: 1}, js{subject: "$JS.§", want: 1}, js{subject: "$JS.ACK.§.C.1.1.1.1.0", want: 1}, js{subject: "$JS.FC.§.C.x", want: 1})

	// Updates.
	update := func(more string) js { return api("STREAM.UPDATE.§", streamConfig(more)) }
	for _, more := range []string{``, `"description":"d"`, `"max_msgs":2`, `"max_msgs_per_subject":1`, `"max_bytes":100`, `"max_msg_size":3`, `"discard":"new"`, `"retention":"interest"`, `"retention":"workqueue"`,
		`"max_consumers":3`, `"duplicate_window":` + num(sec), `"allow_direct":true`, `"deny_delete":true`, `"deny_purge":true`, `"allow_rollup_hdrs":true`, `"sealed":true`, `"first_seq":10`, `"no_ack":true`,
		`"metadata":{"a":"b"}`, `"consumer_limits":{"max_ack_pending":7}`, `"max_age":` + num(3600*sec), `"num_replicas":3`, `"subjects":["§.1","§.new"]`, `"subjects":[]`, `"subjects":["§.>","§.1"]`, `"max_msgs":-9`, `"other":1`} {
		l.add("update/"+more, stream(""), fill3(5), update(more), info(), update(""), put("§.1", "after"), info())
	}
	l.add("update/other storage", stream(""), api("STREAM.UPDATE.§", `{"name":"§","subjects":["§.>"],"storage":"memory"}`), api("STREAM.UPDATE.§", `{"name":"§","subjects":["§.>"],"storage":"file"}`))
	l.add("update/other name", stream(""), api("STREAM.UPDATE.§", `{"name":"§2"}`), api("STREAM.UPDATE.§2", `{"name":"§2"}`))
	l.add("update/from workqueue", stream(`"retention":"workqueue"`), update(`"retention":"limits"`), update(`"retention":"interest"`))
	l.add("update/from interest", stream(`"retention":"interest"`), update(`"retention":"limits"`), info())
	l.add("update/subjects of another", stream(""), api("STREAM.CREATE.§2", `{"name":"§2","subjects":["x.§"]}`), update(`"subjects":["x.§"]`), info(), api("STREAM.DELETE.§2", ""))
	for _, body := range []string{``, `{}`, `null`, `{"name":"§"`, `[]`} {
		l.add("update/body "+body, stream(""), api("STREAM.UPDATE.§", body), info())
	}

	// Info, delete, purge.
	for _, body := range []string{``, `{}`, `null`, `[]`, `x`, `{"deleted_details":true}`, `{"deleted_details":"x"}`, `{"subjects_filter":">"}`, `{"subjects_filter":"§.*"}`, `{"subjects_filter":"§.1"}`, `{"subjects_filter":"none"}`,
		`{"subjects_filter":""}`, `{"subjects_filter":"a..b"}`, `{"subjects_filter":">","offset":1}`, `{"subjects_filter":">","offset":99}`, `{"subjects_filter":">","offset":-1}`, `{"offset":1}`, `{"other":1}`, `{"subjects_filter":">","deleted_details":true}`} {
		l.add("info/"+body, stream(""), fill3(6), api("STREAM.MSG.DELETE.§", `{"seq":2}`), api("STREAM.MSG.DELETE.§", `{"seq":4}`), api("STREAM.INFO.§", body))
	}
	l.add("info/deleted at the ends", stream(""), fill3(6), api("STREAM.MSG.DELETE.§", `{"seq":1}`), api("STREAM.MSG.DELETE.§", `{"seq":6}`), api("STREAM.INFO.§", `{"deleted_details":true}`),
		put("§.1", "next"), api("STREAM.INFO.§", `{"deleted_details":true}`))
	l.add("delete", stream(""), fill3(3), api("STREAM.DELETE.§", ""), info(), api("STREAM.DELETE.§", ""), put("§.1", "x"), stream(""), info())
	l.add("delete/with a body", stream(""), api("STREAM.DELETE.§", "{}"), api("STREAM.DELETE.§", "x"), info())
	l.add("delete/with consumers", stream(""), consumer(`"ack_policy":"explicit"`), info(), api("STREAM.DELETE.§", ""), cinfo())
	for _, body := range []string{``, `{}`, `null`, `x`, `{"filter":"§.1"}`, `{"filter":"§.*"}`, `{"filter":"none"}`, `{"filter":"a..b"}`, `{"seq":3}`, `{"seq":1}`, `{"seq":99}`, `{"keep":2}`, `{"keep":99}`, `{"keep":0}`,
		`{"seq":3,"keep":1}`, `{"filter":"§.1","seq":5}`, `{"filter":"§.1","keep":1}`, `{"filter":"§.>","keep":2}`, `{"filter":">","seq":4}`, `{"filter":1}`, `{"seq":-1}`, `{"keep":"x"}`, `{"other":1}`} {
		l.add("purge/"+body, stream(""), fill3(8), api("STREAM.PURGE.§", body), info(), put("§.1", "after"), api("STREAM.INFO.§", `{"deleted_details":true,"subjects_filter":">"}`))
	}
	l.add("purge/empty stream", stream(""), api("STREAM.PURGE.§", ""), info())
	l.add("purge/denied", stream(`"deny_purge":true`), fill3(2), api("STREAM.PURGE.§", ""), info())
	l.add("purge/sealed", stream(""), fill3(2), update(`"sealed":true`), api("STREAM.PURGE.§", ""), api("STREAM.MSG.DELETE.§", `{"seq":1}`), put("§.1", "x"), update(""), consumer(""), info(), api("STREAM.DELETE.§", ""))

	// Messages.
	filled := func() []js {
		return []js{stream(`"allow_direct":true`), fill3(6), put("§.h", "with headers", "A: 1", "B: 2"), put("§.empty", ""), put("§.bin", "\x00\xff\r\n"), api("STREAM.MSG.DELETE.§", `{"seq":3}`)}
	}
	gets := []string{``, `{}`, `null`, `x`, `[]`, `{"seq":1}`, `{"seq":3}`, `{"seq":7}`, `{"seq":8}`, `{"seq":9}`, `{"seq":0}`, `{"seq":99}`, `{"seq":-1}`, `{"seq":"1"}`, `{"last_by_subj":"§.1"}`, `{"last_by_subj":"§.*"}`, `{"last_by_subj":"none"}`, `{"last_by_subj":""}`,
		`{"last_by_subj":"§.1","seq":1}`, `{"seq":2,"next_by_subj":"§.1"}`, `{"next_by_subj":"§.1"}`, `{"next_by_subj":"§.>","seq":3}`, `{"seq":99,"next_by_subj":"§.1"}`, `{"seq":5,"next_by_subj":"§.1"}`, `{"next_by_subj":"§.1","last_by_subj":"§.1"}`,
		`{"seq":1,"no_hdr":true}`, `{"seq":7,"no_hdr":true}`, `{"other":1}`, `{"last_by_subj":"a..b"}`, `{"start_time":"2000-01-01T00:00:00Z"}`, `{"start_time":"2100-01-01T00:00:00Z"}`, `{"start_time":"x"}`,
		`{"start_time":"2000-01-01T00:00:00Z","next_by_subj":"§.2"}`, `{"start_time":"2000-01-01T00:00:00Z","seq":2}`}
	var get, direct []js
	for _, body := range gets {
		get = append(get, api("STREAM.MSG.GET.§", body))
		direct = append(direct, js{subject: "$JS.API.DIRECT.GET.§", body: body, want: 1})
	}
	each := func(name string, requests []js) {
		for i := range requests {
			l.add(name+" "+requests[i].body, append(filled(), requests[i])...)
		}
	}
	each("get/", get)
	each("direct get/", direct)
	for _, body := range []string{`{"batch":3}`, `{"seq":2,"batch":3}`, `{"seq":1,"batch":99}`, `{"seq":1,"batch":2,"next_by_subj":"§.1"}`, `{"multi_last":["§.>"]}`, `{"multi_last":["§.1","§.2"],"batch":1}`, `{"multi_last":["§.>"],"up_to_seq":4}`,
		`{"seq":1,"batch":99,"max_bytes":60}`, `{"batch":3,"start_time":"2000-01-01T00:00:00Z"}`, `{"batch":-1}`, `{"multi_last":["§.>"],"up_to_seq":99}`, `{"multi_last":["none"]}`, `{"multi_last":[]}`, `{"seq":99,"batch":2}`} {
		l.add("direct get/batch "+body, append(filled(), js{subject: "$JS.API.DIRECT.GET.§", body: body, want: -1})...)
	}
	l.add("direct get/by subject", append(filled(), js{subject: "$JS.API.DIRECT.GET.§.§.1", want: 1}, js{subject: "$JS.API.DIRECT.GET.§.§.h", want: 1}, js{subject: "$JS.API.DIRECT.GET.§.none", want: 1},
		js{subject: "$JS.API.DIRECT.GET.§.§.1", body: "x", want: 1}, js{subject: "$JS.API.DIRECT.GET.§.§.1", body: `{"seq":1}`, want: 1}, js{subject: "$JS.API.DIRECT.GET.§.§.empty", want: 1})...)
	l.add("direct get/not allowed", stream(""), fill3(1), js{subject: "$JS.API.DIRECT.GET.§", body: `{"seq":1}`, want: 1}, js{subject: "$JS.API.DIRECT.GET.§.§.1", want: 1}, update(`"allow_direct":true`),
		js{subject: "$JS.API.DIRECT.GET.§", body: `{"seq":1}`, want: 1}, update(`"allow_direct":false`), js{subject: "$JS.API.DIRECT.GET.§", body: `{"seq":1}`, want: 1})
	l.add("direct get/no stream", js{subject: "$JS.API.DIRECT.GET.§", body: `{"seq":1}`, want: 1})
	for _, body := range []string{``, `{}`, `x`, `{"seq":1}`, `{"seq":3}`, `{"seq":99}`, `{"seq":0}`, `{"seq":-1}`, `{"seq":2,"no_erase":true}`, `{"seq":"2"}`, `{"seq":2,"other":1}`} {
		l.add("delete message/"+body, append(filled(), api("STREAM.MSG.DELETE.§", body), api("STREAM.INFO.§", `{"deleted_details":true}`))...)
	}
	l.add("delete message/denied", stream(`"deny_delete":true`), fill3(2), api("STREAM.MSG.DELETE.§", `{"seq":1}`), info())
	l.add("delete message/all of them", stream(""), fill3(3), api("STREAM.MSG.DELETE.§", `{"seq":3}`), api("STREAM.MSG.DELETE.§", `{"seq":2}`), info(), api("STREAM.MSG.DELETE.§", `{"seq":1}`), info(), put("§.1", "x"), info())
	l.add("snapshot and restore", stream(""), fill3(2), api("STREAM.SNAPSHOT.§", `{"deliver_subject":"snap.§"}`), api("STREAM.SNAPSHOT.§", ``), api("STREAM.RESTORE.§2", `{"config":{"name":"§2"},"state":{}}`), api("STREAM.RESTORE.§", `{"config":{"name":"§"},"state":{}}`))
	return l
}

var consumerValues = []values{
	{"durable_name", []string{`"C"`, `"D"`, `""`, `"a.b"`, `1`}},
	{"name", []string{`"C"`, `"D"`, `""`, `"a.b"`}},
	{"description", []string{`"d"`, `""`, `"` + strings.Repeat("x", 4097) + `"`}},
	{"deliver_policy", []string{`"all"`, `"last"`, `"new"`, `"by_start_sequence"`, `"by_start_time"`, `"last_per_subject"`, `"undefined"`, `"other"`, `""`, `1`, `null`}},
	{"opt_start_seq", []string{`0`, `1`, `-1`}},
	{"opt_start_time", []string{`"2020-01-01T00:00:00Z"`, `"x"`, `null`}},
	{"ack_policy", []string{`"none"`, `"all"`, `"explicit"`, `"flow_control"`, `"other"`, `""`, `1`}},
	{"ack_wait", []string{`-1`, `0`, `1`, num(5 * sec)}},
	{"max_deliver", []string{`-5`, `-1`, `0`, `1`, `5`}},
	{"backoff", []string{`[]`, `null`, `[1000000000]`, `[1000000000,2000000000]`, `[-1]`, `[0]`, `["1s"]`}},
	{"filter_subject", []string{`"§.a"`, `"§.>"`, `""`, `"none"`, `"a..b"`, `">"`, `"§.a b"`}},
	{"filter_subjects", []string{`["§.a"]`, `["§.a","§.b"]`, `["§.a","§.*"]`, `[]`, `[""]`, `["§.a","§.a"]`, `["none"]`, `["§.a",""]`, `["§.a","a..b"]`}},
	{"replay_policy", []string{`"instant"`, `"original"`, `"other"`, `1`}},
	{"rate_limit_bps", []string{`0`, `1024`, `-1`}},
	{"sample_freq", []string{`""`, `"50"`, `"50%"`, `"x"`, `"-1"`, `"200"`, `50`}},
	{"max_waiting", []string{`-1`, `0`, `1`, `1000`}},
	{"max_ack_pending", []string{`-5`, `-1`, `0`, `1`, `100000`}},
	{"flow_control", []string{`true`, `false`}},
	{"headers_only", []string{`true`, `false`}},
	{"max_batch", []string{`-1`, `0`, `10`}},
	{"max_expires", []string{`-1`, `0`, `1`, `1000000`, num(sec)}},
	{"max_bytes", []string{`-1`, `0`, `100`}},
	{"deliver_subject", []string{`"d.§"`, `""`, `"d.*"`, `"d..x"`, `"§.a"`, `"$JS.API.x"`, `"$SYS.x"`, `"$JS.ACK.x"`, `"d x"`, `"_I.§"`}},
	{"deliver_group", []string{`"g"`, `""`, `"a b"`, `"a.b"`}},
	{"idle_heartbeat", []string{`-1`, `0`, `1`, `99999999`, `100000000`, num(5 * sec)}},
	{"inactive_threshold", []string{`-1`, `0`, num(3600 * sec)}},
	{"num_replicas", []string{`-1`, `0`, `1`, `2`, `3`}},
	{"mem_storage", []string{`true`, `false`}},
	{"metadata", []string{`{}`, `null`, `{"b":"1","a":"2"}`, `{"_nats.x":"y","_nats.req.level":"5"}`, `{"a":"` + strings.Repeat("x", 128<<10) + `"}`}},
	{"pause_until", []string{`"2100-01-01T00:00:00Z"`, `"2000-01-01T00:00:00Z"`, `null`, `"x"`, `"0001-01-01T00:00:00Z"`}},
	{"direct", []string{`true`, `false`}},
	{"sourcing", []string{`true`, `false`}},
	{"priority_groups", []string{`["g"]`, `[]`}},
	{"priority_policy", []string{`"none"`, `"overflow"`, `"pinned_client"`, `"prioritized"`, `"other"`}},
	{"priority_timeout", []string{`0`, num(5 * sec)}},
	{"other", []string{`1`}},
}

func consumerAPI() *jsList {
	l := &jsList{prefix: "P", file: "yes", memory: "yes"}
	config := func(more string) string { return `{"stream_name":"§","config":{` + more + `}}` }
	for _, f := range consumerValues {
		for _, v := range f.list {
			field := fmt.Sprintf(`"%s":%s`, f.field, v)
			pull, push := `"ack_policy":"explicit",`+field, `"deliver_subject":"p.§",`+field
			if f.field == "ack_policy" {
				pull = field
			}
			l.add("pull/"+brief(field), stream(""), api("CONSUMER.CREATE.§.C", config(pull)), cinfo(), api("CONSUMER.CREATE.§.C", config(pull)))
			if f.field != "deliver_subject" {
				l.add("push/"+brief(field), stream(""), api("CONSUMER.CREATE.§.C", config(push)), cinfo())
			}
			if v[0] == '-' {
				l.add("pedantic/"+brief(field), stream(""), api("CONSUMER.CREATE.§.C", `{"stream_name":"§","pedantic":true,"config":{`+pull+`}}`))
			}
		}
	}
	for _, more := range []string{
		`"deliver_policy":"by_start_sequence","opt_start_seq":3`, `"deliver_policy":"by_start_time","opt_start_time":"2020-01-01T00:00:00.5+02:00"`, `"deliver_policy":"last_per_subject","filter_subject":"§.*"`,
		`"deliver_policy":"by_start_sequence","opt_start_seq":3,"opt_start_time":"2020-01-01T00:00:00Z"`, `"deliver_policy":"all","opt_start_seq":3`, `"deliver_policy":"last","opt_start_time":"2020-01-01T00:00:00Z"`, `"deliver_policy":"new","opt_start_seq":3`,
		`"filter_subject":"§.a","filter_subjects":["§.b"]`, `"backoff":[1000000000,2000000000],"max_deliver":1`, `"backoff":[1000000000,2000000000],"max_deliver":3`, `"backoff":[1000000000],"ack_wait":5000000000`,
		`"deliver_subject":"p.§","flow_control":true`, `"deliver_subject":"p.§","flow_control":true,"idle_heartbeat":1000000000`, `"deliver_subject":"p.§","deliver_group":"g","idle_heartbeat":1000000000`,
		`"deliver_subject":"p.§","max_waiting":5`, `"deliver_subject":"p.§","ack_policy":"none","max_ack_pending":5`, `"ack_policy":"none","max_ack_pending":5`, `"name":"C","durable_name":"C"`, `"name":"D","durable_name":"C"`,
		`"deliver_subject":"p.§","ack_policy":"flow_control","flow_control":true,"idle_heartbeat":1000000000`, `"priority_policy":"overflow","priority_groups":["g"]`, `"priority_policy":"pinned_client","priority_groups":["g"],"priority_timeout":1000000000`,
		`"deliver_subject":"p.§","direct":true`,
	} {
		l.add("together/"+more, stream(""), fill3(4), api("CONSUMER.CREATE.§.C", config(more)), cinfo())
	}
	for _, r := range []string{"limits", "interest", "workqueue"} {
		for _, ack := range []string{"none", "all", "explicit"} {
			l.add("retention "+r+", ack "+ack, stream(`"retention":"`+r+`"`), consumer(`"ack_policy":"`+ack+`"`),
				api("CONSUMER.CREATE.§.D", config(`"durable_name":"D","deliver_subject":"p.§","ack_policy":"`+ack+`"`)), info())
		}
	}
	wq := stream(`"retention":"workqueue"`)
	l.add("workqueue/one consumer per message", wq, consumer(`"ack_policy":"explicit"`), api("CONSUMER.CREATE.§.D", config(`"ack_policy":"explicit"`)))
	l.add("workqueue/filters", wq, consumer(`"ack_policy":"explicit","filter_subject":"§.a"`), api("CONSUMER.CREATE.§.D", config(`"ack_policy":"explicit","filter_subject":"§.b"`)),
		api("CONSUMER.CREATE.§.E", config(`"ack_policy":"explicit","filter_subject":"§.*"`)), api("CONSUMER.CREATE.§.E", config(`"ack_policy":"explicit"`)))
	l.add("workqueue/not from the start", wq, consumer(`"ack_policy":"explicit","deliver_policy":"new"`), consumer(`"ack_policy":"explicit","deliver_policy":"by_start_sequence","opt_start_seq":2`))
	l.add("stream limits/max_consumers", stream(`"max_consumers":1`), consumer(""), api("CONSUMER.CREATE.§.D", config("")), consumer(""), info())
	l.add("stream limits/consumer_limits", stream(`"consumer_limits":{"max_ack_pending":5,"inactive_threshold":1000000000}`), consumer(`"ack_policy":"explicit"`), api("CONSUMER.CREATE.§.D", config(`"ack_policy":"explicit","max_ack_pending":6`)),
		api("CONSUMER.CREATE.§.E", config(`"ack_policy":"explicit","inactive_threshold":2000000000`)), api("CONSUMER.CREATE.§.F", config(`"max_ack_pending":-1`)))

	// The forms of the subject.
	for _, x := range []struct{ call, config string }{
		{"CONSUMER.CREATE.§", ``}, {"CONSUMER.CREATE.§", `"durable_name":"C"`}, {"CONSUMER.CREATE.§", `"name":"C"`}, {"CONSUMER.CREATE.§.C", ``}, {"CONSUMER.CREATE.§.C", `"durable_name":"C"`}, {"CONSUMER.CREATE.§.C", `"durable_name":"D"`},
		{"CONSUMER.CREATE.§.C", `"name":"D"`}, {"CONSUMER.CREATE.§.C.§.a", `"filter_subject":"§.a"`}, {"CONSUMER.CREATE.§.C.§.a", ``}, {"CONSUMER.CREATE.§.C.§.a", `"filter_subject":"§.b"`}, {"CONSUMER.CREATE.§.C.§.a", `"filter_subjects":["§.a"]`},
		{"CONSUMER.CREATE.§.C.§.*", `"filter_subject":"§.*"`}, {"CONSUMER.CREATE.§.C.>", `"filter_subject":">"`}, {"CONSUMER.DURABLE.CREATE.§.C", `"durable_name":"C"`}, {"CONSUMER.DURABLE.CREATE.§.C", ``}, {"CONSUMER.DURABLE.CREATE.§.C", `"durable_name":"D"`},
		{"CONSUMER.DURABLE.CREATE.§.C", `"durable_name":"C","name":"D"`}, {"CONSUMER.DURABLE.CREATE.§.C.x", `"durable_name":"C"`}, {"CONSUMER.DURABLE.CREATE.§", `"durable_name":"C"`}, {"CONSUMER.CREATE.§.a/b", ``}, {`CONSUMER.CREATE.§.a\b`, ``}, {"CONSUMER.CREATE.§.é", ``},
		{"CONSUMER.CREATE.§." + strings.Repeat("n", 120), ``}, {"CONSUMER.CREATE.§." + strings.Repeat("n", 256), ``}, {"CONSUMER.CREATE.NONE.C", ``}, {"CONSUMER.CREATE.§.DURABLE", ``},
	} {
		l.add("subject/"+brief(x.call)+" "+x.config, stream(""), api(x.call, config(x.config)), api("CONSUMER.NAMES.§", ""))
	}
	for _, body := range []string{``, `{}`, `null`, `x`, `{"stream_name":"§"}`, `{"stream_name":"NONE","config":{}}`, `{"config":{}}`, `{"stream_name":"§","config":null}`, `{"stream_name":"§","config":{"ack_policy":"explicit"},"other":1}`, `{"stream_name":"§","config":{}`} {
		l.add("body/"+body, stream(""), api("CONSUMER.CREATE.§.C", body), cinfo())
	}
	l.add("no stream", api("CONSUMER.CREATE.§.C", config("")), cinfo(), api("CONSUMER.NAMES.§", ""), api("CONSUMER.LIST.§", ""), api("CONSUMER.DELETE.§.C", ""), api("CONSUMER.PAUSE.§.C", ""))
	l.add("no consumer", stream(""), cinfo(), api("CONSUMER.DELETE.§.C", ""), api("CONSUMER.PAUSE.§.C", ""), api("CONSUMER.MSG.NEXT.§.C", ""), api("CONSUMER.NAMES.§", ""), api("CONSUMER.LIST.§", ""))
	l.add("delete", stream(""), consumer(""), api("CONSUMER.DELETE.§.C", ""), cinfo(), api("CONSUMER.DELETE.§.C", ""), consumer(""), api("CONSUMER.DELETE.§.C", "{}"), info())
	l.add("ephemeral", stream(""), fill3(2), api("CONSUMER.CREATE.§", config(`"ack_policy":"explicit"`)), api("CONSUMER.INFO.§.{(name)}", ""), api("CONSUMER.MSG.NEXT.§.{(name)}", ""), api("CONSUMER.DELETE.§.{(name)}", ""))

	// Actions and updates.
	action := func(a, more string) js {
		return api("CONSUMER.CREATE.§.C", `{"stream_name":"§","action":`+a+`,"config":{"durable_name":"C","ack_policy":"explicit"`+comma(more)+`}}`)
	}
	for _, a := range []string{`"create"`, `"update"`, `""`, `"other"`, `1`, `null`} {
		l.add("action/"+a, stream(""), action(a, ""), action(a, ""), action(a, `"description":"d"`), cinfo())
	}
	base := `"ack_policy":"explicit"`
	for _, more := range []string{`"description":"d"`, `"ack_wait":1000000000`, `"max_deliver":4`, `"max_ack_pending":3`, `"sample_freq":"10"`, `"headers_only":true`, `"filter_subject":"§.1"`, `"filter_subjects":["§.1","§.2"]`, `"filter_subject":"none"`, `"max_batch":5`, `"max_expires":1000000000`,
		`"max_bytes":10`, `"inactive_threshold":60000000000`, `"backoff":[1000000000]`, `"metadata":{"a":"b"}`, `"max_waiting":3`, `"deliver_policy":"new"`, `"replay_policy":"original"`, `"ack_policy":"all"`, `"ack_policy":"none"`, `"deliver_subject":"p.§"`,
		`"mem_storage":true`, `"opt_start_seq":3`, `"num_replicas":1`, `"pause_until":"2100-01-01T00:00:00Z"`, `"backoff":[1,2,3],"max_deliver":2`, `"rate_limit_bps":5`} {
		config := base + "," + more
		if strings.Contains(more, "ack_policy") {
			config = more
		}
		l.add("update/"+more, stream(""), fill3(5), consumer(base), consumer(config), cinfo(), consumer(base), cinfo())
	}
	pushed := `"deliver_subject":"p.§","ack_policy":"explicit"`
	for _, config := range []string{base, `"deliver_subject":"q.§","ack_policy":"explicit"`, pushed + `,"idle_heartbeat":1000000000`, pushed + `,"deliver_group":"g"`, pushed + `,"rate_limit_bps":2048`, pushed + `,"flow_control":true,"idle_heartbeat":1000000000`} {
		l.add("update push/"+config, stream(""), consumer(pushed), consumer(config), cinfo())
	}
	l.add("update push/while bound", stream(""), say("p", "SUB p.§ 5\r\n", 0), consumer(pushed), cinfo(), consumer(`"deliver_subject":"q.§","ack_policy":"explicit"`), cinfo())

	// Lists.
	many := []js{stream("")}
	for _, name := range []string{"b", "a", "C", "z", "10", "9"} {
		many = append(many, api("CONSUMER.CREATE.§."+name, config("")))
	}
	for _, body := range []string{``, `{}`, `null`, `x`, `{"offset":2}`, `{"offset":99}`, `{"offset":-1}`, `{"offset":"1"}`, `{"other":1}`, `{"subject":"x"}`} {
		l.add("names/"+body, append(many, api("CONSUMER.NAMES.§", body), api("CONSUMER.LIST.§", body))...)
	}

	// Pause.
	for _, body := range []string{``, `{}`, `null`, `x`, `{"pause_until":"2100-01-01T00:00:00Z"}`, `{"pause_until":"2100-01-01T00:00:00+05:00"}`, `{"pause_until":"2000-01-01T00:00:00Z"}`, `{"pause_until":"x"}`, `{"pause_until":null}`, `{"pause_until":1}`, `{"other":1}`} {
		l.add("pause/"+body, stream(""), consumer(base), api("CONSUMER.PAUSE.§.C", body), cinfo(), api("CONSUMER.PAUSE.§.C", ""), cinfo())
	}
	return l
}
