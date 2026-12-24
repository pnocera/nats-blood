package conformance

import (
	"fmt"
	"testing"

	"nats-blood/conformance/internal/wire"
)

// restartShards share the scenarios: a restart ends the connections of all of them.
const restartShards = 3

// TestJSRestart asks the same before and after a clean stop.
func TestJSRestart(t *testing.T) {
	for _, storage := range storages() {
		for i := range restartShards {
			t.Run(fmt.Sprintf("%s %d", storage, i+1), func(t *testing.T) {
				l := on1(storage, "X")
				restarts(l)
				var mine []*wire.JSScenario
				for j := i; j < len(l.all); j += restartShards {
					mine = append(mine, l.all[j])
				}
				l.all = mine
				playJS(t, l, "", 1)
			})
		}
	}
}

func restarts(l *jsList) {
	restart := js{restart: true}
	details := api("STREAM.INFO.§", `{"deleted_details":true,"subjects_filter":">"}`)
	all := func(n int) js { return next(`{"batch":99,"no_wait":true}`, n) }
	l.add("empty stream", stream(`"description":"d","metadata":{"a":"b"}`), restart, details, put("§.1", "x"), restart, details)
	l.add("messages", stream(`"allow_direct":true`), fill3(9), put("§.h", "x", "A: 1", "Nats-Msg-Id: one"), api("STREAM.MSG.DELETE.§", `{"seq":4}`), details, restart, details,
		api("STREAM.MSG.GET.§", `{"seq":10}`), api("STREAM.MSG.GET.§", `{"seq":4}`), api("STREAM.MSG.GET.§", `{"last_by_subj":"§.1"}`), put("§.h", "x", "Nats-Msg-Id: one"), put("§.h", "y", "Nats-Expected-Last-Msg-Id: one"), put("§.1", "x"), details)
	l.add("last message deleted", stream(""), fill3(3), api("STREAM.MSG.DELETE.§", `{"seq":3}`), restart, details, put("§.1", "x"))
	l.add("all messages deleted", stream(""), fill3(2), api("STREAM.MSG.DELETE.§", `{"seq":1}`), api("STREAM.MSG.DELETE.§", `{"seq":2}`), restart, details, put("§.1", "x"))
	l.add("purged", stream(""), fill3(5), api("STREAM.PURGE.§", ""), restart, details, put("§.1", "x"))
	l.add("purged in part", stream(""), fill3(8), api("STREAM.PURGE.§", `{"filter":"§.1","keep":1}`), restart, details)
	l.add("first_seq", stream(`"first_seq":50`), restart, details, put("§.1", "x"), restart, details)
	l.add("limits", stream(`"max_msgs":4,"max_msgs_per_subject":2`), fill3(9), restart, details, put("§.1", "x"), details)
	l.add("aged while down", stream(`"max_age":400000000`), fill3(3), pause(ms(200)), restart, pause(ms(400)), details, put("§.1", "x"))
	l.add("updated", stream(""), fill3(3), api("STREAM.UPDATE.§", streamConfig(`"max_msgs":2,"description":"new"`)), restart, details)
	l.add("sealed", stream(""), fill3(3), api("STREAM.UPDATE.§", streamConfig(`"sealed":true`)), restart, put("§.1", "x"), details)
	l.add("rollup", stream(`"allow_rollup_hdrs":true`), fill3(6), put("§.1", "x", "Nats-Rollup: sub"), restart, details)
	l.add("stream deleted", stream(""), fill3(3), api("STREAM.DELETE.§", ""), restart, info(), stream(""), info())

	l.add("consumer untouched", stream(""), fill3(4), consumer(explicit+`,"description":"d","metadata":{"a":"b"}`), restart, cinfo(), all(5), cinfo())
	l.add("consumer in the middle", stream(""), fill3(6), consumer(explicit), next("4", 4), confirmed(1, ""), confirmed(3, ""), cinfo(), restart, cinfo(), all(3), confirmed(2, ""), cinfo())
	l.add("consumer in the middle, redelivery", stream(""), fill3(6), consumer(explicit+`,"ack_wait":500000000`), next("4", 4), confirmed(1, ""), confirmed(3, ""), restart, pause(ms(900)), all(5), cinfo())
	l.add("consumer with max_deliver", stream(""), fill3(2), consumer(explicit+`,"ack_wait":1000000000,"max_deliver":2`), next("2", 2), pause(ms(1300)), next("2", 2), restart, pause(ms(1500)), all(1), cinfo()) // the stop falls inside the wait
	l.add("consumer, refused", stream(""), fill3(4), consumer(explicit), next("2", 2), ack(2, "-NAK"), cinfo(), restart, pause(ms(1800)), all(4), cinfo())
	l.add("consumer, refused with a delay", stream(""), fill3(4), consumer(explicit), next("2", 2), ack(2, `-NAK {"delay":100000000}`), cinfo(), restart, pause(ms(1800)), all(4), cinfo())
	l.add("consumer that starts ahead of the stream", stream(""), fill3(4), consumer(explicit+`,"deliver_policy":"by_start_sequence","opt_start_seq":7`), cinfo(), restart, cinfo(), put("§.1", "x"), pause(ms(100)), cinfo(), all(1))
	l.add("consumer, all acknowledged", stream(""), fill3(4), consumer(explicit), next("4", 4), confirmed(1, ""), confirmed(2, ""), confirmed(3, ""), confirmed(4, ""), restart, cinfo(), all(1), put("§.1", "x"), pause(ms(100)), all(2))
	l.add("consumer, ack all", stream(""), fill3(4), consumer(`"ack_policy":"all"`), next("4", 4), confirmed(3, ""), restart, cinfo(), all(1))
	l.add("consumer, ack none", stream(""), fill3(4), consumer(`"ack_policy":"none"`), next("2", 2), pause(ms(300)), restart, cinfo(), all(3))
	l.add("consumer that starts with new messages", stream(""), fill3(4), consumer(explicit+`,"deliver_policy":"new"`), restart, cinfo(), put("§.1", "x"), pause(ms(100)), all(2))
	l.add("consumer with the last per subject", stream(""), fill3(6), consumer(explicit+`,"deliver_policy":"last_per_subject","filter_subject":"§.*"`), next("1", 1), confirmed(1, ""), restart, cinfo(), all(3))
	l.add("consumer deleted", stream(""), consumer(explicit), api("CONSUMER.DELETE.§.C", ""), restart, cinfo(), info())
	l.add("consumer updated", stream(""), fill3(3), consumer(explicit), next("1", 1), consumer(explicit+`,"max_deliver":7`), restart, cinfo())
	l.add("consumer paused", stream(""), fill3(3), consumer(explicit), api("CONSUMER.PAUSE.§.C", `{"pause_until":"2100-01-01T00:00:00Z"}`), restart, cinfo(), all(1), api("CONSUMER.PAUSE.§.C", ""), all(4))
	l.add("consumer in memory", stream(""), fill3(3), consumer(explicit+`,"mem_storage":true`), next("1", 1), restart, cinfo())
	l.add("ephemeral consumer", stream(""), fill3(3), api("CONSUMER.CREATE.§.E", `{"stream_name":"§","config":{`+explicit+`}}`), restart, api("CONSUMER.NAMES.§", ""))
	l.add("push consumer", stream(""), fill3(3), hear(), consumer(push+","+explicit), on("p", 3), confirmed(1, "").by("p"), restart, cinfo(), hear(), put("§.1", "x"), on("p", 1), cinfo())
	l.add("workqueue", stream(`"retention":"workqueue"`), fill3(4), consumer(explicit), next("3", 3), confirmed(2, ""), restart, details, cinfo(), all(2))
	l.add("interest", stream(`"retention":"interest"`), consumer(explicit), fill3(4), next("3", 3), confirmed(1, ""), confirmed(2, ""), restart, details, cinfo(), all(2))
	l.add("twice", stream(""), fill3(4), consumer(explicit), next("2", 2), confirmed(1, ""), restart, put("§.1", "x"), pause(ms(100)), confirmed(2, ""), restart, details, cinfo(), all(4))
}
