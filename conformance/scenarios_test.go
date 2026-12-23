package conformance

import (
	"fmt"
	"slices"
	"strings"

	"nats-blood/conformance/internal/wire"
)

const (
	quietOpts = `"verbose":false,"pedantic":false`
	hdrOpts   = quietOpts + `,"headers":true`
	noResp    = hdrOpts + `,"no_responders":true`
	ping      = "PING\r\n"
	maxLine   = 4096
	maxBody   = 1 << 20
)

func connect(opts string) string { return "CONNECT {" + opts + "}\r\n" }

// a, b, c and d send bytes on the connection of that name.
func a(s string) wire.Step { return wire.Step{Conn: "a", Data: []byte(s)} }
func b(s string) wire.Step { return wire.Step{Conn: "b", Data: []byte(s)} }
func c(s string) wire.Step { return wire.Step{Conn: "c", Data: []byte(s)} }
func d(s string) wire.Step { return wire.Step{Conn: "d", Data: []byte(s)} }

func part(conn, s string) wire.Step {
	return wire.Step{Conn: conn, Data: []byte(s), Part: true}
}

func pub(subject, body string) string {
	return fmt.Sprintf("PUB %s %d\r\n%s\r\n", subject, len(body), body)
}

func hpub(subject, head, body string) string {
	return fmt.Sprintf("HPUB %s %d %d\r\n%s%s\r\n", subject, len(head), len(head)+len(body), head, body)
}

type list struct{ all []*wire.Scenario }

func (l *list) add(name string, steps ...wire.Step) *wire.Scenario {
	sc := &wire.Scenario{Name: name, Steps: steps}
	l.all = append(l.all, sc)
	return sc
}

// alone connects with opts, sends each piece as its own step, and ends with a PING that tells
// whether the server still listens and in which state.
func (l *list) alone(name, opts string, pieces ...string) {
	steps := []wire.Step{a(connect(opts) + ping)}
	for _, p := range pieces {
		steps = append(steps, a(p))
	}
	l.add(name, append(steps, a(ping))...)
}

func groups() []*group {
	return slices.Concat([]*group{{name: "basic", list: basic()}}, authGroups(), permissionGroups(), limitGroups())
}

func basic() list {
	l := &list{}
	connects(l)
	beforeConnect(l)
	verbs(l)
	arguments(l)
	sizes(l)
	controlLines(l)
	splits(l)
	delivery(l)
	unsubscribes(l)
	echoes(l)
	noResponders(l)
	headers(l)
	reserved(l)
	subjects(l)
	payloads(l)
	queues(l)
	return *l
}

func connects(l *list) {
	// What the options changed shows in the replies to these.
	probe := func(name, line string) {
		l.add("connect/"+name,
			a(line+ping),
			a("SUB foo 1\r\nPUB foo 2\r\nhi\r\nUNSUB 1\r\n"+ping),
			a("PUB foo.* 2\r\nhi\r\n"+ping),
			a("SUB in 2\r\nPUB nobody in 2\r\nhi\r\n"+ping),
			a("HPUB in 12 14\r\nNATS/1.0\r\n\r\nhi\r\n"+ping))
	}
	for _, o := range []struct{ name, opts string }{
		{"empty object", ``},
		{"quiet", quietOpts},
		{"verbose", `"verbose":true,"pedantic":false`},
		{"pedantic", `"verbose":false,"pedantic":true`},
		{"verbose and pedantic", `"verbose":true,"pedantic":true`},
		{"echo off", quietOpts + `,"echo":false`},
		{"echo on", quietOpts + `,"echo":true`},
		{"headers", hdrOpts},
		{"no_responders", noResp},
		{"verbose no_responders", `"verbose":true,"headers":true,"no_responders":true`},
		{"no_responders without headers", quietOpts + `,"no_responders":true`},
		{"no_responders with headers false", quietOpts + `,"headers":false,"no_responders":true`},
		{"verbose no_responders without headers", `"verbose":true,"no_responders":true`},
		{"protocol 0", quietOpts + `,"protocol":0`},
		{"protocol 1", quietOpts + `,"protocol":1`},
		{"protocol 1 verbose", `"verbose":true,"protocol":1`},
		{"protocol 2", quietOpts + `,"protocol":2`},
		{"protocol 2 verbose", `"verbose":true,"protocol":2`},
		{"protocol -1", quietOpts + `,"protocol":-1`},
		{"protocol 1.0", quietOpts + `,"protocol":1.0`},
		{"protocol 1.5", quietOpts + `,"protocol":1.5`},
		{"protocol 1e0", quietOpts + `,"protocol":1e0`},
		{"protocol string", quietOpts + `,"protocol":"1"`},
		{"protocol null", quietOpts + `,"protocol":null`},
		{"protocol beyond int64", quietOpts + `,"protocol":99999999999999999999`},
		{"verbose string", `"verbose":"false"`},
		{"verbose number", `"verbose":0`},
		{"verbose null", `"verbose":null,"pedantic":null,"echo":null`},
		{"name number", quietOpts + `,"name":1`},
		{"lang bool", quietOpts + `,"lang":true`},
		{"version object", quietOpts + `,"version":{}`},
		{"user number", quietOpts + `,"user":7`},
		{"unknown fields", quietOpts + `,"x":1,"y":{"z":[1,null,"\u00e9"]},"":false`},
		{"field names in capitals", `"VERBOSE":false,"Pedantic":false`},
		{"duplicate fields", `"verbose":true,"verbose":false,"pedantic":false`},
		{"escaped field name", `"\u0076erbose":false,"pedantic":false`},
		{"spaces in JSON", " \t\"verbose\" : false , \"pedantic\":\tfalse "},
		{"account", quietOpts + `,"account":"ACME"`},
		{"account verbose", `"account":"ACME"`},
		{"account empty", quietOpts + `,"account":""`},
		{"account null", quietOpts + `,"account":null`},
		{"account number", quietOpts + `,"account":1`},
		{"account and protocol 2", quietOpts + `,"account":"ACME","protocol":2`},
		{"new_account", quietOpts + `,"new_account":true`},
		{"new_account false", quietOpts + `,"new_account":false`},
		{"credentials nobody asked for", quietOpts + `,"user":"u","pass":"p","auth_token":"t","jwt":"j","nkey":"n","sig":"s"`},
		{"tls_required", quietOpts + `,"tls_required":true`},
		{"typical client", quietOpts + `,"tls_required":false,"name":"","lang":"go","version":"1.55.0","protocol":1,"echo":true,"headers":true,"no_responders":true`},
		{"trailing comma", quietOpts + `,`},
		{"missing colon", `"verbose" false`},
		{"single quotes", `'verbose':false`},
		{"bare word", `"verbose":nope`},
		{"control character in string", quietOpts + ",\"name\":\"a\x01b\""},
		{"invalid UTF-8 in string", quietOpts + ",\"name\":\"a\xffb\""},
		{"bad escape", quietOpts + `,"name":"\q"`},
		{"lone surrogate", quietOpts + `,"name":"\ud800"`},
		{"leading zero", quietOpts + `,"protocol":01`},
		{"import of a wrong type", quietOpts + `,"import":3`},
	} {
		probe(o.name, connect(o.opts))
	}
	for _, o := range []struct{ name, line string }{
		{"no argument", "CONNECT\r\n"},
		{"blank argument", "CONNECT \r\n"},
		{"blank argument, bare LF", "CONNECT \n"},
		{"no space", "CONNECT{" + quietOpts + "}\r\n"},
		{"tabs and spaces", "CONNECT \t  {" + quietOpts + "}\r\n"},
		{"trailing spaces", "CONNECT {" + quietOpts + "}  \r\n"},
		{"trailing garbage", "CONNECT {" + quietOpts + "} x\r\n"},
		{"two objects", "CONNECT {" + quietOpts + "}{}\r\n"},
		{"lower case", "connect {" + quietOpts + "}\r\n"},
		{"mixed case", "CoNnEcT {" + quietOpts + "}\r\n"},
		{"bare LF", "CONNECT {" + quietOpts + "}\n"},
		{"unclosed", "CONNECT {" + quietOpts + "\r\n"},
		{"array", "CONNECT []\r\n"},
		{"string", "CONNECT \"x\"\r\n"},
		{"number", "CONNECT 1\r\n"},
		{"null", "CONNECT null\r\n"},
		{"true", "CONNECT true\r\n"},
		{"not JSON", "CONNECT hello\r\n"},
	} {
		probe(o.name, o.line)
	}

	l.add("connect/reply before any PING", a(connect(`"verbose":true`)))
	l.add("connect/protocol 1 without PING", a(connect(quietOpts+`,"protocol":1`)))
	l.add("connect/INFO only after the first PING", a(connect(quietOpts+`,"protocol":1`)+ping), a(ping), a(ping+ping))
	l.add("connect/INFO after PING before and after", a(ping), a(connect(quietOpts+`,"protocol":1`)+ping), a(ping))
	l.add("connect/verbose INFO order", a(connect(`"protocol":1`)+"SUB foo 1\r\n"+ping+"PUB foo 2\r\nhi\r\n"), a(ping))

	again := func(name, first, second string) {
		l.add("connect/again "+name,
			a(connect(first)+"SUB foo 1\r\n"+ping),
			a(connect(second)+ping),
			a(pub("foo", "one")+ping),
			a("SUB foo 1\r\nSUB foo 2\r\n"+pub("foo.*", "")+pub("foo", "two")+ping))
	}
	again("same options", quietOpts, quietOpts)
	again("empty object keeps the options", quietOpts, ``)
	again("turning verbose on", quietOpts, `"verbose":true`)
	again("turning echo off", quietOpts, `"echo":false`)
	again("turning protocol 1 on", quietOpts, `"protocol":1`)
	again("turning headers off under no_responders", noResp, `"headers":false`)
	again("bad JSON", quietOpts, `x`)
	again("account", quietOpts, `"account":"A"`)
	l.add("connect/again before the first PING", a(connect(quietOpts)+connect(`"protocol":1`)+ping), a(ping))
	l.add("connect/again drops the subscriptions of that client only",
		b(connect(quietOpts)+"SUB foo 1\r\n"+ping),
		a(connect(quietOpts)+"SUB foo 1\r\n"+connect(quietOpts)+pub("foo", "x")+ping),
		b(ping))
}

func beforeConnect(l *list) {
	for _, o := range []struct{ name, data string }{
		{"PING", ping},
		{"PONG", "PONG\r\n"},
		{"SUB", "SUB foo 1\r\n"},
		{"UNSUB", "UNSUB 1\r\n"},
		{"SUB PUB UNSUB", "SUB foo 1\r\nPUB foo 2\r\nhi\r\nUNSUB 1\r\n"},
		{"PUB to a wildcard", "PUB foo.* 2\r\nhi\r\n"},
		{"SUB to an invalid subject", "SUB foo..bar 1\r\n"},
		{"HPUB", hpub("foo", "NATS/1.0\r\n\r\n", "hi")},
		{"unknown verb", "HELLO\r\n"},
		{"INFO", "INFO {}\r\n"},
	} {
		l.add("before connect/"+o.name, a(o.data), a(ping), a(connect(quietOpts)+ping), a(pub("foo", "x")+ping))
	}
	l.add("before connect/request without no_responders", a("SUB in 1\r\nPUB nobody.bc in 2\r\nhi\r\n"+ping))
}

func verbs(l *list) {
	for _, s := range []string{
		"PING\n", "ping\r\n", "PiNg\r\n", "PING \r\n", "PING  garbage\r\n", "PINGGARBAGE\r\n", "PING\r\r\n",
		"PINGPING\r\n", "PING\r\nPING\r\n", "PING\nPING\n", " PING\r\n", "\tPING\r\n", "PI\r\n", "PINQ\r\n",
		"PONG\r\n", "pong\n", "PONG garbage\r\n", "PONG\r\nPONG\r\nPONG\r\n", "POND\r\n",
		"+OK\r\n", "+ok\r\n", "+OK anything\r\n", "+OKAY\n", "+NO\r\n", "+\r\n",
		"-ERR 'x'\r\n", "-err x\r\n", "-ERR\r\n", "-ERR \r\n", "-ERX\r\n",
		"INFO {}\r\n", "info {}\r\n", "INFO{}\r\n", "INFO\r\n", "INFO \r\n", "INFO {\"port\":1}\r\n", "INFO {\"port\":\"x\"}\r\n", "INFO nope\r\n", "INFX\r\n",
		"\r\n", "\n", "\r", " \r\n", "\r\n\r\n", "\x00", "\xff\xfe",
		"MSG foo 1 2\r\nhi\r\n", "msg", "A+ x\r\n", "RS+ $G foo\r\n", "LS+ foo\r\n", "RMSG $G foo 2\r\nhi\r\n",
		"QUIT\r\n", "GET / HTTP/1.1\r\n", "PUBLISH foo 2\r\n", "SUBSCRIBE foo 1\r\n", "UNSUBSCRIBE 1\r\n", "CONNECTX\r\n", "CONNEXT {}\r\n", "HPUBX\r\n",
		"PUB\r\n", "PUB\n", "SUB\r\n", "UNSUB\r\n", "HPUB\r\n",
		"PUB \r\n", "SUB \r\n", "UNSUB \r\n", "HPUB \r\n", "PUB \t \r\n", "SUB  \n", "UNSUB \t\n",
	} {
		l.alone(fmt.Sprintf("verb/%q", s), hdrOpts, s)
	}
	// HMSG is let through by the parser of the Go server although clients never send it.
	for _, s := range []string{"HMSG foo 1 2 2\r\n", "HMSG x\r\n\r\n", "HMSG x\r\nPUB\r\n", "HMX\r\n", "HMSG\r\n"} {
		l.alone(fmt.Sprintf("verb/%q", s), hdrOpts, s)
	}
	l.add(`verb/HMSG verbose`, a(connect(`"verbose":true`)+ping), a("HMSG x\r\n\r\n"), a(ping))
	l.add(`verb/HMSG reaches a full wildcard`, a(connect(hdrOpts)+"SUB > 1\r\n"+ping), a("HMSG x\r\n\r\n"), a(ping))

	// The refusal comes with the first wrong byte, before the line ends.
	for _, s := range []string{"ZING", "PX", "PIX", "PINX", "PUX", "PUBX", "SX", "SUX", "SUBX", "UX", "UNX", "UNSX", "UNSUX", "UNSUBX", "CX", "COX", "CONX", "CONNX", "CONNEX", "CONNECX", "HX", "HPX", "HPUX", "HPUBX", "IX", "R", "A", "L", "-X", "+X", "P\r", "PU\n"} {
		steps := []wire.Step{a(connect(quietOpts) + ping)}
		for i := range len(s) {
			steps = append(steps, a(s[i:i+1]))
		}
		l.add(fmt.Sprintf("byte by byte/%q", s), steps...)
	}
	l.add("byte by byte/whole session", dripped("a", connect(hdrOpts)+"SUB foo 1\r\nPUB foo 3\r\nabc\r\n"+hpub("foo", "NATS/1.0\r\nA: b\r\n\r\n", "xy")+"UNSUB 1\r\nPUB foo 0\r\n\r\n", ping)...)

	// Bytes after an error in the same write are not looked at.
	l.alone("after an error/same write", quietOpts, "SUB foo 1\r\nBAD\r\nPUB foo 2\r\nhi\r\n")
	l.alone("after an error/replies before it are sent", quietOpts, "SUB foo 1\r\nPUB foo 2\r\nhi\r\nPING\r\nBAD\r\n")
	l.add("after an error/other clients get what came before it",
		b(connect(quietOpts)+"SUB foo 1\r\n"+ping),
		a(connect(quietOpts)+"PUB foo 2\r\nhi\r\nBAD\r\n"),
		b(ping))
}

// dripped sends s one byte per segment, then end.
func dripped(conn, s, end string) []wire.Step {
	var steps []wire.Step
	for i := range len(s) {
		steps = append(steps, part(conn, s[i:i+1]))
	}
	return append(steps, wire.Step{Conn: conn, Data: []byte(end)})
}

func arguments(l *list) {
	for _, s := range []string{
		"PUB foo\r\nhi\r\n", "PUB 2\r\nhi\r\n", "PUB foo r x 2\r\nhi\r\n", "PUB foo r 2\r\nhi\r\n", "PUB foo r x y z 2\r\nhi\r\n",
		"pub foo 2\r\nhi\r\n", "Pub foo 2\r\nhi\r\n", "PUB\tfoo\t2\r\nhi\r\n", "PUB   foo   2\r\nhi\r\n", "PUB \t foo \t r \t 2 \t \r\nhi\r\n",
		"PUB foo 2 \r\nhi\r\n", "PUB foo 2\nhi\r\n", "PUB foo 2\r\nhi\n", "PUB foo 2\nhi\n",
		"PUB foo 2\r\nhi", "PUB foo 2\r\nhiX\r\n", "PUB foo 2\r\nh\r\n", "PUB foo 2\r\nhi\rX", "PUB foo 2\r\nhi\n\r", "PUB foo 0\r\nX\r\n", "PUB foo 2\r\nhi\r\r\n",
		"PUB foo\r 2\r\nhi\r\n", "PUB foo 12\r \nhi\r\n",
	} {
		l.alone(fmt.Sprintf("pub/%q", s), quietOpts, "SUB foo 1\r\nSUB * 2\r\n"+ping, s)
	}
	h := "NATS/1.0\r\n\r\n" // 12 bytes
	for _, s := range []string{
		"HPUB foo 12\r\n" + h + "\r\n", "HPUB foo\r\n", "HPUB foo r x 12 14\r\n" + h + "hi\r\n",
		"HPUB foo 12 14\r\n" + h + "hi\r\n", "hpub foo 12 14\r\n" + h + "hi\r\n", "HPUB foo r 12 14\r\n" + h + "hi\r\n",
		"HPUB\tfoo  r\t12 \t14 \r\n" + h + "hi\r\n", "HPUB foo 12 14\n" + h + "hi\r\n",
		"HPUB foo 14 12\r\n" + h + "hi\r\n", "HPUB foo 12 12\r\n" + h + "\r\n", "HPUB foo 0 2\r\nhi\r\n", "HPUB foo 0 0\r\n\r\n",
		"HPUB foo x 14\r\n" + h + "hi\r\n", "HPUB foo 12 x\r\n" + h + "hi\r\n", "HPUB foo -1 14\r\n" + h + "hi\r\n", "HPUB foo 12 -1\r\n" + h + "hi\r\n",
		"HPUB foo 012 0014\r\n" + h + "hi\r\n", "HPUB foo 12 1234567890\r\n", "HPUB foo 1234567890 14\r\n", "HPUB foo 12 999999999\r\n", "HPUB foo 999999999 999999999\r\n",
		"HPUB foo 4 6\r\nabcdhi\r\n", "HPUB foo 2 4\r\n\r\nhi\r\n", "HPUB foo 12 14\r\n" + h + "hiX\r\n",
		"HPUB foo.* 12 14\r\n" + h + "hi\r\n",
	} {
		l.alone(fmt.Sprintf("hpub/%q", s), hdrOpts, "SUB foo 1\r\nSUB * 2\r\n"+ping, s)
	}
	for _, s := range []string{"HPUB foo 12 14\r\n" + h + "hi\r\n", "HPUB\r\n", "HPUB foo\r\n", "HPUB foo x y\r\n"} {
		l.alone(fmt.Sprintf("hpub without headers/%q", s), quietOpts, s)
	}
	l.add("hpub without headers/refused at the end of the line", a(connect(quietOpts)+ping), a("HPUB foo 12 14"), a("\r"), a("\n"), a(h))
	for _, s := range []string{
		"SUB foo\r\n", "SUB foo q x 1\r\n", "SUB foo q x y z 1\r\n", "SUB foo 1\r\n", "sub foo 1\r\n", "sUb foo 1\n", "SUB\tfoo\t1\r\n", "SUB  \t foo \t  1 \t\r\n",
		"SUB foo q 1\r\n", "SUB foo  q   1\r\n", "SUB foo abc-DEF_9.*>\r\n", "SUB foo \x01\xff\r\n", "SUB foo 1\r1\r\n", "SUB foo\r1\r\n",
		"SUB foo " + strings.Repeat("s", 500) + "\r\n", "SUB foo _sys_ 1\r\n",
	} {
		l.alone(fmt.Sprintf("sub/%.60q", s), quietOpts, s, pub("foo", "hi"))
	}
	for _, s := range []string{
		"UNSUB 1 2 3\r\n", "UNSUB 1\r\n", "unsub 1\r\n", "UnSub 1\n", "UNSUB\t1\t1\r\n", "UNSUB   1   2  \r\n", "UNSUB 9\r\n", "UNSUB 9 3\r\n",
		"UNSUB 1 0\r\n", "UNSUB 1 -1\r\n", "UNSUB 1 x\r\n", "UNSUB 1 1.5\r\n", "UNSUB 1 999999999\r\n", "UNSUB 1 1234567890\r\n", "UNSUB 1 0002\r\n", "UNSUB foo\r\n",
	} {
		l.alone(fmt.Sprintf("unsub/%q", s), quietOpts, "SUB foo 1\r\n"+ping, s, pub("foo", "1")+pub("foo", "2")+pub("foo", "3")+ping)
	}
	for _, s := range []string{"UNSUB 9\r\n", "UNSUB 1 2\r\n", "UNSUB 1 x\r\n", "UNSUB 1 2 3\r\n", "SUB foo 1\r\n", "SUB foo..x 2\r\n", "SUB foo\r\n", "PONG\r\n", "+OK\r\n", "INFO {}\r\n"} {
		l.alone(fmt.Sprintf("verbose replies/%q", s), `"verbose":true`, "SUB foo 1\r\n"+ping, s, pub("foo", "1")+ping)
	}
}

func sizes(l *list) {
	for _, n := range []string{
		"-1", "-0", "+2", "x", "2x", "0x2", "2.0", "1e3", "", "02", "000000002", "0000000002", "1048576", "1048577", "999999999", "1000000000", "2147483648",
		"4294967298", "9223372036854775808", "18446744073709551618", "99999999999999999999999999", "２",
	} {
		l.alone(fmt.Sprintf("size/%q", n), quietOpts, "SUB foo 1\r\n"+ping, "PUB foo "+n+"\r\nhi\r\n")
	}
	l.add("size/too large is refused at the end of the line", a(connect(quietOpts)+ping), a("PUB foo 1048577"), a("\r"), a("\n"), a("x"))
	l.add("size/too large, verbose and pedantic", a(connect(``)+ping), a("PUB foo.* 1048577\r\n"))
	l.add("size/header size too large for the total, then too large", a(connect(hdrOpts)+ping), a("HPUB foo 1048578 1048577\r\n"))
	l.add("size/total of a header message too large", a(connect(hdrOpts)+ping), a("HPUB foo 12 1048577\r\n"))
}

func controlLines(l *list) {
	x := func(n int) string { return strings.Repeat("x", n) }
	line := map[string]func(n int) string{ // the argument is n bytes long
		"PUB":   func(n int) string { return "PUB " + x(n-2) + " 0" },
		"HPUB":  func(n int) string { return "HPUB " + x(n-4) + " 0 0" },
		"SUB":   func(n int) string { return "SUB " + x(n-2) + " 1" },
		"UNSUB": func(n int) string { return "UNSUB " + x(n) },
		"INFO":  func(n int) string { return "INFO {" + strings.Repeat(" ", n-2) + "}" },
		"-ERR":  func(n int) string { return "-ERR " + x(n) },
	}
	for _, verb := range []string{"PUB", "HPUB", "SUB", "UNSUB", "INFO", "-ERR"} {
		for _, n := range []int{maxLine - 1, maxLine, maxLine + 1, maxLine + 2} {
			s := line[verb](n)
			body := ""
			if verb == "PUB" || verb == "HPUB" {
				body = "\r\n"
			}
			l.alone(fmt.Sprintf("line limit/%s %d", verb, n), hdrOpts, s+"\r\n"+body)
			l.alone(fmt.Sprintf("line limit/%s %d, end of line later", verb, n), hdrOpts, s, "\r", "\n"+body)
		}
		l.alone(fmt.Sprintf("line limit/%s %d, bare LF", verb, maxLine), hdrOpts, line[verb](maxLine)+"\n")
		l.alone(fmt.Sprintf("line limit/%s %d, bare LF", verb, maxLine+1), hdrOpts, line[verb](maxLine+1)+"\n")
	}
	l.alone("line limit/blanks after the verb do not count", quietOpts, "PUB "+strings.Repeat(" ", 5000)+"foo 0\r\n\r\n")
	l.alone("line limit/blanks at the end count", quietOpts, "PUB foo 0"+strings.Repeat(" ", 4090)+"\r\n\r\n")
	l.alone("line limit/verbose and pedantic", ``, line["SUB"](maxLine+1)+"\r\n")
	l.alone("line limit/no limit after PING", quietOpts, "PING"+x(6000)+"\r\n")
	l.alone("line limit/no limit after +OK", quietOpts, "+OK"+x(6000)+"\r\n")

	connectOf := func(n int) string { // the JSON is n bytes long
		s := `{` + quietOpts + `,"name":""}`
		return "CONNECT " + strings.Replace(s, `""}`, `"`+x(n-len(s))+`"}`, 1)
	}
	for _, n := range []int{maxLine - 1, maxLine, maxLine + 1, 5000} {
		l.add(fmt.Sprintf("line limit/CONNECT %d", n), a(connectOf(n)+"\r\n"+ping), a(ping))
		l.add(fmt.Sprintf("line limit/CONNECT %d, end of line later", n), a(connectOf(n)), a("\r\n"+ping), a(ping))
	}
	l.add("line limit/before CONNECT", a(line["SUB"](maxLine+1)+"\r\n"), a(ping))
}

func splits(l *list) {
	h := "NATS/1.0\r\nA: b\r\n\r\n"
	for _, m := range []struct{ name, data string }{
		{"PUB", "PUB foo in 5\r\nhello\r\n"},
		{"empty PUB", "PUB foo 0\r\n\r\n"},
		{"HPUB", hpub("foo in", h, "hello")},
		{"SUB and UNSUB", "SUB foo 7\r\nUNSUB 7 1\r\nPUB foo 1\r\nx\r\n"},
		{"PING and PONG", "PING\r\nPONG\r\n+OK\r\n"},
		{"tabs and lower case", "pub\t foo  \t2 \r\nhi\r\n"},
		{"503", "PUB nobody in 2\r\nhi\r\n"},
	} {
		steps := []wire.Step{a(connect(noResp) + "SUB foo 1\r\nSUB in 2\r\n" + ping)}
		for i := 1; i < len(m.data); i++ {
			steps = append(steps, part("a", m.data[:i]), a(m.data[i:]+ping))
		}
		l.add("split at every byte/"+m.name, steps...)
	}
	var steps []wire.Step
	line := connect(quietOpts + `,"protocol":1`)
	for i := 1; i < len(line); i += 3 {
		steps = append(steps, part("a", line[:i]), a(line[i:]+ping))
	}
	l.add("split at every byte/CONNECT", steps...)
	l.add("split/three pieces of a payload", a(connect(quietOpts)+"SUB foo 1\r\n"+ping),
		part("a", "PUB foo 9\r\nabc"), part("a", "def"), a("ghi\r\n"+ping))
	big := strings.Repeat("0123456789", 10_000)
	l.add("split/large payload in pieces", a(connect(quietOpts)+"SUB foo 1\r\n"+ping),
		part("a", "PUB foo 100000\r\n"+big[:10]), part("a", big[10:70_000]), part("a", big[70_000:]), part("a", "\r"), a("\n"+ping))
	l.add("split/wrong byte after a split payload", a(connect(quietOpts)+"SUB foo 1\r\n"+ping),
		part("a", "PUB foo 4\r\nab"), a("cd"), a("X"), a(ping))
	l.add("split/pedantic error comes before the payload", a(connect(`"verbose":false,"pedantic":true`)+"SUB foo.* 1\r\n"+ping),
		a("PUB foo.* 4\r\n"), a("ab"), a("cd\r\n"+ping))

	var many strings.Builder
	for i := range 1000 {
		many.WriteString(pub("foo", fmt.Sprint(i)))
	}
	l.add("one write/1000 messages", a(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(many.String()+ping))
	l.add("one write/1000 messages, verbose", a(connect(`"verbose":true`)+"SUB foo 1\r\n"+ping), a(many.String()+ping))
	l.add("one write/a whole session", a(connect(quietOpts)+"SUB foo 1\r\nPUB foo 1\r\na\r\nSUB * 2\r\nPUB foo 1\r\nb\r\nUNSUB 1\r\nPUB foo 1\r\nc\r\n"+ping+"UNSUB 2\r\nPUB foo 1\r\nd\r\n"+ping))
}

func delivery(l *list) {
	filters := []string{"foo", "bar", "*", ">", "foo.*", "foo.>", "*.bar", "*.*", "foo.bar", "foo.*.baz", "foo.>.baz", "*.bar.>", "foo.bar.baz", "*.*.*", "f*", "foo.b*", "foo*.bar", "FOO", "foo.bar.baz.*", ">.foo", "é.ü", "$SYS.x"}
	published := []string{"foo", "bar", "FOO", "foo.bar", "bar.foo", "foo.bar.baz", "foo.x.baz", "foo.bar.baz.qux", "f*", "foo.b*", "é.ü", "x.y.z", "$SYS.x", "foo.", ".foo", "foo..bar", "*", ">", "foo.*", "foo.>", "."}
	var subs strings.Builder
	for i, f := range filters {
		fmt.Fprintf(&subs, "SUB %s %d\r\n", f, i+1)
	}
	for _, o := range []struct{ name, opts string }{{"", quietOpts}, {", pedantic", `"verbose":false,"pedantic":true`}} {
		steps := []wire.Step{b(connect(o.opts) + subs.String() + ping)}
		for _, p := range published {
			steps = append(steps, a(connect(o.opts)+pub(p, "to "+p)+ping), b(ping))
		}
		l.add("delivery/many filters, many subjects"+o.name, steps...)
	}
	l.add("delivery/one client, overlapping subscriptions",
		a(connect(quietOpts)+"SUB foo.bar 1\r\nSUB foo.* 2\r\nSUB foo.> 3\r\nSUB > 4\r\nSUB foo.bar 5\r\n"+ping),
		a(pub("foo.bar", "x")+pub("foo.bar.baz", "y")+pub("foo", "z")+ping))
	l.add("delivery/three clients",
		a(connect(quietOpts)+"SUB foo 1\r\n"+ping), b(connect(quietOpts)+"SUB foo abc\r\n"+ping), c(connect(`"verbose":true`)+"SUB * 1\r\n"+ping),
		a(pub("foo", "from a")+ping), b(ping), c(pub("foo", "from c")+ping), a(ping), b(ping))
	l.add("delivery/reply subject", a(connect(quietOpts)+"SUB foo 1\r\n"+ping), a("PUB foo re.ply 2\r\nhi\r\nPUB foo bad..reply 2\r\nhi\r\nPUB foo * 2\r\nhi\r\nPUB foo > 2\r\nhi\r\n"+ping))
	l.add("delivery/after the subscriber left",
		b(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(connect(quietOpts)+"SUB foo 1\r\n"+ping),
		b("BAD\r\n"), a(pub("foo", "x")+ping))
	l.add("delivery/size keeps its leading zeros", a(connect(hdrOpts)+"SUB foo 1\r\n"+ping),
		a("PUB foo 0002\r\nhi\r\nHPUB foo 012 0014\r\nNATS/1.0\r\n\r\nhi\r\n"+ping))

	l.add("sid/duplicate keeps the first", a(connect(quietOpts)+"SUB foo 1\r\nSUB bar 1\r\n"+ping), a(pub("foo", "f")+pub("bar", "b")+ping), a("UNSUB 1\r\n"+pub("foo", "f")+pub("bar", "b")+ping))
	l.add("sid/duplicate, verbose", a(connect(``)+"SUB foo 1\r\nSUB bar 1\r\nSUB foo 1\r\n"+ping), a(pub("foo", "f")+ping))
	l.add("sid/duplicate with an invalid subject", a(connect(quietOpts)+"SUB foo 1\r\nSUB foo..bar 1\r\n"+ping), a(pub("foo", "f")+ping))
	l.add("sid/free after an invalid subject", a(connect(quietOpts)+"SUB foo..bar 1\r\nSUB foo 1\r\n"+ping), a(pub("foo", "f")+ping))
	l.add("sid/reused after UNSUB", a(connect(quietOpts)+"SUB foo 1\r\nUNSUB 1\r\nSUB bar 1\r\n"+ping), a(pub("foo", "f")+pub("bar", "b")+ping))
	l.add("sid/duplicate keeps the max", a(connect(quietOpts)+"SUB foo 1\r\nUNSUB 1 2\r\nSUB foo 1\r\n"+ping), a(pub("foo", "1")+pub("foo", "2")+pub("foo", "3")+ping))
	l.add("sid/same in two clients", a(connect(quietOpts)+"SUB foo 1\r\n"+ping), b(connect(quietOpts)+"SUB foo 1\r\n"+ping), a("UNSUB 1\r\n"+pub("foo", "x")+ping), b(ping))
	l.add("sid/case and leading zeros matter", a(connect(quietOpts)+"SUB foo a\r\nSUB foo A\r\nSUB foo 1\r\nSUB foo 01\r\nUNSUB 01\r\nUNSUB A\r\n"+pub("foo", "x")+ping))
}

func unsubscribes(l *list) {
	three := pub("foo", "1") + pub("foo", "2") + pub("foo", "3")
	run := func(name string, pieces ...string) {
		steps := []wire.Step{a(connect(quietOpts) + "SUB foo 1\r\n" + ping)}
		for _, p := range pieces {
			steps = append(steps, a(p+ping))
		}
		l.add("unsub max/"+name, steps...)
	}
	run("before any message", "UNSUB 1 2\r\n", three, three)
	run("all in one write", "UNSUB 1 2\r\n"+three+three)
	run("above what was received", three, "UNSUB 1 4\r\n", three)
	run("equal to what was received", three, "UNSUB 1 3\r\n", three)
	run("below what was received", three, "UNSUB 1 2\r\n", three)
	run("raised", "UNSUB 1 1\r\nUNSUB 1 4\r\n", three+three)
	run("lowered", "UNSUB 1 4\r\nUNSUB 1 1\r\n", three)
	run("cancelled by a plain UNSUB", "UNSUB 1 4\r\n", pub("foo", "0"), "UNSUB 1\r\n", three)
	run("zero", "UNSUB 1 0\r\n", three)
	run("sid free once reached", "UNSUB 1 1\r\n"+three+"SUB foo 1\r\n"+pub("foo", "4")+pub("foo", "5"))
	run("several with one write", "SUB foo 2\r\nSUB * 3\r\nUNSUB 1 1\r\nUNSUB 2 2\r\n"+three)
	l.add("unsub max/messages from another client", a(connect(quietOpts)+"SUB foo 1\r\nUNSUB 1 2\r\n"+ping), b(connect(quietOpts)+three+ping), a(ping), b(three+ping), a(ping))
	l.add("unsub max/verbose", a(connect(`"verbose":true`)+"SUB foo 1\r\nUNSUB 1 2\r\n"+three+ping))
	l.add("unsub max/no interest left", a(connect(noResp)+"SUB in 9\r\nSUB um.x 1\r\nUNSUB 1 1\r\n"+ping),
		a("PUB um.x in 1\r\n1\r\nPUB um.x in 1\r\n2\r\n"+ping))
}

func echoes(l *list) {
	off := quietOpts + `,"echo":false`
	l.add("echo off/own messages", a(connect(off)+"SUB foo 1\r\nSUB > 2\r\n"+ping), b(connect(off)+"SUB foo 1\r\n"+ping), a(pub("foo", "x")+ping), b(ping))
	l.add("echo off/does not count for max", a(connect(off)+"SUB foo 1\r\nUNSUB 1 1\r\n"+pub("foo", "mine")+ping), b(connect(off)+pub("foo", "1")+pub("foo", "2")+ping), a(ping))
	l.add("echo off/queue group of one client", a(connect(off)+"SUB foo q 1\r\nSUB foo q 2\r\n"+ping), a(pub("foo", "x")+pub("foo", "y")+ping))
	l.add("echo off/queue group with another client", a(connect(off)+"SUB foo q 1\r\n"+ping), b(connect(off)+"SUB foo q 1\r\n"+ping),
		a(strings.Repeat(pub("foo", "x"), 20)+ping), b(ping))
	l.add("echo off/request to oneself gives 503", a(connect(noResp+`,"echo":false`)+"SUB in 1\r\nSUB eo.svc 2\r\n"+ping), a("PUB eo.svc in 2\r\nhi\r\n"+ping))
	l.add("echo off/request to oneself in a queue gives 503", a(connect(noResp+`,"echo":false`)+"SUB in 1\r\nSUB eq.svc q 2\r\n"+ping), a("PUB eq.svc in 2\r\nhi\r\n"+ping))
}

func noResponders(l *list) {
	run := func(name, opts, subs, send string) {
		l.add("503/"+name, a(connect(opts)+subs+ping), a(send+ping))
	}
	run("plain", noResp, "SUB in 1\r\n", "PUB nr.x in 2\r\nhi\r\n")
	run("wildcard inbox", noResp, "SUB _INBOX.abc.* 1\r\n", "PUB nr.x _INBOX.abc.1 0\r\n\r\nPUB nr.y _INBOX.abc.2 0\r\n\r\n")
	run("verbose", `"verbose":true,"headers":true,"no_responders":true`, "SUB in 1\r\n", "PUB nr.x in 2\r\nhi\r\n")
	run("from HPUB", noResp, "SUB in 1\r\n", hpub("nr.x in", "NATS/1.0\r\nA: b\r\n\r\n", "hi"))
	run("not asked for", hdrOpts, "SUB in 1\r\n", "PUB nr.x in 2\r\nhi\r\n")
	run("no subscription for the reply", noResp, "SUB other 1\r\n", "PUB nr.x in 2\r\nhi\r\n")
	run("reply subscription is in a queue", noResp, "SUB in q 1\r\n", "PUB nr.x in 2\r\nhi\r\n")
	run("without reply", noResp, "SUB in 1\r\n", "PUB nr.x 2\r\nhi\r\n")
	run("two subscriptions for the same reply", noResp, "SUB in 1\r\nSUB in 2\r\nUNSUB 2\r\n", "PUB nr.x in 2\r\nhi\r\n")
	run("does not count for max", noResp, "SUB in 1\r\nUNSUB 1 1\r\n", "PUB nr.x in 0\r\n\r\nPUB nr.x in 0\r\n\r\nPUB in 1\r\nz\r\nPUB nr.x in 0\r\n\r\n")
	run("reply equals the subject", noResp, "SUB in 1\r\n", "PUB in in 2\r\nhi\r\n")
	run("wildcard as reply", noResp, "SUB in 1\r\nSUB * 2\r\n", "PUB nr.x * 2\r\nhi\r\n")
	run("subject with a wildcard", noResp, "SUB in 1\r\n", "PUB nr.* in 2\r\nhi\r\n")
	run("invalid subject", noResp, "SUB in 1\r\n", "PUB nr..x in 2\r\nhi\r\n")
	run("long subject", noResp, "SUB in 1\r\n", pub(strings.Repeat("n", 200)+" in", "hi"))
	l.add("503/reply subscription of another client", a(connect(noResp)+ping), b(connect(noResp)+"SUB in 1\r\n"+ping), a("PUB nr.x in 2\r\nhi\r\n"+ping), b(ping))
	l.add("503/a responder in another client", a(connect(noResp)+"SUB in 1\r\n"+ping), b(connect(quietOpts)+"SUB nr.svc 1\r\n"+ping),
		a("PUB nr.svc in 2\r\nhi\r\n"+ping), b("PUB in 2\r\nok\r\n"+ping), a(ping))
	l.add("503/responder in a queue", a(connect(noResp)+"SUB in 1\r\n"+ping), b(connect(quietOpts)+"SUB nr.svq q 1\r\n"+ping), a("PUB nr.svq in 2\r\nhi\r\n"+ping), b(ping))
}

func headers(l *list) {
	h := "NATS/1.0\r\nA: b\r\n\r\n"
	l.add("headers/to clients with and without support",
		b(connect(hdrOpts)+"SUB foo 1\r\n"+ping), c(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(connect(hdrOpts)+hpub("foo", h, "hi")+hpub("foo re", h, "hi")+hpub("foo", h, "")+pub("foo", "plain")+ping), b(ping), c(ping))
	l.add("headers/to a client that never connected", b("SUB foo 1\r\n"+ping), a(connect(hdrOpts)+hpub("foo", h, "hi")+ping), b(ping))
	l.add("headers/not parsed", a(connect(hdrOpts)+"SUB foo 1\r\n"+ping), a(hpub("foo", "garbage\x00\xff", "hi")+hpub("foo", "NATS/1.0 503\r\n\r\n", "")+hpub("foo", "x", "")+ping))
	l.add("headers/empty block", b(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(connect(hdrOpts)+"SUB foo 1\r\nHPUB foo 0 2\r\nhi\r\nHPUB foo 0 0\r\n\r\n"+ping), b(ping))
	l.add("headers/large block", b(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(connect(hdrOpts)+"SUB foo 1\r\n"+ping),
		a(hpub("foo", "NATS/1.0\r\nA: "+strings.Repeat("v", 20_000)+"\r\n\r\n", strings.Repeat("p", 20_000))+ping), b(ping))
	l.add("headers/in a queue group", a(connect(hdrOpts)+ping), b(connect(quietOpts)+"SUB foo q 1\r\n"+ping), a(hpub("foo", h, "hi")+ping), b(ping))
}

// The Go server also answers $SYS.REQ.USER.INFO, a system service outside the client protocol.
func reserved(l *list) {
	for _, s := range []string{
		"PUB _GR_.x 2\r\nhi\r\n", "PUB _GR_. 2\r\nhi\r\n", "PUB _GR_ 2\r\nhi\r\n", "PUB _GR_.> 2\r\nhi\r\n", "PUB $GR.x 2\r\nhi\r\n", "PUB $GR. 2\r\nhi\r\n", "PUB _gr_.x 2\r\nhi\r\n",
		"PUB $NRG.x 2\r\nhi\r\n", "PUB $NRG. 2\r\nhi\r\n", "PUB $NRG 2\r\nhi\r\n",
		"PUB _R_.x 2\r\nhi\r\n", "PUB $JS.API.INFO 2\r\nhi\r\n", "PUB $SYS.REQ.SERVER.PING 2\r\nhi\r\n", "PUB $JS.API.INFO in 0\r\n\r\n",
		"PUB foo _R_.x 2\r\nhi\r\n", "PUB foo _R_. 2\r\nhi\r\n", "PUB foo _R_ 2\r\nhi\r\n", "PUB foo _GR_.x 2\r\nhi\r\n", "PUB foo _GR_. 2\r\nhi\r\n", "PUB foo $GR.x 2\r\nhi\r\n",
		"PUB foo $JS.ACK.a.b 2\r\nhi\r\n", "PUB foo $JS. 2\r\nhi\r\n", "PUB foo $JS 2\r\nhi\r\n", "PUB foo $JS.x 2\r\nhi\r\n", "PUB foo $NRG.x 2\r\nhi\r\n", "PUB foo $SYS.x 2\r\nhi\r\n",
		"PUB $NRG.x _R_.x 2\r\nhi\r\n", "PUB _GR_.\"q\"\\ 2\r\nhi\r\n", "PUB _GR_.\x01\x7f\xff 2\r\nhi\r\n", "PUB _GR_.é\u200b\u2028 2\r\nhi\r\n", "PUB foo _R_.\"\a\x1b\u00a0😀 2\r\nhi\r\n",
		"HPUB _GR_.x 12 14\r\nNATS/1.0\r\n\r\nhi\r\n", "HPUB foo _R_.x 12 14\r\nNATS/1.0\r\n\r\nhi\r\n",
	} {
		name := strings.SplitN(fmt.Sprintf("%q", s), `\r`, 2)[0][1:]
		l.alone("reserved/"+name, `"verbose":true,"pedantic":false,"headers":true,"no_responders":true`, "SUB > 1\r\nSUB in 2\r\nUNSUB 1\r\nSUB foo 3\r\nSUB _GR_.> 4\r\nSUB $NRG.> 5\r\n"+ping, s)
	}
	l.alone("reserved/pedantic error comes first", `"verbose":false,"pedantic":true`, "PUB _GR_.> 2\r\nhi\r\n")
	l.alone("reserved/subscribing is allowed", `"verbose":true`, "SUB _GR_.x 1\r\nSUB $NRG.x 2\r\nSUB _R_.x 3\r\nSUB $SYS.x 4\r\nSUB $JS.x 5\r\n"+ping)
}

func subjects(l *list) {
	bad := []string{".", "..", ".foo", "foo.", "foo..bar", ">.foo", "foo.>.bar", ">.>", "foo.>.", "*.", "a.b.c..d", "foo*", "*foo", "foo.*x", "foo.x>", ">>", "**", "foo.**", "foo.\x00", "\xff\xfe", "a\rb"}
	good := []string{"foo.*", "foo.>", "*", ">", "*.*", "foo.*.bar", "_INBOX.x", "foo/bar", "foo:bar", strings.Repeat("a.", 200) + "z", strings.Repeat("t", 1000)}
	for _, s := range append(bad, good...) {
		for _, o := range []struct{ name, opts string }{{"plain", quietOpts}, {"verbose and pedantic", ``}, {"pedantic", `"verbose":false,"pedantic":true`}} {
			name := fmt.Sprintf("%.40q %s", s, o.name)
			l.alone("subject/sub "+name, o.opts, "SUB "+s+" 1\r\n", pub("foo.x", "hi")+pub(s, "same")+ping)
		}
		l.alone(fmt.Sprintf("subject/pub %.40q pedantic", s), `"verbose":false,"pedantic":true`, "SUB > 1\r\n", pub(s, "hi")+ping)
		l.alone(fmt.Sprintf("subject/pub %.40q with reply", s), `"verbose":false,"pedantic":true`, "SUB foo 1\r\n", pub("foo "+s, "hi")+ping)
	}
	l.alone("subject/invalid in a queue", quietOpts, "SUB foo..bar q 1\r\n", "UNSUB 1\r\n")
	l.alone("subject/hpub pedantic", `"verbose":false,"pedantic":true,"headers":true`, "SUB > 1\r\n", hpub("foo.*", "NATS/1.0\r\n\r\n", "hi")+hpub("foo.", "NATS/1.0\r\n\r\n", "hi")+ping)
}

func payloads(l *list) {
	var all []byte
	for i := range 256 {
		all = append(all, byte(i))
	}
	full := strings.Repeat("0123456789abcdef", maxBody/16)
	for _, p := range []struct{ name, body string }{
		{"empty", ""}, {"one byte", "x"}, {"CRLF", "\r\n"}, {"looks like the protocol", "\r\nPING\r\nPUB foo 2\r\nhi\r\n+OK\r\n"},
		{"every byte value", string(all)}, {"NULs", strings.Repeat("\x00", 1000)},
		{"4095 bytes", full[:4095]}, {"4096 bytes", full[:4096]}, {"32 KiB", full[:32<<10]}, {"64 KiB", full[:64<<10]}, {"64 KiB + 1", full[:64<<10+1]},
		{"max_payload - 1", full[1:]}, {"max_payload", full},
	} {
		l.add("payload/"+p.name, b(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(pub("foo", p.body)+pub("foo", "next")+ping), b(ping))
	}
	h := "NATS/1.0\r\n\r\n"
	l.add("payload/max_payload with headers", b(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(connect(hdrOpts)+"SUB foo 1\r\n"+ping), a(hpub("foo", h, full[len(h):])+ping), b(ping))
	l.add("payload/max_payload + 1", a(connect(quietOpts)+"SUB foo 1\r\n"+ping), a("PUB foo 1048577\r\n"), a(ping))
	l.add("payload/three of max_payload", a(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(strings.Repeat(pub("foo", full), 3)+ping))
}

func queues(l *list) {
	twenty := ""
	for i := range 20 {
		twenty += pub("foo", fmt.Sprint(i))
	}
	one := func(name, opts, subs, send string, class map[string]string) {
		l.add("queue/"+name, a(connect(opts)+subs+ping), a(send+ping)).Class = class
	}
	q := map[string]string{"1": "q", "2": "q", "3": "q"}
	one("one client, one group", quietOpts, "SUB foo q 1\r\nSUB foo q 2\r\nSUB foo q 3\r\n", twenty, q)
	one("one client, one group over wildcards", quietOpts, "SUB foo q 1\r\nSUB * q 2\r\nSUB > q 3\r\n", twenty, q)
	one("one client, two groups and a plain subscription", quietOpts, "SUB foo q 1\r\nSUB foo q 2\r\nSUB foo r 4\r\nSUB foo r 5\r\nSUB foo 6\r\n", pub("foo", "x")+ping,
		map[string]string{"1": "q", "2": "q", "4": "r", "5": "r"})
	one("names differ by case", quietOpts, "SUB foo q 1\r\nSUB foo Q 2\r\n", pub("foo", "x"), nil)
	one("one member left", quietOpts, "SUB foo q 1\r\nSUB foo q 2\r\nUNSUB 1\r\n", twenty, nil)
	one("max of a single member", quietOpts, "SUB foo q 1\r\nUNSUB 1 3\r\n", twenty, nil)
	one("max of both members", quietOpts, "SUB foo q 1\r\nSUB foo q 2\r\nUNSUB 1 3\r\nUNSUB 2 3\r\n", twenty, q)

	members := func(name string, steps ...wire.Step) {
		l.add("queue/"+name, steps...).Pool = []string{"b", "c", "d"}
	}
	sub := connect(quietOpts) + "SUB foo q 1\r\n" + ping
	members("three clients", b(sub), c(sub), d(sub), a(connect(quietOpts)+twenty+ping), b(ping), c(ping), d(ping))
	members("three clients, single messages", b(sub), c(sub), d(sub), a(connect(quietOpts)+pub("foo", "1")+ping), b(ping), c(ping), d(ping), a(pub("foo", "2")+ping), b(ping), c(ping), d(ping))
	members("a member leaves", b(sub), c(sub), a(connect(quietOpts)+twenty+ping), b(ping), c("BAD\r\n"), a(twenty+ping), b(ping))
	members("a member publishes with echo off", b(sub), c(connect(quietOpts+`,"echo":false`)+"SUB foo q 1\r\n"+ping), c(twenty+ping), b(ping))
	members("plain subscribers besides the group", b(sub), c(sub), a(connect(quietOpts)+"SUB foo 1\r\n"+ping), a(twenty+ping), b(ping), c(ping))
}
