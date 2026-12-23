package conformance

import (
	"fmt"
	"strings"
	"time"

	"nats-blood/conformance/internal/wire"
)

// Every user has the password "p". `root` has no permissions block, so it may do everything.
func as(name string) string { return connect(user(name, "p") + `,"headers":true`) }

func after(conn string, d time.Duration, s string) wire.Step {
	return wire.Step{Conn: conn, Data: []byte(s), Wait: d}
}

// rule is a user with its permissions.
type rule struct{ name, permissions string }

func usersOf(rules []rule) string {
	var sb strings.Builder
	sb.WriteString("users: [\n{user: root, password: p}\n")
	for _, r := range rules {
		fmt.Fprintf(&sb, "{user: %q, password: p, permissions: %s}\n", r.name, r.permissions)
	}
	sb.WriteString("]")
	return sb.String()
}

func permissionGroups() []*group {
	var all []*group
	for _, g := range []struct {
		name  string
		rules []rule
		fill  func(l *list, group string, rules []rule)
	}{
		{"publish permissions", publishRules, publishes},
		{"subscribe permissions", subscribeRules, subscribes},
		{"queue permissions", queueRules, queueSubscribes},
		{"responses", responseRules, responses},
	} {
		x := &group{name: g.name, config: "authorization { " + usersOf(g.rules) + " }"}
		g.fill(&x.list, g.name, g.rules)
		all = append(all, x)
	}
	x := &group{name: "permission cases", config: "authorization { " + usersOf(caseRules) + " }"}
	permissionCases(&x.list)
	all = append(all, x)

	x = &group{name: "default permissions", config: fmt.Sprintf(`no_auth_user: plain
authorization {
	default_permissions: { publish: "foo.>", subscribe: { allow: ["foo.>", "_INBOX.>"], deny: "foo.secret" } }
	users: [
		{user: plain, password: p}
		{user: own, password: p, permissions: { publish: "bar" }}
		{user: none, password: p, permissions: { }}
		{nkey: %s}
		{nkey: %s, permissions: { subscribe: { deny: ">" } }}
	]
}`, pubA, pubB)}
	defaults(&x.list)
	return append(all, x)
}

var publishRules = []rule{
	{"one", `{ publish: "foo" }`},
	{"list", `{ publish: ["foo", "bar.*", "baz.>"] }`},
	{"allow", `{ publish: { allow: ["foo", "bar.*"] } }`},
	{"deny", `{ publish: { deny: ["foo", "bar.>"] } }`},
	{"both", `{ publish: { allow: ["foo.>", "bar"], deny: ["foo.secret", "foo.*.x"] } }`},
	{"deny wider than allow", `{ publish: { allow: "foo.a", deny: "foo.>" } }`},
	{"deny everything", `{ publish: { deny: ">" } }`},
	{"allow everything, deny one", `{ publish: { allow: ">", deny: "foo" } }`},
	{"star", `{ publish: "*" }`},
	{"middle star", `{ publish: "a.*.c" }`},
	{"empty list", `{ publish: [] }`},
	{"empty allow", `{ publish: { allow: [] } }`},
	{"empty deny", `{ publish: { deny: [] } }`},
	{"empty allow, deny one", `{ publish: { allow: [], deny: "foo" } }`},
	{"allow one, empty deny", `{ publish: { allow: "foo", deny: [] } }`},
	{"empty map", `{ publish: { } }`},
	{"empty permissions", `{ }`},
	{"subscribe only", `{ subscribe: "foo" }`},
	{"import", `{ import: "foo" }`},
	{"capitals", `{ PUBLISH: { Allow: "foo" } }`},
	{"wildcard-like tokens", `{ publish: ["foo.a*", "foo.>x"] }`},
}

func publishes(l *list, group string, rules []rule) {
	subjects := []string{
		"foo", "Foo", "foo.a", "foo.secret", "foo.a.x", "foo.a.b.x", "foo.a*", "foo.>x", "bar", "bar.a", "bar.a.b", "baz", "baz.a.b", "a.b.c",
		"a.c", "other", "foo.*", "foo.>", ">",
	}
	for _, r := range rules {
		all := ""
		for _, s := range subjects {
			all += pub(s, s)
		}
		l.add(group+"/"+r.name, b(as("root")+"SUB > 1\r\n"+ping), a(as(r.name)+ping), a(all+ping), b(ping))
		// The answers come from a cache the second time.
		l.add(group+"/"+r.name+", twice", b(as("root")+"SUB > 1\r\n"+ping), a(as(r.name)+ping),
			a(pub("foo", "1")+pub("bar.a", "1")+ping), a(pub("foo", "2")+pub("bar.a", "2")+ping), b(ping))
	}
	l.add(group+"/HPUB", b(as("root")+"SUB > 1\r\n"+ping), a(as("one")+ping),
		a(hpub("foo", "NATS/1.0\r\n\r\n", "x")+hpub("bar", "NATS/1.0\r\n\r\n", "y")+ping), b(ping))
	l.add(group+"/verbose", a(connect(`"user":"one","pass":"p","headers":true`)+ping),
		a(pub("foo", "x")), a(pub("bar", "x")), a(hpub("bar", "NATS/1.0\r\n\r\n", "y")), a("SUB bar 1\r\n"), a(ping))
	l.add(group+"/pedantic", a(connect(`"user":"one","pass":"p","verbose":false,"pedantic":true`)+ping),
		a(pub("foo", "x")), a(pub("bar", "x")), a(pub("bar.*", "x")), a(pub("foo..x", "x")), a(ping))
	l.add(group+"/invalid subjects", a(as("one")+ping), a(pub("foo..a", "x")), a(pub(".foo", "x")), a(pub("foo.", "x")), a(ping))
	l.add(group+"/quoted in the error", a(as("one")+ping), a(pub(`a"b`, "x")), a(pub(`a\b`, "x")), a(pub("é", "x")), a(pub("a\x01b", "x")),
		a(pub("a\xffb", "x")), a(pub("a\x7f\u200b", "x")), a(pub("a'b", "x")), a(ping))
	l.add(group+"/long subject in the error", a(as("one")+ping), a(pub(strings.Repeat("long.", 500)+"x", "x")), a(ping))
	l.add(group+"/refused payload in parts", a(as("one")+ping), a("PUB bar 4\r\nab"), a("cd\r\n"+ping))
	l.add(group+"/refused and larger than max_payload", a(as("one")+ping), a("PUB bar 1048577\r\n"), a(ping))
	l.add(group+"/refused and a wrong end of payload", a(as("one")+ping), a("PUB bar 2\r\nabc\r\n"), a(ping))
	l.add(group+"/refused with nobody listening", a(connect(user("one", "p")+`,"headers":true,"no_responders":true`)+"SUB in 1\r\n"+ping),
		a("PUB bar in 1\r\nx\r\n"+ping), a("PUB foo in 1\r\nx\r\n"+ping))
	l.add(group+"/echo of an allowed message", a(as("one")+"SUB > 1\r\n"+ping), a(pub("foo", "x")+pub("bar", "x")+ping))
	l.add(group+"/reply that is not permitted", b(as("root")+"SUB > 1\r\n"+ping), a(as("one")+ping), a("PUB foo other 1\r\nx\r\n"+ping), b(ping))
	l.add(group+"/system subjects", a(as("empty permissions")+ping), a(pub("$SYS.x", "x")), a(pub("_GR_.a.b.c", "x")), a(pub("$NRG.x", "x")),
		a("PUB foo _R_.x 1\r\nx\r\n"), a("PUB foo $JS.ACK.x 1\r\nx\r\n"), a(ping))
	l.add(group+"/system subjects, restricted user", a(as("one")+ping), a(pub("$SYS.x", "x")), a(pub("_GR_.a.b.c", "x")), a(pub("$NRG.x", "x")),
		a("PUB foo _R_.x 1\r\nx\r\n"), a("PUB bar _R_.x 1\r\nx\r\n"), a(ping))
}

var subscribeRules = []rule{
	{"one", `{ subscribe: "foo" }`},
	{"list", `{ subscribe: ["foo", "bar.*", "baz.>"] }`},
	{"deny", `{ subscribe: { deny: ["foo", "bar.>"] } }`},
	{"both", `{ subscribe: { allow: ["foo.>", "bar"], deny: ["foo.secret", "foo.*.x"] } }`},
	{"deny one of all", `{ subscribe: { deny: "foo.secret" } }`},
	{"deny a star", `{ subscribe: { deny: "foo.*" } }`},
	{"deny a full wildcard", `{ subscribe: { allow: ">", deny: "foo.>" } }`},
	{"deny everything", `{ subscribe: { deny: ">" } }`},
	{"deny wider than allow", `{ subscribe: { allow: "foo.a", deny: "foo.>" } }`},
	{"star", `{ subscribe: "*" }`},
	{"middle star", `{ subscribe: "a.*.c" }`},
	{"empty list", `{ subscribe: [] }`},
	{"empty allow", `{ subscribe: { allow: [] } }`},
	{"empty allow, deny one", `{ subscribe: { allow: [], deny: "foo" } }`},
	{"empty map", `{ subscribe: { } }`},
	{"empty permissions", `{ }`},
	{"publish only", `{ publish: "foo" }`},
	{"export", `{ export: "foo" }`},
	{"two stars", `{ subscribe: ["foo.*", "foo.*.*"] }`},
}

func subscribes(l *list, group string, rules []rule) {
	subjects := []string{
		"foo", "Foo", "foo.a", "foo.secret", "foo.a.x", "foo.*", "foo.>", "*", ">", "*.secret", "foo.*.*", "*.*", "bar", "bar.a", "bar.*", "bar.>",
		"baz", "baz.*.c", "baz.>", "a.b.c", "a.*.c", "a.>", "*.b.c", "other", "foo.secret.more", "foo.*.x", "foo.sec*",
	}
	messages := ""
	for _, s := range []string{"foo", "foo.a", "foo.secret", "foo.a.x", "foo.a.y", "bar", "bar.a", "baz.b.c", "a.b.c", "other", "Foo"} {
		messages += pub(s, s)
	}
	for _, r := range rules {
		all := ""
		for i, s := range subjects {
			all += fmt.Sprintf("SUB %s %d\r\n", s, i+1)
		}
		l.add(group+"/"+r.name, a(as(r.name)+ping), a(all+ping), b(as("root")+messages+ping), a(ping))
		// One subscription at a time, since a wildcard changes the delivery to the others.
		for _, s := range []string{"foo.*", "foo.>", ">", "*.secret", "*.*"} {
			if strings.HasPrefix(r.name, "deny") || r.name == "both" {
				l.add(group+"/"+r.name+", "+s, a(as(r.name)+"SUB "+s+" 1\r\n"+ping), b(as("root")+messages+ping), a(ping))
			}
		}
	}
	l.add(group+"/verbose", a(connect(`"user":"one","pass":"p"`)+ping), a("SUB foo 1\r\n"), a("SUB bar 2\r\n"), a("UNSUB 2\r\n"), a("SUB bar q 3\r\n"), a(ping))
	l.add(group+"/refused sid can be used again", a(as("one")+ping), a("SUB bar 1\r\n"), a("SUB foo 1\r\n"), a(pub("foo", "x")+ping))
	l.add(group+"/refused subject on a used sid", a(as("one")+"SUB foo 1\r\n"+ping), a("SUB bar 1\r\n"), a(pub("foo", "x")+pub("bar", "x")+ping))
	l.add(group+"/invalid subject, restricted", a(as("one")+ping), a("SUB foo..a 1\r\n"), a("SUB .a 1\r\n"), a("SUB foo.>.a 1\r\n"), a(ping))
	l.add(group+"/invalid subject, denied", a(as("deny one of all")+ping), a("SUB foo..a 1\r\n"), a("SUB foo.>.a 1\r\n"), a("SUB foo.secret q..x 1\r\n"), a(ping))
	l.add(group+"/invalid subject, everything denied", a(as("deny everything")+ping), a("SUB foo..a 1\r\n"), a("SUB foo.>.a 1\r\n"), a("SUB foo 1\r\n"), a(ping))
	l.add(group+"/quoted in the error", a(as("one")+ping), a("SUB a\"b 1\r\n"), a("SUB a\\b 1\r\n"), a("SUB é q\"é 1\r\n"), a("SUB a\x01b 1\r\n"), a("SUB a\xffb 1\r\n"), a(ping))
	l.add(group+"/own message to a denied subject", a(as("deny one of all")+"SUB foo.> 1\r\n"+ping), a(pub("foo.secret", "x")+pub("foo.a", "x")+ping))
	l.add(group+"/UNSUB after filtered messages", a(as("deny one of all")+"SUB foo.> 1\r\nUNSUB 1 2\r\n"+ping),
		b(as("root")+pub("foo.secret", "1")+pub("foo.a", "2")+pub("foo.secret", "3")+pub("foo.a", "4")+pub("foo.a", "5")+ping), a(ping))
	l.add(group+"/no responders and a filtered subscription", a(as("deny one of all")+"SUB foo.> 1\r\n"+ping),
		b(connect(user("root", "p")+`,"headers":true,"no_responders":true`)+"SUB in 1\r\n"+ping), b("PUB foo.secret in 1\r\nx\r\n"+ping), a(ping))
	l.add(group+"/no responders message on an inbox", a(connect(user("one", "p")+`,"headers":true,"no_responders":true`)+ping),
		a("SUB in 1\r\nSUB foo 2\r\n"+ping), a("PUB nobody in 1\r\nx\r\nPUB nobody foo 1\r\nx\r\n"+ping))
	l.add(group+"/no responders message on a denied inbox", a(connect(user("deny one of all", "p")+`,"headers":true,"no_responders":true`)+"SUB foo.* 1\r\n"+ping),
		a("PUB nobody foo.secret 1\r\nx\r\nPUB nobody foo.a 1\r\nx\r\n"+ping))
}

var queueRules = []rule{
	{"group v1 only", `{ subscribe: "foo v1" }`},
	{"plain and v1", `{ subscribe: ["foo", "foo v1"] }`},
	{"plain", `{ subscribe: "foo" }`},
	{"star group", `{ subscribe: "foo *" }`},
	{"full wildcard group", `{ subscribe: "foo >" }`},
	{"v2.*", `{ subscribe: ["foo v2.*", "foo.> *.dev"] }`},
	{"wildcard subject", `{ subscribe: ["foo.* v1", "bar.> v1"] }`},
	{"two groups", `{ subscribe: ["foo v1", "foo v2"] }`},
	{"deny v1", `{ subscribe: { deny: "foo v1" } }`},
	{"deny v1, allow foo", `{ subscribe: { allow: "foo", deny: "foo v1" } }`},
	{"deny star group", `{ subscribe: { deny: "foo *" } }`},
	{"deny full wildcard group", `{ subscribe: { deny: "foo >" } }`},
	{"deny group everywhere", `{ subscribe: { deny: "> *.prod" } }`},
	{"deny plain", `{ subscribe: { deny: "foo" } }`},
	{"deny wildcard subject", `{ subscribe: { deny: "foo.* v1" } }`},
	{"allow and deny groups", `{ subscribe: { allow: ["foo v1.*", "foo.a v1"], deny: ["foo v1.x"] } }`},
	{"tab between", "{ subscribe: \"  foo\\t v1 \" }"},
}

func queueSubscribes(l *list, group string, rules []rule) {
	attempts := []string{
		"foo", "foo v1", "foo v2", "foo v2.a", "foo v2.a.b", "foo v2.*", "foo a.dev", "foo a.prod", "foo v1.x", "foo v1.y", "foo *", "foo >",
		"foo.a", "foo.a v1", "foo.a a.dev", "foo.* v1", "foo.> v1", "foo.> v2", "bar.x.y v1", "bar", "* v1", "> v1", "> a.prod", ">",
	}
	for _, r := range rules {
		all := ""
		for i, s := range attempts {
			all += fmt.Sprintf("SUB %s %d\r\n", s, i+1)
		}
		l.add(group+"/"+r.name, a(as(r.name)+ping), a(all+ping), a("SUB foo.b v1 90\r\nSUB zoo v1 91\r\n"+ping))
	}
	// The members of one group get the message in turn at random, unless only one may have it.
	deliver := func(name, who, sub string, subjects ...string) {
		msgs := ""
		for _, s := range subjects {
			for i := range 4 {
				msgs += pub(s, fmt.Sprint(i))
			}
		}
		l.add(group+"/delivery, "+name, a(as(who)+"SUB "+sub+" 1\r\n"+ping), b(as("root")+"SUB "+sub+" 2\r\n"+ping),
			c(as("root")+msgs+ping), a(ping), b(ping)).Pool = []string{"a", "b"}
		l.add(group+"/delivery, "+name+", alone", a(as(who)+"SUB "+sub+" 1\r\n"+ping),
			c(connect(user("root", "p")+`,"headers":true,"no_responders":true`)+"SUB in 1\r\n"+ping), c(msgs+"PUB "+subjects[0]+" in 0\r\n\r\n"+ping), a(ping))
	}
	deliver("denied for the group", "deny wildcard subject", "foo.> v1", "foo.a", "foo.a.b")
	deliver("denied for another group", "deny wildcard subject", "foo.> v2", "foo.a", "foo.a.b")
	deliver("denied for all", "deny plain", "> v1", "foo", "bar")
	deliver("denied for groups like it", "deny group everywhere", "foo.* a.prodx", "foo.a")
	denied := a(as("deny wildcard subject") + "SUB foo.> v1 1\r\n" + ping)
	l.add(group+"/delivery, only the allowed member gets it", denied, b(as("root")+"SUB foo.> v1 2\r\n"+ping),
		c(as("root")+strings.Repeat(pub("foo.a", "x"), 10)+ping), a(ping), b(ping))
	l.add(group+"/delivery, plain and queue subscriptions", a(as("deny wildcard subject")+"SUB foo.> v1 1\r\nSUB foo.> 2\r\nSUB foo.> v2 3\r\n"+ping),
		b(as("root")+pub("foo.a", "x")+pub("foo", "y")+ping), a(ping))
}

var responseRules = []rule{
	{"default", `{ allow_responses: true }`},
	{"off", `{ allow_responses: false }`},
	{"off with publish", `{ publish: "foo", allow_responses: false }`},
	{"two", `{ allow_responses: { max: 2 } }`},
	{"zero", `{ allow_responses: { max: 0 } }`},
	{"endless", `{ allow_responses: { max: -1 } }`},
	{"short", `{ allow_responses: { max: 5, expires: "300ms" } }`},
	{"never expires", `{ allow_responses: { max: 2, expires: "-1s" } }`},
	{"expires zero", `{ allow_responses: { max: 2, expires: "0s" } }`},
	{"empty map", `{ allow_responses: { } }`},
	{"with publish", `{ publish: "log.>", allow_responses: true }`},
	{"with deny", `{ publish: { deny: "in.secret" }, allow_responses: true }`},
	{"with empty publish", `{ publish: [], allow_responses: true }`},
	{"with subscribe", `{ subscribe: "svc", allow_responses: true }`},
	{"with filtered subscribe", `{ subscribe: { allow: "svc.>", deny: "svc.secret" }, allow_responses: true }`},
	{"other name", `{ publish_allow_responses: { max_msgs: 2, ttl: "1m" } }`},
}

func responses(l *list, group string, rules []rule) {
	ask := func(reply string) string { return "PUB svc " + reply + " 1\r\n?\r\n" }
	for _, r := range rules {
		l.add(group+"/"+r.name,
			a(as(r.name)+"SUB svc 1\r\nSUB svc.> 2\r\n"+ping), b(as("root")+"SUB in.> 1\r\nSUB log.> 2\r\n"+ping),
			a(pub("in.1", "before")+pub("log.1", "log")+pub("foo", "foo")+ping),
			b(ask("in.1")+ask("in.secret")+ping), a(ping),
			a(pub("in.1", "first")+ping), a(pub("in.1", "second")+ping), a(pub("in.1", "third")+pub("in.2", "other")+pub("in.secret", "s")+ping), b(ping))
		l.add(group+"/"+r.name+", late",
			a(as(r.name)+"SUB svc 1\r\n"+ping), b(as("root")+"SUB in.> 1\r\n"+ping), b(ask("in.1")+ping),
			after("a", 450*time.Millisecond, ping), a(pub("in.1", "late")+ping), b(ping))
	}
	start := func(name string) []wire.Step {
		return []wire.Step{a(as(name) + "SUB svc 1\r\n" + ping), b(as("root") + "SUB in.> 1\r\n" + ping)}
	}
	add := func(name, who string, steps ...wire.Step) { l.add(group+"/"+name, append(start(who), steps...)...) }
	add("the same reply asked twice", "default", b(ask("in.1")+ask("in.1")+ping), a(pub("in.1", "1")+pub("in.1", "2")+ping), b(ping))
	add("asked again after the answer", "default", b(ask("in.1")+ping), a(pub("in.1", "1")+ping), b(ask("in.1")+ping), a(pub("in.1", "2")+ping), b(ping))
	add("asked again after a refusal", "default", b(ask("in.1")+ping), a(pub("in.1", "1")+pub("in.1", "2")+ping), b(ask("in.1")+ping), a(pub("in.1", "3")+ping), b(ping))
	add("asked again in the middle", "two", b(ask("in.1")+ping), a(pub("in.1", "1")+ping), b(ask("in.1")+ping),
		a(pub("in.1", "2")+pub("in.1", "3")+pub("in.1", "4")+ping), b(ping))
	add("reply in another case", "default", b(ask("in.a")+ping), a(pub("in.A", "1")+pub("in.a", "1")+ping), b(ping))
	add("wildcard as reply", "default", b("PUB svc in.* 1\r\n?\r\n"+ping), a(pub("in.1", "1")+pub("in.*", "1")+ping), b(ping))
	add("answer with a reply of its own", "default", b(ask("in.1")+ping), a("PUB in.1 back 1\r\nx\r\n"+ping), b(ping), b(pub("back", "y")+ping))
	add("answer with headers", "default", b(ask("in.1")+ping), a(hpub("in.1", "NATS/1.0\r\n\r\n", "x")+ping), b(ping))
	add("question with headers", "default", b("HPUB svc in.1 12 13\r\nNATS/1.0\r\n\r\n?\r\n"+ping), a(pub("in.1", "1")+ping), b(ping))
	add("question without reply", "default", b(pub("svc", "?")+ping), a(pub("in.1", "1")+ping), b(ping))
	add("question to two subscriptions", "default", a("SUB svc 2\r\n"+ping), b(ask("in.1")+ping), a(pub("in.1", "1")+pub("in.1", "2")+ping), b(ping))
	add("own question", "default", a("SUB in.1 7\r\n"+ping), a(ask("in.1")+ping))
	add("question from itself through another", "with publish", a("PUB log.x in.1 1\r\nx\r\n"+ping), a(pub("in.1", "1")+ping), b(ping))
	add("after UNSUB", "default", b(ask("in.1")+ping), a("UNSUB 1\r\n"+pub("in.1", "1")+ping), b(ping))
	add("after a second CONNECT", "default", b(ask("in.1")+ping), a(as("default")+ping), a(pub("in.1", "1")+ping), b(ping))
	add("answer with nobody listening", "default", b("UNSUB 1\r\n"+ask("in.1")+ping), a(pub("in.1", "1")+pub("in.1", "2")+ping))
	add("another client may not answer", "default", c(as("default")+ping), b(ask("in.1")+ping), c(pub("in.1", "1")+ping), a(pub("in.1", "1")+ping), b(ping))
	add("queue member", "default", a("UNSUB 1\r\nSUB svc q 2\r\n"+ping), b(ask("in.1")+ping), a(pub("in.1", "1")+pub("in.1", "2")+ping), b(ping))
	add("filtered question", "with filtered subscribe", a("SUB svc.> 5\r\n"+ping), b("PUB svc.secret in.1 1\r\nx\r\nPUB svc.a in.2 1\r\nx\r\n"+ping),
		a(pub("in.1", "1")+pub("in.2", "2")+ping), b(ping))
	many := ""
	answers := ""
	for i := range 50 {
		many += ask(fmt.Sprintf("in.%d", i))
		answers += pub(fmt.Sprintf("in.%d", i), "x")
	}
	add("fifty at once", "default", b(many+ping), a(answers+ping), a(pub("in.7", "again")+ping), b(ping))
	add("verbose", "default", b(ask("in.1")+ping), c(connect(`"user":"default","pass":"p"`)+"SUB svc 1\r\n"+ping), b(ask("in.2")+ping), c(pub("in.2", "1")+pub("in.2", "2")+ping), b(ping))
}

var caseRules = []rule{
	{"client", `{ publish: "svc.>", subscribe: "_INBOX.>" }`},
	{"own inbox", `{ publish: "svc.>", subscribe: "_INBOX.me.>" }`},
	{"no inbox", `{ publish: "svc.>", subscribe: { deny: "_INBOX.>" } }`},
	{"reader", `{ publish: { deny: ">" }, subscribe: "news.>" }`},
	{"writer", `{ publish: "news.>", subscribe: { deny: ">" } }`},
	{"filter", `{ subscribe: { deny: "news.secret" } }`},
}

func permissionCases(l *list) {
	g := "permission cases/"
	l.add(g+"request and reply", b(as("root")+"SUB svc.add q 1\r\n"+ping), a(as("client")+"SUB _INBOX.x.* 1\r\n"+ping),
		a("PUB svc.add _INBOX.x.1 1\r\n?\r\n"+ping), b("PUB _INBOX.x.1 1\r\n!\r\n"+ping), a(ping))
	l.add(g+"inbox of somebody else", a(as("own inbox")+ping), a("SUB _INBOX.x.* 1\r\nSUB _INBOX.me.* 2\r\nSUB _INBOX.> 3\r\nSUB _INBOX.*.x 4\r\n"+ping))
	l.add(g+"no inbox", a(as("no inbox")+ping), a("SUB _INBOX.x 1\r\nSUB > 2\r\n"+ping), b(as("root")+pub("_INBOX.x", "x")+pub("y", "y")+ping), a(ping))
	l.add(g+"no responders", a(connect(user("client", "p")+`,"headers":true,"no_responders":true`)+"SUB _INBOX.x 1\r\n"+ping),
		a("PUB svc.none _INBOX.x 1\r\n?\r\nPUB other _INBOX.x 1\r\n?\r\n"+ping))
	l.add(g+"news", a(as("reader")+"SUB news.> 1\r\n"+ping), b(as("writer")+"SUB news.> 1\r\n"+pub("news.a", "x")+pub("other", "x")+ping), a(pub("news.a", "x")+ping))
	// A second CONNECT as another user replaces the permissions.
	next := func(from, to string) {
		l.add(g+from+" then "+to, a(as(from)+"SUB news.> 1\r\nSUB other 2\r\n"+pub("news.a", "0")+pub("other", "0")+ping),
			a(as(to)+ping), b(as("root")+pub("news.a", "1")+pub("news.secret", "1")+pub("other", "1")+ping), a(ping),
			a("SUB news.> 3\r\nSUB other 4\r\n"+pub("news.a", "2")+pub("other", "2")+ping),
			b(pub("news.a", "3")+pub("news.secret", "3")+pub("other", "3")+ping), a(ping))
	}
	names := []string{"root", "reader", "writer", "filter"}
	for _, from := range names {
		for _, to := range names {
			next(from, to)
		}
	}
}

func defaults(l *list) {
	g := "default permissions/"
	try := func(name string, first wire.Step) {
		l.add(g+name, first, a("SUB foo.secret 1\r\nSUB bar 2\r\nSUB foo.> 3\r\nSUB _INBOX.x 4\r\nSUB > 5\r\n"+ping),
			a(pub("foo.a", "1")+pub("bar", "2")+pub("foo.secret", "3")+pub("other", "4")+pub("_INBOX.x", "5")+ping))
	}
	try("user without permissions", a(as("plain")+ping))
	try("user with permissions", a(as("own")+ping))
	try("user with an empty block", a(as("none")+ping))
	try("nkey without permissions", login("a", keyA, ping))
	try("nkey with permissions", login("a", keyB, ping))
	try("no_auth_user", a(connect(quietOpts)+ping))
	try("no_auth_user without CONNECT", a(ping))
}
