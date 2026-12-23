package conformance

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nkeys"

	"nats-blood/conformance/internal/natsd"
)

// environment is set for every server started by the tests.
var environment = map[string]string{
	"CONF_WORD":     "word",
	"CONF_NUMBER":   "2048",
	"CONF_SIZE":     "8k",
	"CONF_BOOL":     "true",
	"CONF_QUOTED":   `"two words"`,
	"CONF_LIST":     "[a, b]",
	"CONF_EMPTY":    "",
	"CONF_CYCLE":    "$CONF_CYCLE",
	"CONF_CYCLE_A":  "$CONF_CYCLE_B",
	"CONF_CYCLE_B":  "$CONF_CYCLE_A",
	"CONF_CHAIN":    "$CONF_WORD",
	"CONF_USER_MAP": "{user: ann, password: p}",
}

// syntax holds files that both servers must accept, or both refuse. Nothing here says which.
var syntax = []string{
	// blank files and comments
	"", " \n\t\n", "# only a comment", "// only a comment", "# a\n// b\nport: 4222 # c\nhost: h // d", "/ x", "port: 4222 / x", "port: 4222 /* c */",
	"port: 4222 #", "\ufeffport: 4222", "port: 4222\x00", "port: 4222\r\nhost: a\r\n", "port: 4222\rhost: a",
	// keys, separators and ends of values
	"port: 4222", "port = 4222", "port 4222", "port=4222", "port:4222", "port   :   4222", "port\t4222", "port == 4222", "port :: 4222", "port := 4222",
	"port: 4222;", "port: 4222,", "port: 4222; host: a", "port: 4222, host: a", "port: 4222 host: a", "port: 4222;;", ";port: 4222", ",", ";",
	"port:\n4222", "port\n4222", "port", "port:", "port: ", "port =\n", ": 4222", "= 4222", ":", "\"port\": 4222", "'port': 4222", "\"port\" 4222", "\"port: 4222", "'port: 4222",
	"PORT: 4222", "Port: 4222", "po rt: 4222", "port: 4222\nport: 4223", "port: 4222\nPORT: 4222", "\"\": 1", "port.x: 1", "port-x: 1", "4222: port",
	// a whole file in braces, JSON
	"{port: 4222}", "{\"port\": 4222}", "{\"port\": 4222, \"host\": \"a\"}", "{\n\"port\": 4222,\n\"host\": \"a\"\n}\n", "{port: 4222", "port: 4222}", "}", "{", "{}", "{}{}", "{port: 4222} {host: a}",
	"{{port: 4222}}", "{\"port\": 4222,}", "[port: 4222]", "{\"authorization\": {\"users\": [{\"user\": \"a\", \"password\": \"b\"}]}}", "{\"port\": 4222} x",
	// types
	"port: abc", "port: \"4222\"", "port: 4222.0", "port: 4222.5", "port: true", "port: [4222]", "port: {}", "port: -1", "port: 0", "port: 65535", "port: 65536", "port: 99999999999999999999", "port: 0x10", "port: 042", "port: +1", "port: 4k",
	"port: 1e3", "port: 1_000", "port: -", "port: .5", "port: 4222x", "port: 4 222", "port: 2024-01-01T00:00:00Z", "port: 2024-01-01", "port: null",
	"host: 1", "host: true", "host: a", "host: 'a'", "host: \"a\"", "host: 127.0.0.1", "host: 1.2.3", "host: 1.2", "host: a b", "host: ''", "host: \"\"", "host: ::1", "host: \"::1\"", "net: a", "addr: a", "host: [a]", "host: 'a", "host: \"a", "host: a'", "host: a\"b",
	"host: \"a\\tb\"", "host: \"\\x41\"", "host: \"\\xZZ\"", "host: \"\\x4\"", "host: \"\\u0041\"", "host: \"\\q\"", "host: '\\q'", "host: a\\tb", "host: a\\qb", "host: \"a\nb\"", "host: 'a\nb'", "host: \"a\\\"b\"", "host: 'it''s'", "host: é", "host: \"é\"", "host: \xff", "host: (\na\n)\n", "host: (a)", "host: (\na", "host: (\na\n) x",
	"debug: true", "debug: yes", "debug: on", "debug: ON", "debug: True", "debug: false", "debug: no", "debug: off", "debug: 1", "debug: 0", "debug: \"true\"", "debug: t", "debug: enabled", "debug: truex", "debug: true;", "debug",
	// options by any of their names
	"trace: true", "trace_verbose: true", "logtime: false", "logtime_utc: true", "log_file: x.log", "logfile: x.log", "pid_file: x.pid", "pidfile: x.pid", "log_size_limit: 1mb", "syslog: false",
	"server_name: a", "server_name: \"a b\"", "server_name: 1", "server_name: \"\"", "name: a", "server-name: a", "servername: a",
	"listen: 4222", "listen: \"4222\"", "listen: \":4222\"", "listen: a:4222", "listen: \"a:4222\"", "listen: 127.0.0.1:4222", "listen: \"[::1]:4222\"", "listen: \"::1:4222\"", "listen: a", "listen: \"a:\"", "listen: \"a:b\"", "listen: \"a:-1\"", "listen: \"a:70000\"", "listen: \"a:1:2\"", "listen: true", "listen: []", "listen: \"\"", "listen: \"*:4222\"",
	"http: 8222", "http: \"127.0.0.1:8222\"", "http: a:8222", "http: x", "http_port: 8222", "monitor_port: 8222", "http_port: \"8222\"", "http_port: -1", "http_port: 70000", "http_base_path: /nats", "http_base_path: 1", "https_port: 0",
	"max_connections: 10", "max_conn: 10", "max_connections: 0", "max_connections: -1", "max_connections: -5", "max_connections: 1k", "max_connections: \"10\"", "max_connection: 10", "maxconn: 10",
	"max_subscriptions: 10", "max_subs: 10", "max_subscriptions: 0", "max_subscriptions: -1", "max_subscriptions: a",
	"max_sub_tokens: 8", "max_subscription_tokens: 8", "max_sub_tokens: 0", "max_sub_tokens: -1", "max_sub_tokens: 255", "max_sub_tokens: 256", "max_sub_tokens: a",
	"max_payload: 10", "max_payload: 0", "max_payload: -1", "max_payload: 2147483647", "max_payload: 2147483648", "max_payload: 1gb", "max_payload: 2gb", "max_payload: 2g", "max_payload: \"1mb\"", "max_payload: 1.5mb",
	"max_control_line: 512", "max_control_line: 4k", "max_control_line: 0", "max_control_line: -1", "max_control_line: 2147483647", "max_control_line: 2147483648", "max_control_line: \"4096\"",
	"max_pending: 10", "max_pending: 64mb", "max_pending: 0", "max_pending: -1", "max_pending: 1e", "max_pending: 8e", "max_pending: 9223372036854775807", "max_pending: 9223372036854775808", "max_pending: \"64mb\"",
	// size suffixes
	"max_control_line: 1k", "max_control_line: 1K", "max_control_line: 1kb", "max_control_line: 1KB", "max_control_line: 1Kb", "max_control_line: 1ki", "max_control_line: 1KiB", "max_control_line: 1kib", "max_control_line: 1 k", "max_control_line: 1 kb", "max_control_line: 1m", "max_control_line: 1mi", "max_control_line: 1MiB", "max_pending: 1g", "max_pending: 1gib", "max_pending: 1t", "max_pending: 1TB", "max_pending: 1p", "max_pending: 1pb", "max_control_line: 1b", "max_control_line: 1kbb", "max_control_line: 1kbi", "max_control_line: 1kx", "max_control_line: 1bytes", "max_control_line: -1k", "max_control_line: 1k;", "max_control_line: 1k#c", "max_control_line: 1k # c", "max_control_line: 1k, port: 1",
	// durations
	"ping_interval: \"1s\"", "ping_interval: 1s", "ping_interval: 10", "ping_interval: \"10\"", "ping_interval: \"1m30s\"", "ping_interval: \"1.5s\"", "ping_interval: \"500ms\"", "ping_interval: \"10us\"", "ping_interval: \"10µs\"", "ping_interval: \"10ns\"", "ping_interval: \"1h\"", "ping_interval: \"1d\"", "ping_interval: \"-1s\"", "ping_interval: \"0\"", "ping_interval: 0", "ping_interval: -1", "ping_interval: \"\"", "ping_interval: \"1 s\"", "ping_interval: \"s\"", "ping_interval: \"1S\"", "ping_interval: \"+1s\"", "ping_interval: \".5s\"", "ping_interval: \"1.s\"", "ping_interval: \"1s1\"", "ping_interval: \"1sm\"", "ping_interval: \"1s1h\"", "ping_interval: \"300000h\"", "ping_interval: \"3000000h\"", "ping_interval: 1.5", "ping_interval: 1m", "ping_interval: 2m", "ping_interval: 1h", "ping_interval: true", "ping_interval: []", "ping_interval: 500ms",
	"ping_max: 3", "ping_max: 0", "ping_max: -1", "ping_max: \"3\"", "write_deadline: \"2s\"", "write_deadline: 2", "write_deadline: \"x\"", "lame_duck_duration: \"1m\"", "lame_duck_duration: \"10s\"", "lame_duck_duration: 60", "lame_duck_grace_period: \"5s\"",
	"no_fast_producer_stall: true", "no_fast_producer_stall: 1", "disable_sublist_cache: true", "client_advertise: a:4222", "prof_port: 0", "max_traced_msg_len: 10", "reconnect_error_reports: 1", "connect_error_reports: 1", "server_tags: [a, b]", "server_tags: a", "no_system_account: true", "system_account: a", "no_header_support: true", "always_enable_nonce: true", "max_closed_clients: 10", "allow_non_tls: true",
	// unknown fields
	"foo: 1", "foo: 1\nport: 4222", "Foo: { bar: 1 }", "foo", "allow_new_accounts: true", "foo: $port", "port: 4222\nfoo: $port", "websocket", "max_payloads: 1", "authorisation: {}",
	// variables
	"P: 4222\nport: $P", "port: $P\nP: 4222", "port: $P", "p: 4222\nport: $P", "P: 4222\nport: $P\nhttp_port: $P", "P: 4222", "\"P\": 4222\nport: $P", "P: \"4222\"\nport: $P", "P: a\nhost: $P", "P: a\nhost: \"$P\"", "P: a\nhost: '$P'", "P: a\nhost: $P.b", "P: a\nhost: x$P", "port: $", "port: $$", "P: 4222\nQ: $P\nport: $Q", "P: $P\nport: $P", "P: $Q\nQ: $P\nport: $P", "P: 1k\nmax_payload: $P",
	"P: {user: a, password: b}\nauthorization: $P", "P: [a, b]\nauthorization: {users: [{user: a, password: b, permissions: {publish: $P}}]}", "authorization: { P: b\nuser: a\npassword: $P }", "P: b\nauthorization: { user: a\npassword: $P }", "authorization: { P: b }\nhost: $P", "P: a\nP: b\nhost: $P", "U: a\nauthorization: { users: [{user: $U, password: $U}] }", "authorization: { users: [{U: x, user: $U, password: $U}] }", "authorization: { users: [{U: x, user: a, password: b}] }",
	"port: $CONF_NUMBER", "host: $CONF_WORD", "host: $CONF_NUMBER", "port: $CONF_WORD", "debug: $CONF_BOOL", "host: $CONF_BOOL", "max_payload: $CONF_SIZE", "host: $CONF_QUOTED", "server_name: $CONF_QUOTED", "host: $CONF_EMPTY", "host: $CONF_CYCLE", "host: $CONF_CYCLE_A", "host: $CONF_CHAIN", "host: $CONF_NOT_SET", "authorization: { users: [{user: a, password: b, permissions: {publish: $CONF_LIST}}] }", "authorization: $CONF_USER_MAP", "authorization: { users: [$CONF_USER_MAP] }", "CONF_WORD: 7\nport: $CONF_WORD", "port: $conf_number",
	// maps and arrays
	"authorization { user: a, password: b }", "authorization: { user: a, password: b }", "authorization = { user: a, password: b }", "authorization {\nuser: a\npassword: b\n}", "authorization\n{\nuser: a\npassword: b\n}", "authorization { user: a password: b }", "authorization { user: a; password: b; }", "authorization { user: a, password: b", "authorization { user: a, password: b ]", "authorization { user a, password b }", "authorization { user: a,, password: b }", "authorization { user: a, }", "authorization { , }", "authorization {user:a,password:b}", "authorization { \"user\": 'a', 'password': \"b\" }", "authorization { user: a # c\n password: b // d\n }", "authorization { # c\n user: a, password: b }", "authorization {} x", "authorization { user: a, password: b } port: 4222", "authorization { user: a, password: b }, port: 4222", "authorization { user: a, password: }", "authorization { user: a, password }", "authorization { user: a, password: b }}",
	"authorization { users: [{user: a, password: b}, {user: c, password: d}] }", "authorization { users: [\n{user: a, password: b}\n{user: c, password: d}\n] }", "authorization { users: [{user: a, password: b} {user: c, password: d}] }", "authorization { users: [{user: a, password: b},,] }", "authorization { users: [{user: a, password: b},] }", "authorization { users: [,{user: a, password: b}] }", "authorization { users: [{user: a, password: b}; {user: c, password: d}] }", "authorization { users: [{user: a, password: b}", "authorization { users: [ # c\n{user: a, password: b} // d\n] }", "authorization { users = [ {user = a, password = b} ] }",
}

// authorizations are checked by -t.
func authorizations() []string {
	in := func(s string) string { return "authorization { " + s + " }" }
	users := func(s string) string { return in("users: [" + s + "]") }
	perms := func(s string) string { return users("{user: a, password: b, permissions: " + s + "}") }
	all := []string{
		in("username: a, pass: b"), in("USER: a, Password: b"), in("user: a, password: b, timeout: 1"), in("user: a, password: b, timeout: 1.5"), in(`user: a, password: b, timeout: "2s"`), in(`user: a, password: b, timeout: 2s`), in(`user: a, password: b, timeout: "x"`), in("user: a, password: b, timeout: true"), in("user: a, password: b, timeout: 0"), in("user: a, password: b, timeout: -1"), in("user: a, password: b, timeout: 100"),
		in("user: 1, password: b"), in("user: a, password: 1"), in("user: a, password: true"), in(`user: a, password: "1"`), in("user: a, password: 1k"), in("user: a, password: 1a"), in("user: a, password: a1"), in("user: a, password: $b"), in(`user: a, password: "$b"`),
		in("user: a, password: 2024-01-01T00:00:00Z"), in("user: a, password: 12-34"), in("user: a, password: 1234-5"),
		in("token: t"), in("token: 1"), in("token: t, timeout: 1"), in("token: t, user: a, password: b"), in("token: t, user: a"), in("token: t, password: b"), in("user: a, password: b, foo: 1"), in("user: a, passwd: b"),
		in("token: t, users: [{user: a, password: b}]"), in("user: a, password: b, users: [{user: c, password: d}]"), in("user: a, users: []"), in("password: a, users: [{user: c, password: d}]"),
		"authorization: a", "authorization: []", "authorization: 1", "authorization", in("user: a, password: b") + "\n" + in("token: t"),
		in("users: {user: a, password: b}"), in("users: a"), in("users: 1"), users("a"), users("1"), users("[]"), users("{}"),
		users("{user: a}"), users("{password: b}"), users(`{user: "", password: b}`), users("{user: a, password: b, foo: 1}"), users("{username: a, pass: b}"), users("{USER: a, PASS: b}"), users("{user: 1, password: b}"),
		users("{user: a, password: b}, {user: a, password: c}"), users("{user: a, password: b}, {user: A, password: c}"),
		users("{nkey: " + pubA + "}"), users("{nkey: " + pubA + "}, {nkey: " + pubA + "}"), users("{nkey: " + pubA + "}, {user: a, password: b}"), users("{nkey: " + pubA + ", user: a}"), users("{nkey: " + pubA + ", password: a}"), users("{nkey: " + pubA + "}, {user: " + pubA + ", password: b}"),
		users("{nkey: " + strings.ToLower(pubA) + "}"), users("{nkey: " + pubA[:55] + "}"), users("{nkey: " + pubA + "A}"), users("{nkey: A" + pubA[1:] + "}"), users("{nkey: " + pubA[:20] + "A" + pubA[21:] + "}"), users("{nkey: a}"), users(`{nkey: ""}`), users("{nkey: 1}"), users("{NKEY: " + pubA + "}"), users("{nkey: " + accountKey() + "}"),
		users("{user: a, password: b, allowed_connection_types: [STANDARD]}"), users("{user: a, password: b, allowed_connection_types: [standard, WEBSOCKET]}"), users("{user: a, password: b, allowed_connection_types: [foo]}"),
		in("users: [{user: a, password: b}], default_permissions: {publish: a}"), in("users: [{user: a, password: b}], default_permission: {publish: a}"), in("users: [{user: a, password: b}], permissions: {publish: a}"), in("default_permissions: {publish: a}, users: [{user: a, password: b}]"), in("user: a, password: b, default_permissions: {publish: a}"), in("users: [{user: a, password: b}], default_permissions: a"), in("users: [{user: a, password: b}], default_permissions: {publish: \"a b\"}"),
		"no_auth_user: 1", "no_auth_user: a\n" + users("{user: a, password: b}"), "authorization { users: [{user: a, password: b}] }\nno_auth_user: a",
	}
	for _, p := range []string{
		"{}", "a", "[]", "1", "{publish: a}", "{pub: a}", "{import: a}", "{subscribe: a}", "{sub: a}", "{export: a}", "{Publish: a}", "{foo: a}", "{publish: a, foo: b}",
		"{publish: [a, b]}", "{publish: []}", "{publish: 1}", "{publish: [1]}", "{publish: [a, 1]}", "{publish: true}", "{publish: null}", `{publish: ""}`, `{publish: [""]}`, "{publish: {}}", "{publish: {allow: a}}", "{publish: {allow: a, deny: b}}", "{publish: {allow: [a], deny: [b]}}", "{publish: {allow: []}}", "{publish: {deny: []}}", "{publish: {allow: 1}}", "{publish: {allow: {}}}", "{publish: {alow: a}}", "{publish: {ALLOW: a}}", "{publish: [{allow: a}]}",
		`{publish: ">"}`, "{publish: >}", "{publish: *}", `{publish: "a.>.b"}`, `{publish: "a..b"}`, `{publish: ".a"}`, `{publish: "a."}`, `{publish: "a b"}`, `{publish: " a"}`, `{publish: "a "}`, `{publish: "a\tb"}`, `{publish: "a\nb"}`, `{publish: "é"}`, `{publish: "a*"}`, `{publish: "\x00"}`, `{publish: {deny: "a b"}}`, `{publish: {deny: "a..b"}}`, "{publish: $SYS.>}", `{publish: "$SYS.>"}`,
		`{subscribe: "a b"}`, `{subscribe: "a b c"}`, `{subscribe: " a  b "}`, `{subscribe: "a\tb"}`, `{subscribe: "a b..c"}`, `{subscribe: "a..b c"}`, `{subscribe: "a *"}`, `{subscribe: "a >"}`, `{subscribe: "a v1.*"}`, `{subscribe: "a v1.>.x"}`, `{subscribe: " "}`, `{subscribe: " a"}`, `{subscribe: ["a b", c]}`, `{subscribe: {allow: "a b", deny: "a c"}}`, `{subscribe: {deny: "a b c"}}`,
		"{allow_responses: true}", "{allow_responses: false}", "{allow_responses: 1}", "{allow_responses: a}", "{allow_responses: {}}", "{allow_responses: {max: 1}}", "{allow_responses: {max_msgs: 1}}", "{allow_responses: {max_messages: 1}}", "{allow_responses: {max_responses: 1}}", "{allow_responses: {max: -1}}", "{allow_responses: {max: a}}", `{allow_responses: {max: "1"}}`, `{allow_responses: {expires: "1m"}}`, `{allow_responses: {expiration: "1m"}}`, `{allow_responses: {ttl: "1m"}}`, "{allow_responses: {expires: 1}}", "{allow_responses: {expires: 1m}}", "{allow_responses: {expires: 1s}}", `{allow_responses: {expires: "x"}}`, `{allow_responses: {expires: "-1s"}}`, "{allow_responses: {foo: 1}}", "{publish_allow_responses: true}", "{allow_response: true}", "{allow_responses: []}",
	} {
		all = append(all, perms(p))
	}
	return all
}

// starts are files to judge by a real start: -t of the Go server refuses what a start only warns about.
var starts = []string{
	"no_auth_user: a", "no_auth_user: \"\"", "no_auth_user: a\nauthorization { users: [{user: b, password: p}] }", "no_auth_user: a\nauthorization { users: [{user: a, password: p}] }", "no_auth_user: A\nauthorization { users: [{user: a, password: p}] }",
	"no_auth_user: a\nauthorization { user: a, password: p }", "no_auth_user: a\nauthorization { token: t }", "no_auth_user: " + "$K\nK: x",
	"max_payload: 100\nmax_pending: 50", "max_payload: 2kb\nmax_pending: 2kb", "max_payload: 100mb", "max_control_line: 1kb", "max_payload: 9mb", "max_payload: 0", "max_payload: -1", "max_pending: 0", "max_pending: -1",
	"max_control_line: 0", "max_control_line: -1", "max_connections: 0", "max_subscriptions: 0", "max_subscriptions: -1", "ping_max: 0", "ping_max: -1", "ping_interval: 0", "ping_interval: \"-1s\"",
	"", "ping_interval: 10", "write_deadline: 2", "authorization { user: a, password: p, timeout: 100 }", "max_sub_tokens: 0", "max_control_line: 1", "foo: 1",
	"authorization { user: a, password: p, timeout: 0 }", "authorization { user: a, password: p, timeout: -1 }", "server_name: \"\"",
	"port: 70000", "authorization { user: a }",
}

// includes are sets of files, the first one being server.conf.
var includes = []struct {
	name  string
	files map[string]string
}{
	{"plain", map[string]string{"server.conf": "include a.conf", "a.conf": "port: 4222"}},
	{"single quotes", map[string]string{"server.conf": "include 'a.conf'", "a.conf": "port: 4222"}},
	{"double quotes", map[string]string{"server.conf": "include \"a.conf\"", "a.conf": "port: 4222"}},
	{"dot slash", map[string]string{"server.conf": "include ./a.conf", "a.conf": "port: 4222"}},
	{"folder", map[string]string{"server.conf": "include sub/a.conf", "sub/a.conf": "port: 4222"}},
	{"relative to the including file", map[string]string{"server.conf": "include sub/a.conf", "sub/a.conf": "include b.conf", "sub/b.conf": "port: 4222"}},
	{"not relative to the first file", map[string]string{"server.conf": "include sub/a.conf", "sub/a.conf": "include b.conf", "b.conf": "port: 4222"}},
	{"parent folder", map[string]string{"server.conf": "include sub/a.conf", "sub/a.conf": "include ../b.conf", "b.conf": "port: 4222"}},
	{"name with a space", map[string]string{"server.conf": "include 'a b.conf'", "a b.conf": "port: 4222"}},
	{"missing file", map[string]string{"server.conf": "include a.conf"}},
	{"folder instead of a file", map[string]string{"server.conf": "include sub", "sub/a.conf": "port: 4222"}},
	{"fault in the included file", map[string]string{"server.conf": "include a.conf", "a.conf": "port: x"}},
	{"broken syntax in the included file", map[string]string{"server.conf": "include a.conf", "a.conf": "port: ["}},
	{"unknown field in the included file", map[string]string{"server.conf": "include a.conf", "a.conf": "foo: 1"}},
	{"twice", map[string]string{"server.conf": "include a.conf\ninclude a.conf", "a.conf": "port: 4222"}},
	{"with colon", map[string]string{"server.conf": "include: a.conf", "a.conf": "port: 4222"}},
	{"with equals", map[string]string{"server.conf": "include = a.conf", "a.conf": "port: 4222"}},
	{"in capitals", map[string]string{"server.conf": "INCLUDE a.conf", "a.conf": "port: 4222"}},
	{"without name", map[string]string{"server.conf": "include\nport: 1"}},
	{"without name at the end", map[string]string{"server.conf": "include "}},
	{"list", map[string]string{"server.conf": "include [a.conf]", "a.conf": "port: 4222"}},
	{"name that starts with a digit", map[string]string{"server.conf": "include 1.conf", "1.conf": "port: 4222"}},
	{"quoted name that starts with a digit", map[string]string{"server.conf": "include '1.conf'", "1.conf": "port: 4222"}},
	{"semicolon", map[string]string{"server.conf": "include a.conf; port: 4222", "a.conf": "host: a"}},
	{"comment after", map[string]string{"server.conf": "include a.conf # c\nport: 4222", "a.conf": "host: a"}},
	{"comma after", map[string]string{"server.conf": "include a.conf, port: 4222", "a.conf": "host: a"}},
	{"in a block", map[string]string{"server.conf": "authorization { include a.conf }", "a.conf": "user: a, password: b"}},
	{"in a block, on its line", map[string]string{"server.conf": "authorization {\n include a.conf\n}", "a.conf": "user: a\npassword: b"}},
	{"in a block, more after it", map[string]string{"server.conf": "authorization {\n include a.conf\n password: b\n}", "a.conf": "user: a"}},
	{"in a list", map[string]string{"server.conf": "authorization { users: [ include a.conf ] }", "a.conf": "{user: a, password: b}"}},
	{"in a user", map[string]string{"server.conf": "authorization { users: [ {include a.conf} ] }", "a.conf": "user: a, password: b"}},
	{"whole block in the file", map[string]string{"server.conf": "port: 1\ninclude a.conf", "a.conf": "authorization { user: a, password: b }"}},
	{"file in braces", map[string]string{"server.conf": "include a.conf", "a.conf": "{ port: 4222 }"}},
	{"empty file", map[string]string{"server.conf": "include a.conf\nport: 4222", "a.conf": ""}},
	{"variable from the included file", map[string]string{"server.conf": "include a.conf\nport: $P", "a.conf": "P: 4222"}},
	{"variable for the included file", map[string]string{"server.conf": "P: 4222\ninclude a.conf", "a.conf": "port: $P"}},
	{"variable unused in the main file", map[string]string{"server.conf": "include a.conf\nhost: a", "a.conf": "P: 4222\nport: $P"}},
	{"environment in the included file", map[string]string{"server.conf": "include a.conf", "a.conf": "port: $CONF_NUMBER"}},
	{"same field in both", map[string]string{"server.conf": "port: 1\ninclude a.conf", "a.conf": "port: x"}},
	{"same field in both, main last", map[string]string{"server.conf": "include a.conf\nport: 1", "a.conf": "port: x"}},
	{"field named include", map[string]string{"server.conf": "authorization { user: include, password: b }"}},
	{"variable as name", map[string]string{"server.conf": "F: a.conf\ninclude $F", "a.conf": "port: 4222"}},
}

type refusal struct{ text, reason string }

// refused are valid for the Go server. The Blood server must say no, with -t and at start, and
// ignoring them would be worse for the given reason.
func refused(t *testing.T) map[string]refusal {
	const (
		bcrypt  = "A hash that is not understood would be compared as if it were the password itself."
		nobody  = "The operator meant to ask for credentials and there are none. The Go server starts open to everybody."
		who     = "It decides who may connect or what they may do, and this server has no accounts."
		mesh    = "This server stands alone, clients would wait for messages that never come."
		store   = "This server keeps no message, and clients would believe that theirs are safe."
		front   = "Clients of this protocol could not connect."
		keys    = "Clients would connect without the certificate that the operator asked for."
		only13  = "This server only speaks TLS 1.3, with X25519 and P-256, and no client could connect."
		certs   = "Only one certificate would be served."
		ocsp    = "Clients would not learn that the certificate is revoked."
		routing = "Messages would go to other subjects than the operator wrote."
	)
	hash := "$2a$04$" + strings.Repeat("a", 53)
	dir := certificate(t)
	tls := fmt.Sprintf(`tls { cert_file: "%[1]s/cert.pem", key_file: "%[1]s/key.pem" }`, dir)
	with := func(more string) string { return strings.Replace(tls, " }", ", "+more+" }", 1) }
	return map[string]refusal{
		"bcrypt password":           {fmt.Sprintf(`authorization { user: a, password: "%s" }`, hash), bcrypt},
		"bcrypt password, no quote": {fmt.Sprintf(`authorization { user: a, password: %s }`, hash), bcrypt},
		"bcrypt password 2b":        {fmt.Sprintf(`authorization { user: a, password: "$2b$%s" }`, hash[4:]), bcrypt},
		"bcrypt password 2x":        {fmt.Sprintf(`authorization { user: a, password: "$2x$%s" }`, hash[4:]), bcrypt},
		"bcrypt password 2y":        {fmt.Sprintf(`authorization { user: a, password: "$2y$%s" }`, hash[4:]), bcrypt},
		"bcrypt password of a user": {fmt.Sprintf(`authorization { users: [{user: a, password: "%s"}] }`, hash), bcrypt},
		"bcrypt token":              {fmt.Sprintf(`authorization { token: "%s" }`, hash), bcrypt},
		"empty authorization":       {"authorization { }", nobody},
		"empty users":               {"authorization { users: [] }", nobody},
		"empty token":               {`authorization { token: "" }`, nobody},
		"password without user":     {"authorization { password: b }", nobody},
		"timeout alone":             {"authorization { timeout: 1 }", nobody},
		"accounts":                  {"accounts { A { users: [{user: a, password: b}] } }", who},
		"auth callout":              {"authorization { users: [{user: a, password: b}], auth_callout { issuer: " + accountKey() + ", auth_users: [a] } }", who},
		"operator":                  {"operator: " + operatorJWT() + "\nresolver: MEMORY", who},
		"operator, no resolver":     {"operator: " + operatorJWT(), who},
		"operator in a file":        {fmt.Sprintf("operator: \"%s/operator.jwt\"\nresolver: MEMORY", dir), who},
		"trusted keys":              {"trusted_keys: " + public(operatorKey()), who},
		"resolver":                  {"resolver: MEMORY", who},
		"tls with client keys":      {with(fmt.Sprintf(`ca_file: "%s/cert.pem", verify: true`, dir)), keys},
		"client keys, no authority": {with("verify: true"), keys},
		"client keys, optional":     {with(`verify: "optional"`), keys},
		"client keys to users":      {with("verify_and_map: true"), keys},
		"pinned client keys":        {with(`pinned_certs: ["` + strings.Repeat("0a", 32) + `"]`), keys},
		"tls 1.2 suites only":       {with(`cipher_suites: ["TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256"]`), only13},
		"other groups only":         {with("curve_preferences: [CurveP384, CurveP521]"), only13},
		"list of certificates":      {fmt.Sprintf(`tls { certs: [{ cert_file: "%[1]s/cert.pem", key_file: "%[1]s/key.pem" }] }`, dir), certs},
		"tls rate limit":            {with("connection_rate_limit: 10"), "It protects the server from a flood of handshakes."},
		"ocsp":                      {"ocsp: true\n" + tls, ocsp},
		"ocsp mode":                 {"ocsp { mode: always }\n" + tls, ocsp},
		"ocsp of clients":           {with("ocsp_peer: true, verify: true"), ocsp},
		"tls without certificate":   {"tls { }", "The Go server starts, and then every handshake fails."},
		"https":                     {"https: \"127.0.0.1:-1\"\n" + tls, "Monitoring would be in clear text."},
		"cluster":                   {"cluster { name: c, listen: \"127.0.0.1:0\" }", mesh},
		"gateway":                   {"gateway { name: g, listen: \"127.0.0.1:-1\" }", mesh},
		"leafnodes":                 {"leafnodes { listen: \"127.0.0.1:0\" }", mesh},
		"jetstream":                 {fmt.Sprintf("jetstream { store_dir: %q }", dir), store},
		"jetstream switched on":     {fmt.Sprintf("jetstream: enabled\nstore_dir: %q", dir), store},
		"websocket":                 {"websocket { listen: \"127.0.0.1:0\", no_tls: true }", front},
		"mqtt":                      {"mqtt { listen: \"127.0.0.1:0\" }", front},
		"mappings":                  {"mappings { a: b }", routing},
	}
}

func operatorKey() nkeys.KeyPair {
	k, err := nkeys.FromRawSeed(nkeys.PrefixByteOperator, bytes.Repeat([]byte{8}, 32))
	if err != nil {
		panic(err)
	}
	return k
}

// operatorJWT is the smallest operator claim that the Go server takes.
func operatorJWT() string {
	k := operatorKey()
	body := rawURL([]byte(`{"typ":"JWT","alg":"ed25519-nkey"}`)) + "." +
		rawURL(fmt.Appendf(nil, `{"jti":"conformance","iat":1700000000,"iss":%[1]q,"sub":%[1]q,"name":"conformance","nats":{"type":"operator","version":2}}`, public(k)))
	return body + "." + rawURL(sign(k, body))
}

// certificate writes a throwaway certificate and an operator JWT, and returns their folder.
func certificate(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	must(t, err)
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "conformance"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
	}
	cert, err := x509.CreateCertificate(rand.Reader, template, template, key.Public(), key)
	must(t, err)
	private, err := x509.MarshalPKCS8PrivateKey(key)
	must(t, err)
	dir := t.TempDir()
	for name, data := range map[string][]byte{
		"cert.pem":     pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert}),
		"key.pem":      pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: private}),
		"operator.jwt": []byte(operatorJWT()),
	} {
		must(t, os.WriteFile(filepath.Join(dir, name), data, 0o600))
	}
	return filepath.ToSlash(dir)
}

// parses runs the server with -t and tells whether it accepts the file.
func parses(t *testing.T, path, file string) (ok bool, output string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, path, "-c", file, "-t")
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &out
	err := cmd.Run()
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) || ctx.Err() != nil {
		t.Fatalf("%s -c %s -t: %v\n%s", path, file, err, &out)
	}
	return err == nil, out.String()
}

func writeFiles(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, text := range files {
		path := filepath.Join(dir, filepath.FromSlash(name))
		if err := errors.Join(os.MkdirAll(filepath.Dir(path), 0o700), os.WriteFile(path, []byte(text), 0o600)); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "server.conf")
}

// judge compares two verdicts, the other way round for a file of intendedConfig.
func judge(t *testing.T, text string, want, got bool, said, said2 string) {
	t.Helper()
	why := intendedConfig[text]
	switch {
	case (got != want) != (why != ""):
		t.Errorf("%q\nthe Go server has it %s: %s\nthe Blood server has it %s: %s\nrecorded reason for a difference: %q", text, verdict(want), said, verdict(got), said2, why)
	case strings.TrimSpace(said2) == "" && (!got || why != ""):
		t.Errorf("%q\nthe Blood server has it %s without a word", text, verdict(got))
	case why != "":
		t.Logf("intended difference: %s\nblood: %s %s", why, verdict(got), said2)
	}
}

func verdict(ok bool) string {
	if ok {
		return "accepted"
	}
	return "refused"
}

// TestConfigFiles compares which files are accepted. The words of the errors may differ.
func TestConfigFiles(t *testing.T) {
	t.Parallel()
	check := func(name string, files map[string]string) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			file := writeFiles(t, files)
			want, said := parses(t, *goPath, file)
			t.Logf("go: %s %s", verdict(want), said)
			if *bloodPath == "" {
				return
			}
			got, said2 := parses(t, *bloodPath, file)
			judge(t, files["server.conf"], want, got, said, said2)
		})
	}
	for _, text := range append(authorizations(), syntax...) {
		check(short(text), map[string]string{"server.conf": text})
	}
	for _, i := range includes {
		check("include/"+i.name, i.files)
	}
	loop := filepath.ToSlash(filepath.Join(t.TempDir(), "absolute.conf"))
	if err := os.WriteFile(loop, []byte("port: 4222"), 0o600); err != nil {
		t.Fatal(err)
	}
	// The Go server joins an absolute path to the folder of the file, so this one is not found.
	check("include/absolute path", map[string]string{"server.conf": "include '" + loop + "'"})
	t.Run("missing file", func(t *testing.T) {
		for _, path := range []string{*goPath, *bloodPath} {
			if path == "" {
				continue
			}
			if ok, said := parses(t, path, filepath.Join(t.TempDir(), "nothing.conf")); ok || strings.TrimSpace(said) == "" {
				t.Errorf("%s: %s, saying %q", path, verdict(ok), said)
			}
		}
	})
}

func short(text string) string {
	if len(text) > 90 {
		text = text[:60] + "..." + text[len(text)-27:]
	}
	return fmt.Sprintf("%q", text)
}

// TestConfigStart compares which files the servers start with.
func TestConfigStart(t *testing.T) {
	t.Parallel()
	for _, text := range starts {
		t.Run(short(text), func(t *testing.T) {
			t.Parallel()
			try := func(path string) (bool, string) {
				s, err := natsd.Start(path, "-c", configFile(t, text))
				if err != nil {
					return false, err.Error()
				}
				defer s.Stop()
				return true, s.Log()
			}
			want, said := try(*goPath)
			t.Logf("go: %s %s", verdict(want), said)
			if *bloodPath == "" {
				return
			}
			got, said2 := try(*bloodPath)
			judge(t, text, want, got, said, said2)
		})
	}
}

// TestConfigRefused checks what the Blood server leaves out on purpose.
func TestConfigRefused(t *testing.T) {
	t.Parallel()
	for name, r := range refused(t) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			t.Log(r.reason)
			file := configFile(t, r.text)
			if ok, said := parses(t, *goPath, file); !ok {
				t.Errorf("the Go server refuses it too, so this belongs in another list: %s", said)
			}
			if *bloodPath == "" {
				return
			}
			ok, said := parses(t, *bloodPath, file)
			t.Log(said)
			if ok {
				t.Errorf("accepted: %s", said)
			}
			if strings.Contains(said, "aaaaaaaa") {
				t.Errorf("the message shows a hash: %s", said)
			}
			if s, err := natsd.Start(*bloodPath, "-c", file); err == nil {
				s.Stop()
				t.Error("the server starts with it")
			}
		})
	}
}

// TestConfigValues reads back, in INFO, what the servers made of a value.
func TestConfigValues(t *testing.T) {
	t.Parallel()
	for _, text := range []string{
		"server_name: a", "server_name: 'a'", `server_name: "a\tb"`, `server_name: "\x41\x42"`, `server_name: a\x41b`, `server_name: "a\\b\"c"`, `server_name: 'a\tb'`, "server_name: a#b", "server_name: a//b", "server_name: a:b", "server_name: a=b", "server_name: a.b-c_d", "server_name: é",
		"server_name: a'b", "server_name: a\"b", "server_name: 1a", "server_name: 1.2.3.4", "server_name: 1.2.3.4:5", "server_name: x;max_payload: 7", "server_name: truex", "server_name: $CONF_WORD", "server_name: $CONF_CHAIN", "server_name: a$CONF_WORD", "server_name: a\nserver_name: b", "server_name: (\nab\n)\n", "N: v\nserver_name: $N", "N: v\nN: w\nserver_name: $N", "server_name: a\nserver_name: b\nmax_payload: 5\nmax_payload: 6",
		"server_name: \xe9\xff",
		"max_payload: 10", "max_payload: 1k", "max_payload: 1K", "max_payload: 1kb", "max_payload: 1KiB", "max_payload: 1ki", "max_payload: 1m", "max_payload: 1mb", "max_payload: 64mb", "max_payload: 0", "max_payload: 0010", "max_payload: $CONF_SIZE", "P: 3k\nmax_payload: $P", "max_payload: 1kbb", "max_payload: 1b",
		"authorization { user: a, password: b }", "no_auth_user: a\nauthorization { users: [{user: a, password: b}] }", "server_name: x\nauthorization { users: [{nkey: " + pubA + "}] }",
	} {
		t.Run(short(text), func(t *testing.T) {
			t.Parallel()
			read := func(path string) string {
				s, err := natsd.Start(path, "-c", configFile(t, text))
				if err != nil {
					return "refused"
				}
				defer s.Stop()
				_, info := parseInfo(t, dialRaw(t, s).line(t))
				name := info["server_name"]
				if name == info["server_id"] {
					name = "(the server id)"
				}
				return fmt.Sprintf("name %q, max_payload %v, auth_required %v, nonce %v", name, info["max_payload"], info["auth_required"], info["nonce"] != nil)
			}
			want := read(*goPath)
			t.Log(want)
			if *bloodPath != "" {
				got := read(*bloodPath)
				if why := intendedConfig[text]; why != "" {
					if got != "refused" || want == "refused" {
						t.Errorf("%q is recorded as refused by the Blood server only\ngo:    %s\nblood: %s", text, want, got)
					}
					t.Logf("intended difference: %s", why)
				} else if got != want {
					t.Errorf("%q\ngo:    %s\nblood: %s", text, want, got)
				}
			}
		})
	}
}

// TestConfigErrorsHideSecrets puts a fault next to a secret, or in it.
func TestConfigErrorsHideSecrets(t *testing.T) {
	t.Parallel()
	const secret = "conf-hidden-word"
	hash := "$2a$04$" + strings.Repeat("h", 53)
	for _, text := range []string{
		"authorization { user: a, password: SECRET, foo: 1 }",
		"authorization { user: a, password: SECRET SECRET }",
		"authorization { user: a, password: \"SECRET }",
		"authorization { user: a, password: 'SECRET }",
		"authorization { user: a, password: [SECRET] }",
		"authorization { user: a, password: {SECRET: 1} }",
		"authorization { user: a, password: \"SECRET\\q\" }",
		"authorization { user: a, password: $SECRET }",
		"authorization { user: a, password: SECRET, token: SECRET }",
		"authorization { user: a, password: SECRET, users: [{user: b, password: SECRET}] }",
		"authorization { token: SECRET, users: [{user: b, password: SECRET}] }",
		"authorization { users: [{user: a, password: SECRET}, {user: a, password: SECRET}] }",
		"authorization { users: [{password: SECRET}] }",
		"authorization { users: [{nkey: SECRET}] }",
		"authorization { users: [{nkey: " + pubA + ", password: SECRET}] }",
		"authorization { token: [SECRET] }",
		"W: SECRET\nauthorization { user: a, password: $W, foo: $W }",
		"W: SECRET",
		"authorization { user: a, password: \"" + hash + "\" }",
	} {
		t.Run(short(text), func(t *testing.T) {
			t.Parallel()
			file := configFile(t, strings.ReplaceAll(text, "SECRET", secret))
			_, said := parses(t, *goPath, file)
			t.Logf("go: %s", said)
			if *bloodPath == "" {
				return
			}
			ok, said := parses(t, *bloodPath, file)
			t.Logf("blood: %s", said)
			if ok {
				t.Error("accepted")
			}
			if strings.Contains(said, secret) || strings.Contains(said, hash[7:]) {
				t.Errorf("the message shows the secret: %s", said)
			}
		})
	}
}
