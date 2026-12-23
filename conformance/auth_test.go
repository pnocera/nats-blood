package conformance

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"strings"
	"time"

	"github.com/nats-io/nkeys"

	"nats-blood/conformance/internal/wire"
)

// userKey derives a key from a number, so that nothing secret is stored.
func userKey(n byte) nkeys.KeyPair {
	k, err := nkeys.FromRawSeed(nkeys.PrefixByteUser, bytes.Repeat([]byte{n}, 32))
	if err != nil {
		panic(err)
	}
	return k
}

// accountKey is a public key of the wrong kind for a user.
func accountKey() string {
	k, err := nkeys.FromRawSeed(nkeys.PrefixByteAccount, bytes.Repeat([]byte{9}, 32))
	if err != nil {
		panic(err)
	}
	return public(k)
}

func public(k nkeys.KeyPair) string {
	p, err := k.PublicKey()
	if err != nil {
		panic(err)
	}
	return p
}

var (
	keyA, keyB, keyOut = userKey(1), userKey(2), userKey(3) // keyOut is in no configuration
	pubA, pubB, pubOut = public(keyA), public(keyB), public(keyOut)
)

func sign(k nkeys.KeyPair, nonce string) []byte {
	sig, err := k.Sign([]byte(nonce))
	if err != nil {
		panic(err)
	}
	return sig
}

var (
	rawURL = base64.RawURLEncoding.EncodeToString
	std    = base64.StdEncoding.EncodeToString
)

// rawStd has no padding, so it is valid only as long as it has none of the two digits that differ.
func rawStd(b []byte) string {
	s := base64.RawStdEncoding.EncodeToString(b)
	if !strings.ContainsAny(s, "+/") {
		return "+" + s[1:]
	}
	return s
}

// urlPad has padding, which only the standard alphabet may have, so it is valid only without the
// two digits that differ.
func urlPad(b []byte) string {
	s := base64.URLEncoding.EncodeToString(b)
	if !strings.ContainsAny(s, "-_") {
		return "-" + s[1:]
	}
	return s
}

// signed sends CONNECT with fields that depend on the nonce, then `after`.
func signed(conn, show, after string, fields func(nonce string) string) wire.Step {
	return wire.Step{
		Conn: conn,
		Data: []byte("CONNECT {" + show + "}\r\n" + after),
		Make: func(nonce string) []byte {
			return []byte(connect(quietOpts+","+fields(nonce)) + after)
		},
	}
}

// login signs the nonce as a client should.
func login(conn string, k nkeys.KeyPair, after string) wire.Step {
	return signed(conn, "nkey and signature of "+keyName(k), after, func(nonce string) string {
		return fmt.Sprintf(`"nkey":%q,"sig":%q`, public(k), rawURL(sign(k, nonce)))
	})
}

func keyName(k nkeys.KeyPair) string {
	return map[string]string{pubA: "key A", pubB: "key B", pubOut: "a key not configured"}[public(k)]
}

func user(name, pass string) string {
	return fmt.Sprintf(quietOpts+`,"user":%q,"pass":%q`, name, pass)
}

func token(t string) string { return fmt.Sprintf(quietOpts+`,"auth_token":%q`, t) }

const roundTrip = "SUB foo 1\r\nPUB foo 2\r\nhi\r\n" + ping

func authGroups() []*group {
	users := `users: [
		{user: ann, password: "pw ann"}
		{user: bob, password: pw-bob}
		{user: nopass}
		{user: blank, password: ""}
		{user: "b c", password: "x\"y"}
	]`
	keys := fmt.Sprintf("{nkey: %s}\n{nkey: %s}", pubA, pubB)
	mixed := "users: [\n{user: ann, password: \"pw ann\"}\n" + keys + "\n{user: bob, password: pw-bob}\n]"
	var all []*group
	add := func(name, config string, fill ...func(l *list, name string)) {
		g := &group{name: name, config: config}
		for _, f := range fill {
			f(&g.list, name)
		}
		all = append(all, g)
	}
	add("single user", `authorization { user: ann, password: "pw ann" }`, passwords, firstBytes, reconnects)
	add("token", `authorization { token: "tok-1" }`, passwords, firstBytes, reconnects)
	add("users", "authorization { "+users+" }", passwords, firstBytes, byteByByte, reconnects)
	add("nkeys", "authorization { users: [\n"+keys+"\n] }", passwords, firstBytes, signatures, reconnects)
	add("mixed", "authorization { "+mixed+" }", passwords, signatures, reconnects)
	add("no_auth_user", "no_auth_user: bob\nauthorization { "+users+" }", passwords, firstBytes, reconnects)
	add("no_auth_user nkey", "no_auth_user: "+pubB+"\nauthorization { users: [\n"+keys+"\n] }", passwords, firstBytes, signatures, reconnects)
	add("mixed, no_auth_user", "no_auth_user: bob\nauthorization { "+mixed+" }", passwords, firstBytes, byteByByte, signatures, reconnects)
	add("mixed, no_auth_user nkey", "no_auth_user: "+pubB+"\nauthorization { "+mixed+" }", passwords, signatures, reconnects)
	add("no_auth_user without password", "no_auth_user: nopass\nauthorization { "+users+" }", passwords)
	add("user without password", `authorization { user: ann }`, passwords)
	add("short timeout", `authorization { user: ann, password: "pw ann", timeout: 0.4 }`, timeouts)
	add("short timeout, no_auth_user", "no_auth_user: bob\nauthorization { "+users+"\n timeout: \"400ms\" }", timeouts)
	flags := func(name string, args ...string) {
		add(name, "", passwords)
		all[len(all)-1].args = args
	}
	flags("flags user", "--user", "ann", "--pass", "pw ann")
	flags("flags token", "--auth", "tok-1")
	return all
}

// passwords tries every way to give, or not to give, a user, a password and a token.
func passwords(l *list, group string) {
	try := func(name, opts string) {
		l.add(group+"/"+name, a(connect(opts)+ping), a(roundTrip))
	}
	try("no credentials", quietOpts)
	try("no credentials, empty object", ``)
	try("no credentials, protocol 1", quietOpts+`,"protocol":1`)
	try("ann", user("ann", "pw ann"))
	try("ann, protocol 1", user("ann", "pw ann")+`,"protocol":1`)
	try("ann, verbose", `"user":"ann","pass":"pw ann"`)
	try("ann, wrong password, verbose", `"user":"ann","pass":"no"`)
	try("ann, wrong password, pedantic", `"verbose":false,"pedantic":true,"user":"ann","pass":"no"`)
	try("ann, wrong password", user("ann", "no"))
	try("ann, password in capitals", user("ann", "PW ANN"))
	try("ann, start of the password", user("ann", "pw an"))
	try("ann, password and one byte more", user("ann", "pw ann "))
	try("ann, password and NUL", user("ann", "pw ann")+`,"pass":"pw ann\u0000"`)
	try("ann, password escaped", quietOpts+`,"user":"\u0061nn","pass":"pw\u0020ann"`)
	try("ann, empty password", user("ann", ""))
	try("ann, no password", quietOpts+`,"user":"ann"`)
	try("ann, null password", quietOpts+`,"user":"ann","pass":null`)
	try("ann, number as password", quietOpts+`,"user":"ann","pass":1`)
	try("ann, password under another name", quietOpts+`,"user":"ann","password":"pw ann"`)
	try("ann, field names in capitals", quietOpts+`,"USER":"ann","Pass":"pw ann"`)
	try("ann, last field wins", quietOpts+`,"user":"bob","user":"ann","pass":"no","pass":"pw ann"`)
	try("ann, password of bob", user("ann", "pw-bob"))
	try("ann in capitals", user("ANN", "pw ann"))
	try("ann and a space", user("ann ", "pw ann"))
	try("bob", user("bob", "pw-bob"))
	try("unknown user", user("eve", "pw ann"))
	try("unknown user, no password", quietOpts+`,"user":"eve"`)
	try("empty user", user("", "pw ann"))
	try("empty user and password", user("", ""))
	try("password alone", quietOpts+`,"pass":"pw ann"`)
	try("user without configured password, none given", user("nopass", ""))
	try("user without configured password, one given", user("nopass", "x"))
	try("user with an empty configured password", user("blank", ""))
	try("user name and password with odd characters", user("b c", `x"y`))
	try("token", token("tok-1"))
	try("token, verbose", `"auth_token":"tok-1"`)
	try("wrong token", token("tok-2"))
	try("start of the token", token("tok-"))
	try("empty token", token(""))
	try("token as password", user("ann", "tok-1"))
	try("token as user", user("tok-1", ""))
	try("token of ann", token("pw ann"))
	try("ann and a wrong token", user("ann", "pw ann")+`,"auth_token":"tok-2"`)
	try("wrong password and the token", user("ann", "no")+`,"auth_token":"tok-1"`)
	try("ann and the token", user("ann", "pw ann")+`,"auth_token":"tok-1"`)
	try("ann and an nkey nobody knows", user("ann", "pw ann")+fmt.Sprintf(`,"nkey":%q,"sig":"AAAA"`, pubOut))
	try("ann and a known nkey without signature", user("ann", "pw ann")+fmt.Sprintf(`,"nkey":%q`, pubA))
	try("ann and a signature alone", user("ann", "pw ann")+`,"sig":"AAAA"`)
	try("ann and a JWT", user("ann", "pw ann")+`,"jwt":"eyJ0"`)
	try("JWT alone", quietOpts+`,"jwt":"eyJ0"`)
	try("signature alone", quietOpts+`,"sig":"AAAA"`)
	try("nkey alone", quietOpts+fmt.Sprintf(`,"nkey":%q`, pubA))
	try("nkey not configured", quietOpts+fmt.Sprintf(`,"nkey":%q`, pubOut))
	try("nkey that is no key", quietOpts+`,"nkey":"hello","sig":"AAAA"`)
	try("nkey empty", quietOpts+`,"nkey":""`)
	try("ann and an account", user("ann", "pw ann")+`,"account":"ACME"`)

	l.add(group+"/wrong password, more in the same segment", a(connect(user("ann", "no"))+roundTrip))
	l.add(group+"/no credentials, SUB in the same segment", a(connect(quietOpts)+"SUB foo 1\r\n"))
	l.add(group+"/broken JSON", a("CONNECT {\"user\":\"ann\"\r\n"+ping))
	l.add(group+"/CONNECT without argument", a("CONNECT\r\n"+ping))
}

var firstLines = []string{
	ping, "PONG\r\n", "PUB foo 2\r\nhi\r\n", "HPUB foo 12 14\r\nNATS/1.0\r\n\r\nhi\r\n",
	"SUB foo 1\r\n", "UNSUB 1\r\n", "MSG foo 1 2\r\nhi\r\n", "HMSG foo 1 2 2\r\nhi\r\n", "+OK\r\n", "-ERR 'x'\r\n", "INFO {}\r\n",
	"\r\n", "\n", " ", "X", "GET / HTTP/1.1\r\n\r\n", "CONN\r\n", "CX", "C", "CONNECTED {}\r\n", "RS+ x\r\n", "A+ x\r\n",
}

// byteByByte sends the first line one byte at a time.
func byteByByte(l *list, group string) {
	drip := func(name, s string, after ...wire.Step) {
		var steps []wire.Step
		for i := range s {
			steps = append(steps, part("a", s[i:i+1]))
		}
		l.add(group+"/"+name, append(append(steps, a(ping)), after...)...)
	}
	for _, s := range firstLines {
		if len(s) > 2 {
			drip(fmt.Sprintf("first, byte by byte %q", s), s)
		}
	}
	drip("CONNECT byte by byte", connect(user("ann", "pw ann")), a(roundTrip))
}

// firstBytes sends something else than CONNECT, or CONNECT in odd ways, as the first thing.
func firstBytes(l *list, group string) {
	for _, s := range firstLines {
		l.add(group+"/first "+fmt.Sprintf("%q", s), a(s), a(ping), a(connect(user("ann", "pw ann"))+ping))
		if low := strings.ToLower(s); low != s {
			l.add(group+"/first "+fmt.Sprintf("%q", low), a(low), a(ping))
		}
	}
	l.add(group+"/connect in lower case", a("connect {"+user("ann", "pw ann")+"}\r\n"+ping), a(roundTrip))
	l.add(group+"/ping, then roundtrip without CONNECT", a(ping), a(roundTrip), a(connect(user("ann", "pw ann"))+ping), a(roundTrip))
	l.add(group+"/ping, then wrong CONNECT", a(ping), a(connect(user("ann", "no"))+ping))
	l.add(group+"/ping, then CONNECT without credentials", a(ping), a(connect(quietOpts)+ping), a(roundTrip))
	l.add(group+"/SUB, then CONNECT without credentials", a("SUB foo 9\r\n"+ping), a(connect(quietOpts)+ping), a(roundTrip))
	l.add(group+"/long line first", a("PUB "+strings.Repeat("x", 5000)+" 0\r\n\r\n"), a(ping))
	l.add(group+"/long CONNECT", a(connect(user("ann", "pw ann")+`,"name":"`+strings.Repeat("x", 5000)+`"`)+ping))
}

// signatures tries the ways to sign the nonce, and not to.
func signatures(l *list, group string) {
	try := func(name string, fields func(nonce string) string) {
		l.add(group+"/"+name, signed("a", name, ping, fields), a(roundTrip))
	}
	encoded := func(name string, k nkeys.KeyPair, signer nkeys.KeyPair, enc func([]byte) string) {
		try(name, func(nonce string) string {
			return fmt.Sprintf(`"nkey":%q,"sig":%q`, public(k), enc(sign(signer, nonce)))
		})
	}
	encoded("key A, raw URL base64", keyA, keyA, rawURL)
	encoded("key B, raw URL base64", keyB, keyB, rawURL)
	encoded("key A, URL base64 with padding", keyA, keyA, urlPad)
	encoded("key A, standard base64", keyA, keyA, std)
	encoded("key A, standard base64 without padding", keyA, keyA, rawStd)
	encoded("key A, line feeds in base64", keyA, keyA, func(b []byte) string { s := rawURL(b); return s[:20] + "\r\n" + s[20:] })
	encoded("key A, line feeds in standard base64", keyA, keyA, func(b []byte) string { s := std(b); return s[:20] + "\n" + s[20:] + "\n" })
	encoded("key A, space in base64", keyA, keyA, func(b []byte) string { s := rawURL(b); return s[:20] + " " + s[20:] })
	encoded("key A, one character more", keyA, keyA, func(b []byte) string { return rawURL(b) + "A" })
	encoded("key A, one character less", keyA, keyA, func(b []byte) string { s := rawURL(b); return s[:len(s)-1] })
	encoded("key A, one byte more", keyA, keyA, func(b []byte) string { return rawURL(append(b[:len(b):len(b)], 0)) })
	encoded("key A, one byte less", keyA, keyA, func(b []byte) string { return rawURL(b[:63]) })
	encoded("key A, one bit changed in R", keyA, keyA, func(b []byte) string { c := bytes.Clone(b); c[3] ^= 1; return rawURL(c) })
	encoded("key A, one bit changed in S", keyA, keyA, func(b []byte) string { c := bytes.Clone(b); c[40] ^= 1; return rawURL(c) })
	encoded("key A, loose bits at the end of the base64", keyA, keyA, func(b []byte) string {
		s := rawURL(b) // 64 bytes leave 4 unused bits in the last of 86 characters
		const digits = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
		return s[:len(s)-1] + string(digits[strings.IndexByte(digits, s[len(s)-1])|1])
	})
	encoded("key A, S plus the group order", keyA, keyA, func(b []byte) string {
		order := []byte{0xed, 0xd3, 0xf5, 0x5c, 0x1a, 0x63, 0x12, 0x58, 0xd6, 0x9c, 0xf7, 0xa2, 0xde, 0xf9, 0xde, 0x14, 31: 0x10}
		c, carry := bytes.Clone(b), 0
		for i := range 32 {
			carry += int(c[32+i]) + int(order[i])
			c[32+i], carry = byte(carry), carry>>8
		}
		return rawURL(c)
	})
	encoded("key A signed by key B", keyA, keyB, rawURL)
	encoded("key not configured, valid signature", keyOut, keyOut, rawURL)
	encoded("empty signature", keyA, keyA, func([]byte) string { return "" })
	encoded("signature that is no base64", keyA, keyA, func([]byte) string { return "?!" })
	encoded("signature of zeros", keyA, keyA, func([]byte) string { return rawURL(make([]byte, 64)) })
	encoded("signature in hexadecimal", keyA, keyA, func(b []byte) string { return fmt.Sprintf("%x", b) })
	try("signature of another nonce", func(string) string {
		return fmt.Sprintf(`"nkey":%q,"sig":%q`, pubA, rawURL(sign(keyA, "AAAAAAAAAAAAAAA")))
	})
	try("signature of the decoded nonce", func(nonce string) string {
		raw, _ := base64.RawURLEncoding.DecodeString(nonce)
		return fmt.Sprintf(`"nkey":%q,"sig":%q`, pubA, rawURL(sign(keyA, string(raw))))
	})
	try("signature of nothing", func(string) string {
		return fmt.Sprintf(`"nkey":%q,"sig":%q`, pubA, rawURL(sign(keyA, "")))
	})
	good := func(nonce string) string {
		return fmt.Sprintf(`"nkey":%q,"sig":%q`, pubA, rawURL(sign(keyA, nonce)))
	}
	try("signature without nkey", func(nonce string) string { return fmt.Sprintf(`"sig":%q`, rawURL(sign(keyA, nonce))) })
	try("nkey in lower case", func(nonce string) string {
		return fmt.Sprintf(`"nkey":%q,"sig":%q`, strings.ToLower(pubA), rawURL(sign(keyA, nonce)))
	})
	try("nkey with a space", func(nonce string) string {
		return fmt.Sprintf(`"nkey":%q,"sig":%q`, pubA+" ", rawURL(sign(keyA, nonce)))
	})
	try("valid signature and ann", func(n string) string { return good(n) + `,"user":"ann","pass":"pw ann"` })
	try("valid signature and a wrong password", func(n string) string { return good(n) + `,"user":"ann","pass":"no"` })
	try("valid signature and an unknown user", func(n string) string { return good(n) + `,"user":"eve"` })
	try("valid signature and a token", func(n string) string { return good(n) + `,"auth_token":"tok-1"` })
	try("valid signature and a JWT", func(n string) string { return good(n) + `,"jwt":"eyJ0"` })
	try("valid signature, verbose", func(n string) string { return good(n) + `,"verbose":true` })
	try("valid signature, protocol 1", func(n string) string { return good(n) + `,"protocol":1` })
	try("wrong signature and ann", func(string) string {
		return fmt.Sprintf(`"nkey":%q,"sig":"AAAA","user":"ann","pass":"pw ann"`, pubA)
	})
	l.add(group+"/PING, then CONNECT with key A", a(ping), login("a", keyA, ping))
	l.add(group+"/key A twice with the same nonce", login("a", keyA, ping), a(roundTrip), login("a", keyA, ping), a(roundTrip))
	l.add(group+"/key A then key B", login("a", keyA, ping), a(roundTrip), login("a", keyB, ping), a(roundTrip))
	l.add(group+"/key A then a wrong signature", login("a", keyA, ping), signed("a", "wrong signature", ping, func(string) string {
		return fmt.Sprintf(`"nkey":%q,"sig":"AAAA"`, pubA)
	}))
	l.add(group+"/key A then ann", login("a", keyA, "SUB foo 7\r\n"+ping), a(connect(user("ann", "pw ann"))+ping), a(roundTrip))
	l.add(group+"/ann then key A", a(connect(user("ann", "pw ann"))+"SUB foo 7\r\n"+ping), login("a", keyA, ping), a(roundTrip))
	l.add(group+"/key A then no credentials", login("a", keyA, "SUB foo 7\r\n"+ping), a(connect(quietOpts)+ping), a(roundTrip))
	l.add(group+"/key A on two connections", login("a", keyA, "SUB foo 1\r\n"+ping), login("b", keyA, "SUB foo 2\r\nPUB foo 1\r\nx\r\n"+ping))
}

// reconnects sends a second CONNECT on a connection that has authenticated.
func reconnects(l *list, group string) {
	type login struct{ name, opts string }
	good := []login{}
	if group != "token" && group != "nkeys" && group != "no_auth_user nkey" {
		good = append(good, login{"ann", user("ann", "pw ann")})
	} else if group == "token" {
		good = append(good, login{"token", token("tok-1")})
	}
	if strings.Contains(group, "no_auth_user") {
		good = append(good, login{"nobody", quietOpts})
	}
	second := []login{
		{"same", ""},
		{"wrong password", user("ann", "no")},
		{"unknown user", user("eve", "pw ann")},
		{"ann", user("ann", "pw ann")},
		{"bob", user("bob", "pw-bob")},
		{"nobody", quietOpts},
		{"empty object", ``},
		{"password alone", quietOpts + `,"pass":"pw ann"`},
		{"user alone", quietOpts + `,"user":"ann"`},
		{"wrong token", token("tok-2")},
		{"account", quietOpts + `,"account":"ACME"`},
		{"broken JSON", `"user"`},
	}
	for _, g := range good {
		for _, s := range second {
			if s.name == "same" {
				s.opts = g.opts
			}
			l.add(group+"/"+g.name+" then "+s.name,
				a(connect(g.opts)+"SUB foo 7\r\nSUB old 8\r\n"+ping),
				a(connect(s.opts)+ping),
				a(roundTrip),
				a("UNSUB 7\r\nPUB old 1\r\nx\r\n"+ping))
		}
	}
	l.add(group+"/three CONNECTs", a(connect(user("ann", "pw ann"))+connect(user("bob", "pw-bob"))+connect(user("ann", "pw ann"))+ping), a(roundTrip))
	l.add(group+"/second CONNECT in lower case, wrong", a(connect(user("ann", "pw ann"))+ping), a("connect {"+user("ann", "no")+"}\r\n"+ping))
}

// timeouts waits longer than the authentication timeout of its group. TestAuthTimeout measures it.
func timeouts(l *list, group string) {
	late := func(s string) wire.Step { return wire.Step{Conn: "a", Data: []byte(s), Wait: 900 * time.Millisecond} }
	ann := connect(user("ann", "pw ann"))
	l.add(group+"/nothing sent", late(""), a(ping))
	l.add(group+"/half a CONNECT", late(ann[:20]), a(ann[20:]+ping))
	l.add(group+"/CONNECT without its line end", late(strings.TrimSuffix(ann, "\r\n")), a("\r\n"+ping))
	l.add(group+"/one byte", late("C"), a(ping))
	l.add(group+"/authenticated", late(ann+ping), a(roundTrip))
	l.add(group+"/no credentials", late(connect(quietOpts)+ping), a(ping))
	l.add(group+"/PING first", late(ping), a(ping))
}
