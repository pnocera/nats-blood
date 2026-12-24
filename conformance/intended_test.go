package conformance

import (
	"regexp"

	"nats-blood/conformance/internal/wire"
)

// difference is a scenario on which the Blood server answers unlike Go on purpose. It still runs,
// and fails when the Blood server gives another answer than the one recorded here.
type difference struct {
	reason string
	steps  [][]string
}

func (d *difference) transcript() *wire.Transcript { return &wire.Transcript{Steps: d.steps} }

const (
	unknownOp = `"-ERR 'Unknown Protocol Operation'"`
	violation = `"-ERR 'Authorization Violation'"`
	closed    = "(closed)"
	pong      = `"PONG"`

	whyHMSG  = "HMSG is a server-to-server verb. The Go parser lets it through from a client as a message without subject."
	whyINFO  = "A client has no use for sending INFO, so its fields are not read. The Go server closes on a field of the wrong type."
	whyLF    = "A line feed ends the line. In the Go parser the first non-blank byte starts the argument even if it is a line feed, so the next line is swallowed."
	whyTwice = "One error for one message. The Go server parses the arguments again when the payload is not in the same read, and repeats the error."
)

var intended = map[string]*difference{
	`verb/"HMSG x\r\n\r\n"`:             {whyHMSG, [][]string{{"INFO", pong}, {unknownOp, closed}, nil}},
	`verb/HMSG verbose`:                 {whyHMSG, [][]string{{"INFO", `"+OK"`, pong}, {unknownOp, closed}, nil}},
	`verb/HMSG reaches a full wildcard`: {whyHMSG, [][]string{{"INFO", pong}, {unknownOp, closed}, nil}},
	`verb/"INFO {\"port\":\"x\"}\r\n"`:  {whyINFO, [][]string{{"INFO", pong}, nil, {pong}}},
	`verb/"SUB  \n"`:                    {whyLF, [][]string{{"INFO", pong}, {closed}, nil}},
	`verb/"UNSUB \t\n"`:                 {whyLF, [][]string{{"INFO", pong}, {closed}, nil}},
	`split/pedantic error comes before the payload`: {whyTwice, [][]string{
		{"INFO", pong}, {`"-ERR 'Invalid Publish Subject'"`}, nil, {`"MSG foo.* 1 4" "abcd"`, pong}}},
}

// The Go library skips line feeds in base64 and ignores the bits left over at the end, so one
// signature has many spellings.
func init() {
	const why = "A signature has one spelling per alphabet: line feeds and leftover bits in base64 are refused."
	for group, info := range map[string]string{
		"nkeys":                    "INFO, auth_required, nonce of 15 bytes",
		"mixed":                    "INFO, auth_required, nonce of 15 bytes",
		"no_auth_user nkey":        "INFO, nonce of 15 bytes",
		"mixed, no_auth_user":      "INFO, nonce of 15 bytes",
		"mixed, no_auth_user nkey": "INFO, nonce of 15 bytes",
	} {
		for _, name := range []string{"line feeds in base64", "line feeds in standard base64", "loose bits at the end of the base64"} {
			intended[group+"/key A, "+name] = &difference{why, [][]string{{info, violation, closed}, nil}}
		}
	}
}

// intendedConfig maps a file to the reason why only one of the servers accepts it. The entries of
// refused() in config_test.go are intended too, those are whole features.
var intendedConfig = map[string]string{
	"jetstream { sync_interval: \"-1s\" }": "A negative interval has no meaning. The Go server starts with it, and panics when the first file stream is created.",
	"jetstream { strict: false }":          "It asks to accept requests with unknown fields, which this server never does. Accepting the setting would hide that.",
	"ping_max: -1":                         "The Go server drops a silent client at the first PING, without waiting for its PONG.",
	"ping_interval: \"-1s\"":               "The Go server sends every PING at once and drops the client within a millisecond.",
	"max_control_line: -1":                 "The Go server refuses every line of every client.",
	"max_control_line: -1k":                "The Go server refuses every line of every client.",
	"max_payload: -1":                      "In the Go server it means no limit, so one client can fill the memory.",
	"max_payload: 1kbb":                    "The Go server drops the field without a word and goes on with the default.",
	"port: 65536":                          "There is no such port. The Go server finds out when it listens.",
	"port: 70000":                          "There is no such port. The Go server finds out when it listens.",
	"http_port: 70000":                     "There is no such port. The Go server finds out when it listens.",
	"listen: \"a:70000\"":                  "There is no such port. The Go server finds out when it listens.",
	"host: a'":                             "A lone quote is a mistake more often than a part of the value.",
	"host: \xff":                           "The file is not UTF-8. The Go server sends the bytes in INFO as replacement characters.",
	"server_name: \xe9\xff":                "The file is not UTF-8. The Go server sends the bytes in INFO as replacement characters.",
	"port: 4222\x00":                       "A NUL byte is a sign of a damaged file or of UTF-16. The Go server skips it.",
	"lame_duck_duration: 60":               "This server has no lame duck mode. It ignores the field with a warning, whatever the value.",
	`lame_duck_duration: "10s"`:            "This server has no lame duck mode. It ignores the field with a warning, whatever the value.",
	"http_base_path: 1":                    "This server ignores the field with a warning, whatever the value.",

	"tls { PAIR, timeout: -1 }":              whyNegative,
	"tls { PAIR, handshake_first: \"-1s\" }": whyNegative,
	"tls {}":                                 whyNoCertificate,
	"tls {  }":                               whyNoCertificate,
	"tls { PAIR }\ntls { }":                  whyNoCertificate,
	"tls { cert_file: '', key_file: '' }":    whyNoCertificate,
	"tls { certs: [] }":                      whyNoCertificate,
	"tls { PAIR, cipher_suites: [\"TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256\"] }": whyOnly13,
	"tls { PAIR, curve_preferences: [CurveP384] }":                               whyGroups,
	"tls { PAIR, curve_preferences: [X25519MLKEM768] }":                          whyGroups,
	"tls { PAIR, ca_file: 'DIR/none.pem' }":                                      whyCA,
	"tls { PAIR, ca_file: 'DIR/text.pem' }":                                      whyCA,

	"authorization { user: a, password: b, timeout: -1 }":            "The Go server sends 'Authentication Timeout' before a client can log in.",
	"authorization { user: a, password: p, timeout: -1 }":            "The Go server sends 'Authentication Timeout' before a client can log in.",
	"authorization { password: a, users: [{user: c, password: d}] }": "The Go server ignores the password without a word, and nobody can log in with it.",
}

// absence is a field that the Go server shows and the Blood server does not.
type absence struct {
	page, field *regexp.Regexp
	reason      string
	windows     bool // only there
}

var absent = []absence{
	{page: varz, field: regexp.MustCompile(`^(cluster|gateway|leaf|mqtt|websocket|jetstream|feature_flags|key_algorithms|system_account)\b`), reason: "It describes a feature that this server does not have."},
	{page: varz, field: regexp.MustCompile(`^(gomaxprocs|git_commit|config_digest|disk_io_wait_stats|cpu)\b`), reason: "It describes the Go build or process, or is not measured."},
	{page: varz, field: regexp.MustCompile(`^(stale_connections|stale_connection_stats|stalled_clients)\b`), reason: "This server does not count them."},
	{page: varz, field: regexp.MustCompile(`^http_req_stats\./(accstatz|raftz)$`), reason: "It counts the requests to a page that this server does not have."},
	{page: regexp.MustCompile(`^/(subsz|subscriptionsz)\b`), field: regexp.MustCompile(`^(num_inserts|num_removes|num_matches|cache_hit_rate|max_fanout|avg_fanout)$`), reason: "They describe the matching cache of the Go server."},
	{page: regexp.MustCompile(`^/connz\b`), field: regexp.MustCompile(`^connections\[\d+\]\.stalls$`), reason: "This server does not count them."},
	{page: regexp.MustCompile(`^/connz\b`), field: regexp.MustCompile(`^connections\[\d+\]\.port$`), reason: "The Blood library does not give the port of a client on Windows.", windows: true},
	{page: regexp.MustCompile(`^/accountz\b`), field: regexp.MustCompile(`^system_account$`), reason: "This server has no system account."},
}

var varz = regexp.MustCompile(`(v|%76)arz`)

// otherPages are requests that the Blood server answers with another status.
var otherPages = map[string]struct {
	status int
	reason string
}{
	"/connz?state=closed":             {400, whyClosed},
	"/connz?state=closed&auth=1":      {400, whyClosed},
	"/connz?state=closed&sort=reason": {400, whyClosed},
	"/connz?state=any":                {400, whyClosed},
	"/connz?state=all&limit=2":        {400, whyClosed},
	"//varz":                          {404, whyPath},
	"/../varz":                        {404, whyPath},
	"/accountz?acc=$G":                {400, whyAccounts},
	"/accstatz":                       {404, whyAccounts},
	"/debug/vars":                     {404, "It describes the Go process."},
}

const (
	whyClosed   = "This server keeps no list of closed connections and says so."
	whyPath     = "The Go library redirects to the clean path, this server only knows exact paths."
	whyAccounts = "This server has no accounts."
)

// otherFields are values that differ on one page.
var otherFields = map[string]map[string]string{
	// The Go server says null for the list and has no id in this answer.
	"/connz?acc=nobody":    {"connections": "[]", "server_id": "<id>"},
	"/raftz":               {"(body)": "404 page not found\n"},
	"/accountz?acc=nobody": {"(body)": "Account details are not supported"},
}

const (
	whyClientKeys    = "This server does not check client certificates, so it does not start when asked to."
	whyNegative      = "A negative time is a mistake. The Go server closes every connection at once, or takes it as no delay."
	whyNoCertificate = "The Go server starts, and then every handshake fails."
	whyCA            = "The file only serves to check clients, which this server does not do. It says so and goes on."
	whyLoose         = "The Go library is more tolerant than RFC 8446."
	whyLeave         = "The Go server answers with close_notify, this one just closes."
	whyOnly13        = "This server only speaks TLS 1.3."
	whyGroups        = "The TLS library has the groups X25519 and P-256."
	whyShort         = "The Go server waits for six bytes, up to the TLS timeout, to look at the first. This server looks at once."
)

// intendedLevel holds what the Blood server answers instead in TestTLSLevel.
var intendedLevel = map[string]intendedAnswer{
	"crypto/tls, 1.2 only":                   {whyOnly13, []string{"handshake: alert: protocol version not supported"}},
	"crypto/tls, hybrid group only":          {whyGroups, []string{"handshake: alert: handshake failure"}},
	"change cipher spec after the handshake": {whyLoose, []string{"got PONG", "then", "alert 10, encrypted"}},
	"share of a group not listed":            {whyLoose, []string{"handshake: alert 47"}},
	"20 KeyUpdates, request":                 {"Both servers limit them. The Go server stops at 16.", []string{"got PONG", "then", "got PONG"}},
	"the end without notice":                 {whyLeave, []string{"got PONG", "then", "end"}},
	"the end inside a record":                {whyLeave, []string{"got PONG", "then", "end"}},
	"fatal alert":                            {whyLeave, []string{"got PONG", "then", "end"}},
	"name is an address":                     {limit + "The TLS library refuses such a name, which RFC 6066 forbids.", []string{"handshake: alert 47"}},
	"group P-384":                            {whyGroups, []string{"handshake: alert 40"}},
	"group P-521":                            {whyGroups, []string{"handshake: alert 40"}},
	"share P-384, P-256 possible":            {whyGroups, []string{`TLS_AES_128_GCM_SHA256, group 23, retried true, protocol ""`, "got PONG"}},
}

// intendedEarly lists the cases of TestTLSOrder where the answer comes sooner.
var intendedEarly = map[string]string{
	"TestTLSOrder/allow/clear_text,_five_bytes":        whyShort,
	"TestTLSOrder/allow,_auto/clear_text,_five_bytes":  whyShort,
	"TestTLSOrder/allow,_300ms/clear_text,_five_bytes": whyShort,
	"TestTLSOrder/usual/clear_text,_one_byte":          whyShort,
	"TestTLSOrder/first/clear_text,_one_byte":          whyShort,
	"TestTLSOrder/auto/clear_text,_one_byte":           whyShort,
	"TestTLSOrder/300ms/clear_text,_one_byte":          whyShort,
	"TestTLSOrder/allow,_first/clear_text,_one_byte":   whyShort,
	"TestTLSOrder/allow,_auto/clear_text,_one_byte":    whyShort,
	"TestTLSOrder/allow,_300ms/clear_text,_one_byte":   whyShort,
}

// intendedFlags are the command lines of TestTLSFlags that the Blood server treats otherwise.
var intendedFlags = map[string]struct{ reason, answer string }{
	"--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key --tlsverify":                        {whyClientKeys, "no file, start: refused"},
	"--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key --tlsverify --tlscacert DIR/ca.pem": {whyClientKeys, "no file, start: refused"},
	"--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key --tlscacert DIR/none.pem":           {whyCA, "no file, INFO tls_required, conformance p256"},
	"-c FILE --tls": {"The file has the certificate and its key. The Go server wants them on the command line too.", "-t: accepted, INFO tls_required, conformance p256"},
}

// twice is the error that the Go server repeats when a PUB comes in pieces, see whyTwice.
const twice = `"-ERR 'Invalid Publish Subject'"`

func init() {
	for _, name := range []string{"sub \"a\\rb\" plain", "sub \"a\\rb\" pedantic"} {
		intendedCut["subject/"+name] = "The Go server drops the \\r of a subject when the PUB comes in pieces."
	}
	for _, conf := range []string{"usual", "auto", "300ms", "allow", "allow, auto", "allow, 300ms", "usual, users", "allow, users"} {
		intendedLevel["client 1.2 only, "+conf] = intendedAnswer{whyOnly13, []string{"refused: nats: tls error: alert: protocol version not supported"}}
	}
}

// intendedCut names scenarios where the Go server answers otherwise over TLS, because of the cuts.
var intendedCut = map[string]string{}

// limit starts the reason of a difference that nobody chose.
const limit = "known limit: "

type intendedAnswer struct {
	reason string
	want   []string
}
