package conformance

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"nats-blood/conformance/internal/natsd"
)

// tlsBlocks are the insides of a tls block, where PAIR is a certificate with its key and DIR their
// folder.
var tlsBlocks = []string{
	"PAIR", "", "cert_file: 'DIR/p256.pem'", "key_file: 'DIR/p256.key'", "cert_file: '', key_file: ''", "cert_file: 1, key_file: 'DIR/p256.key'",
	"CERT_FILE: 'DIR/p256.pem', Key_File: 'DIR/p256.key'",
	"cert_file: 'DIR/ed25519.pem', key_file: 'DIR/ed25519.key'", "cert_file: 'DIR/rsa.pem', key_file: 'DIR/rsa.key'", "cert_file: 'DIR/rsa.pem', key_file: 'DIR/pkcs1.key'",
	"cert_file: 'DIR/p256.pem', key_file: 'DIR/sec1.key'", "cert_file: 'DIR/chain.pem', key_file: 'DIR/chain.key'", "cert_file: 'DIR/nochain.pem', key_file: 'DIR/nochain.key'",
	"cert_file: 'DIR/both.pem', key_file: 'DIR/both.pem'", "cert_file: 'DIR/expired.pem', key_file: 'DIR/expired.key'", "cert_file: 'DIR/ca.pem', key_file: 'DIR/p256.key'",
	"cert_file: 'DIR/rsa.pem', key_file: 'DIR/p256.key'", "cert_file: 'DIR/ed25519.pem', key_file: 'DIR/p256.key'", "cert_file: 'DIR/chain.pem', key_file: 'DIR/p256.key'", "cert_file: 'DIR/reversed.pem', key_file: 'DIR/chain.key'",
	"cert_file: 'DIR/p256.key', key_file: 'DIR/p256.pem'", "cert_file: 'DIR/broken.pem', key_file: 'DIR/p256.key'", "cert_file: 'DIR/p256.pem', key_file: 'DIR/broken.key'",
	"cert_file: 'DIR/empty.pem', key_file: 'DIR/p256.key'", "cert_file: 'DIR/p256.pem', key_file: 'DIR/empty.pem'", "cert_file: 'DIR/text.pem', key_file: 'DIR/p256.key'", "cert_file: 'DIR/p256.pem', key_file: 'DIR/text.pem'",
	"cert_file: 'DIR/none.pem', key_file: 'DIR/p256.key'", "cert_file: 'DIR/p256.pem', key_file: 'DIR/none.key'", "cert_file: 'DIR', key_file: 'DIR/p256.key'",

	"PAIR, timeout: 2", "PAIR, timeout: 0.5", "PAIR, timeout: \"2s\"", "PAIR, timeout: \"500ms\"", "PAIR, timeout: 0", "PAIR, timeout: -1", "PAIR, timeout: x", "PAIR, timeout: \"2\"", "PAIR, timeout: true", "PAIR, timeout: []",
	"PAIR, handshake_first: true", "PAIR, handshake_first: false", "PAIR, handshake_first: on", "PAIR, handshake_first: \"off\"", "PAIR, handshake_first: \"TRUE\"", "PAIR, handshake_first: auto", "PAIR, handshake_first: \"Auto\"", "PAIR, handshake_first: auto_fallback",
	"PAIR, handshake_first: \"300ms\"", "PAIR, handshake_first: 300ms", "PAIR, handshake_first: \"0s\"", "PAIR, handshake_first: \"0\"", "PAIR, handshake_first: \"-1s\"", "PAIR, handshake_first: 1", "PAIR, handshake_first: 0.5", "PAIR, handshake_first: \"\"", "PAIR, handshake_first: maybe", "PAIR, handshake_first: []",
	"PAIR, first: true", "PAIR, immediate: true", "PAIR, Handshake_First: true", "PAIR, first: true, handshake_first: false",

	"PAIR, min_version: \"1.2\"", "PAIR, min_version: \"1.3\"", "PAIR, min_version: 1.3", "PAIR, min_version: 1.2", "PAIR, min_version: \"1.1\"", "PAIR, min_version: \"1.4\"", "PAIR, min_version: \"\"", "PAIR, min_version: \"TLS1.3\"",
	"PAIR, cipher_suites: [\"TLS_AES_128_GCM_SHA256\"]", "PAIR, cipher_suites: []", "PAIR, cipher_suites: [\"nothing\"]", "PAIR, cipher_suites: \"TLS_AES_128_GCM_SHA256\"", "PAIR, cipher_suites: [1]",
	"PAIR, cipher_suites: [\"TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256\"]", "PAIR, cipher_suites: [\"TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256\", \"TLS_AES_256_GCM_SHA384\"]",
	"PAIR, cipher_suites: [\"TLS_RSA_WITH_RC4_128_SHA\"]", "PAIR, cipher_suites: [\"TLS_RSA_WITH_RC4_128_SHA\", \"TLS_AES_128_GCM_SHA256\"], allow_insecure_cipher_suites: true", "PAIR, allow_insecure_cipher_suites: true", "PAIR, allow_insecure_cipher_suites: 1",
	"PAIR, curve_preferences: [X25519]", "PAIR, curve_preferences: [CurveP256, X25519]", "PAIR, curve_preferences: [CurveP384]", "PAIR, curve_preferences: [CurveP384, CurveP256]", "PAIR, curve_preferences: [X25519MLKEM768]", "PAIR, curve_preferences: []", "PAIR, curve_preferences: [P256]", "PAIR, curve_preferences: X25519",

	"PAIR, ca_file: 'DIR/ca.pem'", "PAIR, ca_file: 'DIR/none.pem'", "PAIR, ca_file: 'DIR/text.pem'", "PAIR, ca_file: ''", "PAIR, insecure: true", "PAIR, insecure: 1",
	"PAIR, verify: false", "PAIR, verify: 1", "PAIR, verify_and_map: false", "PAIR, verify_cert_and_check_known_urls: false", "PAIR, verify_cert_and_check_known_urls: true", "PAIR, pinned_certs: []", "PAIR, pinned_certs: [\"abc\"]", "PAIR, connection_rate_limit: 0", "PAIR, connection_rate_limit: -1", "PAIR, connection_rate_limit: \"1\"",
	"PAIR, certs: [{PAIR}]", "certs: []", "PAIR, foo: 1", "PAIR, port: 1", "PAIR, PAIR",
}

// tlsFiles are whole files.
var tlsFiles = []string{
	"tls: true", "tls: 'x'", "tls: []", "tls {}", "TLS { PAIR }", "tls: { PAIR }", "tls { PAIR }\ntls { }", "tls { }\ntls { PAIR }", "allow_non_tls: true", "allow_non_tls: 1", "allow_non_tls: false\ntls { PAIR }", "allow_non_tls: true\ntls { PAIR }",
	"tls { PAIR }\nallow_non_tls: true\nauthorization { user: a, password: b }", "allow_non_tls: true\ntls { PAIR, handshake_first: true }", "allow_non_tls: true\ntls { PAIR, handshake_first: auto }",
	"ocsp: false\ntls { PAIR }", "C: 'DIR/p256.pem'\ntls { cert_file: $C, key_file: 'DIR/p256.key' }",
}

func fill(t *testing.T, text string) string {
	pki := throwaway(t)
	return strings.NewReplacer("PAIR", "cert_file: '"+pki.Cert("p256")+"', key_file: '"+pki.Key("p256")+"'", "DIR", pki.Dir).Replace(text)
}

// noKey looks for the content of the key files in what a server says.
func noKey(t *testing.T, said string) {
	t.Helper()
	pki := throwaway(t)
	for _, name := range []string{"p256.key", "ed25519.key", "rsa.key", "chain.key", "expired.key", "sec1.key", "pkcs1.key"} {
		data, err := os.ReadFile(pki.Dir + "/" + name)
		must(t, err)
		for line := range strings.Lines(string(data)) {
			if line = strings.TrimSpace(line); len(line) > 20 && !strings.HasPrefix(line, "-----") && strings.Contains(said, line[:20]) {
				t.Errorf("the message shows a part of %s", name)
			}
		}
	}
}

// TestTLSConfig compares which tls blocks are accepted, with -t and when the server starts.
func TestTLSConfig(t *testing.T) {
	t.Parallel()
	texts := tlsFiles
	for _, block := range tlsBlocks {
		texts = append(texts, "tls { "+block+" }")
	}
	for _, text := range texts {
		t.Run(short(text), func(t *testing.T) {
			t.Parallel()
			file := configFile(t, fill(t, text))
			for _, mode := range []struct {
				name string
				try  func(path string) (bool, string)
			}{
				{"-t", func(path string) (bool, string) { return parses(t, path, file) }},
				{"start", func(path string) (bool, string) {
					s, err := natsd.Start(path, "-c", file)
					if err != nil {
						return false, err.Error()
					}
					defer s.Stop()
					// The log comes through a pipe, a little after the port opens.
					for end := time.Now().Add(2 * time.Second); !strings.Contains(s.Log(), "Server is ready") && time.Now().Before(end); {
						time.Sleep(5 * time.Millisecond)
					}
					return true, s.Log()
				}},
			} {
				want, said := mode.try(*goPath)
				t.Logf("go, %s: %s %s", mode.name, verdict(want), said)
				if *bloodPath == "" {
					continue
				}
				got, said2 := mode.try(*bloodPath)
				t.Logf("blood, %s: %s %s", mode.name, verdict(got), said2)
				noKey(t, said2)
				key := text
				if mode.name == "start" && intendedConfig[text+" (start)"] != "" {
					key = text + " (start)"
				}
				judge(t, key, want, got, said, said2)
			}
		})
	}
}

// tlsFlags are command lines, with DIR as above. FILE is a configuration with a tls block, PLAIN one
// without.
var tlsFlags = []string{
	"--tls", "-tls", "--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key", "-tls -tlscert DIR/p256.pem -tlskey DIR/p256.key", "--tls=true --tlscert=DIR/p256.pem --tlskey=DIR/p256.key",
	"--tlscert DIR/p256.pem --tlskey DIR/p256.key", "--tls --tlscert DIR/p256.pem", "--tls --tlskey DIR/p256.key", "--tlscert DIR/p256.pem", "--tlskey DIR/p256.key",
	"--tls --tlscert DIR/none.pem --tlskey DIR/p256.key", "--tls --tlscert DIR/p256.pem --tlskey DIR/none.key", "--tls --tlscert DIR/rsa.pem --tlskey DIR/p256.key", "--tls --tlscert DIR/broken.pem --tlskey DIR/p256.key",
	"--tls=false --tlscert DIR/p256.pem --tlskey DIR/p256.key", "--tls=false", "--tls=x", "--tlscert", "--tls --tlscert= --tlskey=",
	"-c FILE", "-c FILE --tls", "-c FILE --tls=false", "-c FILE --tlscert DIR/rsa.pem --tlskey DIR/rsa.key", "-c FILE --tlscert DIR/rsa.pem", "-c FILE --tls --tlscert DIR/rsa.pem --tlskey DIR/rsa.key", "-c PLAIN --tls --tlscert DIR/rsa.pem --tlskey DIR/rsa.key", "-c PLAIN --tls", "-c PLAIN --tlscert DIR/rsa.pem --tlskey DIR/rsa.key",
	"--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key --tlsverify", "--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key --tlsverify --tlscacert DIR/ca.pem", "--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key --tlscacert DIR/ca.pem", "--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key --tlscacert DIR/none.pem", "--tls --tlscert DIR/p256.pem --tlskey DIR/p256.key --tlsverify=false",
}

// TestTLSFlags compares the command lines: whether the server starts, and if so whether it uses TLS
// and with which certificate.
func TestTLSFlags(t *testing.T) {
	t.Parallel()
	for _, line := range tlsFlags {
		t.Run(line, func(t *testing.T) {
			t.Parallel()
			text := strings.NewReplacer("FILE", configFile(t, fill(t, "tls { PAIR }")), "PLAIN", configFile(t, "max_payload: 1mb"), "DIR", throwaway(t).Dir).Replace(line)
			args := strings.Fields(text)
			run := func(path string) (string, string) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				var out bytes.Buffer
				answer := "no file"
				if args[0] == "-c" { // -t is about a file
					check := exec.CommandContext(ctx, path, append([]string{"-t"}, args...)...)
					check.Stdout, check.Stderr = &out, &out
					answer = "-t: " + verdict(check.Run() == nil)
				}
				s, err := natsd.Start(path, args...)
				if err != nil {
					return answer + ", start: refused", out.String() + "\n" + err.Error()
				}
				defer s.Stop()
				c := tapTo(t, s)
				answer += ", " + strings.TrimSpace(tlsInfo(c.clear(5*time.Second)))
				if strings.Contains(answer, "tls_required") {
					answer += ", " + certificateOf(c)
				}
				return answer, out.String() + "\n" + s.Log()
			}
			want, said := run(*goPath)
			t.Logf("go: %s\n%s", want, said)
			if *bloodPath == "" {
				return
			}
			got, said2 := run(*bloodPath)
			t.Logf("blood: %s\n%s", got, said2)
			noKey(t, said2)
			if other, ok := intendedFlags[line]; ok {
				if got != other.answer || got == want {
					t.Errorf("recorded: %s", other.answer)
				}
				t.Logf("intended difference: %s", other.reason)
			} else if got != want {
				t.Errorf("different")
			}
		})
	}
}
