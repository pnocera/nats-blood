package wire

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// frame is one protocol message sent by the server.
type frame struct {
	line string // without CRLF
	body []byte // payload of MSG and HMSG, without the final CRLF
	msg  bool
}

// parse splits server output into frames and returns the bytes of an unfinished last one.
func parse(b []byte) (frames []frame, rest []byte) {
	for len(b) > 0 {
		end := bytes.Index(b, []byte("\r\n"))
		if end < 0 {
			return frames, b
		}
		f := frame{line: string(b[:end])}
		next := end + 2
		if strings.HasPrefix(f.line, "MSG ") || strings.HasPrefix(f.line, "HMSG ") {
			f.msg = true
			size, err := strconv.Atoi(f.line[strings.LastIndexByte(f.line, ' ')+1:])
			if err == nil && size >= 0 {
				if len(b) < next+size+2 {
					return frames, b
				}
				f.body = b[next : next+size]
				if string(b[next+size:next+size+2]) != "\r\n" {
					f.line += "   (payload not followed by CRLF)"
				}
				next += size + 2
			}
		}
		frames = append(frames, f)
		b = b[next:]
	}
	return frames, nil
}

func (f frame) String() string {
	if strings.HasPrefix(f.line, "INFO ") {
		return infoString(f.line)
	}
	if !f.msg {
		return quote([]byte(f.line))
	}
	return quote([]byte(f.line)) + " " + quote(f.body)
}

// infoString keeps what belongs in every transcript. TestInfo compares the fields.
func infoString(line string) string {
	var info struct {
		Connect bool   `json:"connect_info"`
		Account string `json:"remote_account"`
		Auth    bool   `json:"auth_required"`
		Nonce   string `json:"nonce"`
		Payload int    `json:"max_payload"`
	}
	if err := json.Unmarshal([]byte(line[5:]), &info); err != nil {
		return "INFO that is not JSON: " + quote([]byte(line))
	}
	s := "INFO"
	if info.Connect {
		s = "INFO after CONNECT, account " + info.Account
	}
	if info.Auth {
		s += ", auth_required"
	}
	if info.Nonce != "" {
		s += fmt.Sprintf(", nonce of %d bytes", len(info.Nonce))
	}
	if info.Payload != 1<<20 {
		s += fmt.Sprintf(", max_payload %d", info.Payload)
	}
	return s
}

func nonceOf(line string) string {
	var info struct{ Nonce string }
	json.Unmarshal([]byte(strings.TrimPrefix(line, "INFO ")), &info)
	return info.Nonce
}

// quote shows short data in full and long data by its length, hash and ends.
func quote(b []byte) string {
	if len(b) <= 300 {
		return strconv.Quote(string(b))
	}
	sum := sha256.Sum256(b)
	return fmt.Sprintf("<%d bytes, sha256 %x, %q ... %q>", len(b), sum[:6], b[:24], b[len(b)-24:])
}

// render turns frames into comparable lines. Two normalisations apply:
//   - PING from the server is dropped, since its timing is random;
//   - one message delivered to several subscriptions of a connection is sorted, since the Go
//     server walks them in map order.
func render(frames []frame, class map[string]string) []string {
	var out []string
	from, key := 0, ""
	flush := func() { sort.Strings(out[from:]) }
	for _, f := range frames {
		if f.line == "PING" {
			continue
		}
		k := ""
		if f.msg {
			verb, subject, sid, rest := splitHead(f.line)
			if c, ok := class[sid]; ok {
				f.line = verb + " " + subject + " " + c + " " + rest
			}
			k = verb + subject + " " + rest + "\n" + string(f.body)
		}
		if k == "" || k != key {
			flush()
			from, key = len(out), k
		}
		out = append(out, f.String())
	}
	flush()
	return out
}

func splitHead(line string) (verb, subject, sid, rest string) {
	p := strings.SplitN(line, " ", 4)
	for len(p) < 4 {
		p = append(p, "")
	}
	return p[0], p[1], p[2], p[3]
}
