package wire

import (
	"errors"
	"hash/fnv"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"strings"
	"time"

	"nats-blood/conformance/internal/tls13"
)

// Cut is a way to put bytes into records.
type Cut int

const (
	Whole  Cut = iota // what one step sends is one record, or a few full ones
	Bytes             // records of one byte
	Joined            // records of random size, sent together
	Apart             // records of random size, sent in segments that end inside records
	cuts
)

func (c Cut) String() string { return [...]string{"whole", "bytes", "joined", "apart"}[c] }

// Secure connects like a usual client: INFO in clear text, a handshake, then records cut at random.
// The same scenario and connection get the same cuts each time.
func Secure(addr, scenario string) (Dial, Cut) {
	h := fnv.New64a()
	io.WriteString(h, scenario)
	seed := h.Sum64()
	cut := Cut(seed % uint64(cuts))
	return func(name string) (net.Conn, error) {
		nc, err := net.DialTimeout("tcp", addr, 20*time.Second)
		if err != nil {
			return nil, err
		}
		h := fnv.New64a()
		io.WriteString(h, name)
		s := &secured{cut: cut, rand: rand.New(rand.NewPCG(seed, h.Sum64()))}
		nc.SetDeadline(time.Now().Add(20 * time.Second))
		seen := &recorder{Conn: nc}
		b := make([]byte, 1)
		for len(b) > 0 && (len(s.clear) == 0 || s.clear[len(s.clear)-1] != '\n') {
			if _, err := seen.Read(b); err != nil {
				nc.Close()
				return nil, err
			}
			s.clear = append(s.clear, b[0])
		}
		if strings.HasPrefix(scenario, "max_connections") {
			// A client that listens before it says hello hears the refusal of either server.
			nc.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
			if _, err := io.Copy(io.Discard, seen); err == nil || !errors.Is(err, os.ErrDeadlineExceeded) {
				return &refused{nc, seen.bytes}, nil
			}
			nc.SetDeadline(time.Now().Add(20 * time.Second))
		}
		s.Conn = tls13.New(seen, tls13.Options{Suites: []uint16{[]uint16{tls13.AES128, tls13.AES256, tls13.CHACHA}[s.rand.IntN(3)]}})
		if err := s.Conn.Handshake(); err != nil {
			// Refused in clear text, perhaps. Whatever it is, it belongs in the transcript.
			io.Copy(io.Discard, seen)
			return &refused{nc, seen.bytes}, nil
		}
		seen.done = true
		nc.SetDeadline(time.Time{})
		return s, nil
	}, cut
}

type recorder struct {
	net.Conn
	bytes []byte
	done  bool
}

func (r *recorder) Read(b []byte) (int, error) {
	n, err := r.Conn.Read(b)
	if !r.done {
		r.bytes = append(r.bytes, b[:n]...)
	}
	return n, err
}

// refused is a closed connection that still gives what came.
type refused struct {
	net.Conn
	rest []byte
}

func (r *refused) Read(b []byte) (int, error) {
	if len(r.rest) == 0 {
		return 0, io.EOF
	}
	n := copy(b, r.rest)
	r.rest = r.rest[n:]
	return n, nil
}

type secured struct {
	*tls13.Conn
	clear []byte // INFO, given back by the first Read
	cut   Cut
	rand  *rand.Rand
}

func (s *secured) Read(b []byte) (int, error) {
	if len(s.clear) > 0 {
		n := copy(b, s.clear)
		s.clear = s.clear[n:]
		return n, nil
	}
	return s.Conn.Read(b)
}

func (s *secured) Write(b []byte) (int, error) {
	all := len(b)
	for len(b) > 0 {
		now := b[:min(len(b), 1<<20)]
		b = b[len(now):]
		var out []byte
		err := s.Conn.Send(func() []byte {
			for count := 0; len(now) > 0; count++ {
				n, padding := 1<<14, 0
				switch {
				case s.cut == Bytes && count < 2000:
					n = 1
				case s.cut == Joined || s.cut == Apart:
					n = 1 + s.rand.IntN(1<<(1+s.rand.IntN(14)))
					if s.rand.IntN(8) == 0 {
						n = min(n, 1<<13)
						padding = s.rand.IntN(300)
					}
					switch s.rand.IntN(40) {
					case 0:
						out = append(out, s.Conn.Seal(tls13.Data, nil, 0)...)
					case 1:
						out = append(out, s.Conn.KeyUpdate(s.rand.IntN(2) == 0)...)
					}
				}
				n = min(n, len(now))
				out = append(out, s.Conn.Seal(tls13.Data, now[:n], padding)...)
				now = now[n:]
			}
			for range 3 {
				if s.cut != Apart || len(out) < 2 {
					break
				}
				n := 1 + s.rand.IntN(len(out)-1)
				if _, err := s.Conn.Conn.Write(out[:n]); err != nil {
					break // the write of the rest fails too
				}
				out = out[n:]
				time.Sleep(200 * time.Microsecond)
			}
			return out
		})
		if err != nil {
			return 0, err
		}
	}
	return all, nil
}

func (s *secured) CloseWrite() error {
	s.Conn.Send(s.Conn.CloseNotify)
	return s.Conn.Conn.(*recorder).Conn.(*net.TCPConn).CloseWrite()
}
