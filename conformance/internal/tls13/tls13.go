// Package tls13 is a TLS 1.3 client for tests. It gives control over what crypto/tls hides: the
// suite, the groups, the limits of records, KeyUpdate, and closing without notice. It does not check
// certificates: the scenarios with crypto/tls and nats.go do.
package tls13

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/ecdh"
	"crypto/hkdf"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"io"
	"net"
	"slices"
	"sync"

	"golang.org/x/crypto/chacha20poly1305"
)

const (
	AES128 = 0x1301
	AES256 = 0x1302
	CHACHA = 0x1303

	P256   = 23
	P384   = 24
	P521   = 25
	X25519 = 29

	ChangeCipher = 20
	Alert        = 21
	Handshake    = 22
	Data         = 23
)

var curves = map[uint16]ecdh.Curve{P256: ecdh.P256(), P384: ecdh.P384(), P521: ecdh.P521(), X25519: ecdh.X25519()}

// Options describe the ClientHello.
type Options struct {
	Suites     []uint16 // all three by default
	Groups     []uint16 // supported_groups, X25519 and P-256 by default
	Shares     []uint16 // key_share, the first group by default; an empty list asks for a retry
	Versions   []uint16 // supported_versions, 1.3 by default
	Signatures []uint16
	ServerName string
	ALPN       []string
	NoSession  bool // no compatibility session id
	Extra      []byte
}

// Conn is one connection. After the handshake, one goroutine may read while another writes.
type Conn struct {
	net.Conn
	r            *bufio.Reader // takes all there is: a connection that is reset forgets the rest
	sending      sync.Mutex    // held by Send
	Suite, Group uint16
	Retried      bool
	Protocol     string // ALPN
	Certificates [][]byte
	Tickets      int
	KeyUpdates   int

	opt           Options
	newHash       func() hash.Hash
	transcript    []byte
	in, out       *half
	raw, hand     []byte
	clientHS, app []byte
}

type half struct {
	aead   cipher.AEAD
	iv     []byte
	seq    uint64
	secret []byte
}

// AlertError is an alert from the server.
type AlertError struct {
	Level, Code byte
	Encrypted   bool
}

func (a AlertError) Error() string {
	if a.Encrypted {
		return fmt.Sprintf("alert %d, encrypted", a.Code)
	}
	return fmt.Sprintf("alert %d", a.Code)
}

func New(nc net.Conn, opt Options) *Conn {
	if opt.Suites == nil {
		opt.Suites = []uint16{AES128, AES256, CHACHA}
	}
	if opt.Groups == nil {
		opt.Groups = []uint16{X25519, P256}
	}
	if opt.Shares == nil {
		opt.Shares = opt.Groups[:1]
	}
	if opt.Versions == nil {
		opt.Versions = []uint16{0x0304}
	}
	if opt.Signatures == nil {
		opt.Signatures = []uint16{0x0403, 0x0503, 0x0807, 0x0804, 0x0805, 0x0806}
	}
	return &Conn{Conn: nc, r: bufio.NewReaderSize(nc, 64<<10), opt: opt}
}

func u16(n int) []byte { return binary.BigEndian.AppendUint16(nil, uint16(n)) }

func vec(size int, body []byte) []byte {
	n := binary.BigEndian.AppendUint32(nil, uint32(len(body)))
	return append(n[4-size:], body...)
}

func list16(v []uint16) (out []byte) {
	for _, x := range v {
		out = append(out, u16(int(x))...)
	}
	return out
}

func ext(typ int, body []byte) []byte { return append(u16(typ), vec(2, body)...) }

func record(typ byte, body []byte) []byte {
	return append([]byte{typ, 3, 3}, vec(2, body)...)
}

func (c *Conn) hello(random, session, cookie []byte, keys map[uint16]*ecdh.PrivateKey) []byte {
	var shares []byte
	for _, g := range c.opt.Shares {
		if k := keys[g]; k != nil {
			shares = append(shares, append(u16(int(g)), vec(2, k.PublicKey().Bytes())...)...)
		}
	}
	var exts []byte
	if c.opt.ServerName != "" {
		exts = append(exts, ext(0, vec(2, append([]byte{0}, vec(2, []byte(c.opt.ServerName))...)))...)
	}
	exts = append(exts, ext(10, vec(2, list16(c.opt.Groups)))...)
	exts = append(exts, ext(13, vec(2, list16(c.opt.Signatures)))...)
	if c.opt.ALPN != nil {
		var names []byte
		for _, n := range c.opt.ALPN {
			names = append(names, vec(1, []byte(n))...)
		}
		exts = append(exts, ext(16, vec(2, names))...)
	}
	exts = append(exts, ext(43, vec(1, list16(c.opt.Versions)))...)
	exts = append(exts, ext(45, []byte{1, 1})...)
	if cookie != nil {
		exts = append(exts, ext(44, vec(2, cookie))...)
	}
	exts = append(exts, ext(51, vec(2, shares))...)
	exts = append(exts, c.opt.Extra...)
	body := append([]byte{3, 3}, random...)
	body = append(body, vec(1, session)...)
	body = append(body, vec(2, list16(c.opt.Suites))...)
	body = append(body, 1, 0)
	body = append(body, vec(2, exts)...)
	return append([]byte{1}, vec(3, body)...)
}

func (c *Conn) sum() []byte {
	h := c.newHash()
	h.Write(c.transcript)
	return h.Sum(nil)
}

func (c *Conn) expand(secret []byte, label string, context []byte, n int) []byte {
	info := append(u16(n), vec(1, []byte("tls13 "+label))...)
	info = append(info, vec(1, context)...)
	out, err := hkdf.Expand(c.newHash, secret, string(info), n)
	if err != nil {
		panic(err)
	}
	return out
}

func (c *Conn) extract(ikm, salt []byte) []byte {
	out, err := hkdf.Extract(c.newHash, ikm, salt)
	if err != nil {
		panic(err)
	}
	return out
}

func (c *Conn) half(secret []byte) *half {
	n := 32
	if c.Suite == AES128 {
		n = 16
	}
	key := c.expand(secret, "key", nil, n)
	h := &half{iv: c.expand(secret, "iv", nil, 12), secret: secret}
	if c.Suite == CHACHA {
		h.aead, _ = chacha20poly1305.New(key)
	} else {
		b, _ := aes.NewCipher(key)
		h.aead, _ = cipher.NewGCM(b)
	}
	return h
}

func (h *half) nonce() []byte {
	n := bytes.Clone(h.iv)
	for i := range 8 {
		n[11-i] ^= byte(h.seq >> (8 * i))
	}
	h.seq++
	return n
}

// Seal makes one encrypted record, with `padding` zero bytes.
func (c *Conn) Seal(typ byte, body []byte, padding int) []byte {
	plain := append(bytes.Clone(body), typ)
	plain = append(plain, make([]byte, padding)...)
	head := append([]byte{Data, 3, 3}, u16(len(plain)+16)...)
	return c.out.aead.Seal(head, c.out.nonce(), plain, head)
}

// Hello gives the bytes of the first message as one record, and what Finish needs.
func (c *Conn) Hello() (out []byte, finish func() error) {
	random, session := make([]byte, 32), make([]byte, 32)
	rand.Read(random)
	rand.Read(session)
	if c.opt.NoSession {
		session = nil
	}
	keys := map[uint16]*ecdh.PrivateKey{}
	add := func(g uint16) {
		if curve := curves[g]; curve != nil {
			keys[g], _ = curve.GenerateKey(rand.Reader)
		}
	}
	for _, g := range c.opt.Shares {
		add(g)
	}
	first := c.hello(random, session, nil, keys)
	return record(Handshake, first), func() error {
		c.transcript = first
		msg, err := c.message()
		if err != nil {
			return err
		}
		sh, err := parseServerHello(msg)
		if err != nil {
			return err
		}
		if sh.retry {
			c.Retried = true
			if c.setSuite(sh.suite) != nil || !slices.Contains(c.opt.Groups, sh.group) {
				return fmt.Errorf("bad retry: suite %x, group %d", sh.suite, sh.group)
			}
			c.transcript = append(append([]byte{254}, vec(3, c.sum())...), msg...)
			add(sh.group)
			c.opt.Shares = []uint16{sh.group}
			second := c.hello(random, session, sh.cookie, keys)
			c.transcript = append(c.transcript, second...)
			if _, err := c.Conn.Write(record(Handshake, second)); err != nil {
				return err
			}
			if msg, err = c.message(); err != nil {
				return err
			}
			if sh, err = parseServerHello(msg); err != nil {
				return err
			}
			if sh.retry {
				return errors.New("a second retry")
			}
		}
		if !slices.Contains(c.opt.Suites, sh.suite) || c.setSuite(sh.suite) != nil {
			return fmt.Errorf("the server took suite %x", sh.suite)
		}
		key := keys[sh.group]
		if key == nil || !bytes.Equal(sh.session, session) {
			return fmt.Errorf("the server took group %d and echoed %d bytes of session", sh.group, len(sh.session))
		}
		c.Group = sh.group
		c.transcript = append(c.transcript, msg...)
		peer, err := curves[sh.group].NewPublicKey(sh.share)
		if err != nil {
			return err
		}
		shared, err := key.ECDH(peer)
		if err != nil {
			return err
		}
		return c.rest(shared)
	}
}

func (c *Conn) setSuite(s uint16) error {
	switch s {
	case AES128, CHACHA:
		c.newHash = sha256.New
	case AES256:
		c.newHash = sha512.New384
	default:
		return errors.New("unknown suite")
	}
	c.Suite = s
	return nil
}

func (c *Conn) rest(shared []byte) error {
	size := c.newHash().Size()
	zero := make([]byte, size)
	empty := c.newHash().Sum(nil)
	early := c.extract(zero, nil)
	hs := c.extract(shared, c.expand(early, "derived", empty, size))
	th := c.sum()
	c.clientHS = c.expand(hs, "c hs traffic", th, size)
	serverHS := c.expand(hs, "s hs traffic", th, size)
	c.in = c.half(serverHS)
	master := c.extract(zero, c.expand(hs, "derived", empty, size))
	for {
		before := c.sum()
		msg, err := c.message()
		if err != nil {
			return err
		}
		c.transcript = append(c.transcript, msg...)
		switch msg[0] {
		case 8:
			c.extensions(msg[4:])
		case 11:
			c.certificates(msg[4:])
		case 15:
		case 20:
			mac := hmac.New(c.newHash, c.expand(serverHS, "finished", nil, size))
			mac.Write(before)
			if !hmac.Equal(mac.Sum(nil), msg[4:]) {
				return errors.New("the Finished of the server is wrong")
			}
			th := c.sum()
			c.in = c.half(c.expand(master, "s ap traffic", th, size))
			c.app = c.expand(master, "c ap traffic", th, size)
			return nil
		default:
			return fmt.Errorf("unexpected handshake message %d", msg[0])
		}
	}
}

func (c *Conn) extensions(b []byte) {
	for b = b[2:]; len(b) >= 4; {
		typ, n := binary.BigEndian.Uint16(b), int(binary.BigEndian.Uint16(b[2:]))
		if typ == 16 && n > 3 {
			c.Protocol = string(b[7 : 4+n])
		}
		b = b[4+n:]
	}
}

func (c *Conn) certificates(b []byte) {
	for b = b[4:]; len(b) >= 5; {
		n := int(b[0])<<16 | int(b[1])<<8 | int(b[2])
		c.Certificates = append(c.Certificates, b[3:3+n])
		b = b[3+n:]
		b = b[2+int(binary.BigEndian.Uint16(b)):]
	}
}

// Finished gives the last message of the handshake, in one record, after a ChangeCipherSpec as
// browsers send. Then Seal makes application records. damage flips a bit of the message.
func (c *Conn) Finished(damage bool) []byte {
	mac := hmac.New(c.newHash, c.expand(c.clientHS, "finished", nil, c.newHash().Size()))
	mac.Write(c.sum())
	data := mac.Sum(nil)
	if damage {
		data[0] ^= 1
	}
	c.out = c.half(c.clientHS)
	out := append(record(ChangeCipher, []byte{1}), c.Seal(Handshake, append([]byte{20}, vec(3, data)...), 0)...)
	c.out = c.half(c.app)
	return out
}

// Handshake does it all.
func (c *Conn) Handshake() error {
	hello, finish := c.Hello()
	if _, err := c.Conn.Write(hello); err != nil {
		return err
	}
	if err := finish(); err != nil {
		return err
	}
	_, err := c.Conn.Write(c.Finished(false))
	return err
}

type serverHello struct {
	retry                  bool
	suite, group           uint16
	share, session, cookie []byte
}

var retryRandom = sha256.Sum256([]byte("HelloRetryRequest"))

func parseServerHello(m []byte) (h serverHello, err error) {
	defer func() {
		if recover() != nil {
			err = errors.New("malformed ServerHello")
		}
	}()
	if m[0] != 2 {
		return h, fmt.Errorf("handshake message %d instead of ServerHello", m[0])
	}
	b := m[4:]
	h.retry = bytes.Equal(b[2:34], retryRandom[:])
	n := int(b[34])
	h.session = b[35 : 35+n]
	b = b[35+n:]
	h.suite = binary.BigEndian.Uint16(b)
	is13 := false
	for b = b[5:]; len(b) >= 4; {
		typ, n := binary.BigEndian.Uint16(b), int(binary.BigEndian.Uint16(b[2:]))
		v := b[4 : 4+n]
		switch typ {
		case 43:
			is13 = binary.BigEndian.Uint16(v) == 0x0304
		case 44:
			h.cookie = v[2:]
		case 51:
			h.group = binary.BigEndian.Uint16(v)
			if len(v) > 4 {
				h.share = v[4:]
			}
		}
		b = b[4+n:]
	}
	if !is13 {
		return h, errors.New("the server did not take TLS 1.3")
	}
	return h, nil
}

// message returns the next whole handshake message.
func (c *Conn) message() ([]byte, error) {
	for {
		if len(c.hand) >= 4 {
			if n := 4 + int(c.hand[1])<<16 + int(c.hand[2])<<8 + int(c.hand[3]); len(c.hand) >= n {
				m := c.hand[:n:n]
				c.hand = c.hand[n:]
				return m, nil
			}
		}
		typ, body, err := c.Record()
		if err != nil {
			return nil, err
		}
		if typ != Handshake {
			return nil, fmt.Errorf("record of type %d during the handshake", typ)
		}
		c.hand = append(c.hand, body...)
	}
}

// Record returns the next record, decrypted if the keys are there. An alert is an error,
// close_notify is io.EOF, and a connection closed without it is io.ErrUnexpectedEOF.
func (c *Conn) Record() (typ byte, body []byte, err error) {
	for {
		head := make([]byte, 5)
		if n, err := io.ReadFull(c.r, head); err != nil {
			if n == 0 && errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return 0, nil, err
		}
		if head[0] < ChangeCipher || head[0] > Data || head[1] != 3 {
			return 0, nil, fmt.Errorf("not a TLS record: %q", head)
		}
		body = make([]byte, binary.BigEndian.Uint16(head[3:]))
		if _, err := io.ReadFull(c.r, body); err != nil {
			return 0, nil, err
		}
		typ = head[0]
		if typ == ChangeCipher {
			continue
		}
		encrypted := typ == Data && c.in != nil
		if encrypted {
			plain, err := c.in.aead.Open(nil, c.in.nonce(), body, head)
			if err != nil {
				return 0, nil, fmt.Errorf("record of %d bytes: %w", len(body), err)
			}
			plain = bytes.TrimRight(plain, "\x00")
			if len(plain) == 0 {
				return 0, nil, errors.New("a record without type")
			}
			typ, body = plain[len(plain)-1], plain[:len(plain)-1]
		}
		if typ == Alert && len(body) == 2 {
			if body[1] == 0 {
				return typ, body, io.EOF
			}
			return typ, body, AlertError{body[0], body[1], encrypted}
		}
		return typ, body, nil
	}
}

// Read gives application data, and takes care of tickets and key updates.
func (c *Conn) Read(b []byte) (int, error) {
	for len(c.raw) == 0 {
		typ, body, err := c.Record()
		if err != nil {
			return 0, err
		}
		if typ == Data {
			c.raw = body
			continue
		}
		c.hand = append(c.hand, body...)
		for len(c.hand) >= 4 {
			msg, err := c.message()
			if err != nil {
				return 0, err
			}
			switch msg[0] {
			case 4:
				c.Tickets++
			case 24:
				c.KeyUpdates++
				c.in = c.half(c.expand(c.in.secret, "traffic upd", nil, c.newHash().Size()))
				if msg[4] == 1 {
					if err := c.Send(func() []byte { return c.KeyUpdate(false) }); err != nil {
						return 0, err
					}
				}
			default:
				return 0, fmt.Errorf("handshake message %d after the handshake", msg[0])
			}
		}
	}
	n := copy(b, c.raw)
	c.raw = c.raw[n:]
	return n, nil
}

// Write sends one record for each 16 KiB.
func (c *Conn) Write(b []byte) (int, error) {
	err := c.Send(func() (out []byte) {
		for piece := range slices.Chunk(b, 1<<14) {
			out = append(out, c.Seal(Data, piece, 0)...)
		}
		return out
	})
	if err != nil {
		return 0, err
	}
	return len(b), nil
}

// Send writes the records that `make` seals. Records must leave in the order they were sealed in.
func (c *Conn) Send(make func() []byte) error {
	c.sending.Lock()
	defer c.sending.Unlock()
	_, err := c.Conn.Write(make())
	return err
}

// KeyUpdate changes the sending keys. With `request` the server has to do the same.
func (c *Conn) KeyUpdate(request bool) []byte {
	b := []byte{24, 0, 0, 1, 0}
	if request {
		b[4] = 1
	}
	out := c.Seal(Handshake, b, 0)
	c.out = c.half(c.expand(c.out.secret, "traffic upd", nil, c.newHash().Size()))
	return out
}

// CloseNotify gives the alert that ends the sending side.
func (c *Conn) CloseNotify() []byte { return c.Seal(Alert, []byte{1, 0}, 0) }
