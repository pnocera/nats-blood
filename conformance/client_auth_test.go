package conformance

import (
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"nats-blood/conformance/internal/natsd"
)

func nkeyOption() nats.Option {
	return nats.Nkey(pubA, func(nonce []byte) ([]byte, error) { return keyA.Sign(nonce) })
}

func usersFile(t *testing.T) string {
	return configFile(t, fmt.Sprintf(`authorization { users: [
  {user: ann, password: "p ann"}
  {nkey: %s}
  {user: low, password: p, permissions: {publish: "ok.>", subscribe: ["ok.>", "_INBOX.>"]}}
  {user: replier, password: p, permissions: {subscribe: "ask", allow_responses: true}}
] }`, pubA))
}

// refusedAt checks that a connection is refused with the error a client expects. The Blood server gets
// one attempt, more only if a busy machine lets it run out of time.
func refusedAt(t *testing.T, s *natsd.Server, opts ...nats.Option) {
	t.Helper()
	isGo := !isBlood(s)
	var err error
	for range 5 {
		var nc *nats.Conn
		if nc, err = nats.Connect(s.URL(), append(opts, nats.Timeout(wait))...); err == nil {
			nc.Close()
			t.Error("connected")
			return
		}
		if errors.Is(err, nats.ErrAuthorization) {
			return
		}
		t.Logf("refused, but with: %v", err)
		if !isGo && !isLate(err) {
			break
		}
	}
	if !isGo || !isCut(err) || !neverHeard(t, []string{"-ERR 'Authorization Violation'"}) {
		t.Errorf("%v instead of %v", err, nats.ErrAuthorization)
	}
}

func isLate(err error) bool {
	var ne net.Error
	return errors.Is(err, nats.ErrTimeout) || errors.As(err, &ne) && ne.Timeout()
}

// isCut tells whether a connection ended without a word.
func isCut(err error) bool { return errors.Is(err, io.EOF) || strings.Contains(err.Error(), "wsa") }

func roundTripWith(t *testing.T, nc *nats.Conn) {
	t.Helper()
	sub, err := nc.SubscribeSync("ok.x")
	must(t, err)
	must(t, nc.Publish("ok.x", []byte("hi")))
	m, err := sub.NextMsg(wait)
	must(t, err)
	if string(m.Data) != "hi" {
		t.Errorf("got %q", m.Data)
	}
	must(t, sub.Unsubscribe())
}

func TestClientLogin(t *testing.T) {
	t.Run("users", func(t *testing.T) {
		eachServer(t, func(t *testing.T, s *natsd.Server) {
			roundTripWith(t, dial(t, s, nats.UserInfo("ann", "p ann")))
			nc := dial(t, s, nkeyOption())
			roundTripWith(t, nc)
			if !nc.AuthRequired() {
				t.Error("the client was not told that authentication is required")
			}
			refusedAt(t, s)
			refusedAt(t, s, nats.UserInfo("ann", "wrong"))
			refusedAt(t, s, nats.UserInfo("nobody", "p"))
			refusedAt(t, s, nats.Token("p ann"))
			refusedAt(t, s, nats.Nkey(pubA, func(nonce []byte) ([]byte, error) { return keyB.Sign(nonce) }))
			refusedAt(t, s, nats.Nkey(pubB, func(nonce []byte) ([]byte, error) { return keyB.Sign(nonce) }))
		}, "-c", usersFile(t))
	})
	t.Run("token", func(t *testing.T) {
		eachServer(t, func(t *testing.T, s *natsd.Server) {
			roundTripWith(t, dial(t, s, nats.Token("a token")))
			roundTripWith(t, dial(t, s, nats.TokenHandler(func() string { return "a token" })))
			refusedAt(t, s, nats.Token("wrong"))
			refusedAt(t, s, nats.UserInfo("a token", ""))
			refusedAt(t, s)
		}, "-c", configFile(t, `authorization { token: "a token" }`))
	})
	t.Run("URL", func(t *testing.T) {
		eachServer(t, func(t *testing.T, s *natsd.Server) {
			nc, err := nats.Connect(strings.Replace(s.URL(), "://", "://ann:pw@", 1), nats.Timeout(wait))
			must(t, err)
			defer nc.Close()
			roundTripWith(t, nc)
		}, "--user", "ann", "--pass", "pw")
	})
}

func TestClientPermissions(t *testing.T) {
	eachServer(t, func(t *testing.T, s *natsd.Server) {
		async := make(chan error, 10)
		low := dial(t, s, nats.UserInfo("low", "p"), nats.PermissionErrOnSubscribe(true),
			nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) { async <- err }))
		expect := func(parts ...string) {
			t.Helper()
			select {
			case err := <-async:
				if !errors.Is(err, nats.ErrPermissionViolation) {
					t.Errorf("%v is not a permission error", err)
				}
				for _, part := range parts {
					if !strings.Contains(err.Error(), part) {
						t.Errorf("%v does not name %s", err, part)
					}
				}
			case <-time.After(wait):
				t.Error("no asynchronous error")
			}
		}
		must(t, low.Publish("no.x", nil))
		must(t, low.Flush())
		expect("Publish", `"no.x"`)
		if err := low.LastError(); !errors.Is(err, nats.ErrPermissionViolation) {
			t.Errorf("LastError is %v", err)
		}
		sub, err := low.SubscribeSync("no.x")
		must(t, err)
		if _, err := sub.NextMsg(wait); !errors.Is(err, nats.ErrPermissionViolation) {
			t.Errorf("NextMsg gives %v", err)
		}
		expect("Subscription", `"no.x"`)
		queue, err := low.QueueSubscribeSync("no.y", "workers")
		must(t, err)
		if _, err := queue.NextMsg(wait); !errors.Is(err, nats.ErrPermissionViolation) {
			t.Errorf("NextMsg gives %v", err)
		}
		expect("Subscription", `"no.y"`, `"workers"`)
		roundTripWith(t, low)

		replier := dial(t, s, nats.UserInfo("replier", "p"))
		_, err = replier.Subscribe("ask", func(m *nats.Msg) { m.Respond(append([]byte("re: "), m.Data...)) })
		must(t, err)
		must(t, replier.Flush())
		ann := dial(t, s, nats.UserInfo("ann", "p ann"))
		for range 20 {
			m, err := ann.Request("ask", []byte("x"), wait)
			must(t, err)
			if string(m.Data) != "re: x" {
				t.Fatalf("got %q", m.Data)
			}
		}
		if _, err := ann.Request("nobody.here", nil, wait); !errors.Is(err, nats.ErrNoResponders) {
			t.Errorf("a request without responder gives %v", err)
		}
	}, "-c", usersFile(t))
}

// TestClientReconnectLogin restarts the server and expects every kind of client to come back.
func TestClientReconnectLogin(t *testing.T) {
	eachServer(t, func(t *testing.T, s *natsd.Server) {
		opts := func(o nats.Option) []nats.Option {
			return []nats.Option{o, nats.MaxReconnects(-1), nats.ReconnectWait(50 * time.Millisecond), nats.ReconnectJitter(0, 0)}
		}
		user, key := dial(t, s, opts(nats.UserInfo("ann", "p ann"))...), dial(t, s, opts(nkeyOption())...)
		sub, err := key.SubscribeSync("after")
		must(t, err)
		must(t, key.Flush())
		s.Kill()
		eventually(t, "the clients to notice", func() bool { return !user.IsConnected() && !key.IsConnected() })
		must(t, user.Publish("before", nil))
		must(t, s.Restart())
		eventually(t, "the clients to come back", func() bool { return user.IsConnected() && key.IsConnected() })
		must(t, key.Flush())
		must(t, user.Publish("after", []byte("hi")))
		m, err := sub.NextMsg(wait)
		must(t, err)
		if string(m.Data) != "hi" {
			t.Errorf("got %q", m.Data)
		}
	}, "-c", usersFile(t))
}

// TestClientLoginRefusedForGood expects a client to give up after two refusals in a row.
func TestClientLoginRefusedForGood(t *testing.T) {
	eachServer(t, func(t *testing.T, s *natsd.Server) {
		closed := make(chan error, 1)
		word := "p ann"
		nc := dial(t, s, nats.UserInfoHandler(func() (string, string) { return "ann", word }), nats.MaxReconnects(-1),
			nats.ReconnectWait(20*time.Millisecond), nats.ReconnectJitter(0, 0),
			nats.ClosedHandler(func(nc *nats.Conn) { closed <- nc.LastError() }))
		must(t, nc.Flush())
		s.Kill()
		eventually(t, "the client to notice", func() bool { return !nc.IsConnected() })
		word = "wrong"
		must(t, s.Restart())
		select {
		case err := <-closed:
			if !errors.Is(err, nats.ErrAuthorization) {
				t.Errorf("closed with %v", err)
			}
		case <-time.After(wait):
			t.Error("the client goes on")
		}
	}, "-c", usersFile(t))
}
