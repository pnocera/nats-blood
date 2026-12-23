package conformance

import (
	"flag"
	"fmt"
	"slices"
	"testing"

	"nats-blood/conformance/internal/natsd"
	"nats-blood/conformance/internal/wire"
)

var allOverTLS = flag.Bool("tls-all", false, "play every wire scenario over TLS, instead of one in four")

// TestWireTLS plays the scenarios of TestWire through TLS 1.3, cut into records without regard for
// the protocol. The servers get their certificate from the command line.
func TestWireTLS(t *testing.T) {
	pki := throwaway(t)
	share := 4
	if *allOverTLS {
		share = 1
	}
	count := map[wire.Cut]int{}
	for _, g := range groups() {
		var all []*wire.Scenario
		for i, sc := range g.all {
			if i%share == 0 {
				all = append(all, sc)
				_, cut := wire.Secure("", sc.Name)
				count[cut]++
			}
		}
		secure := *g
		secure.args = append(slices.Clone(g.args), "--tls", "--tlscert", pki.Cert("p256"), "--tlskey", pki.Key("p256"))
		for i := 0; i < len(all); i += shard {
			t.Run(fmt.Sprintf("%s %d", g.name, i/shard+1), func(t *testing.T) {
				t.Parallel()
				playAll(t, &secure, all[i:min(i+shard, len(all))], compareTLS)
			})
		}
	}
	t.Logf("scenarios for each way to cut: %v", count)
}

func compareTLS(t *testing.T, p *pair, sc *wire.Scenario) {
	compareOver(t, p, sc, true, func(s *natsd.Server) wire.Dial {
		dial, _ := wire.Secure(s.Addr(), sc.Name)
		return dial
	})
}
