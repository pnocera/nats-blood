# Conformance suite

Checks a NATS server binary from outside and compares it with the Go server.

    go test . -go PATH -blood PATH          # also NATS_GO and NATS_BLOOD
    go test . -go PATH                      # the Go server against itself
    go test . -tls-all -go PATH -blood PATH # every wire scenario over TLS too, instead of one in four
    go test . -run 'TestWire/unsub' -v -go PATH -blood PATH
    go test ./cmd/bench                     # the tables of the bench
    go run ./cmd/bench -server Go=PATH -server Blood=PATH -rounds 5 -time 700ms -markdown

The bench measures the servers one after the other in each round, and prints the median, the extremes
and the ratio to the first server. `-tls` encrypts the connections. `-config FILE` gives all servers a
configuration, without a port or a tls block, and `-user NAME:PASSWORD` the login that it asks for.
Progress goes to the standard error.

On Linux, `GOOS=linux go test -c -o FILE .` gives one binary to copy, its flags are then `-test.v` etc.
Waiting takes more time than work: with `-go` alone, `-parallel 16` brings the suite under a minute on 8 threads.

Give absolute paths. Servers are started with `-a 127.0.0.1 -p PORT` on ports 14230-14249
(`NATS_PORTS=first-last` for others) and end with the test process. A configuration that would listen
anywhere else than on loopback is not started: on Windows it opens a firewall dialog.

- `scenarios_test.go`: byte scripts played on both servers. The Go server is the oracle, nothing
  expected is written down. `-v` prints every transcript, a failure prints both side by side.
- `auth_test.go`, `permissions_test.go`, `limits_test.go`: more byte scripts, in groups. Each group
  has its own configuration file.
- `intended_test.go`: where the Blood server differs on purpose: scenarios with its exact answer,
  configuration files, command lines, and monitoring pages and fields, each with the reason. A reason that starts with
  "known limit" is one that nobody chose. They run and are
  checked like the others.
- `info_test.go`: the fields of INFO, and the first PING to a silent client.
- `config_test.go`: which files `-t` accepts, by comparison only. `TestConfigStart` starts the
  servers, since `-t` of the Go server refuses files that a start only warns about. `TestConfigRefused` lists what the Blood
  server refuses on purpose. `TestConfigErrorsHideSecrets` reads the messages of the Blood server.
- `monitor_test.go`: the monitoring pages of both servers after the same traffic, and a search for
  every credential in the answers and the log.
- `client_test.go`, `client_auth_test.go`: behaviour through nats.go, in clear text and over TLS.
- `tls_order_test.go`, `tls_info_test.go`: which bytes a server sends, in clear text or not, and when,
  for each way to start TLS and for clients that do it early, late, badly or not at all.
- `tls_wire_test.go`: the wire scenarios over TLS, cut into records without regard for the protocol.
  `-v` counts them.
- `tls_level_test.go`: suites, groups, names, records, endings, and kinds of certificates.
- `tls_config_test.go`: tls blocks and flags. `tls_client_test.go`: nats.go, and the monitoring pages.
- `internal/wire`: plays scripts and records replies. `internal/natsd`: starts and stops servers.
- `internal/tls13`: a TLS 1.3 client that lets a test choose each record. For tests only, it does not
  check certificates. `internal/pki`: makes certificates in a temporary folder.

What is normalised in transcripts: INFO (compared in `info_test.go`), PING from the server (random
timing), the order in which one message reaches several subscriptions of one connection (map order
in Go), and which member of a queue group gets a message.

Of a TLS alert, only its presence is compared, and whether it is encrypted. A server that closes with
bytes left to read resets the connection, and what it sent last may get lost, with both servers: such
cases are played again a few times.
