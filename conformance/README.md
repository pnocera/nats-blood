# Conformance suite

Checks a NATS server binary from outside and compares it with the Go server.

    go test ./... -go PATH -blood PATH      # also NATS_GO and NATS_BLOOD
    go test ./... -go PATH                  # the Go server against itself
    go test . -run 'TestWire/unsub' -v -go PATH -blood PATH
    go run ./cmd/bench -server PATH         # one server at a time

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
  configuration files, and monitoring pages and fields, each with the reason. They run and are
  checked like the others.
- `info_test.go`: the fields of INFO, and the first PING to a silent client.
- `config_test.go`: which files `-t` accepts, by comparison only. `TestConfigStart` starts the
  servers, since `-t` of the Go server refuses files that a start only warns about. `TestConfigRefused` lists what the Blood
  server refuses on purpose. `TestConfigErrorsHideSecrets` reads the messages of the Blood server.
- `monitor_test.go`: the monitoring pages of both servers after the same traffic, and a search for
  every credential in the answers and the log.
- `client_test.go`, `client_auth_test.go`: behaviour through nats.go.
- `internal/wire`: plays scripts and records replies. `internal/natsd`: starts and stops servers.

What is normalised in transcripts: INFO (compared in `info_test.go`), PING from the server (random
timing), the order in which one message reaches several subscriptions of one connection (map order
in Go), and which member of a queue group gets a message.
