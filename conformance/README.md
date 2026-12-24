# Conformance suite

Checks a NATS server binary from outside and compares it with the Go server.

    go test . -go PATH -blood PATH          # also NATS_GO and NATS_BLOOD
    go test . -go PATH                      # the Go server against itself
    go test . -tls-all -go PATH -blood PATH # every wire scenario over TLS too, instead of one in four
    go test . -js-all -go PATH -blood PATH  # every JetStream scenario, with file and memory storage, and the long cases
    go test . -with-js -go PATH -blood PATH # everything else with JetStream switched on
    go test . -run 'TestWire/unsub' -v -go PATH -blood PATH
    go test ./cmd/bench                     # the tables of the bench
    go test ./internal/natsd                # the search for free ports
    go run ./cmd/bench -server Go=PATH -server Blood=PATH -rounds 5 -time 700ms -markdown

The bench measures the servers one after the other in each round, and prints the median, the extremes
and the ratio to the first server. `-tls` encrypts the connections. `-config FILE` gives all servers a
configuration, without a port or a tls block, and `-user NAME:PASSWORD` the login that it asks for.
Progress goes to the standard error. `-js` measures JetStream instead (publishing, with and without
waiting, and consuming), and `-sync-always` with every message on the disk before its acknowledgement.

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
- `last_words_test.go`: refused clients that go on sending. They must hear the last `-ERR` of the Blood
  server, on Windows too.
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

- `js_api_test.go`: the JetStream API, answers compared field by field: streams, consumers, account.
- `js_publish_test.go`, `js_deliver_test.go`: publishing, pull and push, acknowledgements, retention.
- `js_restart_test.go`: the same requests before and after a clean restart. `js_crash_test.go`: servers
  killed while clients publish and acknowledge. What was confirmed must be there. The Go server may
  lose acknowledgements of consumers, which is only logged.
- `js_extreme_test.go`: every number of a client at the ends of its range. The server must live on after
  a publish, a delete and a restart. The default run takes one value of each.
- `js_stop_test.go`: servers with streams and clients are asked to stop, idle and while clients publish:
  SIGINT and SIGTERM on Linux, Ctrl+Break on Windows. They must end with the exit status 0 and keep what
  they confirmed. Everywhere else too, a server that ends unasked, or not cleanly after a request to stop,
  fails the run: `internal/natsd` keeps a list, printed at the end.
- `js_times_test.go`: nothing early, nothing missing, nothing twice, on a server kept busy by others,
  over the same connection or over their own. Each server is measured with the clock it counts with:
  by a finer one, the Go server is up to a tick early on Windows.
  `-v` prints how late the latest message was. A delivery scenario that may differ only by lateness
  is played again alone, and fails if it differs again.
- `js_held_windows_test.go`: a purge while another program holds the files of the stream.
- `held_test.go`: clients that send faster than their requests can be done: what they sent before they
  close is done, and they do not count as stale. In clear text and over TLS.
- `js_client_test.go`: nats.go with JetStream, key value and object stores. What is out of scope must give an error at once.
- `js_config_test.go`: jetstream blocks, flags, and the pages `/jsz` and `/healthz`.
- `js_intended_test.go`: where JetStream differs on purpose, see below.

## JetStream: accepted differences

Each is a narrow entry with its reason. The rest of the scenario is still compared, and a scenario
where only the Go server accepts a request goes on against a Go server that did not get it.

| Request | Blood server | Go server | Reason |
|---|---|---|---|
| Stream with `mirror`, `sources`, `placement`, `compression`, `subject_transform`, `republish`, message TTL, counters, atomic or fast batches, schedules or `persist_mode` | 500, 10052, `field "X" is not supported by this server` | accepts, or refuses for another reason | Out of scope, and refused by name instead of ignored |
| Consumer with priority groups, `direct`, `sourcing` or `ack_policy: flow_control` | 500, 10012, the same text | the same | the same |
| Stream snapshot and restore, consumer reset | 400, 10003, `bad request` | works, or gives a more precise error | Out of scope, refused before the body is read |
| Consumer unpin | 404, 10014 if there is no such consumer, else 10160 | reads the body first | Out of scope |
| Consumer that is not durable, with a name longer than 255 bytes | 400, 10102, `consumer name is too long, maximum allowed is 255` | 500, 10012, `error creating store for consumer` | Go checks the length only for a durable, then its file system refuses |
| Unknown subjects under `$JS.API` | 503, no responders | silence | The client learns it at once |
| `max_bytes` larger than the disk, without `max_file` | accepts | refuses | Without `max_file` there is no limit here, Go takes three quarters of the free space |
| `opt_start_time` with an offset | shown in UTC | shown as written | It is kept as an instant |
| `opt_start_time` after 2262-04-11 | shown as below, delivers nothing | delivers from the first message | The date is in the future, Go overflows |
| `pause_until`, `opt_start_time` before 1677-09-21 | shown as `0001-01-01T00:00:00Z`, which counts as none | shown as sent | Times are kept in nanoseconds, which begin there |
| `pause_until` after 2262-04-11 | shown as `2262-04-11T23:47:16.854775807Z` | shown as sent | Times are kept in nanoseconds since 1970, which end there |
| Pull with a heartbeat near the largest number | 400, `Bad Request - heartbeat value too large` | waits, then 408 | Go overflows when it compares it with the expiry |
| Purge up to sequence 2^63 - 1 or more in a file stream, or 2^64 - 1 in memory, then more messages | keeps the messages, and the consumer after a restart | loses them | Go overflows |
| Stream with `first_seq` 2^64 - 1 | 500, 10052, `first sequence is too large` | accepts, then goes on with sequence 0 | No message could follow |
| `first_seq` of 2^63 - 1 to 2^64 - 2 | finds and delivers the messages | does not find them | Go overflows |
| A message after sequence 2^64 - 2 | 503, 10077, `no sequence is left` | takes 2^64 - 1, then 0 | The numbers are used up |
| Direct get with `multi_last` and `up_to_seq` past the last message, file stream | finds the messages | 404 | Go finds them in memory only |
| `opt_start_seq` ahead of the stream, after a restart | keeps the consumer and its start | forgets the start and delivers what comes before it, or loses the consumer | The client asked for that start |
| `-NAK` without a delay, then a restart | delivers the message again after half a second | after the whole `ack_wait` | The NAK is written to disk |
| Pull with `batch` -2^63 | one message, like every other negative batch | all messages, past `max_batch` | Go overflows |
| `push_bound` after a change of the deliver subject | true at once if somebody listens | true later | The server looks at once |
| `/jsz`, and `jetstream` in `/varz` | without `config.compress_ok`, `streams_leader`, `consumers_leader` | with them | They describe compression and a cluster |
| Advisories | none | on `$JS.EVENT.ADVISORY` | Out of scope |
| `key`, `cipher`, `domain`, `unique_tag`, `limits` in the jetstream block | refused by name | accepted | Out of scope |
| `sync_interval: "-1s"` | refused | accepted, then panics when the first file stream is created | It has no meaning |
| `strict: false` | refused | accepted | It asks to accept unknown fields, which this server never does |

What is normalised in transcripts: INFO (compared in `info_test.go`), PING from the server (random
timing), the order in which one message reaches several subscriptions of one connection (map order
in Go), and which member of a queue group gets a message.

Of a TLS alert, only its presence is compared, and whether it is encrypted.

A server that closes with bytes left to read resets the connection, and Windows then drops what the
client has not read yet, often the last `-ERR`. The Go server is asked again a few times. If it is never
heard, and nothing else is different, the case is accepted, on Windows only and only for the errors
listed in `last_words_test.go`. The end of a run counts these cases. The Blood server is asked once: it must
always be heard.
