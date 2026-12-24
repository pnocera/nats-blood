![nats-blood, dripping with blood above a PING/PONG heartbeat](assets/banner.svg)

# nats-blood

A NATS server written in [Blood](https://github.com/anomalyco/blood). It speaks the client
protocol of nats-server 2.16: `INFO`, `CONNECT`, `PING`/`PONG`, `PUB`, `HPUB`, `SUB`, `UNSUB`,
wildcards, queue groups, headers and no-responders replies.

It also has JetStream on one server, TLS 1.3 for clients, nkeys, tokens, passwords, permissions by
subject, configuration files, limits and HTTP monitoring.

Not there yet: clusters and replicas, client certificates, accounts and JWT, bcrypt passwords. A
configuration file that asks for one of these is refused.

Do not rely on it to protect anything of value. Blood is a pre-release, and its authors describe its
cryptography and TLS as unaudited. Without TLS, passwords, tokens and messages cross the network in
clear text.

## Download

Pre-releases for Linux and Windows (x86-64) are on the
[releases page](https://github.com/pnocera/nats-blood/releases). Unpack the archive and start
`nats-blood`; there is nothing to install. Check the file first with
`sha256sum -c --ignore-missing SHA256SUMS`.

- The processor needs AVX2 (Intel Haswell, AMD Zen, or newer).
- Linux: glibc 2.34 or newer, as in Ubuntu 22.04, Debian 12 or RHEL 9. Alpine has none.
- Windows 10 or 11. The file is not signed, so Windows may warn before the first start.

Before publication the source passes its unit tests, and each file the conformance suite and a crash test on
its own system. `licenses/blood` in the archive holds the notices of the Blood library, which is part of the
binary. For another system, build it yourself as below.

## Run

    blood pkg fetch
    blood build nats.main --release -o nats-blood
    ./nats-blood -a 127.0.0.1 -p 4222

Build with Blood 0.0.22: `package.lock` is tied to that version of the compiler.

Without `authorization` in a file, `--user` or `--auth`, anyone who can reach the port can use the
server. `--help` lists the flags. On Windows, `BLOOD_CC` must name a `clang.exe`.

The log goes to stderr. If a program starts the server through a pipe, it must read that pipe: a full one
stops the server. `-l FILE` avoids this.

## Configure

The file has the format of nats-server. `-t` checks it without starting.

    ./nats-blood -c nats.conf -t

```
listen: 127.0.0.1:4222
http: 127.0.0.1:8222

authorization {
  users: [
    { nkey: UDXU4RCSJNZOIQHZNWXHXORDPRTGNJAHAHFRGZNEEJCPQTT2M7NLCNF4 }
    { user: sensor, password: $SENSOR_PASSWORD, permissions: {
        publish: "sensors.>"
        subscribe: { deny: ">" }
    } }
    { user: service, password: $SERVICE_PASSWORD, permissions: {
        subscribe: "requests.*"
        allow_responses: true
    } }
  ]
}
```

As in nats-server, an empty permission list allows everything: write `deny: ">"` to allow nothing.
The monitoring pages have no authentication, so keep `http` on a private address.

## Encrypt

    ./nats-blood -a 127.0.0.1 --tls --tlscert server.pem --tlskey server.key

Or in the file:

```
tls {
  cert_file: "server.pem"
  key_file: "server.key"
}
```

- Prefer a P-256 or Ed25519 certificate. An RSA 2048 key costs the server about 3 ms per connection, so
  many clients that connect at once can run into the timeout.
- `handshake_first: true` encrypts from the first byte. `auto`, or a delay such as `"300ms"`, also
  accepts clients that wait for `INFO` in clear text.
- `allow_non_tls: true`, outside the `tls` block, lets clients stay in clear text.
- Client certificates are not checked: `verify` and `--tlsverify` are refused.
- The monitoring pages stay in plain HTTP.

## Keep messages

    ./nats-blood -a 127.0.0.1 -js -sd /var/lib/nats

Or in the file:

```
jetstream {
  store_dir: "/var/lib/nats"
  max_file_store: 10GB
  max_memory_store: 256MB
}
```

Streams in files or in memory, pull and push consumers, acks and redelivery, key-value buckets and
object stores work with the usual clients.

- **Name a `store_dir`.** Without one the streams go to the temporary folder, as in nats-server, and
  can be gone after a reboot.
- **What a confirmation means.** It depends on `sync_interval`, as in nats-server:

  | | Default (2 minutes) | `sync_interval: always` |
  |---|---|---|
  | The server crashes or is killed | nothing confirmed is lost | nothing confirmed is lost |
  | Power loss, or the operating system crashes | **the latest confirmed messages can be lost** | nothing confirmed is lost, if the disk keeps its word |
  | Speed | limited by the processor | limited by the disk |

  By default a message is handed to the operating system before its confirmation, and forced to the disk
  soon after it. What can be lost is the end of a stream, up to about 64 MiB of it and 256 MiB of all
  streams together, never a hole in the middle; the log reports it. Use `always` for data that you cannot
  send again: each confirmation then waits for an `fsync`, which all messages that arrive together share. If
  it fails, none of them is confirmed, and the stream refuses messages until the next start.
- **What no server can promise.** `fsync` asks the disk to empty its cache, and the disk answers that it did.
  Some consumer drives and virtual disks answer too early. For data that matters use a drive with power loss
  protection. One server is also one copy: there is no replication yet. Power losses were simulated for the
  tests, not tried on real hardware.
- **Messages without a confirmation.** They are not guaranteed, so publish with `js.Publish`, or check the
  confirmations of `PublishAsync`. When one is missing, send the message again with the same `Nats-Msg-Id`:
  the server keeps it once. Delivery is at least once, so a consumer must cope with seeing a message twice.
- **The files are not those of nats-server.** They are in `nats-blood` below `store_dir`. Neither server
  reads the streams of the other. One server at a time can use a folder; a second one refuses to start.
- **Permissions.** Clients that consume must be allowed to publish to `$JS.ACK.>`. The subject of an
  ack holds more fields than in older servers, so narrower rules written for those may not match.
  As in nats-server, a client that may create consumers can have messages delivered to any subject, even
  one that it may not publish to: allow `$JS.API.CONSUMER.CREATE.>` and `$JS.API.CONSUMER.DURABLE.>` only
  to clients that you trust with that.
- **Damage on the disk.** The server logs it and starts anyway. A consumer that reaches a damaged
  message stops there and tries again; after a restart the message counts as lost and the consumer goes
  on. When the state of a consumer is damaged, it goes on from the last good record, so some messages can
  come again, and the stream removes none of its messages for having been consumed until the next start. If
  nothing can be read, it answers "not found" and cannot be created again until you stop the server and
  remove its `.json` and `.log`, named in the log. A damaged record of removals can bring back the messages
  that it named.

`tools/crash` kills a server again and again under load, and checks that nothing it confirmed is lost:

    cd tools
    go run ./crash -server /path/to/nats-blood

## Test

    blood test --timeout 60
    cd conformance
    go test ./... -go /path/to/nats-server -blood /path/to/nats-blood
    go run ./cmd/bench -server Blood=/path/to/nats-blood

Measured figures are in [PERFORMANCE.md](PERFORMANCE.md).

Give absolute paths. The conformance suite sends the same bytes to both servers and compares the
replies, then runs both through `nats.go`.

## Layout

| File | Role |
|---|---|
| `proto.blood` | verbs, arguments, subject rules |
| `sublist.blood` | subscriptions by subject: a trie and a cache of its answers |
| `broker.blood` | clients, routing, timers; no I/O, so tests call it directly |
| `auth.blood` | nkeys, secrets and permissions |
| `secure.blood` | certificate, and the state of an encrypted connection |
| `conf.blood` | syntax of configuration files |
| `options.blood` | meaning and checks of the settings |
| `js.blood`, `jsconf.blood` | settings of streams and consumers, and the JSON of the API |
| `jetstream.blood` | streams, the API, and the order of writing and confirming |
| `consumer.blood` | what one consumer delivers, waits for and sends again |
| `store.blood`, `msgindex.blood` | the messages of a stream, in files or in memory, and their index |
| `journal.blood` | the file with the state of a consumer |
| `monitor.blood` | the HTTP pages |
| `disk.blood` | the thread that makes, syncs and removes files, one job after the other |
| `net.blood` | sockets and the event loop, one thread |
| `main.blood` | flags, identity, logs |

## Differences from the Go server

- A client that sends `HMSG`, or an argument line starting with a line feed, is disconnected.
- Wrong field types in an `INFO` sent by a client are ignored.
- The pedantic error for a split `PUB` is sent once, not twice.
- `INFO` has no `api_lvl`, `git_commit` or `xkey`, and `client_ip` is missing for IPv6 clients.
- An `authorization` block that names no usable credential stops the server from starting. The Go
  server starts and lets everybody in.
- An nkey signature must be exact base64. The Go server ignores line breaks and stray bits in it.
- Settings that make no sense, such as a negative `max_payload` or a port above 65535, are refused.
- TLS is version 1.3 only, with X25519 or P-256. Clients built with Go 1.27 offer other key exchanges
  first and need one more round trip to connect.
- A TLS client that sends an IP address as server name is refused, as RFC 6066 forbids it. From its
  source, `nats.c` does so when the URL holds an address: give it a host name.
- `ca_file` and `--tlscacert` are ignored with a warning, even when the file is missing.
- Monitoring holds 128 connections at once, keeps no closed clients (`/connz?state=closed` is refused) and
  leaves out the fields of missing features. `/connz` lacks the client's port on Windows.
- `0.0.0.0` listens on IPv4 only.
- JetStream refuses by name what it does not have: replicas, mirrors, sources, placement, compression,
  subject transforms, republishing, TTL by message, counters, batches, schedules, priority groups, snapshot
  and restore, consumer reset, domains and encryption of the files.
- It sends no advisories, so a stream on `>` stores fewer messages.
- Without `max_file_store` there is no limit. The Go server takes three quarters of the free disk space.
- An unknown call below `$JS.API` is answered with 503 at once. The Go server leaves the client waiting.
- A pull request with `no_wait` that is held back by `max_ack_pending` waits; the Go server can end it early.
- One thread serves all clients, so a long operation holds them all up: listing 100,000 subjects of a stream
  can take 0.4 s. A second thread does most of the waiting for the disk. All clients still wait for a disk
  that hangs with `sync_interval: always`, or once 256 MiB wait to be forced to it.
- A pull request, an acknowledgement or an answer about flow control goes ahead of requests to the JetStream
  API that its client sent earlier, unless one of those concerns the same stream or may concern it. Answers to
  API requests and publish acknowledgements keep the order in which the client sent them.
- If the disk refuses to store a new stream or consumer, then refuses to remove its settings file as well, and
  the server is killed after that, the refused one is there at the next start. The log warns about it.
- Sequences end at 2^64 - 2, and then publishing is refused. The Go server starts again at 0.
- As in the Go server, a work-queue consumer whose filter gets a new subject does not receive the older
  messages of that subject, and they are removed at the next start.
- A client with more than 64 KiB of requests that wait for the disk is not read from until they are done. If it
  asked for answers and closes without reading them, requests that were still unread are lost. The Go server
  reads ahead further, and loses fewer.
- A restart loses less: a consumer keeps a start sequence ahead of the stream, and a NAK without a delay. The
  Go server forgets both.
- A consumer whose state file is missing is reported and not started. The Go server starts it again from the
  beginning.
- `strict: false` and a negative `sync_interval` are refused.
- `opt_start_time` of a consumer is shown in UTC, without the offset that the client wrote.
- `/jsz` lacks `compress_ok` and the counts of raft leaders.
- Making or deleting a stream or a consumer kept in files waits for the disk every time, one at a time. The Go
  server waits only with `sync_interval: always`.
- On Windows each wait costs time for every open connection (`WSAPoll`). Prefer Linux for thousands
  of clients.

## License

Apache 2.0, see [LICENSE](LICENSE). The behaviour follows
[nats-server](https://github.com/nats-io/nats-server), by the NATS Authors, under the same license: see
[NOTICE](NOTICE). This project is not affiliated with or endorsed by the NATS project.
