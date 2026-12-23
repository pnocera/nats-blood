![nats-blood, dripping with blood above a PING/PONG heartbeat](assets/banner.svg)

# nats-blood

A core NATS server written in [Blood](https://github.com/anomalyco/blood). It speaks the client
protocol of nats-server 2.16: `INFO`, `CONNECT`, `PING`/`PONG`, `PUB`, `HPUB`, `SUB`, `UNSUB`,
wildcards, queue groups, headers and no-responders replies.

It also has TLS 1.3 for clients, nkeys, tokens, passwords, permissions by subject, configuration files,
limits and HTTP monitoring.

Not there yet: client certificates, accounts and JWT, bcrypt passwords, JetStream, clusters. A
configuration file that asks for one of these is refused.

Do not rely on it to protect anything of value. Blood is a pre-release, and its authors describe its
cryptography and TLS as unaudited. Without TLS, passwords, tokens and messages cross the network in
clear text.

## Run

    blood build nats.main --release -o nats-blood
    ./nats-blood -a 127.0.0.1 -p 4222

Without `authorization` in a file, `--user` or `--auth`, anyone who can reach the port can use the
server. `--help` lists the flags. On Windows, `BLOOD_CC` must name a `clang.exe`.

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

## Test

    blood test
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
| `monitor.blood` | the HTTP pages |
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
- On Windows each wait costs time for every open connection (`WSAPoll`). Prefer Linux for thousands
  of clients.

## License

Apache 2.0, see [LICENSE](LICENSE). The behaviour follows
[nats-server](https://github.com/nats-io/nats-server), by the NATS Authors, under the same license: see
[NOTICE](NOTICE). This project is not affiliated with or endorsed by the NATS project.
