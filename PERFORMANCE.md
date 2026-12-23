# Performance

nats-blood compared with the Go server, updated at each step of the project.
Last update: 23 December 2026, step 2 (authentication, configuration, limits, monitoring).

Each cell gives the median, then the minimum and maximum in parentheses. Above ×1 in the last column,
Blood is faster.

When the two ranges largely overlap, the difference is not significant. The clients run on the same
machine as the server and take most of the processor: these figures compare two servers under the same
load, they are not the maximum of either.

## Step 2, Linux, clear text

### Throughput

Thousands of messages delivered per second, or published for "publish only".

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish only | 16 B | 3,749 (2,579–4,007) | 5,751 (5,344–6,438) | ×1.53 |
| Publish only | 128 B | 2,773 (1,630–3,203) | 3,887 (2,563–3,926) | ×1.40 |
| Publish only | 4 KiB | 379 (273–432) | 331 (286–361) | ×0.88 |
| 1:1 | 16 B | 1,095 (924–1,360) | 1,782 (1,285–2,493) | ×1.63 |
| 1:1 | 128 B | 841 (587–1,135) | 1,772 (1,142–2,072) | ×2.11 |
| 1:1 | 4 KiB | 181 (159–194) | 200 (136–215) | ×1.11 |
| 1:8 | 16 B | 2,459 (1,391–2,574) | 3,958 (2,893–4,616) | ×1.61 |
| 1:8 | 128 B | 1,331 (1,323–1,811) | 2,701 (2,200–3,468) | ×2.03 |
| 1:8 | 4 KiB | 347 (168–406) | 359 (209–406) | ×1.04 |
| 4:4 | 16 B | 2,568 (1,320–2,909) | 2,992 (2,122–4,126) | ×1.17 |
| 4:4 | 128 B | 1,679 (1,103–1,800) | 2,237 (1,802–2,883) | ×1.33 |
| 4:4 | 4 KiB | 232 (90–319) | 303 (243–340) | ×1.31 |

### Request/reply

Requests per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 caller | 16 B | 2,058 (1,728–2,409) | 3,113 (2,614–3,462) | ×1.51 |
| 1 caller | 128 B | 2,306 (1,442–2,481) | 3,109 (2,848–3,510) | ×1.35 |
| 1 caller | 4 KiB | 2,061 (1,388–2,504) | 3,066 (2,580–3,149) | ×1.49 |
| 16 callers | 16 B | 16,832 (13,604–23,743) | 25,475 (21,791–28,609) | ×1.51 |
| 16 callers | 128 B | 15,348 (12,120–22,986) | 28,775 (22,542–29,456) | ×1.87 |
| 16 callers | 4 KiB | 13,347 (11,492–18,802) | 20,957 (17,128–22,505) | ×1.57 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 caller | 16 B | 433 | 294 | 2,306 | 1,067 | 5,045 | 3,838 |
| 1 caller | 128 B | 411 | 300 | 663 | 1,041 | 2,752 | 2,598 |
| 1 caller | 4 KiB | 473 | 309 | 830 | 689 | 2,216 | 1,873 |
| 16 callers | 16 B | 803 | 502 | 3,236 | 2,910 | 9,921 | 13,203 |
| 16 callers | 128 B | 818 | 487 | 3,161 | 2,183 | 7,028 | 8,886 |
| 16 callers | 4 KiB | 924 | 647 | 4,363 | 2,649 | 10,405 | 6,207 |

## Step 2, Linux, with permissions

One user with `deny: "secret.>"` for publishing and subscribing. Only three rounds of 400 ms, so less
reliable. Thousands of messages delivered per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1:1 | 16 B | 824 (655–874) | 2,152 (890–2,382) | ×2.61 |
| 1:1 | 128 B | 763 (548–801) | 1,523 (763–1,664) | ×1.99 |
| 1:1 | 4 KiB | 99 (94–108) | 141 (107–206) | ×1.42 |
| 1:8 | 16 B | 2,114 (2,031–2,274) | 4,348 (2,574–4,872) | ×2.06 |
| 1:8 | 128 B | 1,467 (1,449–1,787) | 2,388 (2,374–3,620) | ×1.63 |
| 1:8 | 4 KiB | 284 (143–311) | 226 (202–344) | ×0.79 |

## TLS

To be measured once encryption is finished.

Separate trial, before the integration: decryption alone handles about 2.6 GB/s, and a connection costs the
server about 0.13 ms with a P-256 or Ed25519 key, 3 ms with an RSA 2048 key.

## History

The same case at each step: 1:1, 128 bytes, Linux, thousands of messages per second. The load of the
machine changes from one time to the next: only the ratio to Go can be compared.

| Step | Go | Blood | Blood / Go |
|---|---|---|---|
| 1. Core | 600 | 905 | ×1.51 |
| 2. Authentication, configuration, monitoring | 841 | 1,772 | ×2.11 |

## How to measure

- Machine: Intel Core i7-6700K, 8 threads, 32 GB; Linux 6.6 on WSL 2.
- Go server: nats-server, commit `a46044961`.
- Five rounds of 700 ms per case, both servers one after the other in each round, with no other heavy work
  on the machine.

```
cd conformance
go run ./cmd/bench -server /path/to/server -time 700ms
```
