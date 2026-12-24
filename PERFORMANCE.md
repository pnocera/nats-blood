# Performance

nats-blood compared with the Go server, updated at each step of the project.
Last update: 24 December 2026, step 5 (consolidation), with the binaries that GitHub built from this source.

Each cell gives the median, then the minimum and maximum in parentheses. Above ×1 in the last column,
Blood is faster.

When the two ranges largely overlap, the difference is not significant. The clients run on the same
machine as the server and take most of the processor: these figures compare two servers under the same
load, they are not the maximum of either. The sections were measured one after the other, and the
speed of the machine changes meanwhile: compare the two servers within a table, not one table with another.

In short: Blood delivers more small messages (16 and 128 bytes) in every case, and answers more requests per second.
With 4 KiB messages the two servers are close.
With JetStream, Blood stores small messages 1.6 to 2.6 times as fast when the publisher does not wait, and reads
them 1.4 to 5 times as fast. It stores 4 KiB messages at about the speed of Go.

## Clear text

### Throughput

Thousands of messages delivered per second, or published for "publish only".

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish only | 16 B | 3,920 (2,248–5,534) | 6,372 (4,919–8,782) | ×1.63 |
| Publish only | 128 B | 3,677 (2,536–3,798) | 4,807 (4,136–5,419) | ×1.31 |
| Publish only | 4 KiB | 381 (347–502) | 363 (311–451) | ×0.95 |
| 1:1 | 16 B | 1,411 (984–1,548) | 2,538 (1,496–2,947) | ×1.80 |
| 1:1 | 128 B | 1,105 (886–1,469) | 1,943 (1,488–2,175) | ×1.76 |
| 1:1 | 4 KiB | 197 (140–229) | 194 (168–230) | ×0.98 |
| 1:8 | 16 B | 3,010 (2,453–3,378) | 5,450 (4,417–6,927) | ×1.81 |
| 1:8 | 128 B | 2,293 (1,639–2,373) | 4,420 (3,264–5,296) | ×1.93 |
| 1:8 | 4 KiB | 377 (292–485) | 371 (299–469) | ×0.98 |
| 4:4 | 16 B | 2,217 (1,968–3,592) | 4,014 (2,935–5,062) | ×1.81 |
| 4:4 | 128 B | 2,292 (1,566–2,517) | 3,533 (2,312–3,888) | ×1.54 |
| 4:4 | 4 KiB | 270 (186–344) | 306 (216–356) | ×1.13 |

### Request/reply

Requests per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 caller | 16 B | 2,493 (1,903–2,702) | 3,504 (2,796–4,433) | ×1.41 |
| 1 caller | 128 B | 2,627 (1,975–2,788) | 3,566 (2,511–3,751) | ×1.36 |
| 1 caller | 4 KiB | 2,370 (2,044–2,709) | 3,518 (2,977–3,893) | ×1.48 |
| 16 callers | 16 B | 21,563 (15,460–25,878) | 33,322 (23,131–38,909) | ×1.55 |
| 16 callers | 128 B | 19,957 (13,436–26,834) | 31,159 (20,627–39,364) | ×1.56 |
| 16 callers | 4 KiB | 15,061 (9,635–21,629) | 24,663 (18,108–28,577) | ×1.64 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 caller | 16 B | 385 | 285 | 563 | 418 | 925 | 1,040 |
| 1 caller | 128 B | 369 | 276 | 525 | 449 | 747 | 1,320 |
| 1 caller | 4 KiB | 410 | 281 | 605 | 442 | 1,117 | 1,095 |
| 16 callers | 16 B | 664 | 440 | 1,881 | 1,187 | 4,926 | 3,446 |
| 16 callers | 128 B | 712 | 472 | 2,259 | 1,307 | 7,394 | 2,475 |
| 16 callers | 4 KiB | 820 | 566 | 4,339 | 1,871 | 16,084 | 6,895 |

## TLS 1.3

Every client is encrypted, with a P-256 certificate. The ranges are wider than in clear text.

### Throughput

Thousands of messages delivered per second, or published for "publish only".

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish only | 16 B | 4,494 (4,240–5,085) | 7,015 (6,372–7,322) | ×1.56 |
| Publish only | 128 B | 2,683 (2,419–2,892) | 3,225 (2,971–3,539) | ×1.20 |
| Publish only | 4 KiB | 136 (126–162) | 155 (153–177) | ×1.14 |
| 1:1 | 16 B | 1,446 (1,158–1,569) | 2,321 (2,041–2,589) | ×1.61 |
| 1:1 | 128 B | 444 (402–490) | 1,799 (1,524–1,928) | ×4.05 |
| 1:1 | 4 KiB | 88 (82–94) | 129 (85–147) | ×1.47 |
| 1:8 | 16 B | 2,772 (2,647–3,169) | 6,309 (3,295–6,528) | ×2.28 |
| 1:8 | 128 B | 1,366 (877–1,502) | 3,314 (2,428–4,088) | ×2.43 |
| 1:8 | 4 KiB | 212 (103–244) | 222 (192–261) | ×1.05 |
| 4:4 | 16 B | 2,743 (2,130–3,237) | 4,679 (3,984–5,417) | ×1.71 |
| 4:4 | 128 B | 1,193 (1,126–1,589) | 2,966 (2,227–3,354) | ×2.49 |
| 4:4 | 4 KiB | 207 (136–225) | 195 (186–242) | ×0.94 |

### Request/reply

Requests per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 caller | 16 B | 2,242 (2,035–2,619) | 3,497 (3,158–4,263) | ×1.56 |
| 1 caller | 128 B | 2,546 (2,480–2,743) | 3,695 (3,381–4,240) | ×1.45 |
| 1 caller | 4 KiB | 2,495 (2,213–2,551) | 3,553 (2,722–3,789) | ×1.42 |
| 16 callers | 16 B | 24,107 (17,775–25,279) | 33,009 (30,100–35,989) | ×1.37 |
| 16 callers | 128 B | 20,594 (17,569–24,922) | 33,413 (23,552–35,955) | ×1.62 |
| 16 callers | 4 KiB | 16,934 (9,225–17,886) | 22,980 (20,751–24,358) | ×1.36 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 caller | 16 B | 423 | 283 | 675 | 435 | 5,033 | 1,031 |
| 1 caller | 128 B | 376 | 268 | 550 | 426 | 755 | 947 |
| 1 caller | 4 KiB | 383 | 266 | 604 | 468 | 864 | 850 |
| 16 callers | 16 B | 599 | 433 | 1,426 | 1,104 | 2,628 | 2,497 |
| 16 callers | 128 B | 696 | 423 | 1,912 | 1,137 | 3,584 | 2,980 |
| 16 callers | 4 KiB | 841 | 604 | 2,144 | 1,686 | 3,643 | 2,942 |

### Connections

Time for a Go client to connect to a server on the same machine, in milliseconds: median of 300 connections
one after the other, then the 10th and 90th percentiles. Measured on Windows.

| Certificate | Go | Blood |
|---|---|---|
| P-256 | 4.3 (3.0–8.0) | 4.0 (3.0–6.5) |
| RSA 2048 | 8.0 (6.0–15.7) | 10.0 (8.0–15.0) |

With 1,000 connections at once on Linux, all succeed in about 0.2 s with a P-256 certificate. With RSA 2048,
306 to 576 of them succeed within the default timeout of 2 s, and the others are cut.

## With permissions

Clear text, one user with `deny: "secret.>"` for publishing and subscribing. Five rounds of 500 ms.
Thousands of messages delivered per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1:1 | 16 B | 1,659 (1,376–1,717) | 3,293 (2,573–3,382) | ×1.98 |
| 1:1 | 128 B | 1,374 (1,332–1,418) | 2,305 (1,906–2,407) | ×1.68 |
| 1:1 | 4 KiB | 251 (144–258) | 255 (220–259) | ×1.02 |
| 1:8 | 16 B | 3,284 (3,094–3,304) | 6,944 (6,494–6,993) | ×2.11 |
| 1:8 | 128 B | 2,223 (1,764–2,326) | 4,896 (4,472–5,334) | ×2.20 |
| 1:8 | 4 KiB | 494 (422–507) | 485 (453–506) | ×0.98 |

## JetStream

One stream, one server, clear text. Five rounds of 500 ms. The ranges are much wider than above: read the
ratios as an order of magnitude.

Both servers have their default `sync_interval` of 2 minutes here, so neither waits for the disk before a
confirmation. Blood forces the data to the disk soon after it, the Go server every 2 minutes.

### Publishing and waiting for each acknowledgement

Messages per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 publisher, file | 16 B | 4,781 (4,457–4,838) | 7,505 (6,578–7,527) | ×1.57 |
| 1 publisher, file | 128 B | 4,770 (4,489–4,790) | 7,486 (6,526–7,520) | ×1.57 |
| 1 publisher, file | 4 KiB | 4,371 (4,157–4,471) | 6,681 (6,115–6,719) | ×1.53 |
| 16 publishers, file | 16 B | 39,365 (33,962–40,333) | 55,586 (53,795–56,860) | ×1.41 |
| 16 publishers, file | 128 B | 38,461 (33,207–40,626) | 55,333 (51,279–55,705) | ×1.44 |
| 16 publishers, file | 4 KiB | 30,138 (26,300–32,327) | 32,521 (26,978–36,396) | ×1.08 |
| 1 publisher, memory | 16 B | 5,117 (4,944–5,188) | 7,958 (6,939–8,138) | ×1.56 |
| 1 publisher, memory | 128 B | 4,905 (4,864–5,075) | 8,310 (7,727–8,343) | ×1.69 |
| 1 publisher, memory | 4 KiB | 4,873 (4,785–4,988) | 7,126 (6,767–7,251) | ×1.46 |
| 16 publishers, memory | 16 B | 44,327 (23,281–45,891) | 57,790 (46,314–59,053) | ×1.30 |
| 16 publishers, memory | 128 B | 43,988 (43,766–45,381) | 58,336 (51,595–58,940) | ×1.33 |
| 16 publishers, memory | 4 KiB | 37,510 (36,723–40,353) | 39,577 (37,184–40,374) | ×1.06 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 publisher, file | 16 B | 203 | 127 | 297 | 220 | 544 | 488 |
| 1 publisher, file | 128 B | 203 | 127 | 311 | 219 | 470 | 438 |
| 1 publisher, file | 4 KiB | 217 | 142 | 340 | 241 | 3,579 | 644 |
| 16 publishers, file | 16 B | 368 | 280 | 944 | 677 | 2,546 | 2,057 |
| 16 publishers, file | 128 B | 376 | 281 | 1,052 | 677 | 3,287 | 3,025 |
| 16 publishers, file | 4 KiB | 481 | 466 | 1,216 | 1,047 | 5,007 | 2,698 |
| 1 publisher, memory | 16 B | 193 | 121 | 281 | 211 | 476 | 592 |
| 1 publisher, memory | 128 B | 194 | 117 | 294 | 193 | 482 | 431 |
| 1 publisher, memory | 4 KiB | 200 | 130 | 304 | 231 | 469 | 895 |
| 16 publishers, memory | 16 B | 325 | 264 | 956 | 709 | 3,948 | 2,604 |
| 16 publishers, memory | 128 B | 327 | 262 | 963 | 669 | 3,012 | 2,369 |
| 16 publishers, memory | 4 KiB | 381 | 393 | 1,145 | 864 | 2,686 | 2,361 |

### Publishing without waiting

Thousands of messages stored and acknowledged per second. One publisher has up to 1,000 of them on the way.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish, file | 16 B | 189 (186–200) | 485 (425–497) | ×2.56 |
| Publish, file | 128 B | 193 (191–198) | 470 (445–478) | ×2.44 |
| Publish, file | 4 KiB | 94 (93–101) | 88 (81–120) | ×0.94 |
| Publish, memory | 16 B | 301 (266–303) | 493 (462–497) | ×1.64 |
| Publish, memory | 128 B | 298 (286–304) | 484 (482–497) | ×1.62 |
| Publish, memory | 4 KiB | 120 (113–122) | 131 (107–138) | ×1.10 |

### Consuming

Thousands of messages read per second by one pull consumer, from a stream filled before.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| No acks, file | 16 B | 686 (564–700) | 980 (919–1,006) | ×1.43 |
| No acks, file | 128 B | 616 (525–640) | 922 (829–934) | ×1.50 |
| No acks, file | 4 KiB | 187 (176–194) | 245 (140–263) | ×1.31 |
| Explicit acks, file | 16 B | 107 (104–109) | 517 (479–527) | ×4.83 |
| Explicit acks, file | 128 B | 107 (105–108) | 499 (482–510) | ×4.66 |
| Explicit acks, file | 4 KiB | 107 (100–108) | 193 (152–207) | ×1.80 |
| No acks, memory | 16 B | 685 (655–706) | 1,026 (1,009–1,095) | ×1.50 |
| No acks, memory | 128 B | 658 (651–664) | 1,008 (974–1,053) | ×1.53 |
| No acks, memory | 4 KiB | 158 (141–166) | 249 (247–258) | ×1.57 |
| Explicit acks, memory | 16 B | 105 (100–108) | 533 (377–557) | ×5.06 |
| Explicit acks, memory | 128 B | 106 (97–109) | 480 (352–542) | ×4.52 |
| Explicit acks, memory | 4 KiB | 122 (107–124) | 206 (178–212) | ×1.69 |

### Every message on the disk before its acknowledgement

`sync_interval: always`, three rounds of 500 ms. Both servers call `fsync` before each confirmation. The Go
server does so for every message; Blood does it once for all the messages that arrived meanwhile, and
confirms them afterwards. It never waits for more messages to come. So one publisher that waits for each
confirmation gains nothing, several publishers gain without a change, and the last table is the best case:
one publisher with up to 1,000 messages on the way.

Messages per second, waiting for each acknowledgement:

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 publisher, file | 16 B | 349 (141–373) | 331 (149–334) | ×0.95 |
| 1 publisher, file | 128 B | 355 (147–379) | 329 (156–347) | ×0.93 |
| 1 publisher, file | 4 KiB | 344 (148–356) | 301 (149–320) | ×0.88 |
| 16 publishers, file | 16 B | 366 (158–376) | 2,155 (875–2,200) | ×5.89 |
| 16 publishers, file | 128 B | 361 (158–364) | 1,942 (858–2,078) | ×5.38 |
| 16 publishers, file | 4 KiB | 296 (153–345) | 1,378 (851–1,443) | ×4.66 |

Thousands of messages per second, without waiting:

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish, file | 16 B | < 1 | 126 (121–127) | ×339.47 |
| Publish, file | 128 B | < 1 | 96 (85–100) | ×252.32 |
| Publish, file | 4 KiB | < 1 | 5 (5–5) | ×13.18 |

### Lateness

How late the latest message was (first deliveries, delays, redeliveries) while other clients kept the server busy,
in milliseconds. Worst of three runs, each with the other work on the same connection and on others. Blood is more
punctual on Linux, Go on Windows.

| System | Go, file | Go, memory | Blood, file | Blood, memory |
|---|---|---|---|---|
| Windows | 6 | 5 | 28 | 23 |
| Linux | 12 | 14 | 4 | 4 |

In ten more runs on Windows the worst message of Blood came 46 ms late, from a stream in memory.

In step 4 Blood was up to 78 ms late on Windows and 144 ms on Linux: it waited for the disk each time another
client made a stream.

## History

The same case at each step: 1:1, 128 bytes, Linux, clear text, thousands of messages per second. The load of
the machine changes from one time to the next: only the ratio to Go can be compared, and even that one moves.

| Step | Go | Blood | Blood / Go |
|---|---|---|---|
| 1. Core | 600 | 905 | ×1.51 |
| 2. Authentication, configuration, monitoring | 841 | 1,772 | ×2.11 |
| 3. TLS | 728 | 1,097 | ×1.51 |
| 4. JetStream | 1,287 | 2,118 | ×1.65 |
| 5. Consolidation | 1,105 | 1,943 | ×1.76 |

The lower ratio of step 3 is noise: the builds of steps 2 and 3, compared directly in clear text over nine
alternating rounds on Windows, are within 1% of each other.

JetStream, one publisher that does not wait, in a file, thousands of messages per second:

| Step | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 4. JetStream | 128 B | 191 | 355 | ×1.86 |
| 5. Consolidation | 128 B | 193 | 470 | ×2.44 |
| 4. JetStream | 4 KiB | 97 | 38 | ×0.39 |
| 5. Consolidation | 4 KiB | 94 | 88 | ×0.94 |

## How to measure

- Machine: Intel Core i7-6700K, 8 threads, 32 GB; Linux 6.6 on WSL 2.
- Go server: nats-server, commit `a46044961`.
- Five rounds of 700 ms per case. Both servers run one after the other in each round, and the order changes
  from one round to the next.

```
cd conformance
go run ./cmd/bench -server Go=/path/to/nats-server -server Blood=/path/to/nats-blood -rounds 5 -time 700ms -markdown
```

Add `-tls` for encryption, `-config FILE -user NAME:PASSWORD` for permissions, `-js` for JetStream, and
`-js -sync-always` for JetStream with a sync before each acknowledgement.
