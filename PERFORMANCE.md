# Performance

nats-blood compared with the Go server, updated at each step of the project.
Last update: 24 December 2026, step 4 (JetStream).

Each cell gives the median, then the minimum and maximum in parentheses. Above ×1 in the last column,
Blood is faster.

When the two ranges largely overlap, the difference is not significant. The clients run on the same
machine as the server and take most of the processor: these figures compare two servers under the same
load, they are not the maximum of either. The sections were measured one after the other, and the
speed of the machine changes meanwhile: compare the two servers within a table, not one table with another.

In short: Blood delivers more small messages (16 and 128 bytes) in every case, and answers more requests per second.
With 4 KiB messages the two servers are close, and Go is sometimes ahead.
With JetStream, Blood is ahead with small messages and when consuming, and Go stores 4 KiB messages faster:
about 2.5 times as fast in a file when the publisher does not wait.

## Clear text

### Throughput

Thousands of messages delivered per second, or published for "publish only".

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish only | 16 B | 5,017 (4,643–5,672) | 8,343 (7,489–9,217) | ×1.66 |
| Publish only | 128 B | 3,916 (3,694–4,627) | 5,826 (5,435–6,409) | ×1.49 |
| Publish only | 4 KiB | 392 (367–471) | 353 (313–510) | ×0.90 |
| 1:1 | 16 B | 1,588 (1,509–1,856) | 2,839 (2,641–3,147) | ×1.79 |
| 1:1 | 128 B | 1,287 (1,148–1,372) | 2,118 (2,079–2,288) | ×1.65 |
| 1:1 | 4 KiB | 226 (176–238) | 216 (195–241) | ×0.96 |
| 1:8 | 16 B | 3,181 (2,790–3,534) | 6,130 (4,576–6,730) | ×1.93 |
| 1:8 | 128 B | 2,156 (1,962–2,215) | 4,379 (4,099–5,231) | ×2.03 |
| 1:8 | 4 KiB | 452 (425–501) | 434 (369–472) | ×0.96 |
| 4:4 | 16 B | 3,371 (3,064–3,470) | 5,003 (3,559–5,059) | ×1.48 |
| 4:4 | 128 B | 2,296 (1,989–2,376) | 3,699 (3,281–3,867) | ×1.61 |
| 4:4 | 4 KiB | 320 (290–354) | 351 (308–378) | ×1.10 |

### Request/reply

Requests per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 caller | 16 B | 2,537 (2,393–2,632) | 2,974 (2,728–3,823) | ×1.17 |
| 1 caller | 128 B | 2,656 (1,538–2,686) | 3,725 (3,511–3,982) | ×1.40 |
| 1 caller | 4 KiB | 2,562 (2,426–2,601) | 3,293 (2,704–3,350) | ×1.29 |
| 16 callers | 16 B | 22,792 (19,063–24,023) | 34,089 (27,109–36,743) | ×1.50 |
| 16 callers | 128 B | 21,586 (20,909–25,118) | 35,853 (30,447–37,311) | ×1.66 |
| 16 callers | 4 KiB | 19,474 (13,346–22,509) | 27,534 (18,650–29,563) | ×1.41 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 caller | 16 B | 368 | 273 | 619 | 1,315 | 2,795 | 3,294 |
| 1 caller | 128 B | 366 | 270 | 528 | 395 | 1,220 | 786 |
| 1 caller | 4 KiB | 375 | 298 | 542 | 460 | 796 | 2,009 |
| 16 callers | 16 B | 646 | 434 | 1,628 | 1,083 | 5,290 | 2,481 |
| 16 callers | 128 B | 668 | 400 | 1,689 | 1,015 | 3,992 | 3,862 |
| 16 callers | 4 KiB | 740 | 526 | 1,968 | 1,466 | 3,721 | 3,258 |

## TLS 1.3

Every client is encrypted, with a P-256 certificate. The ranges are wider than in clear text.

### Throughput

Thousands of messages delivered per second, or published for "publish only".

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish only | 16 B | 3,832 (3,700–4,724) | 6,672 (5,703–6,752) | ×1.74 |
| Publish only | 128 B | 2,509 (2,095–2,571) | 3,114 (2,766–3,207) | ×1.24 |
| Publish only | 4 KiB | 140 (137–173) | 155 (152–172) | ×1.11 |
| 1:1 | 16 B | 1,532 (1,475–1,538) | 2,694 (2,658–2,800) | ×1.76 |
| 1:1 | 128 B | 439 (409–459) | 1,798 (1,620–1,844) | ×4.09 |
| 1:1 | 4 KiB | 89 (85–91) | 132 (129–136) | ×1.49 |
| 1:8 | 16 B | 3,102 (2,730–3,238) | 5,664 (5,598–5,920) | ×1.83 |
| 1:8 | 128 B | 1,285 (1,157–1,358) | 3,637 (3,411–3,669) | ×2.83 |
| 1:8 | 4 KiB | 261 (229–266) | 242 (220–248) | ×0.93 |
| 4:4 | 16 B | 2,898 (2,279–2,945) | 4,981 (4,617–5,040) | ×1.72 |
| 4:4 | 128 B | 1,258 (978–1,305) | 3,222 (2,935–3,283) | ×2.56 |
| 4:4 | 4 KiB | 235 (217–246) | 218 (212–228) | ×0.93 |

### Request/reply

Requests per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 caller | 16 B | 2,612 (2,477–2,626) | 3,619 (3,579–3,684) | ×1.39 |
| 1 caller | 128 B | 2,631 (2,544–2,637) | 3,628 (3,476–3,679) | ×1.38 |
| 1 caller | 4 KiB | 2,503 (2,494–2,546) | 3,331 (3,313–3,753) | ×1.33 |
| 16 callers | 16 B | 21,999 (16,961–23,163) | 33,983 (33,201–36,305) | ×1.54 |
| 16 callers | 128 B | 18,377 (16,126–25,051) | 27,632 (23,233–36,203) | ×1.50 |
| 16 callers | 4 KiB | 14,883 (11,892–16,991) | 24,502 (17,464–24,553) | ×1.65 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 caller | 16 B | 371 | 277 | 514 | 378 | 1,112 | 775 |
| 1 caller | 128 B | 371 | 277 | 526 | 400 | 709 | 717 |
| 1 caller | 4 KiB | 386 | 292 | 561 | 430 | 884 | 761 |
| 16 callers | 16 B | 640 | 425 | 1,742 | 985 | 4,217 | 2,026 |
| 16 callers | 128 B | 771 | 515 | 2,097 | 1,529 | 4,333 | 3,439 |
| 16 callers | 4 KiB | 941 | 577 | 2,788 | 1,632 | 6,201 | 2,777 |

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
| 1:1 | 16 B | 1,654 (1,395–1,783) | 3,191 (2,847–3,372) | ×1.93 |
| 1:1 | 128 B | 1,414 (1,182–1,467) | 2,322 (2,107–2,434) | ×1.64 |
| 1:1 | 4 KiB | 244 (224–265) | 270 (247–277) | ×1.11 |
| 1:8 | 16 B | 3,042 (2,941–3,282) | 6,758 (5,869–7,004) | ×2.22 |
| 1:8 | 128 B | 2,290 (1,990–2,337) | 5,238 (3,983–5,527) | ×2.29 |
| 1:8 | 4 KiB | 514 (445–564) | 499 (455–519) | ×0.97 |

## JetStream

One stream, one server, clear text. Five rounds of 500 ms. The ranges are much wider than above: read the
ratios as an order of magnitude.

### Publishing and waiting for each acknowledgement

Messages per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 publisher, file | 16 B | 4,353 (2,984–4,852) | 6,788 (3,708–7,755) | ×1.56 |
| 1 publisher, file | 128 B | 4,613 (3,152–4,879) | 7,400 (3,678–7,528) | ×1.60 |
| 1 publisher, file | 4 KiB | 4,034 (2,840–4,627) | 6,210 (1,986–6,592) | ×1.54 |
| 16 publishers, file | 16 B | 40,363 (13,950–40,985) | 55,114 (16,760–58,924) | ×1.37 |
| 16 publishers, file | 128 B | 36,167 (12,391–40,214) | 52,733 (22,250–56,163) | ×1.46 |
| 16 publishers, file | 4 KiB | 29,887 (12,922–33,523) | 22,051 (4,039–27,262) | ×0.74 |
| 1 publisher, memory | 16 B | 4,905 (3,393–5,180) | 7,757 (3,419–8,397) | ×1.58 |
| 1 publisher, memory | 128 B | 5,052 (3,276–5,170) | 7,786 (3,797–8,276) | ×1.54 |
| 1 publisher, memory | 4 KiB | 4,318 (3,225–5,004) | 6,176 (3,127–7,375) | ×1.43 |
| 16 publishers, memory | 16 B | 39,910 (13,873–46,199) | 47,732 (23,632–62,966) | ×1.20 |
| 16 publishers, memory | 128 B | 31,676 (13,942–41,037) | 52,026 (22,212–56,796) | ×1.64 |
| 16 publishers, memory | 4 KiB | 22,471 (11,823–41,299) | 33,205 (18,286–36,878) | ×1.48 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 publisher, file | 16 B | 218 | 145 | 365 | 231 | 690 | 570 |
| 1 publisher, file | 128 B | 207 | 126 | 318 | 215 | 704 | 801 |
| 1 publisher, file | 4 KiB | 232 | 143 | 394 | 250 | 3,130 | 7,695 |
| 16 publishers, file | 16 B | 359 | 278 | 950 | 734 | 2,437 | 2,828 |
| 16 publishers, file | 128 B | 361 | 283 | 1,242 | 712 | 4,000 | 9,294 |
| 16 publishers, file | 4 KiB | 448 | 473 | 1,436 | 6,710 | 6,334 | 11,151 |
| 1 publisher, memory | 16 B | 197 | 121 | 303 | 216 | 495 | 2,192 |
| 1 publisher, memory | 128 B | 194 | 122 | 287 | 209 | 462 | 1,070 |
| 1 publisher, memory | 4 KiB | 222 | 135 | 345 | 325 | 546 | 1,866 |
| 16 publishers, memory | 16 B | 311 | 262 | 1,166 | 993 | 3,730 | 4,354 |
| 16 publishers, memory | 128 B | 339 | 268 | 1,743 | 903 | 5,800 | 5,894 |
| 16 publishers, memory | 4 KiB | 347 | 451 | 3,084 | 1,312 | 8,665 | 2,842 |

### Publishing without waiting

Thousands of messages stored and acknowledged per second. One publisher has up to 1,000 of them on the way.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish, file | 16 B | 190 (77–202) | 407 (112–465) | ×2.14 |
| Publish, file | 128 B | 191 (42–201) | 355 (70–390) | ×1.86 |
| Publish, file | 4 KiB | 97 (40–101) | 38 (6–43) | ×0.39 |
| Publish, memory | 16 B | 282 (107–306) | 331 (133–505) | ×1.17 |
| Publish, memory | 128 B | 213 (107–303) | 442 (132–488) | ×2.07 |
| Publish, memory | 4 KiB | 97 (48–124) | 75 (24–100) | ×0.77 |

### Consuming

Thousands of messages read per second by one pull consumer, from a stream filled before.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| No acks, file | 16 B | 567 (250–695) | 837 (410–965) | ×1.48 |
| No acks, file | 128 B | 394 (202–633) | 891 (530–950) | ×2.26 |
| No acks, file | 4 KiB | 180 (75–193) | 249 (212–268) | ×1.38 |
| Explicit acks, file | 16 B | 93 (59–101) | 438 (168–497) | ×4.72 |
| Explicit acks, file | 128 B | 93 (54–104) | 241 (153–450) | ×2.59 |
| Explicit acks, file | 4 KiB | 81 (44–113) | 132 (77–215) | ×1.62 |
| No acks, memory | 16 B | 574 (236–674) | 975 (416–1,056) | ×1.70 |
| No acks, memory | 128 B | 530 (245–657) | 915 (452–1,032) | ×1.73 |
| No acks, memory | 4 KiB | 106 (74–180) | 163 (101–248) | ×1.53 |
| Explicit acks, memory | 16 B | 101 (66–128) | 371 (160–516) | ×3.66 |
| Explicit acks, memory | 128 B | 99 (56–105) | 449 (150–529) | ×4.53 |
| Explicit acks, memory | 4 KiB | 103 (50–125) | 156 (61–227) | ×1.51 |

### Every message on the disk before its acknowledgement

`sync_interval: always`, three rounds of 500 ms. Blood writes the messages that arrive together to the disk
with one sync. In these figures the Go server gains nothing from messages that arrive together.

Messages per second, waiting for each acknowledgement:

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 publisher, file | 16 B | 337 (146–353) | 312 (141–352) | ×0.93 |
| 1 publisher, file | 128 B | 277 (155–385) | 336 (148–338) | ×1.21 |
| 1 publisher, file | 4 KiB | 335 (148–339) | 319 (146–321) | ×0.95 |
| 16 publishers, file | 16 B | 362 (163–379) | 2,136 (880–2,353) | ×5.90 |
| 16 publishers, file | 128 B | 360 (158–375) | 2,007 (897–2,208) | ×5.57 |
| 16 publishers, file | 4 KiB | 286 (144–357) | 1,489 (826–1,525) | ×5.21 |

Thousands of messages per second, without waiting:

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish, file | 16 B | < 1 | 126 (123–127) | ×340.85 |
| Publish, file | 128 B | < 1 | 92 (91–97) | ×259.82 |
| Publish, file | 4 KiB | < 1 | 5 (5–5) | ×13.26 |

### Lateness

How late the latest delivery was (redeliveries, delays, expiries) while other clients kept the server busy,
in milliseconds. Worst of three runs. Go is more punctual.

| System | Go, file | Go, memory | Blood, file | Blood, memory |
|---|---|---|---|---|
| Windows | 6 | 7 | 78 | 61 |
| Linux | 5 | 9 | 132 | 144 |

## History

The same case at each step: 1:1, 128 bytes, Linux, clear text, thousands of messages per second. The load of
the machine changes from one time to the next: only the ratio to Go can be compared, and even that one moves.

| Step | Go | Blood | Blood / Go |
|---|---|---|---|
| 1. Core | 600 | 905 | ×1.51 |
| 2. Authentication, configuration, monitoring | 841 | 1,772 | ×2.11 |
| 3. TLS | 728 | 1,097 | ×1.51 |
| 4. JetStream | 1,287 | 2,118 | ×1.65 |

The lower ratio of step 3 is noise: the builds of steps 2 and 3, compared directly in clear text over nine
alternating rounds on Windows, are within 1% of each other.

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
