# Performance

nats-blood compared with the Go server, updated at each step of the project.
Last update: 23 December 2026, step 3 (TLS).

Each cell gives the median, then the minimum and maximum in parentheses. Above ×1 in the last column,
Blood is faster.

When the two ranges largely overlap, the difference is not significant. The clients run on the same
machine as the server and take most of the processor: these figures compare two servers under the same
load, they are not the maximum of either. The three sections were measured one after the other, and the
speed of the machine changes meanwhile: compare the two servers within a table, not one table with another.

In short: Blood delivers more small messages (16 and 128 bytes) in every case, and answers more requests per second.
With 4 KiB messages the two servers are close, and Go is sometimes ahead.

## Clear text

### Throughput

Thousands of messages delivered per second, or published for "publish only".

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish only | 16 B | 1,786 (1,380–3,271) | 4,848 (3,366–5,243) | ×2.71 |
| Publish only | 128 B | 1,629 (1,594–2,555) | 3,698 (3,115–3,775) | ×2.27 |
| Publish only | 4 KiB | 345 (309–352) | 339 (315–353) | ×0.98 |
| 1:1 | 16 B | 891 (833–1,117) | 1,470 (1,111–2,028) | ×1.65 |
| 1:1 | 128 B | 728 (541–998) | 1,097 (875–1,311) | ×1.51 |
| 1:1 | 4 KiB | 120 (96–181) | 97 (92–164) | ×0.81 |
| 1:8 | 16 B | 2,018 (1,381–2,734) | 3,117 (2,689–5,473) | ×1.55 |
| 1:8 | 128 B | 1,329 (1,143–1,771) | 3,664 (1,715–4,273) | ×2.76 |
| 1:8 | 4 KiB | 304 (118–324) | 311 (225–363) | ×1.02 |
| 4:4 | 16 B | 2,297 (1,918–2,467) | 3,001 (2,572–3,384) | ×1.31 |
| 4:4 | 128 B | 1,508 (1,420–1,567) | 2,227 (1,832–2,998) | ×1.48 |
| 4:4 | 4 KiB | 203 (188–244) | 250 (137–309) | ×1.23 |

### Request/reply

Requests per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 caller | 16 B | 2,173 (1,584–2,247) | 3,147 (2,347–3,370) | ×1.45 |
| 1 caller | 128 B | 2,133 (1,439–2,373) | 2,891 (2,254–3,443) | ×1.36 |
| 1 caller | 4 KiB | 1,740 (1,219–2,148) | 2,787 (2,072–3,100) | ×1.60 |
| 16 callers | 16 B | 16,274 (13,708–20,046) | 29,977 (22,549–33,049) | ×1.84 |
| 16 callers | 128 B | 17,653 (11,907–18,157) | 26,030 (15,956–29,782) | ×1.47 |
| 16 callers | 4 KiB | 13,850 (8,855–15,318) | 16,341 (10,995–23,237) | ×1.18 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 caller | 16 B | 436 | 298 | 1,049 | 926 | 3,647 | 3,509 |
| 1 caller | 128 B | 438 | 286 | 2,805 | 1,326 | 6,015 | 5,408 |
| 1 caller | 4 KiB | 495 | 313 | 1,963 | 1,136 | 6,277 | 2,372 |
| 16 callers | 16 B | 796 | 456 | 3,143 | 1,673 | 9,561 | 4,947 |
| 16 callers | 128 B | 766 | 547 | 3,481 | 2,765 | 7,523 | 6,576 |
| 16 callers | 4 KiB | 924 | 654 | 4,280 | 5,631 | 18,143 | 20,409 |

## TLS 1.3

Every client is encrypted, with a P-256 certificate. The ranges are wider than in clear text.

### Throughput

Thousands of messages delivered per second, or published for "publish only".

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| Publish only | 16 B | 3,308 (1,256–3,679) | 5,350 (1,684–6,591) | ×1.62 |
| Publish only | 128 B | 1,886 (809–2,387) | 2,414 (1,208–2,997) | ×1.28 |
| Publish only | 4 KiB | 147 (86–172) | 143 (90–146) | ×0.97 |
| 1:1 | 16 B | 1,058 (598–1,328) | 1,663 (1,140–2,446) | ×1.57 |
| 1:1 | 128 B | 389 (222–415) | 1,313 (561–1,580) | ×3.37 |
| 1:1 | 4 KiB | 75 (53–83) | 98 (45–134) | ×1.31 |
| 1:8 | 16 B | 2,374 (1,371–2,573) | 4,539 (2,494–4,918) | ×1.91 |
| 1:8 | 128 B | 1,093 (701–1,239) | 2,812 (1,601–3,622) | ×2.57 |
| 1:8 | 4 KiB | 167 (114–244) | 158 (81–237) | ×0.95 |
| 4:4 | 16 B | 1,519 (1,284–2,606) | 2,494 (1,699–4,214) | ×1.64 |
| 4:4 | 128 B | 675 (525–1,081) | 1,407 (997–2,758) | ×2.08 |
| 4:4 | 4 KiB | 86 (84–224) | 112 (101–199) | ×1.31 |

### Request/reply

Requests per second.

| Case | Payload | Go | Blood | Blood / Go |
|---|---|---|---|---|
| 1 caller | 16 B | 2,137 (1,601–2,603) | 3,120 (1,851–3,958) | ×1.46 |
| 1 caller | 128 B | 2,007 (1,504–2,716) | 3,080 (1,820–4,110) | ×1.53 |
| 1 caller | 4 KiB | 1,787 (1,510–2,537) | 2,985 (1,501–3,413) | ×1.67 |
| 16 callers | 16 B | 15,458 (7,739–26,165) | 21,551 (12,942–37,964) | ×1.39 |
| 16 callers | 128 B | 14,316 (8,763–17,291) | 21,747 (12,671–33,626) | ×1.52 |
| 16 callers | 4 KiB | 10,488 (5,303–12,183) | 17,163 (6,550–22,162) | ×1.64 |

Latency in microseconds, median of the five rounds. The maximum depends on a single message per round and
varies a lot.

| Case | Payload | p50 Go | p50 Blood | p99 Go | p99 Blood | max Go | max Blood |
|---|---|---|---|---|---|---|---|
| 1 caller | 16 B | 389 | 298 | 3,230 | 2,777 | 17,136 | 13,086 |
| 1 caller | 128 B | 469 | 300 | 3,354 | 1,442 | 9,758 | 9,591 |
| 1 caller | 4 KiB | 512 | 312 | 1,466 | 1,738 | 8,229 | 9,466 |
| 16 callers | 16 B | 640 | 444 | 3,243 | 4,075 | 8,989 | 8,753 |
| 16 callers | 128 B | 859 | 550 | 3,024 | 2,739 | 9,432 | 7,063 |
| 16 callers | 4 KiB | 1,218 | 724 | 5,825 | 2,750 | 11,176 | 10,864 |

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
| 1:1 | 16 B | 1,468 (1,236–1,771) | 2,949 (2,568–3,543) | ×2.01 |
| 1:1 | 128 B | 1,318 (948–1,555) | 2,194 (1,839–2,441) | ×1.66 |
| 1:1 | 4 KiB | 251 (174–273) | 244 (177–271) | ×0.97 |
| 1:8 | 16 B | 3,307 (2,922–3,431) | 6,997 (5,620–7,670) | ×2.12 |
| 1:8 | 128 B | 2,090 (1,864–2,383) | 5,543 (3,970–5,857) | ×2.65 |
| 1:8 | 4 KiB | 484 (376–576) | 532 (457–559) | ×1.10 |

## History

The same case at each step: 1:1, 128 bytes, Linux, clear text, thousands of messages per second. The load of
the machine changes from one time to the next: only the ratio to Go can be compared, and even that one moves.

| Step | Go | Blood | Blood / Go |
|---|---|---|---|
| 1. Core | 600 | 905 | ×1.51 |
| 2. Authentication, configuration, monitoring | 841 | 1,772 | ×2.11 |
| 3. TLS | 728 | 1,097 | ×1.51 |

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

Add `-tls` for encryption, or `-config FILE -user NAME:PASSWORD` for permissions.
