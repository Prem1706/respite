# Original benchmark runs

`make bench` runs Redis and Respite at the same time on one machine. Both servers and both load generators compete for CPU time, so these figures describe that particular run. They cannot isolate the effect of Respite’s locking strategy.

The tables show throughput and latency at pipeline depths 1 and 16. The second run enables the append-only file on both servers with background syncing.

Requests: 500000, clients: 50, AOF: 0, CPU: Apple M2

| Command | Pipeline | Redis ops/s | Respite ops/s | Respite vs Redis | Redis p50 / p99 ms | Respite p50 / p99 ms |
|---|---|---|---|---|---|---|
| SET | 1 | 109051 | 119932 | 110% | 0.263 / 0.791 | 0.223 / 0.471 |
| GET | 1 | 115580 | 122729 | 106% | 0.247 / 0.783 | 0.223 / 0.423 |
| INCR | 1 | 125722 | 123304 | 98% | 0.207 / 0.791 | 0.215 / 0.471 |
| SET | 16 | 912408 | 837520 | 92% | 0.719 / 1.399 | 0.735 / 3.223 |
| GET | 16 | 1048218 | 1497006 | 143% | 0.551 / 1.423 | 0.287 / 0.647 |
| INCR | 16 | 1184834 | 786163 | 66% | 0.535 / 1.247 | 0.727 / 4.175 |

Requests: 500000, clients: 50, AOF: 1, CPU: Apple M2

| Command | Pipeline | Redis ops/s | Respite ops/s | Respite vs Redis | Redis p50 / p99 ms | Respite p50 / p99 ms |
|---|---|---|---|---|---|---|
| SET | 1 | 117924 | 75323 | 64% | 0.239 / 0.799 | 0.679 / 1.903 |
| GET | 1 | 114573 | 123243 | 108% | 0.247 / 0.719 | 0.215 / 0.495 |
| INCR | 1 | 111656 | 91911 | 82% | 0.239 / 0.959 | 0.599 / 1.759 |
| SET | 16 | 715307 | 627352 | 88% | 0.999 / 1.783 | 0.871 / 5.839 |
| GET | 16 | 1103752 | 1628664 | 148% | 0.527 / 1.479 | 0.263 / 0.687 |
| INCR | 16 | 796178 | 578034 | 73% | 0.839 / 1.815 | 0.959 / 7.103 |
