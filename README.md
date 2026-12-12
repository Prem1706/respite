# Respite

Respite is a key-value server written in Go. You can use `redis-cli` to store strings, increment counters, query sorted sets and subscribe to channels. It speaks RESP2 and RESP3 and implements a [subset of Redis commands](docs/commands.md).

## Does the leaderboard survive a restart?

Start a server from the repository root with Go 1.22 or later. Use a fresh file for this example.

```sh
go run ./cmd/respite -addr 127.0.0.1:6379 -aof demo.aof
```

In another terminal, add three scores and read the top two.

```console
$ redis-cli -p 6379 ZADD leaderboard 300 carol 100 alice 200 bob
(integer) 3
$ redis-cli -p 6379 ZREVRANGE leaderboard 0 1 WITHSCORES
1) "carol"
2) "300"
3) "bob"
4) "200"
```

Stop the server with Ctrl-C, restart it with the same file and repeat the range query. Carol and Bob should still lead the table.

Respite rebuilds the sorted set by replaying the append-only file. Order matters here. In an earlier version, two clients updating the same player’s score could leave the leaderboard showing a different result after restart. The store and log each had a lock, but a second write could slip between the update and the log entry.

[The replay notes](docs/aof-replay.md) walk through that sequence and a counter that could lose its expiry during recovery.

## Read from a follower

Stop the standalone server first. `make cluster` starts a leader, two read-only followers, Prometheus and Grafana. Docker Compose uses a separate data volume, so the leaderboard from the first example stays in `demo.aof`.

```sh
redis-cli -p 6379 SET greeting hello
redis-cli -p 6380 GET greeting
redis-cli -p 6379 INFO replication
```

The leader replies without waiting for followers. If the first read returns nil, repeat it after the follower catches up. After a brief disconnect, the follower can catch up from a 1 MiB [replication backlog](internal/server/replication.go). Once the missing writes have rolled out of that buffer, the leader pauses writes to build a snapshot.

Open [Grafana](http://localhost:3000) to see follower lag and command latency. Stop the cluster with `make cluster-down`.

![Grafana dashboard for the local cluster](docs/dashboard.jpg)

## Testing and limits

`make test` runs Go vet and the race-enabled tests. The [crash test](cmd/respite/crash_test.go) kills the server process and checks acknowledged increments after restart. The operating system stays up throughout.

Use a trusted local environment. There’s no authentication or automatic failover, and the server never compacts the log. Followers use Respite’s own snapshot format.

Large pipelined replies can fill the output buffer before the server flushes the log. A process crash in that window can lose an acknowledged write.

The [benchmark notes](bench/results.md) explain how the two servers shared a machine during the original runs.
