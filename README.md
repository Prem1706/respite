# Respite

Respite is a key-value server written in Go. It speaks RESP2 and RESP3 and supports a [subset of Redis commands](docs/commands.md). You can try it with `redis-cli`.

## Does the leaderboard survive a restart?

You’ll need Go 1.22 or later and `redis-cli`. From the repository root, start Respite with a fresh append-only file (AOF).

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

Stop Respite with Ctrl-C, then run the same server command again. Repeat the `ZREVRANGE` query without running `ZADD`. You should see Carol and Bob with the same scores.

Respite rebuilds the leaderboard by replaying the log in order. An early bug showed why that order matters. Two clients could run `SET k a` and then `SET k b`, but the server could log the writes in reverse order. A client reading `k` would see `b` before a restart and `a` afterwards.

The [replay notes](docs/aof-replay.md) show how that happened despite both the store and the log having locks, and how the regression test catches it.

## Read from a follower

Stop the standalone server first. With Docker Compose installed, run `make cluster`. This starts a leader, two read-only followers, Prometheus and Grafana. Docker Compose uses a separate data volume, so the leaderboard from the first example stays in `demo.aof`.

```sh
redis-cli -p 6379 SET greeting hello
redis-cli -p 6380 GET greeting
redis-cli -p 6379 INFO replication
```

The leader replies without waiting for followers. If the first read returns nil, repeat it after the follower catches up. After a brief disconnect, the follower can catch up from a 1 MiB [replication backlog](internal/server/replication.go). Once the missing writes have rolled out of that buffer, the leader pauses writes to build a snapshot.

Open [Grafana](http://localhost:3000) to see follower lag and command latency. Stop the cluster with `make cluster-down`.

![Grafana dashboard for the local cluster](docs/dashboard.jpg)

## Testing and limits

`make test` runs Go vet and the race-enabled tests. The [crash test](cmd/respite/crash_test.go) kills the server process and checks acknowledged increments after restart. The operating system stays up, so this test can’t tell you what survives a power cut.

Use a trusted local environment. There’s no authentication or automatic failover, and the server never compacts the log. Followers use Respite’s own snapshot format.

Large pipelined replies can fill the output buffer before the server flushes the log. A process crash in that window can lose an acknowledged write.

The [benchmark notes](bench/results.md) explain how the two servers shared a machine during the original runs.
