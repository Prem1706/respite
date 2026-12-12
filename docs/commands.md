# Command reference

| Area | Commands |
|---|---|
| Strings | `GET` `SET` (with `NX` `XX` `EX` `PX` `EXAT` `PXAT` `KEEPTTL`) `MGET` `MSET` `DEL` `EXISTS` `TYPE` |
| Counters | `INCR` `DECR` `INCRBY` `DECRBY` (overflow-checked) |
| Sorted sets | `ZADD` (with `NX` `XX` `CH`) `ZINCRBY` `ZREM` `ZSCORE` `ZCARD` `ZRANK` `ZREVRANK` `ZRANGE` `ZREVRANGE` `ZRANGEBYSCORE` (with `LIMIT`) `ZCOUNT` |
| Hashes | `HSET` `HGET` `HDEL` `HGETALL` `HLEN` `HEXISTS` `HINCRBY` (overflow-checked) |
| Expiry | `EXPIRE` `PEXPIRE` `EXPIREAT` `PEXPIREAT` `TTL` `PTTL` `PERSIST` |
| Keyspace | `KEYS` (Redis glob patterns) `DBSIZE` `FLUSHALL` |
| Pub/sub | `SUBSCRIBE` `UNSUBSCRIBE` `PUBLISH` |
| Replication | `-replicaof host:port`, `PSYNC`, `INFO` replication section |
| Connection | `HELLO` (RESP2 / RESP3) `CLIENT ID` `CLIENT SETNAME` `CLIENT GETNAME` `CLIENT SETINFO` `PING` `ECHO` `QUIT` |
| Server | `INFO` `CONFIG GET`, Prometheus `/metrics` |
