# What survives a restart?

The append-only file stores commands. Recovery depends on the order those commands appear in and the clock used to interpret them.

## Two clients overwrite the same key

Before [the ordering fix](https://github.com/Prem1706/respite/commit/1e56b627551a04a84f731e61d67478453d187e6b), the store and log each had a mutex. This sequence was still possible.

| Step | Client A | Client B | Live value | Log so far |
|---|---|---|---|---|
| 1 | Set k to a | | a | empty |
| 2 | | Set k to b | b | empty |
| 3 | | Append B’s command | b | SET k b |
| 4 | Append A’s command | | b | SET k b, SET k a |

Restarting changes the value from b to a. A race detector can miss this because both data structures are individually protected.

The [dispatcher](../internal/server/commands.go) now holds `writeMu` across the change and its log append. Other writers have to wait for both operations. That also puts log encoding on the write path.

In [TestAOFOrderMatchesConcurrentWrites](../internal/server/server_test.go), 20 clients overwrite the same 50 keys. A hook delays logging to make interleaving more likely. The test records the winning values before restart and compares them with the recovered values.

## A counter outlives its expiry

Consider these two commands, both originally executed before Unix time 1000 ms.

```text
SET k 5 PXAT 1000
INCR k
```

The counter was 6 when it expired. If recovery runs after the deadline and checks the current clock between commands, it treats the key as missing. INCR then creates a permanent counter with value 1.

During replay, the [store](../internal/store/store.go) applies both commands without expiring the key between them. Reads hide the expired value. When the active leader removes an expired entry it logs a DEL, so followers and future restarts can apply that decision in order.

[TestAOFReplayDoesNotResurrectExpiredKeys](../internal/server/server_test.go) advances a fake clock past the deadline, restarts, then increments the missing key and restarts again. The second restart checks that the new counter really does persist.

## Run both cases

```sh
go test ./internal/server -run 'TestAOFOrderMatchesConcurrentWrites|TestAOFReplayDoesNotResurrectExpiredKeys'
```
