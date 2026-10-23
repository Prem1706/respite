package server

import (
	"path/filepath"
	"testing"

	"github.com/Prem1706/respite/internal/aof"
)

func TestHashes(t *testing.T) {
	c := dial(t, start(t, Config{}))
	expect(t, c.do("HSET", "user", "name", "ada", "lang", "go"), "2")
	expect(t, c.do("HSET", "user", "name", "grace", "age", "36"), "1") // name updated, age added
	expect(t, c.do("HGET", "user", "name"), "grace")
	expect(t, c.do("HGET", "user", "nope"), "(nil)")
	expect(t, c.do("HGET", "nobody", "name"), "(nil)")
	expect(t, c.do("HLEN", "user"), "3")
	expect(t, c.do("HEXISTS", "user", "lang"), "1")
	expect(t, c.do("HEXISTS", "user", "nope"), "0")
	expect(t, c.do("HDEL", "user", "lang", "age", "nope"), "2")
	expect(t, c.do("HGETALL", "user"), "[name grace]")
	expect(t, c.do("HGETALL", "nobody"), "[]")
	expect(t, c.do("TYPE", "user"), "hash")
	expect(t, c.do("HDEL", "user", "name"), "1")
	expect(t, c.do("EXISTS", "user"), "0") // emptied hashes are deleted
	expect(t, c.do("HSET", "user", "name"), "(error) ERR wrong number of arguments for 'hset' command")
}

func TestHGetAllRESP3(t *testing.T) {
	c := dial(t, start(t, Config{}))
	c.do("HSET", "h", "f", "v")
	c.do("HELLO", "3")
	c.send("HGETALL", "h")
	line, _ := c.r.ReadString('\n')
	expect(t, line, "%1\r\n")
	expect(t, c.read(), "f")
	expect(t, c.read(), "v")
}

func TestHIncrBy(t *testing.T) {
	c := dial(t, start(t, Config{}))
	expect(t, c.do("HINCRBY", "h", "n", "5"), "5") // missing key and field count as 0
	expect(t, c.do("HINCRBY", "h", "n", "-7"), "-2")
	expect(t, c.do("HINCRBY", "h", "n", "x"), "(error) ERR value is not an integer or out of range")
	c.do("HSET", "h", "s", "abc", "big", "9223372036854775807")
	expect(t, c.do("HINCRBY", "h", "s", "1"), "(error) ERR hash value is not an integer")
	expect(t, c.do("HINCRBY", "h", "big", "1"), "(error) ERR increment or decrement would overflow")
	expect(t, c.do("HGET", "h", "big"), "9223372036854775807")
	expect(t, c.do("HINCRBY", "empty", "f", "x"), "(error) ERR value is not an integer or out of range")
	expect(t, c.do("EXISTS", "empty"), "0")
}

func TestHashWrongType(t *testing.T) {
	c := dial(t, start(t, Config{}))
	c.do("SET", "s", "1")
	c.do("ZADD", "z", "1", "a")
	c.do("HSET", "h", "f", "v")
	wrongType := "(error) WRONGTYPE Operation against a key holding the wrong kind of value"
	for _, cmd := range [][]string{
		{"HSET", "s", "f", "v"},
		{"HGET", "z", "f"},
		{"HDEL", "s", "f"},
		{"HGETALL", "z"},
		{"HLEN", "s"},
		{"HEXISTS", "z", "f"},
		{"HINCRBY", "s", "f", "1"},
		{"GET", "h"},
		{"INCR", "h"},
		{"ZADD", "h", "1", "a"},
	} {
		expect(t, c.do(cmd...), wrongType)
	}
	expect(t, c.do("SET", "h", "x"), "OK") // SET replaces any type
	expect(t, c.do("TYPE", "h"), "string")
}

func TestHashSurvivesRestart(t *testing.T) {
	cfg := Config{AOFPath: filepath.Join(t.TempDir(), "appendonly.aof"), Fsync: aof.FsyncAlways}
	s := start(t, cfg)
	c := dial(t, s)
	c.do("HSET", "h", "a", "1", "b", "2", "c", "3")
	c.do("HINCRBY", "h", "a", "10")
	c.do("HDEL", "h", "b", "nope")
	c.do("HINCRBY", "h", "c", "x") // refused, so not logged
	c.do("EXPIRE", "h", "100")
	s.Close()

	c = dial(t, start(t, cfg))
	expect(t, c.do("HLEN", "h"), "2")
	expect(t, c.do("HGET", "h", "a"), "11")
	expect(t, c.do("HGET", "h", "c"), "3")
	expect(t, c.do("TTL", "h"), "100")
}

func TestHashReplicates(t *testing.T) {
	leader := start(t, Config{})
	lc := dial(t, leader)
	lc.do("HSET", "h", "a", "1", "b", "2")

	follower := start(t, Config{ReplicaOf: leader.addr})
	fc := dial(t, follower)
	waitForReply(t, fc, "2", "HLEN", "h") // from the snapshot
	expect(t, fc.do("HGET", "h", "b"), "2")

	lc.do("HINCRBY", "h", "a", "41")
	lc.do("HDEL", "h", "b")
	waitForReply(t, fc, "1", "HLEN", "h") // from the live stream
	expect(t, fc.do("HGET", "h", "a"), "42")
	expect(t, fc.do("HSET", "h", "x", "y"), "(error) READONLY You can't write against a read only replica.")
}
