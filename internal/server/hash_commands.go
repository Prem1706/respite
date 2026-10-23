package server

import (
	"math"
	"strconv"
)

// Hash commands. HSET and HINCRBY are deterministic, so they are logged as
// sent, like INCRBY. HDEL only logs the fields it actually removed.

const errHashNotInteger = "ERR hash value is not an integer"

// HSET key field value [field value ...] replies with how many fields are new.
func cmdHSet(s *Server, c *client, args [][]byte) {
	if len(args)%2 != 0 {
		c.w.Error("ERR wrong number of arguments for 'hset' command")
		return
	}
	added := 0
	err := s.store.UpdateHash(string(args[1]), true, func(h map[string][]byte) {
		for i := 2; i+1 < len(args); i += 2 {
			f := string(args[i])
			if _, exists := h[f]; !exists {
				added++
			}
			h[f] = args[i+1]
		}
	})
	if err != nil {
		replyErr(c, err)
		return
	}
	s.propagate(c, args...)
	c.w.Integer(int64(added))
}

func cmdHGet(s *Server, c *client, args [][]byte) {
	var v []byte
	found := false
	err := s.store.ReadHash(string(args[1]), func(h map[string][]byte) {
		v, found = h[string(args[2])]
	})
	switch {
	case err != nil:
		replyErr(c, err)
	case found:
		c.w.Bulk(v)
	default:
		c.w.Null()
	}
}

// HDEL key field [field ...]
func cmdHDel(s *Server, c *client, args [][]byte) {
	logged := [][]byte{[]byte("HDEL"), args[1]}
	err := s.store.UpdateHash(string(args[1]), false, func(h map[string][]byte) {
		for _, f := range args[2:] {
			if _, ok := h[string(f)]; ok {
				delete(h, string(f))
				logged = append(logged, f)
			}
		}
	})
	if err != nil {
		replyErr(c, err)
		return
	}
	if removed := len(logged) - 2; removed > 0 {
		s.propagate(c, logged...)
		c.w.Integer(int64(removed))
	} else {
		c.w.Integer(0)
	}
}

// HGETALL replies with a map in RESP3 and a flat [field value ...] array in
// RESP2. As with ZRANGE, the pairs are copied out under the lock and written
// afterwards. Go randomises map order, and Redis doesn't promise one either.
func cmdHGetAll(s *Server, c *client, args [][]byte) {
	var pairs [][]byte
	err := s.store.ReadHash(string(args[1]), func(h map[string][]byte) {
		pairs = make([][]byte, 0, 2*len(h))
		for f, v := range h {
			pairs = append(pairs, []byte(f), v)
		}
	})
	if err != nil {
		replyErr(c, err)
		return
	}
	c.w.Map(len(pairs) / 2)
	for _, b := range pairs {
		c.w.Bulk(b)
	}
}

func cmdHLen(s *Server, c *client, args [][]byte) {
	n := 0
	if err := s.store.ReadHash(string(args[1]), func(h map[string][]byte) { n = len(h) }); err != nil {
		replyErr(c, err)
		return
	}
	c.w.Integer(int64(n))
}

func cmdHExists(s *Server, c *client, args [][]byte) {
	found := false
	err := s.store.ReadHash(string(args[1]), func(h map[string][]byte) {
		_, found = h[string(args[2])]
	})
	if err != nil {
		replyErr(c, err)
		return
	}
	c.w.Integer(int64(boolInt(found)))
}

// HINCRBY key field increment treats a missing field as 0, like INCRBY.
func cmdHIncrBy(s *Server, c *client, args [][]byte) {
	delta, err := strconv.ParseInt(string(args[3]), 10, 64)
	if err != nil {
		c.w.Error(errNotInteger)
		return
	}
	var n int64
	var fail string
	err = s.store.UpdateHash(string(args[1]), true, func(h map[string][]byte) {
		f := string(args[2])
		if old, ok := h[f]; ok {
			var perr error
			if n, perr = strconv.ParseInt(string(old), 10, 64); perr != nil {
				fail = errHashNotInteger
				return
			}
		}
		if (delta > 0 && n > math.MaxInt64-delta) || (delta < 0 && n < math.MinInt64-delta) {
			fail = "ERR increment or decrement would overflow"
			return
		}
		n += delta
		h[f] = strconv.AppendInt(nil, n, 10)
	})
	switch {
	case err != nil:
		replyErr(c, err)
	case fail != "":
		c.w.Error(fail)
	default:
		s.propagate(c, args...)
		c.w.Integer(n)
	}
}
