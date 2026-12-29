package redisc

import (
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gomodule/redigo/redis"
	"github.com/mna/redisc/redistest"
	"github.com/mna/redisc/redistest/resp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRetryConnRedirectAddress(t *testing.T) {
	for _, tc := range []struct{ typ, host, listen string }{
		{"MOVED", "::1", "[::1]:0"},
		{"ASK", "::1", "[::1]:0"},
		{"MOVED", "", "127.0.0.1:0"},
		{"ASK", "", "127.0.0.1:0"},
	} {
		t.Run(tc.typ+"/"+tc.host+":port", func(t *testing.T) {
			l, err := net.Listen("tcp", tc.listen)
			if err != nil && tc.host == "::1" {
				t.Skipf("IPv6 loopback unavailable: %v", err)
			}
			require.NoError(t, err)

			var mu sync.Mutex
			var commands [][]string
			dst := redistest.StartMockServerOn(t, l, func(cmd string, args ...string) interface{} {
				mu.Lock()
				commands = append(commands, append([]string{cmd}, args...))
				mu.Unlock()
				if cmd == "ASKING" {
					return resp.OK{}
				}
				return "value"
			})
			t.Cleanup(dst.Close)

			slot := Slot("key")
			conn := redirectConn(t, tc.typ+" "+strconv.Itoa(slot)+" "+tc.host+dst.Addr)
			original := conn.cluster.mapping[slot][0]
			rc, err := RetryConn(conn, 2, 0)
			require.NoError(t, err)
			v, err := redis.String(rc.Do("GET", "key"))
			require.NoError(t, err)
			assert.Equal(t, "value", v)
			assert.Equal(t, l.Addr().String(), conn.boundAddr)

			mu.Lock()
			defer mu.Unlock()
			if tc.typ == "ASK" {
				assert.Equal(t, []string{original}, conn.cluster.mapping[slot])
				assert.Equal(t, [][]string{{"ASKING"}, {"GET", "key"}}, commands)
			} else {
				assert.Equal(t, []string{l.Addr().String()}, conn.cluster.mapping[slot])
				assert.Equal(t, [][]string{{"GET", "key"}}, commands)
			}
		})
	}
}

func TestRetryConnAsk(t *testing.T) {
	var s *redistest.MockServer
	var asking int32

	// test a RetryConn that receves an ASK error, but that redirects
	// to the same address (only to validate that ASKING is properly
	// sent first).
	s = redistest.StartMockServer(t, func(cmd string, _ ...string) interface{} {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s.Addr)
			nPort, _ := strconv.Atoi(port)
			// reply that all slots are served by this server
			return resp.Array{
				0: resp.Array{0: int64(0), 1: int64(HashSlots - 1), 2: resp.Array{0: addr, 1: int64(nPort)}},
			}

		case "GET":
			// if asking wasn't sent first, reply with ASK for slot 1234 to
			// the same current address.
			if atomic.LoadInt32(&asking) == 0 {
				return resp.Error("ASK 1234 " + s.Addr)
			}

			// if asking was sent, reply with OK
			return "ok"

		case "ASKING":
			// record that ASKING was sent
			atomic.AddInt32(&asking, 1)
			return nil
		}

		return resp.Error("unexpected command " + cmd)
	})
	defer s.Close()

	c := &Cluster{
		StartupNodes: []string{s.Addr},
	}
	defer c.Close()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.Get()
	defer conn.Close()

	_, err := conn.Do("GET", "x")
	if assert.Error(t, err, "GET without retry") {
		re := ParseRedir(err)
		if assert.NotNil(t, re, "ParseRedir") {
			assert.Equal(t, "ASK", re.Type, "ASK")
		}
	}

	rc, err := RetryConn(conn, 3, time.Second)
	require.NoError(t, err, "RetryConn")
	v, err := rc.Do("GET", "x")
	if assert.NoError(t, err, "GET with retry") {
		assert.Equal(t, []byte("ok"), v, "expected result")
	}
}

func TestRetryConnAskDistinctServers(t *testing.T) {
	var s1, s2 *redistest.MockServer
	var asking int32

	// all slots are served by server s1, but simulate a migration on a slot
	// and reply with ASK to s2, and make sure that s2 received the ASKING
	// and subsequent command.
	s1 = redistest.StartMockServer(t, func(cmd string, _ ...string) interface{} {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s1.Addr)
			nPort, _ := strconv.Atoi(port)
			// reply that all slots are served by this server
			return resp.Array{
				0: resp.Array{0: int64(0), 1: int64(HashSlots - 1), 2: resp.Array{0: addr, 1: int64(nPort)}},
			}
		case "GET":
			// reply with ASK redirection
			return resp.Error("ASK 1234 " + s2.Addr)
		}
		return resp.Error("unexpected command " + cmd)
	})
	defer s1.Close()

	s2 = redistest.StartMockServer(t, func(cmd string, _ ...string) interface{} {
		switch cmd {
		case "GET":
			return "ok"
		case "ASKING":
			// record that ASKING was sent
			atomic.AddInt32(&asking, 1)
			return nil
		}
		return resp.Error("unexpected command " + cmd)
	})
	defer s2.Close()

	c := &Cluster{
		StartupNodes: []string{s1.Addr},
	}
	defer c.Close()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.Get()
	defer conn.Close()

	rc, err := RetryConn(conn, 3, time.Second)
	require.NoError(t, err, "RetryConn")
	v, err := rc.Do("GET", "x")
	if assert.NoError(t, err, "GET with retry") {
		assert.Equal(t, []byte("ok"), v, "expected result")
		assert.Equal(t, int32(1), atomic.LoadInt32(&asking))
	}
}

func TestRetryConnTryAgain(t *testing.T) {
	var s *redistest.MockServer
	var tryagain int32

	s = redistest.StartMockServer(t, func(cmd string, _ ...string) interface{} {
		switch cmd {
		case "CLUSTER":
			addr, port, _ := net.SplitHostPort(s.Addr)
			nPort, _ := strconv.Atoi(port)
			return resp.Array{
				0: resp.Array{0: int64(0), 1: int64(16383), 2: resp.Array{0: addr, 1: int64(nPort)}},
			}
		case "GET":
			if atomic.LoadInt32(&tryagain) < 2 {
				atomic.AddInt32(&tryagain, 1)
				return resp.Error("TRYAGAIN")
			}
			return "ok"
		}
		return resp.Error("unexpected command " + cmd)
	})
	defer s.Close()

	c := &Cluster{
		StartupNodes: []string{s.Addr},
	}
	defer c.Close()
	require.NoError(t, c.Refresh(), "Refresh")

	conn := c.Get()
	defer conn.Close()

	_, err := conn.Do("GET", "x")
	if assert.Error(t, err, "GET without retry") {
		assert.True(t, IsTryAgain(err), "IsTryAgain")
	}

	rc, err := RetryConn(conn, 3, 1*time.Millisecond)
	require.NoError(t, err, "RetryConn")
	v, err := rc.Do("GET", "x")
	if assert.NoError(t, err, "GET with retry") {
		assert.Equal(t, []byte("ok"), v, "expected result")
	}
}

func TestRetryConnErrs(t *testing.T) {
	c := &Cluster{
		StartupNodes: []string{":6379"},
	}
	defer c.Close()

	conn := c.Get()
	require.NoError(t, conn.Close(), "Close")

	rc, err := RetryConn(conn, 3, time.Second)
	require.NoError(t, err, "RetryConn")
	_, err = rc.Do("A")
	assert.Error(t, err, "Do after Close")
	assert.Error(t, rc.Err(), "Err after Close")
	assert.Error(t, rc.Flush(), "Flush")
	_, err = rc.Receive()
	assert.Error(t, err, "Receive")
	assert.Error(t, rc.Send("A"), "Send")
	assert.Error(t, rc.Close(), "Close after Close")

	_, err = RetryConn(rc, 3, time.Second) // RetryConn, but conn is not a *Conn
	assert.Error(t, err, "RetryConn with a non-*Conn")
}

func testRetryConnTooManyAttempts(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: ports,
		DialOptions:  []redis.DialOption{redis.DialConnectTimeout(2 * time.Second)},
	}
	defer c.Close()

	require.NoError(t, c.Refresh(), "Refresh")

	// create a connection and bind to key "a"
	conn := c.Get()
	defer conn.Close()
	require.NoError(t, conn.(*Conn).Bind("a"), "Bind")

	// wrap it in a RetryConn with a single attempt allowed
	rc, err := RetryConn(conn, 1, 100*time.Millisecond)
	require.NoError(t, err, "RetryConn")

	_, err = rc.Do("SET", "b", "x")
	if assert.Error(t, err, "SET b") {
		assert.Contains(t, err.Error(), "too many attempts")
	}
}

func testRetryConnMoved(t *testing.T, ports []string) {
	c := &Cluster{
		StartupNodes: ports,
		DialOptions:  []redis.DialOption{redis.DialConnectTimeout(2 * time.Second)},
	}
	defer c.Close()

	require.NoError(t, c.Refresh(), "Refresh")

	// create a connection and bind to key "a"
	conn := c.Get()
	defer conn.Close()
	require.NoError(t, conn.(*Conn).Bind("a"), "Bind")

	// cluster's mapping for "a" should be 15495, "b" is 3300, check that
	// the MOVED did update the mapping of "b", and did not touch "a"
	c.mu.Lock()
	addrA := c.mapping[15495]
	addrB := c.mapping[3300]
	c.mapping[3300] = []string{"x"}
	c.mu.Unlock()

	// set key "b", which is on a different node (generates a MOVED) - this is NOT a RetryConn
	_, err := conn.Do("SET", "b", "x")
	if assert.Error(t, err, "SET b") {
		re := ParseRedir(err)
		if assert.NotNil(t, re, "ParseRedir") {
			assert.Equal(t, "MOVED", re.Type, "Redir type")
		}
	}

	// cluster updated its mapping even though it did not follow the redirection
	c.mu.Lock()
	assert.Equal(t, addrA, c.mapping[15495], "Addr A")
	assert.Equal(t, addrB, c.mapping[3300], "Sentinel value B")
	c.mapping[3300] = []string{"x"}
	c.mu.Unlock()

	// now wrap it in a RetryConn
	rc, err := RetryConn(conn, 3, 100*time.Millisecond)
	require.NoError(t, err, "RetryConn")

	_, err = rc.Do("SET", "b", "x")
	assert.NoError(t, err, "SET b")

	// the cluster should've updated its mapping
	c.mu.Lock()
	assert.Equal(t, addrA, c.mapping[15495], "Addr A")
	assert.Equal(t, addrB, c.mapping[3300], "Addr B")
	c.mu.Unlock()

	v, err := redis.String(rc.Do("GET", "b"))
	if assert.NoError(t, err, "GET b") {
		assert.Equal(t, "x", v, "GET value")
	}
}

func testRetryConnTriggerRefreshes(t *testing.T, ports []string) {
	var count int64
	done := make(chan bool, 1)
	c := &Cluster{
		StartupNodes: []string{ports[0]},
		DialOptions:  []redis.DialOption{redis.DialConnectTimeout(2 * time.Second)},
		CreatePool:   createPool,
		LayoutRefresh: func([HashSlots][]string, [HashSlots][]string) {
			atomic.AddInt64(&count, 1)
			select {
			case done <- true:
			default:
			}
		},
	}
	defer c.Close()

	conn := c.Get()
	conn, _ = RetryConn(conn, 3, 100*time.Millisecond)
	defer conn.Close()

	// set keys from different slots served by different servers
	// (a=15495, b=3300, abc=7638).
	_, err := conn.Do("SET", "a", 1)
	assert.NoError(t, err, "SET a")
	_, err = conn.Do("SET", "b", 2)
	assert.NoError(t, err, "SET b")
	_, err = conn.Do("SET", "abc", 3)
	assert.NoError(t, err, "SET abc")
	_, err = conn.Do("INCR", "a")
	assert.NoError(t, err, "INCR a")
	_, err = conn.Do("INCR", "b")
	assert.NoError(t, err, "INCR b")
	_, err = conn.Do("INCR", "abc")
	assert.NoError(t, err, "INCR abc")

	v, err := redis.Int(conn.Do("GET", "a"))
	if assert.NoError(t, err, "GET a") {
		assert.Equal(t, 2, v)
	}
	v, err = redis.Int(conn.Do("GET", "b"))
	if assert.NoError(t, err, "GET b") {
		assert.Equal(t, 3, v)
	}
	v, err = redis.Int(conn.Do("GET", "abc"))
	if assert.NoError(t, err, "GET abc") {
		assert.Equal(t, 4, v)
	}
	// return the conn to the pool
	assert.NoError(t, conn.Close(), "Close conn")

	waitForClusterRefresh(c, nil)
	<-done
	// only the first command triggered a refresh, the rest were all known
	assert.Equal(t, 1, int(atomic.LoadInt64(&count)))

	stats := c.Stats()
	assert.Len(t, stats, 3)
	var inuse, idle int
	for _, st := range stats {
		inuse += st.ActiveCount - st.IdleCount
		idle += st.IdleCount
	}
	assert.Equal(t, 0, inuse, "connections in use")
	assert.Equal(t, len(ports), idle, "idle connections in pools")

	// verify the connections count from the servers
	var clients int
	err = c.EachNode(false, func(_ string, conn redis.Conn) error {
		s, err := redis.String(conn.Do("CLIENT", "LIST", "TYPE", "normal"))
		if err != nil {
			return err
		}
		clients += strings.Count(s, "\n")
		return nil
	})
	require.NoError(t, err)
	assert.Equal(t, idle, clients, "server-reported clients count")
}
