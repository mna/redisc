package main

import (
	"bufio"
	"net"
	"testing"
	"time"

	"github.com/gomodule/redigo/redis"
	"github.com/mna/redisc"
	"github.com/mna/redisc/redistest"
	"github.com/mna/redisc/redistest/resp"
	"github.com/stretchr/testify/require"
)

func TestCheckerConnections(t *testing.T) {
	stop, ports := redistest.StartCluster(t, nil)
	defer stop()

	cluster := &redisc.Cluster{
		StartupNodes: []string{"127.0.0.1:" + ports[0]},
		CreatePool: func(addr string, _ ...redis.DialOption) (*redis.Pool, error) {
			p := redistest.NewPool(t, addr)
			p.MaxActive = 1 // a leaked connection blocks the next check
			return p, nil
		},
	}
	defer cluster.Close()
	require.NoError(t, cluster.Refresh())

	ck := checker{cluster: cluster, retry: true, cache: make(map[string]int)}
	require.Equal(t, stats{writes: 1}, ck.check("key"))
	first := ck.conn
	require.NotNil(t, first)
	require.Equal(t, stats{reads: 1, writes: 1}, ck.check("key"))
	require.Same(t, first, ck.conn)
	require.Equal(t, 2, ck.cache["key"])

	// "b" belongs to another primary. The same wrapper must follow MOVED.
	ck.check("b")
	require.Equal(t, 1, ck.cache["b"])
	require.Same(t, first, ck.conn)

	// Close the connection on the server. The next GET must discard the
	// broken wrapper without attempting INCR.
	_, err := first.Do("QUIT")
	require.NoError(t, err)
	require.Equal(t, stats{failedReads: 1}, ck.check("key"))
	require.Nil(t, ck.conn)
	require.Equal(t, stats{reads: 1, writes: 1}, ck.check("key"))
	require.NotSame(t, first, ck.conn)
	require.Equal(t, 3, ck.cache["key"])
	ck.close()

	ck.retry = false
	for i := 4; i <= 5; i++ {
		ck.check("key")
		require.Nil(t, ck.conn)
		require.Equal(t, i, ck.cache["key"])
	}
	for _, stats := range cluster.Stats() {
		require.Equal(t, stats.IdleCount, stats.ActiveCount)
	}
}

func TestCheckerLostReply(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	require.NoError(t, server.SetDeadline(time.Now().Add(5*time.Second)))
	errCh := make(chan error, 1)
	ck := checker{
		conn:  redis.NewConn(client, time.Second, time.Second),
		retry: true,
		cache: map[string]int{"key": 2},
		errCh: errCh,
	}
	result := make(chan stats, 1)
	go func() { result <- ck.check("key") }()

	r := bufio.NewReader(server)
	cmd, err := resp.DecodeRequest(r)
	require.NoError(t, err)
	require.Equal(t, []string{"GET", "key"}, cmd)
	require.NoError(t, resp.Encode(server, int64(3)))
	cmd, err = resp.DecodeRequest(r)
	require.NoError(t, err)
	require.Equal(t, []string{"INCR", "key"}, cmd)
	server.Close() // Drop the reply after receiving the write.

	s := <-result
	require.Len(t, errCh, 1)
	require.True(t, isIOError(<-errCh))
	require.Equal(t, stats{reads: 1, noAckWrites: 1, failedWrites: 1, uncertainWrites: 1}, s)
	require.Nil(t, ck.conn)
	require.Equal(t, 3, ck.cache["key"])
}

func TestCheckerMissingKey(t *testing.T) {
	server := redistest.StartMockServer(t, func(cmd string, _ ...string) interface{} {
		if cmd == "GET" {
			return nil
		}
		return resp.Error("READONLY")
	})
	defer server.Close()
	conn, err := redis.Dial("tcp", server.Addr)
	require.NoError(t, err)
	defer conn.Close()
	ck := checker{conn: conn, retry: true, cache: map[string]int{"key": 2}}

	require.Equal(t, stats{reads: 1, lostWrites: 2, failedWrites: 1}, ck.check("key"))
	require.Same(t, conn, ck.conn)
	require.Equal(t, stats{reads: 1, failedWrites: 1}, ck.check("key"))
}
