package main

import (
	"testing"

	"github.com/gomodule/redigo/redis"
	"github.com/mna/redisc"
	"github.com/mna/redisc/redistest"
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
	ck.check("key")
	first := ck.conn
	require.NotNil(t, first)
	ck.check("key")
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
	ck.check("key")
	require.Nil(t, ck.conn)
	ck.check("key")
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
