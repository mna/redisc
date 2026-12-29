// Command ccheck implements the consistency checker redis cluster client
// as described in http://redis.io/topics/cluster-tutorial. It is used
// to test the redisc package with real cluster failover and resharding
// situations.
package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/gomodule/redigo/redis"
	"github.com/mna/redisc"
)

var (
	addrFlag = flag.String("addr", "localhost:7000", "Redis server `address`.")

	connTimeoutFlag  = flag.Duration("c", time.Second, "Connection `timeout`.")
	delayFlag        = flag.Duration("d", 0, "Delay `duration` between INCR calls.")
	idleTimeoutFlag  = flag.Duration("i", 30*time.Second, "Pooled connection idle `timeout`.")
	readTimeoutFlag  = flag.Duration("r", 100*time.Millisecond, "Read `timeout`.")
	writeTimeoutFlag = flag.Duration("w", 100*time.Millisecond, "Write `timeout`.")

	refreshFlag     = flag.Bool("f", false, "Perform a cluster refresh before starting.")
	retryConnFlag   = flag.Bool("R", false, "Use a single retry connection.")
	disablePoolFlag = flag.Bool("P", false, "Disable connection pooling.")

	maxIdleFlag   = flag.Int("max-idle", 10, "Maximum idle `connections` per pool.")
	maxActiveFlag = flag.Int("max-active", 100, "Maximum active `connections` per pool.")
)

const (
	workingSet = 1000
	keySpace   = 10000
)

type stats struct {
	writes, reads             int
	failedWrites, failedReads int
	lostWrites, noAckWrites   int
	uncertainWrites           int
}

var (
	mu     sync.Mutex
	totals stats
)

func main() {
	flag.Parse()
	rand.Seed(time.Now().UnixNano())

	cluster := &redisc.Cluster{
		StartupNodes: []string{*addrFlag},
		DialOptions: []redis.DialOption{
			redis.DialConnectTimeout(*connTimeoutFlag),
			redis.DialReadTimeout(*readTimeoutFlag),
			redis.DialWriteTimeout(*writeTimeoutFlag),
		},
		CreatePool: createPool,
	}
	defer cluster.Close()

	if *disablePoolFlag {
		cluster.CreatePool = nil
	}

	if *refreshFlag {
		if err := cluster.Refresh(); err != nil {
			log.Fatalf("failed to refresh cluster: %v", err)
		}
	}

	errCh := make(chan error, 1)
	go printStats()
	go printErr(errCh)

	runChecks(cluster, errCh, *delayFlag, *retryConnFlag)
}

type checker struct {
	cluster *redisc.Cluster
	retry   bool
	conn    redis.Conn
	cache   map[string]int
	errCh   chan<- error
}

func runChecks(cluster *redisc.Cluster, errCh chan<- error, delay time.Duration, useRetryConn bool) {
	ck := checker{
		cluster: cluster,
		retry:   useRetryConn,
		cache:   make(map[string]int, workingSet),
		errCh:   errCh,
	}
	for {
		updateStats(ck.check(genKey()))
		time.Sleep(delay)
	}
}

func (ck *checker) close() {
	ck.conn.Close()
	ck.conn = nil
}

func (ck *checker) check(key string) (s stats) {
	if ck.conn == nil {
		ck.conn = ck.cluster.Get()
		if ck.retry {
			// Cluster.Get always returns a *redisc.Conn.
			ck.conn, _ = redisc.RetryConn(ck.conn, 4, 100*time.Millisecond)
		}
	}

	if !ck.retry {
		defer ck.close()
	}

	// Read only if we know what that key should be.
	if exp, ok := ck.cache[key]; ok {
		v, err := redis.Int(ck.conn.Do("GET", key))
		if errors.Is(err, redis.ErrNil) {
			// A missing counter has lost all previously observed increments.
			v, err = 0, nil
		}
		if err != nil {
			s.failedReads++
			if ck.reportError("read", key, err) {
				return s
			}
		} else {
			s.reads++
			if exp > v {
				s.lostWrites = exp - v
			} else {
				s.noAckWrites = v - exp
			}
			// Don't count the same difference again if INCR fails.
			ck.cache[key] = v
		}
	}

	v, err := redis.Int(ck.conn.Do("INCR", key))
	if err != nil {
		s.failedWrites++
		// A lost reply does not tell us whether INCR ran. Never replay it.
		if isIOError(ck.conn.Err()) {
			s.uncertainWrites++
		}
		ck.reportError("write", key, err)
	} else {
		s.writes++
		ck.cache[key] = v
	}
	return s
}

// reportError returns true if the connection can no longer be used.
func (ck *checker) reportError(op, key string, err error) bool {
	select {
	case ck.errCh <- fmt.Errorf("%s on slot %d failed: %w", op, redisc.Slot(key), err):
	default:
	}
	if ck.conn.Err() == nil && !isIOError(err) {
		return false
	}
	if ck.retry {
		ck.close()
	}
	return true
}

func isIOError(err error) bool {
	var netErr net.Error
	return errors.As(err, &netErr) || errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.ErrClosedPipe) || errors.Is(err, net.ErrClosed)
}

func updateStats(s stats) {
	mu.Lock()
	totals.writes += s.writes
	totals.reads += s.reads
	totals.failedWrites += s.failedWrites
	totals.failedReads += s.failedReads
	totals.lostWrites += s.lostWrites
	totals.noAckWrites += s.noAckWrites
	totals.uncertainWrites += s.uncertainWrites
	mu.Unlock()
}

func printErr(errCh <-chan error) {
	for err := range errCh {
		fmt.Println(err)
		time.Sleep(time.Second)
	}
}

// each second, print stats
func printStats() {
	for range time.Tick(time.Second) {
		mu.Lock()
		s := totals
		mu.Unlock()
		fmt.Printf("%d R (%d err) | %d W (%d err, %d uncertain) | %d lost | %d noack\n",
			s.reads, s.failedReads, s.writes, s.failedWrites, s.uncertainWrites, s.lostWrites, s.noAckWrites)
	}
}

func genKey() string {
	ks := workingSet
	//nolint:gosec
	if rand.Float64() > 0.5 {
		ks = keySpace
	}
	return "key_" + strconv.Itoa(rand.Intn(ks)) //nolint:gosec
}

func createPool(addr string, opts ...redis.DialOption) (*redis.Pool, error) {
	return &redis.Pool{
		Dial: func() (redis.Conn, error) {
			return redis.Dial("tcp", addr, opts...)
		},
		TestOnBorrow: func(c redis.Conn, _ time.Time) error {
			_, err := c.Do("PING")
			return err
		},
		MaxActive:   *maxActiveFlag,
		MaxIdle:     *maxIdleFlag,
		IdleTimeout: *idleTimeoutFlag,
	}, nil
}
