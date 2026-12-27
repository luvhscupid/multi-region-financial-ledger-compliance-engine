package e2e

import (
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// nodesOf finds the node that holds a stream, and its replica.
func (s *stack) nodesOf(key string) (master, replica *redis.Client) {
	s.t.Helper()
	master, err := s.redis.MasterForKey(ctx, key)
	must(s.t, err)
	info := master.InfoMap(ctx, "replication").Item("Replication", "slave0") // ip=...,port=7004,state=...
	_, rest, _ := strings.Cut(info, "port=")
	port, _, _ := strings.Cut(rest, ",")
	host, _, _ := strings.Cut(master.Options().Addr, ":") // the test nodes share one address
	replica = redis.NewClient(&redis.Options{Addr: host + ":" + port, MaxRetries: -1})
	s.t.Cleanup(func() { replica.Close() })
	return master, replica
}

// 202 means "two nodes have it". While the copy cannot be confirmed, the answer
// must be 503, for a new event and for a repeat of it.
func TestNoPromiseWithoutACopy(t *testing.T) {
	s := newStack(t, "PARTITIONS=1")
	freeze := func(stream string) (wait func()) {
		_, replica := s.nodesOf(stream)
		done := make(chan struct{})
		go func() {
			defer close(done)
			replica.Do(ctx, "DEBUG", "SLEEP", "1.5") // shorter than the 2 s that count as dead
		}()
		time.Sleep(100 * time.Millisecond)
		return func() { <-done }
	}
	e := s.event("CREATED", "a1", "p1", "1.00")
	thaw := freeze("{p0}:events")
	s.want("new event, copy not confirmed", s.send(e), 503)
	s.want("repeat, copy not confirmed", s.send(e), 503)
	thaw()
	s.within(5*time.Second, "the copy to catch up", func() bool { return s.send(e) == 409 })

	bad := s.event("CREATED", "a1", "p2", "NaN") // refused, but the operator is promised to see it
	thaw = freeze("{poison}:events")
	s.want("unusable event, copy not confirmed", s.send(bad), 503)
	thaw()
	s.within(5*time.Second, "the copy to catch up", func() bool { return s.send(bad) == 422 })

	s.worker()
	s.eventually("applied", func() bool { return s.count(`SELECT count(*) FROM payments`) == 1 })
}

// A node crashes in the middle of a burst, and its replica takes over. Every
// event that got a yes must be in the books, once.
func TestRedisNodeCrashesMidBurst(t *testing.T) {
	s := newStack(t, "ACCOUNT_RATE=100000", "ACCOUNT_BURST=100000")
	s.worker()
	s.worker()
	victim, _ := s.nodesOf("{p0}:events")
	address := victim.Options().Addr

	const senders, seconds = 20, 12
	var mu sync.Mutex
	promised, refused := 0, 0
	var firstRefusal, lastRefusal time.Time
	start := time.Now()
	var wg sync.WaitGroup
	for g := range senders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; time.Since(start) < seconds*time.Second; i++ {
				id := fmt.Sprintf("%d_%d", g, i)
				for _, typ := range []string{"CREATED", "SETTLED"} {
					e := s.event(typ, "a"+id, "p"+id, "1.00")
					for { // like a provider: repeat until there is a yes
						code := s.send(e)
						mu.Lock()
						if code == 503 {
							refused++
							if lastRefusal = time.Now(); firstRefusal.IsZero() {
								firstRefusal = lastRefusal
							}
							mu.Unlock()
							time.Sleep(100 * time.Millisecond)
							continue
						}
						if code != 202 && code != 409 && code != 200 {
							t.Errorf("unexpected answer %d", code)
						}
						promised++
						mu.Unlock()
						break
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
		}()
	}
	time.Sleep(3 * time.Second)
	victim.Do(ctx, "DEBUG", "SEGFAULT")
	wg.Wait()

	// The crashed node is back by now, as a replica of the one that took over.
	s.redisReady()
	now, _ := s.redis.MasterForKey(ctx, "{p0}:events")
	if now.Options().Addr == address {
		t.Error("no failover happened, so this test proved nothing")
	}
	s.eventually("everything promised is applied", func() bool {
		return s.count(`SELECT count(*) FROM events WHERE status = 'APPLIED'`) == int64(promised)
	})
	s.want("postings", s.count(`SELECT count(*) FROM ledger_entries`), int64(promised/2))
	s.want("dead letters", s.count(`SELECT count(*) FROM dlq`), int64(0))
	t.Logf("one node crashed: %d events promised, none lost; %d answers of 503 within %v", promised, refused, lastRefusal.Sub(firstRefusal).Round(100*time.Millisecond))
	s.booksHold()
}
