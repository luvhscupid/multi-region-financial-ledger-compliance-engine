// Package queue is the durable buffer: Redis Streams split into partitions.
//
// Every key of a partition carries the same {pN} hash tag. The Redis Cluster
// puts them on one node, which is what lets a single Lua script claim the
// idempotency key AND publish the message as one atomic step.
package queue

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"ledger/internal/event"
)

const (
	Group = "ledger"
	// An "in flight" key normally goes away when the event is finished. This is
	// only the limit for one that a crash left behind.
	inFlightTTL = 24 * time.Hour
	poisonKey   = "{poison}:events"
)

type Verdict string

const (
	Accepted    Verdict = "ACCEPTED"
	InFlight    Verdict = "INFLIGHT" // same event is queued, held or being processed
	Done        Verdict = "DONE"     // finished; Result holds the cached answer
	Mismatch    Verdict = "MISMATCH" // same ID, different content
	Shed        Verdict = "SHED"     // backlog too deep
	RateLimited Verdict = "RATE_LIMITED"
)

type Limits struct {
	Soft, Hard  int64   // backlog per partition: shed low priority / shed all
	Rate, Burst float64 // token bucket per account
}

type Queue struct {
	R          *redis.ClusterClient
	Partitions int
	Limits     Limits

	// DoneTTL is how long a finished event's answer stays cached. It decides how
	// much memory Redis needs, and nothing about safety: PostgreSQL remembers
	// every event for good.
	DoneTTL time.Duration
}

// Connect takes one or more nodes: redis://a:6379?addr=b:6379&addr=c:6379. It
// asks them for the rest of the cluster.
func Connect(ctx context.Context, url string) (*redis.ClusterClient, error) {
	opt, err := redis.ParseClusterURL(url)
	if err != nil {
		return nil, err
	}
	opt.PoolSize = 64
	opt.ContextTimeoutEnabled = true
	opt.DialTimeout = 300 * time.Millisecond // a dead node must not hold us up
	c := redis.NewClusterClient(opt)
	return c, c.Ping(ctx).Err()
}

func (q *Queue) Partition(account string) int {
	h := fnv.New32a()
	h.Write([]byte(account))
	return int(h.Sum32() % uint32(q.Partitions))
}

func stream(p int) string     { return fmt.Sprintf("{p%d}:events", p) }
func drainedKey(p int) string { return fmt.Sprintf("{p%d}:drained", p) }
func ownerKey(p int) string   { return fmt.Sprintf("{p%d}:owner", p) }
func (q *Queue) idem(acc, ev string) string {
	return fmt.Sprintf("{p%d}:idem:%s:%s", q.Partition(acc), acc, ev)
}

// The order inside this script is the point of it:
//  1. duplicates are answered first, so a retry storm never eats rate limit;
//  2. then the limits, which only new work can hit;
//  3. then claim + publish together. Done as two calls, a crash between them
//     would leave a key saying "in flight" for a message that does not exist.
const publishScript = `
local cur = redis.call('GET', KEYS[1])
if cur then
  local state, hash, result = string.match(cur, '^(%u+)|(%x*)|(.*)$')
  if hash ~= ARGV[1] then return {'MISMATCH', '', 0} end
  -- An operator replay ignores a leftover "in flight" mark. A crash can leave
  -- one behind, and PostgreSQL still stops a second posting.
  if ARGV[4] ~= 'force' or state ~= 'INFLIGHT' then
    -- "In flight" is a promise too. This small write puts the answer behind the
    -- original message, so waiting for its copy also waits for that one.
    if state == 'INFLIGHT' then redis.call('EXPIRE', KEYS[1], ARGV[9]) end
    return {state, result, 0}
  end
end
if ARGV[4] ~= 'force' then
  local depth = redis.call('XLEN', KEYS[2])
  if ARGV[4] == 'refuse' or depth >= tonumber(ARGV[6]) or (ARGV[4] == 'low' and depth >= tonumber(ARGV[5])) then
    return {'SHED', '', depth}
  end
  local rate, burst = tonumber(ARGV[7]), tonumber(ARGV[8])
  local t = redis.call('TIME')
  local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
  local b = redis.call('HMGET', KEYS[3], 'tokens', 'at')
  local tokens = math.min(burst, (tonumber(b[1]) or burst) + (now - (tonumber(b[2]) or now)) * rate)
  if tokens < 1 then return {'RATE_LIMITED', '', math.ceil((1 - tokens) / rate)} end
  redis.call('HSET', KEYS[3], 'tokens', tostring(tokens - 1), 'at', string.format('%.6f', now))
  redis.call('EXPIRE', KEYS[3], math.ceil(burst / rate) + 1)
end
redis.call('SET', KEYS[1], 'INFLIGHT|' .. ARGV[1] .. '|', 'EX', ARGV[9])
redis.call('XADD', KEYS[2], '*', 'body', ARGV[2], 'traceparent', ARGV[3])
return {'ACCEPTED', '', 0}`

type PublishResult struct {
	Verdict Verdict
	Result  string // cached result when Done
	N       int64  // backlog when Shed, seconds to wait when RateLimited
}

// Publish priorities.
const (
	Low    = "low"
	Normal = "normal"
	Refuse = "refuse" // memory is short: answer a duplicate, take nothing new
	Force  = "force"  // operator replay: skips the limits, not the check for finished work
)

// ErrNotCopied means that the message is on one node only, or that its node
// could not be asked. Either way it is too early to promise anything.
var ErrNotCopied = errors.New("no second node has confirmed the message")

// A caller waits at most this long. A failover takes longer, so it gets a 503
// and tries again.
const (
	publishTimeout = time.Second
	copyTimeout    = 400 * time.Millisecond
)

// Publish claims and stores one event.
//
// Redis answers when its own disk has the write, and copies it to the replica a
// moment later. If the node dies in that moment, the replica takes over without
// the message. So we WAIT until the replica has it, and only then say yes. There
// is one replica per node: the one that confirmed is the one that takes over.
func (q *Queue) Publish(ctx context.Context, ev event.Event, body []byte, traceparent, priority string) (PublishResult, error) {
	p := q.Partition(ev.AccountID)
	key := q.idem(ev.AccountID, ev.EventID)
	args := []any{ev.Fingerprint(), body, traceparent, priority, q.Limits.Soft, q.Limits.Hard,
		q.Limits.Rate, q.Limits.Burst, int(inFlightTTL.Seconds())}
	keys := []string{key, stream(p), fmt.Sprintf("{p%d}:rate:%s", p, ev.AccountID)}

	var v []any
	copies, err := q.durable(ctx, key, func(pipe redis.Pipeliner) func() error {
		cmd := pipe.Eval(ctx, publishScript, keys, args...)
		return func() (err error) { v, err = cmd.Slice(); return err }
	})
	if err != nil {
		return PublishResult{}, err
	}
	res := PublishResult{Verdict(v[0].(string)), v[1].(string), v[2].(int64)}
	if copies < 1 && (res.Verdict == Accepted || res.Verdict == InFlight) {
		return PublishResult{}, ErrNotCopied
	}
	return res, nil
}

// durable sends one write and a WAIT over the same connection, since WAIT only
// counts writes of its own connection. It returns how many replicas have it.
func (q *Queue) durable(ctx context.Context, key string, write func(redis.Pipeliner) func() error) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	for {
		node, err := q.R.MasterForKey(ctx, key)
		if err == nil {
			pipe := node.Pipeline()
			result := write(pipe)
			copies := pipe.Do(ctx, "WAIT", 1, copyTimeout.Milliseconds())
			pipe.Exec(ctx)
			if err = result(); err == nil {
				n, _ := copies.Int64() // no answer counts as no copy
				return n, nil
			}
		}
		// A moved slot or a dead node: learn the new layout and try again. If the
		// first try did arrive, the second finds its "in flight" mark.
		q.R.ReloadState(ctx)
		select {
		case <-ctx.Done():
			return 0, err
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// Poison parks a signed but unusable payload for the DLQ. The gateway never
// talks to PostgreSQL, so a worker moves it from here into the DLQ table.
func (q *Queue) Poison(ctx context.Context, body []byte, code, detail, traceparent string) error {
	copies, err := q.durable(ctx, poisonKey, func(pipe redis.Pipeliner) func() error {
		return pipe.XAdd(ctx, &redis.XAddArgs{Stream: poisonKey, MaxLen: 100_000, Approx: true,
			Values: []any{"body", body, "code", code, "detail", detail, "traceparent", traceparent}}).Err
	})
	if err == nil && copies < 1 {
		err = ErrNotCopied
	}
	return err
}

// ---- consuming -----------------------------------------------------------

func (q *Queue) Init(ctx context.Context) error {
	keys := []string{poisonKey}
	for p := range q.Partitions {
		keys = append(keys, stream(p))
	}
	for _, k := range keys {
		if err := q.R.XGroupCreateMkStream(ctx, k, Group, "0").Err(); err != nil && !redis.HasErrorPrefix(err, "BUSYGROUP") {
			return err
		}
	}
	return nil
}

type Message struct {
	ID          string
	Body        []byte
	Traceparent string
	Code        string // poison only
	Detail      string // poison only
}

func messages(in []redis.XMessage) []Message {
	out := make([]Message, 0, len(in))
	for _, m := range in {
		s := func(k string) string { v, _ := m.Values[k].(string); return v }
		out = append(out, Message{m.ID, []byte(s("body")), s("traceparent"), s("code"), s("detail")})
	}
	return out
}

// Unacked returns messages that some worker read but never acknowledged. A new
// owner handles these first; they are older than anything still unread, so
// skipping them would break the per-account order.
func (q *Queue) Unacked(ctx context.Context, p int, consumer string) ([]Message, error) {
	return q.claim(ctx, stream(p), consumer, 0)
}
func (q *Queue) Next(ctx context.Context, p int, consumer string) ([]Message, error) {
	return q.read(ctx, stream(p), consumer)
}
func (q *Queue) UnackedPoison(ctx context.Context, consumer string) ([]Message, error) {
	return q.claim(ctx, poisonKey, consumer, 10*time.Second)
}
func (q *Queue) NextPoison(ctx context.Context, consumer string) ([]Message, error) {
	return q.read(ctx, poisonKey, consumer)
}

func (q *Queue) claim(ctx context.Context, key, consumer string, idle time.Duration) ([]Message, error) {
	m, _, err := q.R.XAutoClaim(ctx, &redis.XAutoClaimArgs{Stream: key, Group: Group, Consumer: consumer,
		MinIdle: idle, Start: "0", Count: 64}).Result()
	return messages(m), err
}

func (q *Queue) read(ctx context.Context, key, consumer string) ([]Message, error) {
	res, err := q.R.XReadGroup(ctx, &redis.XReadGroupArgs{Group: Group, Consumer: consumer,
		Streams: []string{key, ">"}, Count: 64, Block: time.Second}).Result()
	if errors.Is(err, redis.Nil) || (err == nil && len(res) == 0) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return messages(res[0].Messages), nil
}

var finishScript = redis.NewScript(`
redis.call('XACK', KEYS[1], ARGV[1], ARGV[2])
redis.call('INCRBY', KEYS[2], redis.call('XDEL', KEYS[1], ARGV[2]))
return 1`)

// Finish acknowledges a message. It must be called only after PostgreSQL has
// committed: ack first and a crash loses the payment.
func (q *Queue) Finish(ctx context.Context, p int, id string) error {
	return finishScript.Run(ctx, q.R, []string{stream(p), drainedKey(p)}, Group, id).Err()
}
func (q *Queue) FinishPoison(ctx context.Context, id string) error {
	if err := q.R.XAck(ctx, poisonKey, Group, id).Err(); err != nil {
		return err
	}
	return q.R.XDel(ctx, poisonKey, id).Err()
}

// SetState updates the cached answer for an event.
func (q *Queue) SetState(ctx context.Context, acc, ev string, v Verdict, fingerprint, result string) error {
	ttl := inFlightTTL
	if v == Done {
		ttl = q.DoneTTL
	}
	return q.R.Set(ctx, q.idem(acc, ev), string(v)+"|"+fingerprint+"|"+result, ttl).Err()
}

// Forget frees an event ID, so that a corrected version may be sent.
func (q *Queue) Forget(ctx context.Context, acc, ev string) error {
	return q.R.Del(ctx, q.idem(acc, ev)).Err()
}

// ---- partition ownership ---------------------------------------------------

const LeaseTTL = 5 * time.Second

var renewScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('PEXPIRE', KEYS[1], ARGV[2]) end
return 0`)
var releaseScript = redis.NewScript(`
if redis.call('GET', KEYS[1]) == ARGV[1] then return redis.call('DEL', KEYS[1]) end
return 0`)

func (q *Queue) Acquire(ctx context.Context, p int, token string) (bool, error) {
	return q.R.SetNX(ctx, ownerKey(p), token, LeaseTTL).Result()
}
func (q *Queue) Renew(ctx context.Context, p int, token string) (bool, error) {
	n, err := renewScript.Run(ctx, q.R, []string{ownerKey(p)}, token, LeaseTTL.Milliseconds()).Int()
	return n == 1, err
}
func (q *Queue) Release(ctx context.Context, p int, token string) error {
	return releaseScript.Run(ctx, q.R, []string{ownerKey(p)}, token).Err()
}

// LiveWorkers records a heartbeat and counts the workers seen recently.
func (q *Queue) LiveWorkers(ctx context.Context, worker string) (int, error) {
	now := time.Now()
	pipe := q.R.TxPipeline()
	pipe.ZAdd(ctx, "workers", redis.Z{Score: float64(now.UnixMilli()), Member: worker})
	pipe.ZRemRangeByScore(ctx, "workers", "-inf", fmt.Sprint(now.Add(-LeaseTTL).UnixMilli()))
	n := pipe.ZCard(ctx, "workers")
	_, err := pipe.Exec(ctx)
	return int(n.Val()), err
}
func (q *Queue) Leave(ctx context.Context, worker string) { q.R.ZRem(ctx, "workers", worker) }

// Depths returns, per partition, the backlog and the total drained so far.
func (q *Queue) Depths(ctx context.Context) (depth, drained []int64, err error) {
	pipe := q.R.Pipeline()
	var lens []*redis.IntCmd
	var done []*redis.StringCmd
	for p := range q.Partitions {
		lens = append(lens, pipe.XLen(ctx, stream(p)))
		done = append(done, pipe.Get(ctx, drainedKey(p)))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, nil, err
	}
	for p := range q.Partitions {
		n, _ := done[p].Int64()
		depth, drained = append(depth, lens[p].Val()), append(drained, n)
	}
	return depth, drained, nil
}

// MemoryPressure reports whether any master is above 80% of its limit.
func (q *Queue) MemoryPressure(ctx context.Context) bool {
	var high atomic.Bool
	q.R.ForEachMaster(ctx, func(ctx context.Context, node *redis.Client) error {
		m, err := node.InfoMap(ctx, "memory").Result()
		if err != nil {
			return err
		}
		var used, limit float64
		fmt.Sscan(m["Memory"]["used_memory"], &used)
		fmt.Sscan(m["Memory"]["maxmemory"], &limit)
		if limit > 0 && used/limit > 0.8 {
			high.Store(true)
		}
		return nil
	})
	return high.Load()
}
