// Package worker reads partitions in order and applies events to the ledger.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"ledger/internal/event"
	"ledger/internal/obs"
	"ledger/internal/queue"
	"ledger/internal/store"
)

type Worker struct {
	ID    string
	Queue *queue.Queue
	Store *store.Store

	// KillAfterCommit makes the process SIGKILL itself between the PostgreSQL
	// commit and the acknowledgement. Only the chaos test sets it.
	KillAfterCommit bool
}

// Run keeps a fair share of the partitions. One owner per partition and one
// goroutine per owned partition: that is what gives strict order per account.
//
// The lease is about order and speed, not about safety. A worker that freezes
// for ten seconds may wake up believing it still owns a partition. Then two
// workers handle one account, and the constraints in PostgreSQL still allow
// only one posting.
func (w *Worker) Run(ctx context.Context) {
	type lease struct {
		token string
		stop  context.CancelFunc
	}
	owned := map[int]lease{}
	grants := 0
	var wg sync.WaitGroup
	drop := func(p int) { owned[p].stop(); delete(owned, p) }

	for p := range w.Queue.Partitions { // so a graph shows zero, not "no data"
		obs.LockContention.WithLabelValues(strconv.Itoa(p))
	}

	// Each question to Redis gets little time. One dead node must not keep us from
	// renewing the leases that live on the others.
	quick := func(ask func(context.Context)) {
		ctx, cancel := context.WithTimeout(ctx, 300*time.Millisecond)
		defer cancel()
		ask(ctx)
	}
	var ok bool
	var err error
	live := 0
	for ctx.Err() == nil {
		quick(func(ctx context.Context) {
			if n, err := w.Queue.LiveWorkers(ctx, w.ID); err == nil {
				live = n // if we cannot ask, the last answer has to do
			}
		})
		for p, l := range owned {
			if quick(func(ctx context.Context) { ok, err = w.Queue.Renew(ctx, p, l.token) }); err == nil && !ok {
				slog.Warn("lost partition", "partition", p)
				drop(p)
			}
		}
		if live > 0 {
			share := (w.Queue.Partitions + live - 1) / live
			for p := range w.Queue.Partitions {
				if _, mine := owned[p]; mine || len(owned) >= share {
					continue
				}
				// A fresh token per grant, so a loop that is still winding down
				// cannot release a lease that this worker took again since.
				grants++
				token := fmt.Sprintf("%s#%d", w.ID, grants)
				if quick(func(ctx context.Context) { ok, _ = w.Queue.Acquire(ctx, p, token) }); ok {
					pctx, cancel := context.WithCancel(ctx)
					owned[p] = lease{token, cancel}
					wg.Add(1)
					go func() {
						defer wg.Done()
						w.consume(pctx, p)
						// Released only once the loop has really stopped.
						w.Queue.Release(context.WithoutCancel(pctx), p, token)
					}()
				}
			}
			for p := range owned { // a new worker joined: hand some over
				if len(owned) <= share {
					break
				}
				drop(p)
			}
		}
		sleep(ctx, time.Second)
	}
	wg.Wait()
	w.Queue.Leave(context.WithoutCancel(ctx), w.ID)
}

func (w *Worker) consume(ctx context.Context, p int) {
	recovering := true
	for ctx.Err() == nil {
		var msgs []queue.Message
		var err error
		if recovering {
			// Whatever the previous owner read but did not finish comes first.
			if msgs, err = w.Queue.Unacked(ctx, p, w.ID); err == nil && len(msgs) == 0 {
				recovering = false
			}
		} else {
			msgs, err = w.Queue.Next(ctx, p, w.ID)
		}
		if err != nil {
			recovering = true // unsure what we hold; ask again
			if redis.HasErrorPrefix(err, "NOGROUP") {
				w.Queue.Init(ctx) // Redis lost its data; PostgreSQL did not
			}
			sleep(ctx, 200*time.Millisecond)
			continue
		}
		for _, m := range msgs {
			// In place, not re-queued: a later event of the same account must
			// not overtake this one while it is being retried.
			for attempt := 1; ; attempt++ {
				err := w.handle(ctx, p, m)
				if err == nil {
					break
				}
				if ctx.Err() != nil {
					return // unacknowledged, so the next owner gets it
				}
				obs.Events.WithLabelValues("retry").Inc()
				slog.Warn("transient failure, will retry", "partition", p, "attempt", attempt, "err", err)
				sleep(ctx, min(100*time.Millisecond<<min(attempt, 6), 5*time.Second))
			}
		}
	}
}

// handle returns nil once the message is settled one way or another. Any error
// means "try again".
func (w *Worker) handle(ctx context.Context, p int, m queue.Message) (failed error) {
	// The gap between this span and the one before it is the time in the buffer.
	ctx, span := obs.Start(ctx, m.Traceparent, "worker: handle event", trace.SpanKindConsumer, attribute.Int("partition", p))
	defer func() { span.Finish(failed) }()

	ev, err := event.Parse(m.Body)
	if err != nil { // the gateway checks this, but the buffer is not a trust boundary
		return w.bury(ctx, p, m, nil, "INVALID_IN_BUFFER", err.Error(), "")
	}
	outs, stack, err := w.apply(ctx, p, ev, m)
	if stack != "" {
		return w.bury(ctx, p, m, &ev, "WORKER_PANIC", err.Error(), stack)
	}
	if err != nil {
		if store.IsMessageFault(err) {
			return w.bury(ctx, p, m, &ev, "DATABASE_REFUSED", err.Error(), "")
		}
		return err
	}

	if w.KillAfterCommit {
		syscall.Kill(os.Getpid(), syscall.SIGKILL)
		select {} // SIGKILL is on its way; do nothing more
	}

	for _, o := range outs {
		var err error
		switch o.Status {
		case store.Held: // not finished: a duplicate still gets 409
			err = w.Queue.SetState(ctx, o.Event.AccountID, o.Event.EventID, queue.InFlight, o.Fingerprint, "")
		case store.Rejected: // may be sent again, corrected
			err = w.Queue.Forget(ctx, o.Event.AccountID, o.Event.EventID)
		default:
			err = w.Queue.SetState(ctx, o.Event.AccountID, o.Event.EventID, queue.Done, o.Fingerprint, o.Result)
		}
		if err != nil {
			return err
		}
		label := o.Status
		if o.Duplicate {
			label = "DUPLICATE"
		}
		obs.Events.WithLabelValues(label).Inc()
		span.AddEvent(label, trace.WithAttributes(attribute.String("event.type", o.Event.Type)))
		slog.Debug("event", "outcome", label, "event_id", o.Event.EventID, "account_id", o.Event.AccountID, "trace_id", obs.TraceID(m.Traceparent))
	}
	return w.Queue.Finish(ctx, p, m.ID)
}

// apply turns a panic into an error with a stack trace. One bad message must
// not take down a process that is serving other partitions.
func (w *Worker) apply(ctx context.Context, p int, ev event.Event, m queue.Message) (outs []store.Outcome, stack string, err error) {
	defer func() {
		if r := recover(); r != nil {
			stack, err = string(debug.Stack()), fmt.Errorf("panic: %v", r)
		}
	}()
	ctx, span := obs.Start(ctx, "", "postgres: ledger transaction", trace.SpanKindClient)
	defer func() { span.Finish(err) }()
	outs, err = w.Store.Apply(ctx, strconv.Itoa(p), ev, m.Body, span.Traceparent())
	return outs, "", err
}

func (w *Worker) bury(ctx context.Context, p int, m queue.Message, ev *event.Event, reason, detail, stack string) error {
	if err := w.Store.DeadLetter(ctx, reason, detail, stack, m.Body, m.Traceparent); err != nil {
		return err
	}
	if ev != nil {
		if err := w.Queue.Forget(ctx, ev.AccountID, ev.EventID); err != nil {
			return err
		}
	}
	obs.Events.WithLabelValues("DLQ").Inc()
	return w.Queue.Finish(ctx, p, m.ID)
}

// Housekeeping runs the background jobs. Every worker runs them; each is safe
// to run in several places at once.
func (w *Worker) Housekeeping(ctx context.Context) {
	go func() { // poison pills: buffer -> DLQ table
		for ctx.Err() == nil {
			msgs, err := w.Queue.UnackedPoison(ctx, w.ID)
			if err == nil && len(msgs) == 0 {
				msgs, err = w.Queue.NextPoison(ctx, w.ID)
			}
			for _, m := range msgs {
				if err = w.Store.DeadLetter(ctx, m.Code, m.Detail, "", m.Body, m.Traceparent); err == nil {
					err = w.Queue.FinishPoison(ctx, m.ID)
				}
			}
			if err != nil && ctx.Err() == nil {
				slog.Warn("poison mover", "err", err)
				if redis.HasErrorPrefix(err, "NOGROUP") {
					w.Queue.Init(ctx)
				}
				sleep(ctx, time.Second)
			}
		}
	}()
	for ctx.Err() == nil {
		expired, err := w.Store.ExpireHeld(ctx)
		if err != nil && !errors.Is(err, context.Canceled) {
			slog.Warn("expire held", "err", err)
		}
		for _, ev := range expired {
			w.Queue.Forget(ctx, ev.AccountID, ev.EventID)
		}
		if counts, err := w.Store.DLQCounts(ctx); err == nil {
			for q, n := range counts {
				obs.DLQCount.WithLabelValues(q).Set(float64(n))
			}
		}
		sleep(ctx, time.Second)
	}
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
