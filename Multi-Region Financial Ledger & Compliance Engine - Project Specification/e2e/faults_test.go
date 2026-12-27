package e2e

// Faults that a review found after the first version, one test for each.

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"ledger/internal/event"
	"ledger/internal/store"
)

// An operator replays an item that is still wrong. The worker refuses it again,
// sometimes before the item is closed. Either way one open item must remain.
func TestReplayedItemNeverVanishes(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.accept(s.event("CREATED", "a1", "p1", "10.00"), s.event("SETTLED", "a1", "p1", "11.00"))
	open := func() int64 { return s.count(`SELECT count(*) FROM dlq WHERE status = 'OPEN'`) }
	refusals := func() int64 { return s.count(`SELECT coalesce(sum(seen),0) FROM dlq`) }
	s.eventually("refused", func() bool { return open() == 1 })
	for i := range int64(15) {
		s.cli("dlq", "replay", "-operator", "ana", fmt.Sprint(s.count(`SELECT id FROM dlq WHERE status = 'OPEN'`)))
		s.eventually("refused again", func() bool { return refusals() == i+2 && s.backlog() == 0 })
		if open() != 1 {
			t.Fatalf("replay %d: the item is gone from the operator's list", i+1)
		}
	}
}

// Redis remembers finished events only for a while. PostgreSQL remembers them
// for good, so a very late duplicate is still recognised.
func TestRedisForgetsFinishedEvents(t *testing.T) {
	s := newStack(t, "DONE_TTL=1s")
	s.worker()
	settled := s.event("SETTLED", "a1", "p1", "10.00")
	s.accept(s.event("CREATED", "a1", "p1", "10.00"), settled)
	s.eventually("posted", func() bool { return s.count(`SELECT count(*) FROM ledger_entries`) == 1 && s.backlog() == 0 })
	s.within(5*time.Second, "Redis to let go of finished events", func() bool { return len(s.redisKeys("*idem*")) == 0 })
	s.want("late duplicate", s.send(settled), 202)
	s.within(5*time.Second, "the answer to be cached again", func() bool { return s.send(settled) == 200 })
	s.want("still one posting", s.count(`SELECT count(*) FROM ledger_entries`), int64(1))
}

// Above 80% of its memory limit, new payments wait and settlements still pass.
func TestMemoryPressure(t *testing.T) {
	s := newStack(t)
	// Ballast, so that a few connections more or less cannot tip the balance. One
	// full node out of three is enough to hold new payments back.
	must(t, s.redis.SetRange(ctx, "ballast", 20<<20, "x").Err())
	defer s.redis.Del(ctx, "ballast")
	node, err := s.redis.MasterForKey(ctx, "ballast")
	must(t, err)
	var used int64
	fmt.Sscan(node.InfoMap(ctx, "memory").Item("Memory", "used_memory"), &used)
	defer node.ConfigSet(ctx, "maxmemory", "0")
	waiting := s.event("CREATED", "early", "p", "1.00") // no worker runs, so it stays in flight
	s.accept(waiting)
	must(t, node.ConfigSet(ctx, "maxmemory", fmt.Sprint(used*115/100)).Err())
	n := 0
	created := func() int { n++; return s.send(s.event("CREATED", "a"+strconv.Itoa(n), "p", "1.00")) }
	s.within(5*time.Second, "new payments to be refused", func() bool { return created() == 429 })
	s.want("a settlement", s.send(s.event("SETTLED", "b", "p", "1.00")), 202)
	s.want("a duplicate is no new work", s.send(waiting), 409)
	must(t, node.ConfigSet(ctx, "maxmemory", "0").Err())
	s.within(5*time.Second, "new payments to be welcome again", func() bool { return created() == 202 })
}

// The CRM has one standing per customer. One good payment must not hide a bad one.
func TestOneStandingPerCustomer(t *testing.T) {
	s := newStack(t)
	s.worker()
	pay := func(p string) { s.accept(s.event("CREATED", "a1", p, "10.00"), s.event("SETTLED", "a1", p, "10.00")) }
	s.faults(`{"objects":"fail"}`)
	pay("p1")
	s.eventually("p1 compensated", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATED'`) == 1 })
	s.faults(`{}`)
	pay("p2")
	s.eventually("p2 completed", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == 1 })
	s.want("p1 is still open, so the CRM", s.outside().Standing["a1"], "PENDING_RECONCILIATION")
	if out, err := s.cli("dlq", "replay", "-operator", "ana", "1"); err != nil {
		t.Fatal(out)
	}
	s.eventually("p1 completed", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == 2 })
	s.want("nothing open, so the CRM", s.outside().Standing["a1"], "ACTIVE")
}

// The same rule while replays and new payments of the same customers overlap.
func TestStandingSettlesUnderOverlap(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.worker()
	pay := func(i int) {
		acc, p := "a"+strconv.Itoa(i%3), "p"+strconv.Itoa(i)
		s.accept(s.event("CREATED", acc, p, "1.00"), s.event("SETTLED", acc, p, "1.00"))
	}
	crm := func(want string) {
		s.t.Helper()
		for i := range 3 {
			s.want(fmt.Sprintf("CRM for a%d", i), s.outside().Standing["a"+strconv.Itoa(i)], want)
		}
	}
	s.faults(`{"objects":"fail"}`)
	for i := range 4 {
		pay(i)
	}
	s.eventually("all compensated", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATED'`) == 4 })
	crm("PENDING_RECONCILIATION")
	s.faults(`{}`)
	var wg sync.WaitGroup
	for id := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if out, err := s.cli("dlq", "replay", "-operator", "ana", strconv.Itoa(id+1)); err != nil {
				t.Error(out)
			}
		}()
		pay(4 + id)
	}
	wg.Wait()
	s.eventually("all completed", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == 8 })
	s.want("unreconciled payments", s.count(`SELECT count(*) FROM payments WHERE standing <> 'OK'`), int64(0))
	crm("ACTIVE")
}

// The worst timing, on purpose. The CRM is slow with p2's ACTIVE and only stores
// it after p1's rollback has already been written. p2 has to notice and correct it.
func TestSlowCRMWriteIsCorrected(t *testing.T) {
	s := newStack(t)
	var mu sync.Mutex
	standing, writes, p1Failures := "", 0, 0
	rolledBack := make(chan struct{})
	crm := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		defer mu.Unlock()
		switch {
		case strings.HasSuffix(r.URL.Path, "/p1.pdf"):
			p1Failures++
			http.Error(w, "no", 500)
		case strings.HasPrefix(r.URL.Path, "/crm/"):
			writes++
			n := writes
			if n == 2 { // p2's; p1 wrote the first one
				mu.Unlock()
				<-rolledBack
				mu.Lock()
			}
			var b struct{ Standing string }
			json.Unmarshal(body, &b)
			if standing = b.Standing; n == 3 {
				close(rolledBack)
			}
		}
	}))
	defer crm.Close()
	s.worker("DOWNSTREAM_URL="+crm.URL, "DOWNSTREAM_TIMEOUT=30s")
	s.accept(s.event("CREATED", "a1", "p1", "1.00"), s.event("SETTLED", "a1", "p1", "1.00"))
	s.eventually("p1 failing", func() bool { mu.Lock(); defer mu.Unlock(); return p1Failures > 0 })
	s.accept(s.event("CREATED", "a1", "p2", "1.00"), s.event("SETTLED", "a1", "p2", "1.00"))
	s.eventually("both finished", func() bool {
		return s.count(`SELECT count(*) FROM sagas WHERE (payment_id, status) IN (('p1','COMPENSATED'), ('p2','COMPLETED'))`) == 2
	})
	s.want("CRM", standing, "PENDING_RECONCILIATION")
}

// A second failure is news. On-call must hear about it again.
func TestReplayThatFailsAgainAlertsAgain(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.faults(`{"objects":"fail"}`)
	s.accept(s.event("CREATED", "a1", "p1", "10.00"), s.event("SETTLED", "a1", "p1", "10.00"))
	compensated := func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATED'`) == 1 }
	s.eventually("compensated", compensated)
	if out, err := s.cli("dlq", "replay", "-operator", "ana", "1"); err != nil {
		t.Fatal(out)
	}
	s.eventually("compensated again", func() bool { return s.count(`SELECT count(*) FROM dlq`) == 2 && compensated() })
	s.want("alerts", s.outside().Alerts["p1"], 2)
	s.want("CRM", s.outside().Standing["a1"], "PENDING_RECONCILIATION")
}

// Rolling back must not depend on the alert service, nor the other way round.
func TestRollbackWithoutAlertService(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.faults(`{"objects":"fail","oncall":"fail"}`)
	s.accept(s.event("CREATED", "a1", "p1", "10.00"), s.event("SETTLED", "a1", "p1", "10.00"))
	s.eventually("compensating", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATING'`) == 1 })
	s.within(5*time.Second, "the CRM to be rolled back", func() bool { return s.outside().Standing["a1"] == "PENDING_RECONCILIATION" })
	s.faults(`{}`)
	s.eventually("compensated", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATED'`) == 1 })
	s.want("the alert was sent late, once", s.outside().Alerts["p1"], 1)
}

// "ledger verify" must notice damage done behind the application's back.
func TestVerifyFindsDamage(t *testing.T) {
	s := newStack(t)
	w := s.worker()
	s.accept(s.event("CREATED", "a1", "p1", "119.00"), s.event("SETTLED", "a1", "p1", "119.00"), s.event("CREATED", "a1", "p2", "5.00"))
	s.eventually("applied", func() bool { return s.count(`SELECT count(*) FROM events WHERE status = 'APPLIED'`) == 3 })
	w.kill9()
	s.booksHold()
	conn, err := s.store.DB.Acquire(ctx)
	must(t, err)
	defer conn.Release()
	run := func(sql string) { t.Helper(); _, err := conn.Exec(ctx, sql); must(t, err) }
	run(`SET session_replication_role = replica`) // triggers off, as an intruder would
	for _, c := range []struct{ name, damage, undo string }{
		{"balance row deleted", `DELETE FROM account_balances`, `INSERT INTO account_balances VALUES ('a1','EUR',-11900,1)`},
		{"settled amount changed", `UPDATE payments SET amount = 1 WHERE payment_id = 'p1'`, `UPDATE payments SET amount = 11900 WHERE payment_id = 'p1'`},
		{"open amount changed", `UPDATE payments SET amount = 1 WHERE payment_id = 'p2'`, `UPDATE payments SET amount = 500 WHERE payment_id = 'p2'`},
		{"refund without an entry", `UPDATE payments SET state = 'REFUNDED' WHERE payment_id = 'p1'`, `UPDATE payments SET state = 'SETTLED' WHERE payment_id = 'p1'`},
		{"legs added to an old entry", `INSERT INTO journal_postings (ledger_entry_id, ledger_account, currency, amount, direction)
			SELECT id, 'x', 'EUR', v.a, v.d FROM ledger_entries, (VALUES (-7,'DEBIT'),(7,'CREDIT')) v(a,d)`, `DELETE FROM journal_postings WHERE ledger_account = 'x'`},
		{"revenue moved to a made-up account", `UPDATE journal_postings SET ledger_account = 'x' WHERE ledger_account = 'revenue_clearing'`,
			`UPDATE journal_postings SET ledger_account = 'revenue_clearing' WHERE ledger_account = 'x'`},
		{"all events deleted", `CREATE TEMP TABLE kept AS TABLE events; DELETE FROM events`, `INSERT INTO events TABLE kept; DROP TABLE kept`},
		{"all payments deleted", `CREATE TEMP TABLE kept AS TABLE payments; DELETE FROM payments`, `INSERT INTO payments TABLE kept; DROP TABLE kept`},
		{"open payment deleted", `CREATE TEMP TABLE kept AS SELECT * FROM payments WHERE payment_id = 'p2'; DELETE FROM payments WHERE payment_id = 'p2'`,
			`INSERT INTO payments TABLE kept; DROP TABLE kept`},
	} {
		run(c.damage)
		if bad, err := s.store.Verify(ctx); err != nil || len(bad) == 0 {
			t.Errorf("%s: not noticed (%v)", c.name, err)
		}
		run(c.undo)
		s.booksHold()
	}
}

// Eight workers get the same event at the same moment. This needs no Redis: it
// is what PostgreSQL alone must guarantee when a lease goes wrong.
func TestSameEventInParallel(t *testing.T) {
	s := newStack(t)
	const payments, racers = 60, 8
	for i := range payments {
		for _, typ := range []string{"CREATED", "SETTLED"} {
			b, _ := json.Marshal(s.event(typ, "a"+strconv.Itoa(i%5), "p"+strconv.Itoa(i), "3.00"))
			ev, err := event.Parse(b)
			must(t, err)
			var mu sync.Mutex
			var wg sync.WaitGroup
			first := 0
			for range racers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					outs, err := s.store.Apply(ctx, "0", ev, b, "")
					mu.Lock()
					defer mu.Unlock()
					if err != nil {
						t.Errorf("%s: %v", ev.EventID, err)
					} else if outs[0].Status != store.Applied {
						t.Errorf("%s: %s", ev.EventID, outs[0].Status)
					} else if !outs[0].Duplicate {
						first++
					}
				}()
			}
			wg.Wait()
			s.want(ev.EventID+" applied for real", first, 1)
		}
	}
	s.want("postings", s.count(`SELECT count(*) FROM ledger_entries`), int64(payments))
	s.want("dead letters", s.count(`SELECT count(*) FROM dlq`), int64(0))
	s.booksHold()
}

// A runner freezes past its lease and another takes the saga over. When the
// first one wakes up, its late save must change nothing.
func TestFrozenSagaRunnerIsFenced(t *testing.T) {
	s := newStack(t)
	for _, typ := range []string{"CREATED", "SETTLED"} {
		b, _ := json.Marshal(s.event(typ, "a1", "p1", "3.00"))
		ev, _ := event.Parse(b)
		_, err := s.store.Apply(ctx, "0", ev, b, "")
		must(t, err)
	}
	frozen, err := s.store.ClaimSaga(ctx)
	must(t, err)
	_, err = s.store.DB.Exec(ctx, `UPDATE sagas SET lease_until = now() - interval '1 second'`)
	must(t, err)
	next, err := s.store.ClaimSaga(ctx)
	must(t, err)
	next.Step = 2
	must(t, s.store.SaveSaga(ctx, next, 0, "", ""))
	frozen.Step, frozen.Status = 0, "COMPENSATING"
	must(t, s.store.SaveSaga(ctx, frozen, 0, "SAGA_FAILED", "PENDING_RECONCILIATION"))
	s.want("saga", s.text(`SELECT status || ' ' || step FROM sagas`), "RUNNING 2")
	s.want("payment", s.text(`SELECT standing FROM payments`), "OK")
	s.want("dead letters", s.count(`SELECT count(*) FROM dlq`), int64(0))
}

// Retry-After follows the workers: long while nobody works, shorter as they catch up.
func TestRetryAfterFollowsTheDrain(t *testing.T) {
	s := newStack(t, "PARTITIONS=1", "BACKLOG_SOFT=1", "ACCOUNT_RATE=100000", "ACCOUNT_BURST=100000")
	var wg sync.WaitGroup
	for g := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range 125 {
				id := fmt.Sprintf("%d_%d", g, i)
				s.send(s.event("SETTLED", "a"+id, "p"+id, "1.00")) // held, but still work for the worker
			}
		}()
	}
	wg.Wait()
	ask := func() int {
		b, _ := json.Marshal(s.event("CREATED", "x", "x", "1.00"))
		res := s.raw(b, 0, nil)
		if res.StatusCode != http.StatusTooManyRequests {
			return 0
		}
		n, _ := strconv.Atoi(res.Header.Get("Retry-After"))
		return n
	}
	s.want("nobody is draining", ask(), 30)
	s.worker()
	var seen []int
	s.eventually("room", func() bool {
		n := ask()
		if n > 0 && (len(seen) == 0 || seen[len(seen)-1] != n) {
			seen = append(seen, n)
		}
		return n == 0
	})
	t.Logf("Retry-After over time: %v", seen)
	if len(seen) < 3 || seen[len(seen)-1] >= seen[1] {
		t.Errorf("Retry-After did not follow the drain: %v", seen)
	}
}

// Discarding a failed payment means "a person has dealt with it". The customer's
// flag must go, unless another payment still needs it. Here the CRM is down
// when the operator decides, and the worker is killed before it can say so.
func TestDiscardClearsTheFlag(t *testing.T) {
	s := newStack(t)
	w := s.worker()
	s.faults(`{"objects":"fail"}`)
	for _, p := range []string{"p1", "p2"} {
		s.accept(s.event("CREATED", "a1", p, "10.00"), s.event("SETTLED", "a1", p, "10.00"))
	}
	s.eventually("both compensated", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATED'`) == 2 })
	discard := func(p string) {
		t.Helper()
		id := s.text(`SELECT d.id::text FROM dlq d JOIN sagas g ON g.id = d.saga_id WHERE g.payment_id = $1`, p)
		if out, err := s.cli("dlq", "discard", "-operator", "ana", "-rationale", "receipt sent by post", id); err != nil {
			t.Fatal(out)
		}
	}
	waiting := func() int64 {
		return s.count(`SELECT count(*) FROM sagas WHERE status NOT IN ('COMPLETED','COMPENSATED','CLOSED')`)
	}

	s.faults(`{"crm":"fail"}`)
	discard("p1")
	s.want("p1 is no longer open", s.text(`SELECT standing FROM payments WHERE payment_id = 'p1'`), "OK")
	w.kill9()
	s.faults(`{}`)
	s.worker()
	s.eventually("the CRM is told", func() bool { return waiting() == 0 })
	s.want("p2 is still open, so the CRM", s.outside().Standing["a1"], "PENDING_RECONCILIATION")
	discard("p2")
	s.within(20*time.Second, "the CRM to be ACTIVE", func() bool { return s.outside().Standing["a1"] == "ACTIVE" })
	s.eventually("nothing left to do", func() bool { return waiting() == 0 })
	s.want("no late e-mail", s.outside().Notifications["p1"], 0)
	s.booksHold()
}

// Discard and replay pressed at the same moment: one wins, and the CRM agrees.
func TestDiscardRacesReplay(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.faults(`{"objects":"fail"}`)
	const n = 5
	for i := range n {
		id := strconv.Itoa(i)
		s.accept(s.event("CREATED", "a"+id, "p"+id, "1.00"), s.event("SETTLED", "a"+id, "p"+id, "1.00"))
	}
	s.eventually("all compensated", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATED'`) == n })
	s.faults(`{}`)
	items, err := s.store.DLQ(ctx, `status = 'OPEN'`)
	must(t, err)
	discarded := int64(0)
	for _, item := range items {
		var wg sync.WaitGroup
		var replayErr, discardErr error
		var closed int64
		wg.Add(2)
		go func() { defer wg.Done(); replayErr = s.store.MarkReplayed(ctx, item, "ana", "again") }()
		go func() {
			defer wg.Done()
			closed, discardErr = s.store.Discard(ctx, []int64{item.ID}, "ben", "handled by phone")
		}()
		wg.Wait()
		must(t, discardErr)
		if (replayErr == nil) == (closed == 1) {
			t.Errorf("item %d: replay error %v, discarded %d", item.ID, replayErr, closed)
		}
		discarded += closed
	}
	s.eventually("all sagas finished", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status IN ('COMPLETED','CLOSED')`) == n })
	s.want("discarded sagas closed", s.count(`SELECT count(*) FROM sagas WHERE status = 'CLOSED'`), discarded)
	for i := range n {
		s.want("CRM", s.outside().Standing["a"+strconv.Itoa(i)], "ACTIVE")
	}
	t.Logf("%d discarded, %d replayed", discarded, n-discarded)
}

// A runner is still rolling back when the operator discards. Its late save must
// not undo that decision.
func TestDiscardDuringRollback(t *testing.T) {
	s := newStack(t)
	for _, typ := range []string{"CREATED", "SETTLED"} {
		b, _ := json.Marshal(s.event(typ, "a1", "p1", "3.00"))
		ev, _ := event.Parse(b)
		_, err := s.store.Apply(ctx, "0", ev, b, "")
		must(t, err)
	}
	g, err := s.store.ClaimSaga(ctx)
	must(t, err)
	g.Status = "COMPENSATING"
	must(t, s.store.SaveSaga(ctx, g, 0, "SAGA_FAILED", "PENDING_RECONCILIATION"))
	g, err = s.store.ClaimSaga(ctx)
	must(t, err)
	_, err = s.store.Discard(ctx, []int64{1}, "ana", "handled by phone")
	must(t, err)
	g.Status = "COMPENSATED"
	must(t, s.store.SaveSaga(ctx, g, 0, "", ""))
	s.want("saga", s.text(`SELECT status FROM sagas`), "CLOSING")
	s.want("payment", s.text(`SELECT standing FROM payments`), "OK")
}

func TestReceiptShowsAmountAndTax(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.accept(s.event("CREATED", "a1", "p1", "119.00"), s.event("SETTLED", "a1", "p1", "119.00"))
	s.eventually("completed", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == 1 })
	_, doc := s.s3("GET", "/a1/p1.pdf")
	for _, line := range []string{"%PDF-1.4", "(Payment: p1)", "(Amount: 119.00 EUR)", "(Tax included: 19.00 EUR)"} {
		s.want(line, strings.Contains(doc, line), true)
	}
}

// Storage keeps the file but its answer gets lost, so we store it again. There
// must be one receipt, and it must not have changed.
func TestLostStorageAnswer(t *testing.T) {
	s := newStack(t)
	s.worker("DOWNSTREAM_TIMEOUT=500ms")
	s.faults(`{"objects":"lose-answer"}`)
	s.accept(s.event("CREATED", "a1", "p1", "119.00"), s.event("SETTLED", "a1", "p1", "119.00"))
	s.eventually("a timeout", func() bool { return strings.Contains(s.text(`SELECT last_error FROM sagas`), "step 1") })
	code, first := s.s3("GET", "/a1/p1.pdf")
	s.want("stored although we saw a timeout", code, 200)
	s.want("no e-mail yet", s.outside().Notifications["p1"], 0)
	s.faults(`{}`)
	s.eventually("completed", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == 1 })
	_, last := s.s3("GET", "/a1/p1.pdf")
	s.want("same bytes", first == last && strings.HasPrefix(last, "%PDF"), true)
	_, list := s.s3("GET", "?list-type=2")
	s.want("files in storage", strings.Count(list, "<Key>"), 1)
}

// Workers come and go while others are busy. A new one must find the tables as
// they are, and not fight the running transactions over them.
func TestWorkersStartUnderLoad(t *testing.T) {
	s := newStack(t, "ACCOUNT_RATE=100000", "ACCOUNT_BURST=100000")
	s.worker()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for g := range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					id := fmt.Sprintf("%d_%d", g, i)
					s.accept(s.event("CREATED", "a"+id, "p"+id, "1.00"), s.event("SETTLED", "a"+id, "p"+id, "1.00"))
				}
			}
		}()
	}
	var started []*proc
	for range 12 {
		started = append(started, s.worker())
		time.Sleep(250 * time.Millisecond)
	}
	close(stop)
	wg.Wait()
	for i, w := range started {
		select {
		case <-w.done:
			t.Errorf("worker %d stopped: %s", i+2, w.log)
		default:
		}
	}
}
