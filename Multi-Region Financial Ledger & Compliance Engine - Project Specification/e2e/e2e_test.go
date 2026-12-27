package e2e

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

var ctx = context.Background()

// ===== Spec section 4: the four required failure modes =====

// 4.1: 5,000 copies of one settlement from 50 threads. One posting.
func TestThunderingHerd(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.worker()
	s.accept(s.event("CREATED", "a1", "p1", "100.00"))
	b, _ := json.Marshal(s.event("SETTLED", "a1", "p1", "100.00"))

	codes := map[int]int{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				code := s.raw(b, 0, nil).StatusCode
				mu.Lock()
				codes[code]++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	t.Logf("5,000 duplicates in %v, answers %v", time.Since(start).Round(time.Millisecond), codes)
	s.want("accepted", codes[202], 1)
	s.want("409 or cached 200", codes[409]+codes[200], 4999)
	s.eventually("settlement", func() bool { return s.count(`SELECT count(*) FROM ledger_entries`) == 1 })
	s.want("balance", s.count(`SELECT balance FROM account_balances WHERE account_id = 'a1'`), int64(-10000))
	s.eventually("notification", func() bool { return s.outside().Notifications["p1"] == 1 })
	s.booksHold()
}

// 4.2A: +4 minutes is inside the 300 s window, -6 minutes is outside.
func TestClockSkew(t *testing.T) {
	s := newStack(t)
	for i, c := range []struct {
		skew time.Duration
		want int
	}{{4 * time.Minute, 202}, {-6 * time.Minute, 401}, {6 * time.Minute, 401}, {-295 * time.Second, 202}, {-302 * time.Second, 401}, {303 * time.Second, 401}} {
		b, _ := json.Marshal(s.event("CREATED", "a1", "p"+strconv.Itoa(i), "1.00"))
		s.want(c.skew.String(), s.raw(b, c.skew, nil).StatusCode, c.want)
	}
	// The timestamp is part of the signature, so it cannot be refreshed.
	b, _ := json.Marshal(s.event("CREATED", "a1", "old", "1.00"))
	s.want("stale body, new header", s.raw(b, -time.Hour, func(r *http.Request) {
		r.Header.Set("X-Signature-Timestamp", strconv.FormatInt(time.Now().Unix(), 10))
	}).StatusCode, 401)
}

// 4.2B: the CRM accepts connections and never answers.
func TestDownstreamHang(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.faults(`{"crm":"hang"}`)
	const n = 40
	start := time.Now()
	for i := range n {
		id := strconv.Itoa(i)
		s.accept(s.event("CREATED", "a"+id, "p"+id, "5.00"), s.event("SETTLED", "a"+id, "p"+id, "5.00"))
	}
	s.eventually("all postings", func() bool { return s.count(`SELECT count(*) FROM ledger_entries`) == n })
	posted := time.Since(start)
	if posted > 3*time.Second {
		t.Errorf("the hang slowed the ledger down: %v", posted)
	}
	s.eventually("the 3 s timeout", func() bool {
		return strings.Contains(s.text(`SELECT last_error FROM sagas WHERE last_error <> '' LIMIT 1`), "Client.Timeout")
	})
	timedOut := time.Since(start)
	if timedOut < 3*time.Second || timedOut > 6*time.Second {
		t.Errorf("first timeout after %v, want about 3 s", timedOut)
	}
	calls := s.outside().Calls["crm"]
	t.Logf("%d payments posted in %v while the CRM hung; first timeout at %v; %d CRM calls before the breaker opened",
		n, posted.Round(time.Millisecond), timedOut.Round(time.Millisecond), calls)
	// 8 runners are in flight when the CRM hangs. The breaker opens on the third
	// timeout, so the first two may each start one more call. Then one probe.
	if calls > 8+2+1 {
		t.Errorf("breaker let %d calls through", calls)
	}
	// Without a breaker, 8 runners start 8 new calls every 3 s: 24 by now. With
	// one: the first 8, the two above, and a probe each time a cooldown ends. The
	// limit is a total, because the count above may be from before the two.
	time.Sleep(5 * time.Second)
	if later := s.outside().Calls["crm"]; later > 8+2+3 {
		t.Errorf("breaker is not holding: %d calls", later)
	}
	s.faults(`{}`)
	s.eventually("recovery", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == n })
	s.booksHold()
}

// 4.3: hostile payloads die at the door and are kept for an operator.
func TestPoisonPills(t *testing.T) {
	s := newStack(t)
	w := s.worker()
	good := `{"event_id":"e1","account_id":"a1","payment_id":"p1","type":"PAYMENT_SETTLED","amount":%s,"currency":"EUR"}`
	pills := []string{strings.Repeat(`{"a":`, 500) + "1" + strings.Repeat("}", 500), strings.Repeat("[", 60000), `{"broken`, `[]`}
	for _, a := range []string{`"NaN"`, `null`, `-100`, `"-1.00"`, `"abc"`, `1e400`, `{"x":1}`} {
		pills = append(pills, fmt.Sprintf(good, a))
	}
	for _, p := range pills {
		s.want(fmt.Sprintf("%.60s", p), s.raw([]byte(p), 0, nil).StatusCode, 422)
	}
	s.raw([]byte(pills[0]), 0, nil) // the same pill again: one item, seen twice
	n := int64(len(pills))
	s.eventually("items in the DLQ", func() bool { return s.count(`SELECT coalesce(sum(seen),0) FROM dlq WHERE status = 'OPEN'`) == n+1 })
	s.want("distinct items", s.count(`SELECT count(*) FROM dlq`), n)

	// Encoding problems are 400 and not DLQ material (section 1).
	s.want("bad UTF-8", s.raw([]byte("{\"a\":\"\xff\"}"), 0, nil).StatusCode, 400)
	s.want("bad content type", s.raw([]byte(`{}`), 0, func(r *http.Request) { r.Header.Set("Content-Type", "text/xml") }).StatusCode, 400)
	s.want("too large", s.raw(bytes.Repeat([]byte("x"), 70000), 0, nil).StatusCode, 413)
	// A stranger cannot fill the DLQ.
	s.want("unsigned pill", s.raw([]byte(pills[0]+" "), 0, func(r *http.Request) { r.Header.Set("X-Signature", "00") }).StatusCode, 401)

	s.accept(s.event("CREATED", "a1", "p1", "1.00"))
	s.eventually("normal work", func() bool { return s.count(`SELECT count(*) FROM payments`) == 1 })
	s.want("DLQ unchanged", s.count(`SELECT count(*) FROM dlq`), n)
	s.want("worker alive", w.ProcessState == nil, true)
}

// 4.4: SIGKILL after the COMMIT and before the ACK.
func TestSplitBrain(t *testing.T) {
	s := newStack(t)
	first := s.worker()
	s.accept(s.event("CREATED", "a1", "p1", "100.00"))
	// Wait for the acknowledgement too, or the next worker inherits this message
	// and dies on the wrong one.
	s.eventually("created and acknowledged", func() bool { return s.count(`SELECT count(*) FROM payments`) == 1 && s.backlog() == 0 })
	first.Process.Signal(syscall.SIGTERM)
	<-first.done

	// This one has no saga runners, so whatever happens after its death is
	// certainly the survivor's work.
	doomed := s.worker("CHAOS_KILL_AFTER_COMMIT=1", "SAGA_RUNNERS=0")
	s.accept(s.event("SETTLED", "a1", "p1", "100.00"))
	<-doomed.done
	s.want("killed by SIGKILL", doomed.ProcessState.Sys().(syscall.WaitStatus).Signal(), syscall.SIGKILL)
	s.want("posting was committed", s.count(`SELECT count(*) FROM ledger_entries`), int64(1))
	s.want("message was not acknowledged", s.backlog(), int64(1))
	s.want("no notification yet", s.outside().Notifications["p1"], 0)

	start := time.Now()
	survivor := s.worker("LOG_LEVEL=debug")
	s.eventually("the survivor acknowledges it", func() bool { return s.backlog() == 0 })
	s.eventually("the saga resumes", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == 1 })
	t.Logf("recovered %v after the survivor started (up to 5 s of it is the dead worker's lease)", time.Since(start).Round(time.Millisecond))
	s.want("recognised as a duplicate", strings.Contains(survivor.log.String(), `"outcome":"DUPLICATE"`), true)
	s.want("still one posting", s.count(`SELECT count(*) FROM ledger_entries`), int64(1))
	s.want("balance", s.count(`SELECT balance FROM account_balances`), int64(-10000))
	s.want("one notification", s.outside().Notifications["p1"], 1)
	s.booksHold()
}

func (s *stack) backlog() (n int64) {
	for p := range 16 {
		n += s.redis.XLen(ctx, fmt.Sprintf("{p%d}:events", p)).Val()
	}
	return n
}

// ===== The rest of the specification =====

// All 6 arrival orders of three events must end in the same place.
func TestOutOfOrder(t *testing.T) {
	s := newStack(t)
	s.worker()
	orders := [][]string{{"CREATED", "SETTLED", "REFUNDED"}, {"CREATED", "REFUNDED", "SETTLED"}, {"SETTLED", "CREATED", "REFUNDED"},
		{"SETTLED", "REFUNDED", "CREATED"}, {"REFUNDED", "CREATED", "SETTLED"}, {"REFUNDED", "SETTLED", "CREATED"}}
	for i, order := range orders {
		for _, typ := range order {
			s.accept(s.event(typ, "a"+strconv.Itoa(i), "p"+strconv.Itoa(i), "119.00"))
		}
	}
	s.eventually("everything applied", func() bool { return s.count(`SELECT count(*) FROM events WHERE status = 'APPLIED'`) == 18 })
	s.want("refunded", s.count(`SELECT count(*) FROM payments WHERE state = 'REFUNDED'`), int64(6))
	s.want("accounts not back at zero", s.count(`SELECT count(*) FROM account_balances WHERE balance <> 0 OR version <> 2`), int64(0))
	s.want("tax not back at zero", s.count(`SELECT coalesce(sum(amount),0)::bigint FROM journal_postings WHERE ledger_account LIKE 'tax%'`), int64(0))
	// A held event counts as in flight, then as done once it was applied.
	s.eventually("cached answer", func() bool { return s.send(s.event("REFUNDED", "a5", "p5", "119.00")) == 200 })
	s.booksHold()
}

func TestHoldExpiresToOperatorQueue(t *testing.T) {
	s := newStack(t)
	s.worker("HOLD_TTL=1500ms")
	s.accept(s.event("SETTLED", "a1", "p1", "10.00"))
	s.eventually("held", func() bool { return s.count(`SELECT count(*) FROM events WHERE status = 'HELD'`) == 1 })
	s.want("duplicate of a held event", s.send(s.event("SETTLED", "a1", "p1", "10.00")), 409)
	key := s.redisKeys("*idem:a1:p1_settled")[0]
	inflight := s.redis.Get(ctx, key).Val()
	s.eventually("expired", func() bool {
		return s.count(`SELECT count(*) FROM dlq WHERE queue = 'manual_intervention' AND reason = 'UNRESOLVED_DEPENDENCY'`) == 1
	})
	s.want("no money moved", s.count(`SELECT count(*) FROM ledger_entries`), int64(0))
	// Pretend the worker died right after moving it, before it updated Redis: the
	// key still says "in flight". A replay must get through all the same.
	s.eventually("key released", func() bool { return len(s.redisKeys("*idem*")) == 0 })
	must(t, s.redis.Set(ctx, key, inflight, 0).Err())
	// The missing event turns up late. The operator replays the parked one.
	s.accept(s.event("CREATED", "a1", "p1", "10.00"))
	out, err := s.cli("dlq", "replay", "-operator", "ana", "1")
	if err != nil {
		t.Fatal(out)
	}
	s.eventually("settled", func() bool { return s.count(`SELECT count(*) FROM ledger_entries`) == 1 })
	s.booksHold()
}

func TestSagaCompensationAndReplay(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.faults(`{"objects":"fail"}`)
	s.accept(s.event("CREATED", "a1", "p1", "10.00"), s.event("SETTLED", "a1", "p1", "10.00"))
	s.eventually("compensated", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATED'`) == 1 })
	o := s.outside()
	s.want("CRM", o.Standing["a1"], "PENDING_RECONCILIATION")
	s.want("payment", s.text(`SELECT standing FROM payments`), "PENDING_RECONCILIATION")
	s.want("alerts", o.Alerts["p1"], 1)
	s.want("notifications", o.Notifications["p1"], 0)
	s.want("the money stays posted", s.count(`SELECT count(*) FROM ledger_entries`), int64(1))

	s.faults(`{}`)
	if out, err := s.cli("dlq", "replay", "-operator", "ana", "1"); err != nil {
		t.Fatal(out)
	}
	s.eventually("completed", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == 1 })
	o = s.outside()
	s.want("CRM", o.Standing["a1"], "ACTIVE")
	s.want("payment", s.text(`SELECT standing FROM payments`), "OK")
	s.want("notifications", o.Notifications["p1"], 1)
	if code, _ := s.s3("GET", "/a1/p1.pdf"); code != 200 {
		t.Errorf("receipt: %d", code)
	}
	if out, err := s.cli("dlq", "replay", "-operator", "ana", "1"); err == nil {
		t.Errorf("a second replay should be refused: %s", out)
	}
}

// If compensation itself fails it must keep trying, and count it.
func TestCompensationSurvivesCRMOutage(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.faults(`{"crm":"fail"}`)
	s.accept(s.event("CREATED", "a1", "p1", "10.00"), s.event("SETTLED", "a1", "p1", "10.00"))
	s.eventually("compensating", func() bool {
		return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATING' AND attempts > 0`) == 1
	})
	s.want("flagged at once", s.text(`SELECT standing FROM payments`), "PENDING_RECONCILIATION")
	s.want("human told although the CRM is down", s.outside().Alerts["p1"], 1)
	s.faults(`{}`)
	s.eventually("compensated", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPENSATED'`) == 1 })
	s.want("CRM", s.outside().Standing["a1"], "PENDING_RECONCILIATION")
	s.want("still one alert", s.outside().Alerts["p1"], 1)
}

func TestBusinessRules(t *testing.T) {
	s := newStack(t)
	s.worker()
	reused := s.event("CREATED", "a1", "p1", "10.00")
	s.accept(reused)
	reused["amount"] = "99.00"
	s.want("event_id reused with another amount", s.send(reused), 422)
	s.accept(s.event("SETTLED", "a1", "p1", "11.00")) // created with 10.00
	s.eventually("mismatch refused", func() bool { return s.count(`SELECT count(*) FROM dlq WHERE reason = 'BUSINESS_RULE'`) == 1 })
	s.want("no posting", s.count(`SELECT count(*) FROM ledger_entries`), int64(0))
	// Refused is not final: the provider may correct it under the same ID.
	s.eventually("corrected event accepted", func() bool { return s.send(s.event("SETTLED", "a1", "p1", "10.00")) == 202 })
	s.eventually("posted", func() bool { return s.count(`SELECT count(*) FROM ledger_entries`) == 1 })
	// A second settlement under a NEW event ID is still the same payment.
	again := s.event("SETTLED", "a1", "p1", "10.00")
	again["event_id"] = "different"
	s.accept(again)
	s.eventually("second settlement refused", func() bool { return s.count(`SELECT count(*) FROM dlq WHERE reason = 'BUSINESS_RULE'`) == 2 })
	s.want("still one posting", s.count(`SELECT count(*) FROM ledger_entries`), int64(1))
	s.booksHold()
}

func TestTaxMismatchIsAudited(t *testing.T) {
	s := newStack(t)
	s.worker()
	c := s.event("CREATED", "a1", "p1", "119.00")
	c["billing_country"] = "US" // the IP is in the German sample range
	s.accept(c, s.event("SETTLED", "a1", "p1", "119.00"))
	s.eventually("posted", func() bool { return s.count(`SELECT count(*) FROM ledger_entries`) == 1 })
	s.want("risk", s.text(`SELECT risk FROM payments`), "HIGH_COMPLIANCE_RISK")
	s.want("tax", s.count(`SELECT amount FROM journal_postings WHERE ledger_account = 'tax_payable:DE'`), int64(1900))
	s.booksHold()
	// Someone with full database rights edits history. The chain shows it.
	_, err := s.store.DB.Exec(ctx, `ALTER TABLE compliance_audit DISABLE TRIGGER append_only;
		UPDATE compliance_audit SET record = replace(record, '1900', '0')`)
	must(t, err)
	if bad, _ := s.store.Verify(ctx); len(bad) == 0 {
		t.Error("tampering went unnoticed")
	}
}

// The database refuses bad books even when the application asks for them.
func TestDatabaseRefuses(t *testing.T) {
	s := newStack(t)
	entry := `INSERT INTO ledger_entries (account_id, event_id, payment_id, kind) VALUES ('a','e','p','SETTLEMENT');`
	leg := func(amount int, dir string) string {
		return fmt.Sprintf(`INSERT INTO journal_postings (ledger_entry_id, ledger_account, currency, amount, direction) SELECT id, 'x', 'EUR', %d, '%s' FROM ledger_entries;`, amount, dir)
	}
	for name, sql := range map[string]string{
		"unbalanced":             entry + leg(-100, "DEBIT") + leg(99, "CREDIT"),
		"one leg":                entry + leg(-100, "DEBIT"),
		"no legs":                entry,
		"sign against direction": entry + leg(100, "DEBIT") + leg(-100, "CREDIT"),
	} {
		if _, err := s.store.DB.Exec(ctx, sql); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := s.store.DB.Exec(ctx, entry+leg(-100, "DEBIT")+leg(100, "CREDIT")); err != nil {
		t.Fatalf("balanced entry refused: %v", err)
	}
	if _, err := s.store.DB.Exec(ctx, leg(-5, "DEBIT")+leg(5, "CREDIT")); err == nil {
		t.Error("legs were added to an entry that was already committed")
	}
	for _, sql := range []string{`UPDATE journal_postings SET amount = amount * 2`, `DELETE FROM ledger_entries`, `TRUNCATE journal_postings`} {
		if _, err := s.store.DB.Exec(ctx, sql); err == nil {
			t.Errorf("%s: accepted", sql)
		}
	}
}

func TestBackpressure(t *testing.T) {
	s := newStack(t, "PARTITIONS=1", "BACKLOG_SOFT=10", "BACKLOG_HARD=20", "ACCOUNT_RATE=5", "ACCOUNT_BURST=8")
	// No worker is running, so the buffer only fills.
	codes := map[string]int{}
	var last *http.Response
	for i := range 30 {
		id := strconv.Itoa(i)
		b, _ := json.Marshal(s.event("CREATED", "a"+id, "p"+id, "1.00"))
		last = s.raw(b, 0, nil)
		codes[fmt.Sprint("low ", last.StatusCode)]++
	}
	s.want("low priority accepted", codes["low 202"], 10)
	if n, _ := strconv.Atoi(last.Header.Get("Retry-After")); n < 1 {
		t.Error("no Retry-After")
	}
	for i := range 30 {
		id := strconv.Itoa(i)
		codes[fmt.Sprint("high ", s.send(s.event("SETTLED", "b"+id, "q"+id, "1.00")))]++
	}
	s.want("settlements accepted up to the hard limit", codes["high 202"], 10)
	s.want("shed", codes["low 429"]+codes["high 429"], 40)

	s.worker()
	s.eventually("drained", func() bool { return s.backlog() == 0 })
	accepted := 0
	for i := range 20 {
		if s.send(s.event("CREATED", "greedy", "g"+strconv.Itoa(i), "1.00")) == 202 {
			accepted++
		}
	}
	if accepted < 8 || accepted > 10 { // burst of 8, plus what refilled meanwhile
		t.Errorf("rate limit let %d through, want about 8", accepted)
	}
	s.want("another account is not affected", s.send(s.event("CREATED", "calm", "c1", "1.00")), 202)
}

func TestTraceReachesDownstream(t *testing.T) {
	s := newStack(t)
	s.worker()
	const trace = "4bf92f3577b34da6a3ce929d0e0e4736"
	s.accept(s.event("CREATED", "a1", "p1", "1.00"))
	b, _ := json.Marshal(s.event("SETTLED", "a1", "p1", "1.00"))
	s.raw(b, 0, func(r *http.Request) { r.Header.Set("traceparent", "00-"+trace+"-00f067aa0ba902b7-01") })
	s.eventually("notification", func() bool { return s.outside().Notifications["p1"] == 1 })
	for path, tp := range s.outside().Traces {
		s.want(path, strings.Contains(tp, trace), true)
	}
	s.want("stored with the event", strings.Contains(s.text(`SELECT traceparent FROM events WHERE type = 'PAYMENT_SETTLED'`), trace), true)
}

func TestDLQTool(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.accept(s.event("CREATED", "a1", "p1", "1.00"))
	bad := s.event("SETTLED", "a1", "p1", "NaN")
	s.send(bad)
	bad["event_id"] = "second"
	s.send(bad)
	s.eventually("two items", func() bool { return s.count(`SELECT count(*) FROM dlq`) == 2 })

	if out, err := s.cli("dlq", "replay", "-operator", "ana", "1"); err == nil {
		t.Errorf("replayed a payload that is still broken: %s", out)
	}
	fixed := filepath.Join(t.TempDir(), "fixed.json")
	b, _ := json.Marshal(s.event("SETTLED", "a1", "p1", "1.00"))
	os.WriteFile(fixed, b, 0o600)
	if out, err := s.cli("dlq", "replay", "-operator", "ana", "-payload", fixed, "1"); err != nil {
		t.Fatal(out)
	}
	s.eventually("posted", func() bool { return s.count(`SELECT count(*) FROM ledger_entries`) == 1 })

	if out, err := s.cli("dlq", "discard", "-operator", "ana", "-reason", "INVALID_AMOUNT"); err == nil {
		t.Errorf("discarded without a rationale: %s", out)
	}
	if out, err := s.cli("dlq", "discard", "-operator", "ana", "-rationale", "provider confirmed a test event", "-reason", "INVALID_AMOUNT"); err != nil {
		t.Fatal(out)
	}
	s.want("rationale kept", s.text(`SELECT operator || ': ' || rationale FROM dlq WHERE status = 'DISCARDED'`), "ana: provider confirmed a test event")
}

// ===== Failures the specification does not list =====

// Redis loses everything. PostgreSQL alone must still stop a second posting.
func TestRedisWiped(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.accept(s.event("CREATED", "a1", "p1", "10.00"), s.event("SETTLED", "a1", "p1", "10.00"))
	s.eventually("posted", func() bool { return s.count(`SELECT count(*) FROM ledger_entries`) == 1 && s.backlog() == 0 })
	s.wipeRedis()
	s.want("gateway no longer knows it", s.send(s.event("SETTLED", "a1", "p1", "10.00")), 202)
	s.eventually("cache rebuilt from PostgreSQL", func() bool { return s.send(s.event("SETTLED", "a1", "p1", "10.00")) == 200 })
	s.want("still one posting", s.count(`SELECT count(*) FROM ledger_entries`), int64(1))
	s.booksHold()
}

// PostgreSQL goes away. Payments must wait in the buffer, not land in the DLQ.
func TestDatabaseOutage(t *testing.T) {
	s := newStack(t)
	s.worker()
	s.accept(s.event("CREATED", "a1", "p1", "10.00"))
	s.eventually("created", func() bool { return s.count(`SELECT count(*) FROM payments`) == 1 })
	_, err := s.admin.Exec(ctx, "ALTER DATABASE "+s.dbName+" ALLOW_CONNECTIONS false")
	must(t, err)
	_, err = s.admin.Exec(ctx, `SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = $1`, s.dbName)
	must(t, err)
	s.accept(s.event("SETTLED", "a1", "p1", "10.00")) // the front door stays open
	time.Sleep(3 * time.Second)
	s.want("waiting in the buffer", s.backlog(), int64(1))
	_, err = s.admin.Exec(ctx, "ALTER DATABASE "+s.dbName+" ALLOW_CONNECTIONS true")
	must(t, err)
	s.eventually("posted after recovery", func() bool { return s.text(`SELECT count(*)::text FROM ledger_entries`) == "1" })
	s.want("nothing in the DLQ", s.count(`SELECT count(*) FROM dlq`), int64(0))
}

// Everything at once: shuffled events, duplicates, and a random kill -9 every
// second. The final books must be exact, to the cent.
func TestSoakWithRandomKills(t *testing.T) {
	s := newStack(t, "ACCOUNT_RATE=100000", "ACCOUNT_BURST=100000", "BACKLOG_SOFT=100000", "BACKLOG_HARD=100000")
	workers := []*proc{s.worker(), s.worker(), s.worker()}
	const accounts, payments = 40, 1000
	want := map[string]int64{}
	var events []ev
	for i := range payments {
		acc, pay := "a"+strconv.Itoa(i%accounts), "p"+strconv.Itoa(i)
		cents := int64(1 + rand.IntN(50000))
		amount := fmt.Sprintf("%d.%02d", cents/100, cents%100)
		types := []string{"CREATED", "SETTLED"}
		if i%5 == 0 {
			types = append(types, "REFUNDED")
		} else {
			want[acc] -= cents
		}
		for _, typ := range types {
			e := s.event(typ, acc, pay, amount)
			for range 1 + rand.IntN(3) { // up to three deliveries of each
				events = append(events, e)
			}
		}
	}
	rand.Shuffle(len(events), func(i, j int) { events[i], events[j] = events[j], events[i] })

	stop, killed := make(chan struct{}), 0
	var killer sync.WaitGroup
	killer.Add(1)
	go func() {
		defer killer.Done()
		for {
			select {
			case <-stop:
				return
			case <-time.After(time.Second):
				i := rand.IntN(len(workers))
				workers[i].kill9()
				workers[i] = s.worker()
				killed++
			}
		}
	}()
	next := make(chan ev)
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for e := range next {
				if code := s.send(e); code != 202 && code != 409 && code != 200 {
					t.Errorf("unexpected answer %d", code)
				}
				time.Sleep(20 * time.Millisecond) // spread the load across several kills
			}
		}()
	}
	for _, e := range events {
		next <- e
	}
	close(next)
	wg.Wait()
	time.Sleep(2 * time.Second)
	close(stop)
	killer.Wait()

	distinct := int64(payments*2 + payments/5)
	s.eventually("all events applied", func() bool { return s.count(`SELECT count(*) FROM events WHERE status = 'APPLIED'`) == distinct })
	s.eventually("all sagas done", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status <> 'COMPLETED'`) == 0 })
	t.Logf("%d deliveries of %d events, %d workers killed", len(events), distinct, killed)
	for acc, cents := range want {
		s.want("balance of "+acc, s.count(`SELECT balance FROM account_balances WHERE account_id = $1`, acc), cents)
	}
	for pay, n := range s.outside().Notifications {
		s.want("notifications for "+pay, n, 1)
	}
	s.want("dead letters", s.count(`SELECT count(*) FROM dlq`), int64(0))
	s.booksHold()
}
