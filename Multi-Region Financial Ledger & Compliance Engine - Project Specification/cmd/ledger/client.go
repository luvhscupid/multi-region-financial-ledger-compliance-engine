package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"

	"ledger/internal/event"
	"ledger/internal/gateway"
	"ledger/internal/obs"
	"ledger/internal/queue"
	"ledger/internal/store"
)

// replay sends a dead letter through the system again. It is safe to press
// twice: a replay is just another delivery, and deliveries are idempotent.
func replay(ctx context.Context, s *store.Store, q *queue.Queue, id int64, operator string, fixed []byte) error {
	items, err := s.DLQ(ctx, `id = $1 AND status = 'OPEN'`, id)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return fmt.Errorf("item %d is not open", id)
	}
	item, note := items[0], "replayed as is"
	if item.SagaID == nil {
		body := item.Payload
		if fixed != nil {
			body, note = fixed, "replayed with a corrected payload"
		}
		ev, err := event.Parse(body)
		if err != nil {
			return fmt.Errorf("still not valid (%w); pass a corrected file with -payload", err)
		}
		res, err := q.Publish(ctx, ev, body, item.Traceparent, queue.Force)
		if err != nil {
			return err
		}
		if res.Verdict == queue.Mismatch {
			return errors.New("this event_id is already taken by different content; send the correction under a new event_id")
		}
	}
	return s.MarkReplayed(ctx, item, operator, note)
}

type client struct {
	url, provider string
	secret        []byte
	http          *http.Client
	lastTrace     string
}

func newClient() *client {
	return &client{url: env("GATEWAY_URL", "http://localhost:8080"), provider: "acmepay", secret: secrets()["acmepay"],
		http: &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 256}}}
}

func (c *client) post(ctx context.Context, body []byte) (int, string, error) {
	ctx, span := obs.Start(ctx, "", "provider: send webhook", trace.SpanKindClient)
	defer span.Finish(nil)
	c.lastTrace = obs.TraceID(span.Traceparent())
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	req, err := http.NewRequestWithContext(ctx, "POST", c.url+"/v1/webhooks", bytes.NewReader(body))
	if err != nil {
		return 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("traceparent", span.Traceparent())
	req.Header.Set("X-Provider", c.provider)
	req.Header.Set("X-Signature-Timestamp", ts)
	req.Header.Set("X-Signature", gateway.Sign(c.secret, ts, body))
	res, err := c.http.Do(req)
	if err != nil {
		return 0, "", err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	return res.StatusCode, strings.TrimSpace(string(b)), err
}

func body(id, acc, pay, typ, amount, billing, ip string) []byte {
	b, _ := json.Marshal(map[string]string{"event_id": id, "account_id": acc, "payment_id": pay, "type": typ,
		"amount": amount, "currency": "EUR", "billing_country": billing, "customer_ip": ip})
	return b
}

// runSend signs and sends a payload from a file or stdin.
func runSend(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("send", flag.ExitOnError)
	file := fs.String("f", "/dev/stdin", "JSON file")
	fs.Parse(args)
	b, err := os.ReadFile(*file)
	check(err)
	c := newClient()
	code, res, err := c.post(ctx, b)
	check(err)
	fmt.Println(code, res)
	fmt.Println("trace: http://localhost:16686/trace/" + c.lastTrace)
}

// runDemo tells the story of the system in six short scenes.
func runDemo(ctx context.Context) {
	c, s, q := newClient(), openStore(ctx), openQueue(ctx)
	settle(ctx, s, q)
	downstream := env("DOWNSTREAM_URL", "http://localhost:8090")
	run := strconv.FormatInt(time.Now().UnixMilli()%1e9, 36)
	acc := "acc_" + run
	send := func(what string, b []byte) {
		code, res, err := c.post(ctx, b)
		check(err)
		fmt.Printf("  -> %-34s %d %.110s\n", what, code, res)
	}
	show := func(q string, args ...any) {
		rows, err := s.DB.Query(ctx, q, args...)
		check(err)
		for rows.Next() {
			v, _ := rows.Values()
			fmt.Println("     ", fmt.Sprintln(v...)[:len(fmt.Sprintln(v...))-1])
		}
		check(rows.Err())
	}
	waitFor := func(q string, args ...any) {
		for range 150 {
			var ok bool
			if s.DB.QueryRow(ctx, q, args...).Scan(&ok); ok {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		check(fmt.Errorf("gave up waiting for: %s", q))
	}
	faults := func(f string) {
		res, err := http.Post(downstream+"/faults", "application/json", strings.NewReader(f))
		check(err)
		res.Body.Close()
	}
	scene := func(n int, title string) { fmt.Printf("\n%d. %s\n", n, title) }

	scene(1, "The settlement arrives before the payment exists. It waits.")
	send("PAYMENT_SETTLED 119.00 EUR", body("s1"+run, acc, "p1"+run, event.Settled, "119.00", "", ""))
	waitFor(`SELECT status = 'HELD' FROM events WHERE account_id = $1 AND event_id = $2`, acc, "s1"+run)
	show(`SELECT 'held until ' || to_char(hold_expires_at, 'HH24:MI:SS') FROM events WHERE account_id = $1`, acc)

	scene(2, "The missing event arrives. Both are applied in the right order, in one transaction.")
	late := c.lastTrace
	send("PAYMENT_CREATED (US bill, DE IP)", body("c1"+run, acc, "p1"+run, event.Created, "119.00", "US", "198.51.100.7"))
	waitFor(`SELECT count(*) = 2 FROM events WHERE account_id = $1 AND status = 'APPLIED'`, acc)
	show(`SELECT direction, amount, currency, ledger_account FROM journal_postings p JOIN ledger_entries e ON e.id = p.ledger_entry_id WHERE account_id = $1 ORDER BY p.id`, acc)
	fmt.Println("      billing and IP country differ, so the higher rate applies and the audit log has it:")
	show(`SELECT record FROM compliance_audit WHERE account_id = $1`, acc)

	fmt.Println("      follow the settlement step by step: http://localhost:16686/trace/" + late)

	scene(3, "The provider sends the same settlement again. Same answer, no second posting.")
	send("PAYMENT_SETTLED (duplicate)", body("s1"+run, acc, "p1"+run, event.Settled, "119.00", "", ""))

	scene(4, "A poison pill. Refused at the door and kept for an operator.")
	send(`amount "NaN"`, body("x"+run, acc, "p1"+run, event.Settled, "NaN", "", ""))
	waitFor(`SELECT count(*) > 0 FROM dlq WHERE status = 'OPEN' AND reason = 'INVALID_AMOUNT' AND payload = $1`, body("x"+run, acc, "p1"+run, event.Settled, "NaN", "", ""))
	show(`SELECT 'dlq item', id, reason, detail FROM dlq ORDER BY id DESC LIMIT 1`)

	scene(5, "Storage breaks, so the receipt cannot be saved. The saga undoes the CRM step.")
	faults(`{"objects":"fail"}`)
	send("PAYMENT_CREATED", body("c2"+run, acc, "p2"+run, event.Created, "50.00", "DE", "198.51.100.7"))
	send("PAYMENT_SETTLED", body("s2"+run, acc, "p2"+run, event.Settled, "50.00", "", ""))
	waitFor(`SELECT status = 'COMPENSATED' FROM sagas WHERE account_id = $1 AND payment_id = $2`, acc, "p2"+run)
	show(`SELECT 'payment', payment_id, state, standing FROM payments WHERE account_id = $1 ORDER BY 2`, acc)
	fmt.Println("      the ledger entry stays: the customer did pay. No e-mail was sent.")

	scene(6, "Storage is back. The operator replays the item and the saga finishes.")
	faults(`{}`)
	var id int64
	check(s.DB.QueryRow(ctx, `SELECT d.id FROM dlq d JOIN sagas g ON g.id = d.saga_id WHERE g.account_id = $1 AND d.status = 'OPEN'`, acc).Scan(&id))
	check(replay(ctx, s, q, id, "demo", nil))
	waitFor(`SELECT status = 'COMPLETED' FROM sagas WHERE account_id = $1 AND payment_id = $2`, acc, "p2"+run)
	fmt.Printf("      open the receipt: http://localhost:4566/receipts/%s/p2%s.pdf\n", acc, run)
	show(`SELECT 'payment', payment_id, state, standing FROM payments WHERE account_id = $1 ORDER BY 2`, acc)

	bad, err := s.Verify(ctx)
	check(err)
	if len(bad) > 0 {
		check(errors.New(strings.Join(bad, "; ")))
	}
	fmt.Println("\nThe books hold: every entry sums to zero and every balance matches its postings.")
}

// settle waits until earlier work is finished, such as the queue that a speed
// test leaves behind. Without it the demo would wait in that queue and give up,
// and the fault in scene 5 would hit payments that are not its own.
func settle(ctx context.Context, s *store.Store, q *queue.Queue) {
	for i := range 300 {
		var left int64
		check(pgx.BeginTxFunc(ctx, s.DB, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error { // must not disturb the workers
			return tx.QueryRow(ctx, `SELECT count(*) FROM sagas WHERE status = 'RUNNING'`).Scan(&left)
		}))
		depth, _, err := q.Depths(ctx)
		check(err)
		for _, n := range depth {
			left += n
		}
		if left == 0 {
			return
		}
		if i%10 == 0 {
			fmt.Printf("waiting for earlier work to finish: %d left\n", left)
		}
		time.Sleep(time.Second)
	}
	check(errors.New("earlier work did not finish in five minutes"))
}

// runBench sends at a fixed rate and reports latency as the caller sees it.
// Each request's clock starts when it was DUE, not when it was sent, so a stall
// counts against every request it delayed.
func runBench(ctx context.Context, args []string) {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	rate := fs.Int("rate", 500, "requests per second")
	dur := fs.Duration("for", 20*time.Second, "how long")
	accounts := fs.Int("accounts", 200, "how many accounts")
	fs.Parse(args)
	c := newClient()
	run := strconv.FormatInt(time.Now().UnixMilli()%1e9, 36)
	total := int(dur.Seconds() * float64(*rate))
	lat := make([]time.Duration, total)
	codes := map[int]int{}
	var mu sync.Mutex
	var wg sync.WaitGroup
	start := time.Now()
	for i := range total {
		due := start.Add(time.Duration(i) * time.Second / time.Duration(*rate))
		time.Sleep(time.Until(due))
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Pairs: a CREATED, then half a second later its SETTLED.
			n, typ := i, event.Created
			if half := *rate / 2; half > 0 && (i/half)%2 == 1 {
				n, typ = i-half, event.Settled
			}
			b := body(fmt.Sprintf("b%s-%d-%s", run, n, typ[8:9]), fmt.Sprintf("bench%d", n%*accounts),
				fmt.Sprintf("b%s-%d", run, n), typ, "10.00", "DE", "198.51.100.7")
			one := *c
			code, _, err := one.post(ctx, b)
			if err != nil {
				code = 0
			}
			lat[i] = time.Since(due)
			mu.Lock()
			codes[code]++
			mu.Unlock()
		}()
	}
	wg.Wait()
	slices.Sort(lat)
	q := func(p float64) time.Duration { return lat[int(float64(total-1)*p)].Round(10 * time.Microsecond) }
	fmt.Printf("%d requests at %d/s on %d CPUs (client included)\n", total, *rate, runtime.NumCPU())
	fmt.Printf("latency  p50 %v  p95 %v  p99 %v  max %v\n", q(.5), q(.95), q(.99), q(1))
	fmt.Printf("answers  %v\n", codes)
}
