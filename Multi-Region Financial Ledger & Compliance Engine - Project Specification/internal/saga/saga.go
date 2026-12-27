// Package saga runs the work that follows a settled payment: CRM, receipt,
// notification. These live in other systems, so no database transaction can
// cover them. Instead each step is recorded, retried, and undone if needed.
package saga

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"ledger/internal/event"
	"ledger/internal/obs"
	"ledger/internal/store"
)

type Runner struct {
	Store       *store.Store
	BaseURL     string // where the external systems live
	MaxAttempts int
	Backoff     time.Duration

	client  *http.Client
	storage *Storage
	crm     *Breaker
	objects *Breaker
	notify  *Breaker
	oncall  *Breaker
}

func New(s *store.Store, baseURL, s3URL, bucket string, timeout, cooldown time.Duration) *Runner {
	b := func() *Breaker { return &Breaker{Threshold: 3, Cooldown: cooldown} }
	// The client timeout covers the whole call: connect, headers and body.
	client := &http.Client{Timeout: timeout}
	return &Runner{Store: s, BaseURL: baseURL, MaxAttempts: 4, Backoff: 200 * time.Millisecond,
		client: client, storage: NewStorage(s3URL, bucket, client), crm: b(), objects: b(), notify: b(), oncall: b()}
}

// Run starts n runners. They are separate from the partition loops, so a hung
// CRM can block at most these goroutines and never the ledger.
func (r *Runner) Run(ctx context.Context, n int) {
	for range n {
		go func() {
			for ctx.Err() == nil {
				g, err := r.Store.ClaimSaga(ctx)
				if err != nil {
					if !errors.Is(err, pgx.ErrNoRows) && ctx.Err() == nil {
						slog.Warn("claim saga", "err", err)
					}
					sleep(ctx, 200*time.Millisecond)
					continue
				}
				if g.Status != "RUNNING" {
					r.compensate(ctx, g)
				} else {
					r.advance(ctx, g)
				}
			}
		}()
	}
}

const (
	stepCRM = iota
	stepReceipt
	stepNotify
	stepEnd
)

func (r *Runner) advance(ctx context.Context, g store.Saga) {
	var err error
	switch g.Step {
	case stepCRM:
		err = r.syncCRM(ctx, g)
	case stepReceipt:
		pdf := ReceiptPDF([]string{"Payment receipt", "Date: " + g.SettledAt.UTC().Format("2006-01-02"),
			"Payment: " + g.PaymentID, "Account: " + g.AccountID,
			"Amount: " + event.FormatAmount(g.Amount, g.Currency), "Tax included: " + event.FormatAmount(g.Tax, g.Currency)})
		// A timeout does not say whether the file was stored. That is fine: the
		// name and every byte come from the ledger, so a repeat puts the same file
		// in the same place. There can be no second receipt and no other version.
		err = r.step(ctx, r.objects, "receipt", g, func(ctx context.Context, traceparent string) error {
			return r.storage.Put(ctx, g.AccountID+"/"+g.PaymentID+".pdf", "application/pdf", pdf, traceparent)
		})
	case stepNotify:
		err = r.json(ctx, r.notify, "notification", "POST", "/notify", map[string]any{"account_id": g.AccountID, "payment_id": g.PaymentID}, g,
			fmt.Sprintf("saga-%d-notify", g.ID)) // the same on every replay: one e-mail, ever
	}

	save := func(wait time.Duration, reason, standing string) {
		if err := r.Store.SaveSaga(ctx, g, wait, reason, standing); err != nil && ctx.Err() == nil {
			slog.Error("save saga", "saga", g.ID, "err", err) // the lease expires and the step runs again
		}
	}
	switch {
	case err == nil:
		g.Step, g.Attempts, g.LastError = g.Step+1, 0, ""
		if g.Step == stepEnd {
			g.Status = "COMPLETED"
		}
		save(0, "", "")
	case ctx.Err() != nil: // shutting down: leave it to the lease
	case errors.Is(err, ErrOpen):
		// Nothing was sent, so this costs no attempt. Each cooldown lets one
		// probe through, and that probe does count.
		save(time.Second+jitter(time.Second), "", "")
	default:
		g.Attempts++
		g.LastError = fmt.Sprintf("step %d, attempt %d: %v", g.Step, g.Attempts, err)
		if g.Attempts < r.MaxAttempts {
			save(r.Backoff<<g.Attempts+jitter(r.Backoff), "", "")
			return
		}
		g.Attempts = 0
		if g.Step == stepNotify {
			// The money is right, the CRM is right and the receipt exists. A
			// missing e-mail is no reason to undo them: tell an operator.
			g.Status = "NOTIFY_FAILED"
			save(0, "NOTIFY_FAILED", "")
			return
		}
		// Even when step 1 itself "failed" we compensate: a timeout does not
		// say whether the CRM applied the change before it stopped answering.
		slog.Warn("saga compensating", "saga", g.ID, "payment", g.PaymentID, "err", g.LastError, "trace_id", obs.TraceID(g.Traceparent))
		g.Status = "COMPENSATING"
		save(0, "SAGA_FAILED", "PENDING_RECONCILIATION")
	}
}

// compensate undoes the CRM change and wakes a human. It never touches the
// ledger: the customer did pay, and no failed PDF makes that untrue.
//
// It retries without limit. Giving up here would leave a customer marked
// ACTIVE that our books call unreconciled, with nothing left to fix it.
func (r *Runner) compensate(ctx context.Context, g store.Saga) {
	// Two separate duties: neither may wait for the other to work. Both are safe
	// to repeat, so if one fails, both are simply done again.
	err, next := r.syncCRM(ctx, g), "CLOSED"
	if g.Status == "COMPENSATING" { // when CLOSING, a person already knows
		next = "COMPENSATED"
		err = errors.Join(err, r.json(ctx, r.oncall, "on-call alert", "POST", "/alerts", map[string]any{"payment_id": g.PaymentID, "error": g.LastError}, g,
			fmt.Sprintf("saga-%d-alert-%d", g.ID, g.Run))) // new on every replay: a second failure is news
	}
	wait := time.Duration(0)
	if err == nil {
		g.Status, g.Attempts = next, 0
	} else {
		if ctx.Err() != nil {
			return
		}
		obs.CompensationFailures.Inc()
		g.Attempts++
		wait = min(r.Backoff<<min(g.Attempts, 7), 30*time.Second) + jitter(r.Backoff)
	}
	if err := r.Store.SaveSaga(ctx, g, wait, "", ""); err != nil && ctx.Err() == nil {
		slog.Error("save compensation", "saga", g.ID, "err", err)
	}
}

// syncCRM tells the CRM what our payments say about this customer.
//
// Two sagas of one customer may do this at the same moment and overwrite each
// other. So whoever writes looks again afterwards, and corrects it if the answer
// has changed. This works because a payment is always flagged BEFORE its saga
// calls the CRM: the last one to write has seen every flag.
func (r *Runner) syncCRM(ctx context.Context, g store.Saga) error {
	want, err := r.Store.Standing(ctx, g.AccountID)
	for range 5 {
		if err != nil {
			return err
		}
		// No Idempotency-Key here. A key means "ignore this if you have seen it",
		// and ACTIVE must work a second time after a rollback and a replay.
		if err = r.json(ctx, r.crm, "crm", "PUT", "/crm/accounts/"+g.AccountID, map[string]any{"standing": want}, g, ""); err != nil {
			return err
		}
		sent := want
		if want, err = r.Store.Standing(ctx, g.AccountID); err == nil && want == sent {
			return nil
		}
	}
	return errors.New("the customer's standing keeps changing")
}

func (r *Runner) json(ctx context.Context, b *Breaker, name, method, path string, body any, g store.Saga, key string) error {
	raw, _ := json.Marshal(body)
	return r.step(ctx, b, name, g, func(ctx context.Context, traceparent string) error {
		req, err := http.NewRequestWithContext(ctx, method, r.BaseURL+path, bytes.NewReader(raw))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("traceparent", traceparent)
		// We may die after the call and before saving, and then call again. For a
		// POST, the key lets the other side see that it is the same request. A PUT
		// carries the whole new value, so repeating it is harmless without one.
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		res, err := r.client.Do(req)
		if err != nil {
			return err
		}
		defer res.Body.Close()
		io.Copy(io.Discard, io.LimitReader(res.Body, 1<<16))
		if res.StatusCode >= 300 {
			return fmt.Errorf("%s %s: HTTP %d", method, path, res.StatusCode)
		}
		return nil
	})
}

// step makes one call to an outside service: behind its breaker and with a span
// of its own. An open breaker makes no call, so it leaves no span either.
func (r *Runner) step(ctx context.Context, b *Breaker, name string, g store.Saga, call func(ctx context.Context, traceparent string) error) error {
	return b.Do(func() error {
		ctx, span := obs.Start(ctx, g.Traceparent, "saga: "+name, trace.SpanKindClient,
			attribute.String("saga.status", g.Status), attribute.Int("attempt", g.Attempts+1))
		err := call(ctx, span.Traceparent())
		span.Finish(err)
		return err
	})
}

func jitter(d time.Duration) time.Duration { return rand.N(d) }

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
