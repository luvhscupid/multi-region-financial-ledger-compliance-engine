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

	"ledger/internal/obs"
	"ledger/internal/store"
)

type Runner struct {
	Store       *store.Store
	BaseURL     string // where the external systems live
	MaxAttempts int
	Backoff     time.Duration

	client  *http.Client
	crm     *Breaker
	objects *Breaker
	notify  *Breaker
	oncall  *Breaker
}

func New(s *store.Store, baseURL string, timeout, cooldown time.Duration) *Runner {
	b := func() *Breaker { return &Breaker{Threshold: 3, Cooldown: cooldown} }
	return &Runner{Store: s, BaseURL: baseURL, MaxAttempts: 4, Backoff: 200 * time.Millisecond,
		// The client timeout covers the whole call: connect, headers and body.
		client: &http.Client{Timeout: timeout}, crm: b(), objects: b(), notify: b(), oncall: b()}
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
				if g.Status == "COMPENSATING" {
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
		err = r.setStanding(ctx, g, "ACTIVE")
	case stepReceipt:
		pdf := ReceiptPDF([]string{"Payment receipt", "Payment: " + g.PaymentID, "Account: " + g.AccountID,
			fmt.Sprintf("Amount: %d minor units of %s", g.Amount, g.Currency)})
		// The object name comes from the payment, so a repeat overwrites itself.
		err = r.call(ctx, r.objects, "PUT", "/objects/receipts/"+g.AccountID+"/"+g.PaymentID+".pdf", "application/pdf", pdf, g, "receipt")
	case stepNotify:
		err = r.json(ctx, r.notify, "POST", "/notify", map[string]any{"account_id": g.AccountID, "payment_id": g.PaymentID}, g, "notify")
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
			save(0, "", "OK")
			return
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
	err := r.json(ctx, r.oncall, "POST", "/alerts", map[string]any{"payment_id": g.PaymentID, "error": g.LastError}, g, "alert")
	if err == nil {
		err = r.setStanding(ctx, g, "PENDING_RECONCILIATION")
	}
	wait := time.Duration(0)
	if err == nil {
		g.Status, g.Attempts = "COMPENSATED", 0
	} else {
		if ctx.Err() != nil {
			return
		}
		if !errors.Is(err, ErrOpen) {
			obs.CompensationFailures.Inc()
		}
		g.Attempts++
		wait = min(r.Backoff<<min(g.Attempts, 7), 30*time.Second) + jitter(r.Backoff)
	}
	if err := r.Store.SaveSaga(ctx, g, wait, "", ""); err != nil && ctx.Err() == nil {
		slog.Error("save compensation", "saga", g.ID, "err", err)
	}
}

func (r *Runner) setStanding(ctx context.Context, g store.Saga, standing string) error {
	return r.json(ctx, r.crm, "PUT", "/crm/accounts/"+g.AccountID, map[string]any{"standing": standing, "payment_id": g.PaymentID}, g, "crm-"+standing)
}

func (r *Runner) json(ctx context.Context, b *Breaker, method, path string, body any, g store.Saga, step string) error {
	raw, _ := json.Marshal(body)
	return r.call(ctx, b, method, path, "application/json", raw, g, step)
}

func (r *Runner) call(ctx context.Context, b *Breaker, method, path, contentType string, body []byte, g store.Saga, step string) error {
	return b.Do(func() error {
		req, err := http.NewRequestWithContext(ctx, method, r.BaseURL+path, bytes.NewReader(body))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", contentType)
		req.Header.Set("traceparent", obs.ChildSpan(g.Traceparent))
		// We may die after the call and before saving, and then call again.
		// The key lets the other side see that it is the same request.
		req.Header.Set("Idempotency-Key", fmt.Sprintf("saga-%d-%s", g.ID, step))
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

func jitter(d time.Duration) time.Duration { return rand.N(d) }

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
