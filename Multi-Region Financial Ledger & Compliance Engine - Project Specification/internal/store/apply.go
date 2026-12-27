package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"ledger/internal/event"
	"ledger/internal/tax"
)

// Event statuses.
const (
	Applied    = "APPLIED"
	Held       = "HELD"
	Rejected   = "REJECTED"
	Unresolved = "UNRESOLVED"
)

// Outcome is what became of one event. One message can settle several events:
// the one it carries, plus held ones that were waiting for it.
type Outcome struct {
	Event       event.Event
	Fingerprint string
	Status      string
	Result      string
	Duplicate   bool
}

type decision int

const (
	apply decision = iota
	hold
	refuse
)

// decide is the whole state machine. Order comes from what the events mean and
// not from arrival time or a sequence number: a settlement needs a created
// payment, a refund needs a settled one.
//
//	(none) --CREATED--> CREATED --SETTLED--> SETTLED --REFUNDED--> REFUNDED
func decide(state, eventType string) decision {
	rank := map[string]int{"": 0, "CREATED": 1, "SETTLED": 2, "REFUNDED": 3}
	needs := map[string]int{event.Created: 0, event.Settled: 1, event.Refunded: 2}
	switch have, need := rank[state], needs[eventType]; {
	case have == need:
		return apply
	case have < need:
		return hold // a prerequisite is missing, and may still come
	default:
		return refuse // the payment is already past this point
	}
}

// Apply handles one event in one SERIALIZABLE transaction: the idempotency
// row, state change, postings, balance, audit record, saga row and any held
// events it unblocks all commit together or not at all.
func (s *Store) Apply(ctx context.Context, partition string, ev event.Event, payload []byte, traceparent string) ([]Outcome, error) {
	var outs []Outcome
	err := s.Serializable(ctx, partition, func(tx pgx.Tx) error {
		outs = nil // the function may be retried
		first, err := s.applyOne(ctx, tx, ev, payload, traceparent)
		if err != nil {
			return err
		}
		outs = append(outs, first)
		if first.Status != Applied || first.Duplicate {
			return nil
		}
		// Causal replay. Each applied event may unblock the next one.
		for {
			next, body, tp, err := nextHeld(ctx, tx, ev)
			if errors.Is(err, pgx.ErrNoRows) {
				return nil
			} else if err != nil {
				return err
			}
			out, err := s.applyOne(ctx, tx, next, body, tp)
			if err != nil {
				return err
			}
			outs = append(outs, out)
		}
	})
	return outs, err
}

// nextHeld finds a held event of this payment whose turn has come. The ORDER
// BY makes the replay deterministic: same buffer, same result, every time.
func nextHeld(ctx context.Context, tx pgx.Tx, ev event.Event) (event.Event, []byte, string, error) {
	var body []byte
	var tp string
	err := tx.QueryRow(ctx, `
		SELECT e.payload, e.traceparent
		FROM events e JOIN payments p USING (account_id, payment_id)
		WHERE e.account_id = $1 AND e.payment_id = $2 AND e.status = 'HELD'
		  -- every held event past its prerequisite, even one that is now too late:
		  -- that one is refused into the DLQ instead of waiting out the clock
		  AND (e.type = 'PAYMENT_SETTLED' OR p.state IN ('SETTLED','REFUNDED'))
		ORDER BY CASE e.type WHEN 'PAYMENT_SETTLED' THEN 1 ELSE 2 END, e.received_at, e.event_id
		LIMIT 1`, ev.AccountID, ev.PaymentID).Scan(&body, &tp)
	if err != nil {
		return event.Event{}, nil, "", err
	}
	next, err := event.Parse(body)
	return next, body, tp, err
}

func (s *Store) applyOne(ctx context.Context, tx pgx.Tx, ev event.Event, payload []byte, tp string) (Outcome, error) {
	out := Outcome{Event: ev, Fingerprint: ev.Fingerprint()}

	// 1. Has this event been decided before? This is the check that survives a
	// SIGKILL, a Redis flush and a redelivery to another worker.
	var status, fingerprint, result string
	err := tx.QueryRow(ctx, `SELECT status, fingerprint, result FROM events
		WHERE account_id = $1 AND event_id = $2 FOR UPDATE`, ev.AccountID, ev.EventID).Scan(&status, &fingerprint, &result)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return out, err
	case (status == Applied || status == Held) && fingerprint != out.Fingerprint:
		// Same ID, different content. Keep the first, show the second to a human.
		out.Fingerprint, out.Status, out.Result, out.Duplicate = fingerprint, status, result, true
		return out, toDLQ(ctx, tx, "main_dlq", "EVENT_ID_REUSED", "same event_id arrived with different content", "", payload, tp, nil)
	case status == Applied:
		out.Status, out.Result, out.Duplicate = status, result, true
		return out, nil
	}

	// 2. Where is the payment now?
	var state, currency, billing, ip string
	var amount int64
	err = tx.QueryRow(ctx, `SELECT state, amount, currency, billing_country, customer_ip FROM payments
		WHERE account_id = $1 AND payment_id = $2`, ev.AccountID, ev.PaymentID).Scan(&state, &amount, &currency, &billing, &ip)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return out, err
	}

	// 3. Decide, then act.
	var refusal string
	switch decide(state, ev.Type) {
	case hold:
		out.Status = Held
	case refuse:
		refusal = fmt.Sprintf("%s is not possible when the payment is %s", ev.Type, state)
	case apply:
		if state != "" && (ev.Amount != amount || ev.Currency != currency) {
			refusal = fmt.Sprintf("amount %d %s does not match the created payment (%d %s)", ev.Amount, ev.Currency, amount, currency)
		}
	}
	if refusal != "" {
		out.Status, out.Result = Rejected, resultJSON(ev, Rejected, "")
		if err := toDLQ(ctx, tx, "main_dlq", "BUSINESS_RULE", refusal, "", payload, tp, nil); err != nil {
			return out, err
		}
	} else if out.Status != Held {
		entry, err := s.effects(ctx, tx, ev, billing, ip, tp)
		if err != nil {
			return out, err
		}
		out.Status, out.Result = Applied, resultJSON(ev, Applied, entry)
	}

	// 4. Remember the decision. The hold clock starts on first arrival only.
	var expires *time.Time
	if out.Status == Held {
		t := time.Now().Add(s.HoldTTL)
		expires = &t
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO events (account_id, event_id, payment_id, type, fingerprint, status, result, payload, traceparent, hold_expires_at)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)
		ON CONFLICT (account_id, event_id) DO UPDATE SET
		  payment_id = excluded.payment_id, type = excluded.type, fingerprint = excluded.fingerprint,
		  status = excluded.status, result = excluded.result, payload = excluded.payload, traceparent = excluded.traceparent,
		  hold_expires_at = CASE WHEN events.status = 'HELD' AND excluded.status = 'HELD'
		                         THEN events.hold_expires_at ELSE excluded.hold_expires_at END`,
		ev.AccountID, ev.EventID, ev.PaymentID, ev.Type, out.Fingerprint, out.Status, out.Result, payload, tp, expires)
	return out, err
}

func resultJSON(ev event.Event, status string, entry string) string {
	m := map[string]any{"event_id": ev.EventID, "payment_id": ev.PaymentID, "status": status}
	if entry != "" {
		m["ledger_entry_id"] = entry
	}
	b, _ := json.Marshal(m)
	return string(b)
}

type leg struct {
	account string
	amount  int64 // negative = debit, positive = credit (the spec's convention)
}

func (s *Store) effects(ctx context.Context, tx pgx.Tx, ev event.Event, billing, ip, tp string) (string, error) {
	switch ev.Type {
	case event.Created: // a promise to pay; no money has moved, so no posting
		_, err := tx.Exec(ctx, `INSERT INTO payments (account_id, payment_id, state, amount, currency, billing_country, customer_ip)
			VALUES ($1,$2,'CREATED',$3,$4,$5,$6)`, ev.AccountID, ev.PaymentID, ev.Amount, ev.Currency, ev.BillingCountry, ev.CustomerIP)
		return "", err

	case event.Settled:
		d := tax.Assess(ev.Amount, billing, ip)
		risk := "NORMAL"
		if d.HighRisk {
			risk = "HIGH_COMPLIANCE_RISK"
			if err := audit(ctx, tx, ev, billing, d); err != nil {
				return "", err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE payments SET state = 'SETTLED', risk = $3 WHERE account_id = $1 AND payment_id = $2`,
			ev.AccountID, ev.PaymentID, risk); err != nil {
			return "", err
		}
		legs := []leg{{"customer_cash:" + ev.AccountID, -ev.Amount}, {"revenue_clearing", ev.Amount - d.Tax}}
		if d.Tax > 0 {
			legs = append(legs, leg{"tax_payable:" + d.Jurisdiction, d.Tax})
		}
		entry, err := post(ctx, tx, ev, "SETTLEMENT", legs)
		if err != nil {
			return "", err
		}
		_, err = tx.Exec(ctx, `INSERT INTO sagas (account_id, event_id, payment_id, traceparent) VALUES ($1,$2,$3,$4)`,
			ev.AccountID, ev.EventID, ev.PaymentID, tp)
		return entry, err

	default: // Refunded: mirror the original legs instead of recalculating, so
		// a tax rate that changed since then cannot unbalance the refund.
		if _, err := tx.Exec(ctx, `UPDATE payments SET state = 'REFUNDED' WHERE account_id = $1 AND payment_id = $2`,
			ev.AccountID, ev.PaymentID); err != nil {
			return "", err
		}
		rows, err := tx.Query(ctx, `SELECT p.ledger_account, -p.amount FROM journal_postings p
			JOIN ledger_entries e ON e.id = p.ledger_entry_id
			WHERE e.account_id = $1 AND e.payment_id = $2 AND e.kind = 'SETTLEMENT' ORDER BY p.id`, ev.AccountID, ev.PaymentID)
		if err != nil {
			return "", err
		}
		legs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (l leg, err error) { return l, r.Scan(&l.account, &l.amount) })
		if err != nil {
			return "", err
		}
		return post(ctx, tx, ev, "REFUND", legs)
	}
}

func post(ctx context.Context, tx pgx.Tx, ev event.Event, kind string, legs []leg) (string, error) {
	var id string
	if err := tx.QueryRow(ctx, `INSERT INTO ledger_entries (account_id, event_id, payment_id, kind) VALUES ($1,$2,$3,$4) RETURNING id`,
		ev.AccountID, ev.EventID, ev.PaymentID, kind).Scan(&id); err != nil {
		return "", err
	}
	for _, l := range legs {
		direction := "DEBIT"
		if l.amount > 0 {
			direction = "CREDIT"
		}
		if _, err := tx.Exec(ctx, `INSERT INTO journal_postings (ledger_entry_id, ledger_account, currency, amount, direction) VALUES ($1,$2,$3,$4,$5)`,
			id, l.account, ev.Currency, l.amount, direction); err != nil {
			return "", err
		}
		if l.account == "customer_cash:"+ev.AccountID {
			if _, err := tx.Exec(ctx, `INSERT INTO account_balances (account_id, currency, balance, version) VALUES ($1,$2,$3,1)
				ON CONFLICT (account_id, currency) DO UPDATE
				SET balance = account_balances.balance + excluded.balance, version = account_balances.version + 1`,
				ev.AccountID, ev.Currency, l.amount); err != nil {
				return "", err
			}
		}
	}
	return id, nil
}

// audit appends to the account's hash chain.
func audit(ctx context.Context, tx pgx.Tx, ev event.Event, billing string, d tax.Decision) error {
	var seq int64
	var prev string
	err := tx.QueryRow(ctx, `SELECT seq, hash FROM compliance_audit WHERE account_id = $1 ORDER BY seq DESC LIMIT 1`, ev.AccountID).Scan(&seq, &prev)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	record, _ := json.Marshal(map[string]any{
		"flag": "HIGH_COMPLIANCE_RISK", "account_id": ev.AccountID, "payment_id": ev.PaymentID, "event_id": ev.EventID,
		"billing_country": billing, "ip_country": d.IPCountry, "applied_jurisdiction": d.Jurisdiction,
		"rate_bp": d.RateBP, "tax_minor_units": d.Tax, "recorded_at": time.Now().UTC().Format(time.RFC3339Nano)})
	_, err = tx.Exec(ctx, `INSERT INTO compliance_audit (account_id, seq, record, prev_hash, hash) VALUES ($1,$2,$3,$4,$5)`,
		ev.AccountID, seq+1, string(record), prev, chainHash(ev.AccountID, seq+1, prev, string(record)))
	return err
}

func chainHash(account string, seq int64, prev, record string) string {
	sum := sha256.Sum256([]byte(account + "\n" + strconv.FormatInt(seq, 10) + "\n" + prev + "\n" + record))
	return hex.EncodeToString(sum[:])
}
