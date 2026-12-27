package store

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"

	"ledger/internal/event"
)

// ---- dead letters ------------------------------------------------------------

func toDLQ(ctx context.Context, tx pgx.Tx, queue, reason, detail, stack string, payload []byte, tp string, saga *int64) error {
	h := sha256.New()
	fmt.Fprintf(h, "%s|%s|", queue, reason)
	if saga != nil {
		fmt.Fprintf(h, "saga %d|", *saga)
	}
	h.Write(payload)
	_, err := tx.Exec(ctx, `INSERT INTO dlq (queue, reason, detail, stack, payload, traceparent, saga_id, dedupe_key)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
		ON CONFLICT (dedupe_key) WHERE status = 'OPEN' DO UPDATE SET seen = dlq.seen + 1`,
		queue, reason, detail, stack, payload, tp, saga, hex.EncodeToString(h.Sum(nil)))
	return err
}

// DeadLetter parks a payload that never became an event.
func (s *Store) DeadLetter(ctx context.Context, reason, detail, stack string, payload []byte, tp string) error {
	return s.Serializable(ctx, "dlq", func(tx pgx.Tx) error {
		return toDLQ(ctx, tx, "main_dlq", reason, detail, stack, payload, tp, nil)
	})
}

type DLQItem struct {
	ID                                                                int64
	Queue, Reason, Detail, Stack, Status, Traceparent, Operator, Note string
	Payload                                                           []byte
	SagaID                                                            *int64
	Seen                                                              int
	CreatedAt                                                         time.Time
}

func (s *Store) DLQ(ctx context.Context, where string, args ...any) (items []DLQItem, err error) {
	err = s.snapshot(ctx, func(tx pgx.Tx) error {
		items, err = listDLQ(ctx, tx, where, args...)
		return err
	})
	return items, err
}

func listDLQ(ctx context.Context, tx pgx.Tx, where string, args ...any) ([]DLQItem, error) {
	rows, err := tx.Query(ctx, `SELECT id, queue, reason, detail, stack, status, traceparent, coalesce(operator,''), coalesce(rationale,''),
		payload, saga_id, seen, created_at FROM dlq WHERE `+where+` ORDER BY id`, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (i DLQItem, err error) {
		return i, r.Scan(&i.ID, &i.Queue, &i.Reason, &i.Detail, &i.Stack, &i.Status, &i.Traceparent, &i.Operator, &i.Note,
			&i.Payload, &i.SagaID, &i.Seen, &i.CreatedAt)
	})
}

func (s *Store) DLQCounts(ctx context.Context) (map[string]int64, error) {
	out := map[string]int64{"main_dlq": 0, "manual_intervention": 0}
	err := s.snapshot(ctx, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT queue, count(*) FROM dlq WHERE status = 'OPEN' GROUP BY queue`)
		if err != nil {
			return err
		}
		var q string
		var n int64
		_, err = pgx.ForEachRow(rows, []any{&q, &n}, func() error { out[q] = n; return nil })
		return err
	})
	return out, err
}

// MarkReplayed closes an item. For a failed saga it also sets the saga going
// again from the step that failed.
//
// The item is sent first and closed second, so a crash in between leaves it on
// the list. But a worker may refuse it again before it is closed, and that adds
// to "seen" on this same row. So close it only if "seen" has not moved.
func (s *Store) MarkReplayed(ctx context.Context, item DLQItem, operator, note string) error {
	return s.Serializable(ctx, "dlq", func(tx pgx.Tx) error {
		var saga *int64
		err := tx.QueryRow(ctx, `UPDATE dlq SET status = 'REPLAYED', operator = $2, rationale = $3, resolved_at = now()
			WHERE id = $1 AND status = 'OPEN' AND seen = $4 RETURNING saga_id`, item.ID, operator, note, item.Seen).Scan(&saga)
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("item %d was refused again or closed by someone else; list the items to see", item.ID)
		}
		if err != nil || saga == nil {
			return err
		}
		// A compensated saga starts over, because its CRM step was undone. One
		// that only failed to notify repeats just that step.
		tag, err := tx.Exec(ctx, `UPDATE sagas SET step = CASE status WHEN 'COMPENSATED' THEN 0 ELSE step END,
			status = 'RUNNING', attempts = 0, run = run + 1, next_run_at = now()
			WHERE id = $1 AND status IN ('COMPENSATED','NOTIFY_FAILED')`, *saga)
		if err == nil && tag.RowsAffected() == 0 {
			return errors.New("the saga is still compensating; try again when it has finished")
		}
		if err != nil {
			return err
		}
		// The flag goes first. The saga's CRM step then reads it and tells the CRM.
		_, err = tx.Exec(ctx, `UPDATE payments p SET standing = 'OK' FROM sagas s
			WHERE s.id = $1 AND (p.account_id, p.payment_id) = (s.account_id, s.payment_id)`, *saga)
		return err
	})
}

// Discard closes items for good. For a failed payment it means "a person has
// dealt with this", so the payment stops counting against its customer. The CRM
// call is left to the saga runner: the order for it is in this transaction, so
// neither a CRM that is down nor a killed process can lose it.
func (s *Store) Discard(ctx context.Context, ids []int64, operator, rationale string) (int64, error) {
	if strings.TrimSpace(operator) == "" || len(strings.TrimSpace(rationale)) < 10 {
		return 0, errors.New("discard needs an operator and a rationale of at least 10 characters")
	}
	var n int64
	err := s.Serializable(ctx, "dlq", func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE dlq SET status = 'DISCARDED', operator = $2, rationale = $3, resolved_at = now()
			WHERE id = ANY($1) AND status = 'OPEN'`, ids, operator, rationale)
		n = tag.RowsAffected()
		if err != nil {
			return err
		}
		// Flag first, CRM second, as everywhere. A rollback may be running right
		// now; the new token makes its late save miss.
		_, err = tx.Exec(ctx, `WITH closing AS (
				UPDATE sagas g SET status = 'CLOSING', attempts = 0, next_run_at = now(),
				  lease_until = '-infinity', lease_token = lease_token + 1
				FROM dlq d WHERE d.id = ANY($1) AND d.status = 'DISCARDED' AND g.id = d.saga_id
				  AND g.status IN ('COMPENSATING','COMPENSATED') RETURNING g.account_id, g.payment_id)
			UPDATE payments p SET standing = 'OK' FROM closing c
			WHERE (p.account_id, p.payment_id) = (c.account_id, c.payment_id)`, ids)
		return err
	})
	return n, err
}

// ExpireHeld moves events whose prerequisite never came to the operators. A
// plain Redis TTL could not do this: an expired key vanishes without a trace.
func (s *Store) ExpireHeld(ctx context.Context) ([]event.Event, error) {
	var expired []event.Event
	err := s.Serializable(ctx, "sweeper", func(tx pgx.Tx) error {
		expired = nil
		rows, err := tx.Query(ctx, `UPDATE events SET status = 'UNRESOLVED', hold_expires_at = NULL
			WHERE status = 'HELD' AND hold_expires_at < now() RETURNING payload, traceparent, type`)
		if err != nil {
			return err
		}
		type row struct {
			Payload   []byte
			TP, Type_ string
		}
		held, err := pgx.CollectRows(rows, pgx.RowToStructByPos[row])
		if err != nil {
			return err
		}
		for _, h := range held {
			ev, err := event.Parse(h.Payload)
			if err != nil {
				return err
			}
			expired = append(expired, ev)
			if err := toDLQ(ctx, tx, "manual_intervention", "UNRESOLVED_DEPENDENCY",
				h.Type_+" waited too long for the event before it", "", h.Payload, h.TP, nil); err != nil {
				return err
			}
		}
		return nil
	})
	return expired, err
}

// ---- sagas ---------------------------------------------------------------------

type Saga struct {
	ID, Token                               int64
	AccountID, PaymentID, Status, LastError string
	Step, Attempts, Run                     int
	Traceparent                             string
	Amount, Tax                             int64
	Currency                                string
	SettledAt                               time.Time
}

// Standing is what the CRM should say about a customer. The CRM keeps one value
// per customer, so it is worked out from all their payments, not from one.
func (s *Store) Standing(ctx context.Context, account string) (standing string, err error) {
	err = s.snapshot(ctx, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `SELECT CASE WHEN EXISTS (SELECT 1 FROM payments WHERE account_id = $1 AND standing <> 'OK')
			THEN 'PENDING_RECONCILIATION' ELSE 'ACTIVE' END`, account).Scan(&standing)
	})
	return standing, err
}

const sagaLease = 30 * time.Second

// ClaimSaga takes one due saga. SKIP LOCKED lets runners pick different rows
// without waiting. If a runner dies, its lease runs out and another takes over.
func (s *Store) ClaimSaga(ctx context.Context) (g Saga, err error) {
	err = pgx.BeginTxFunc(ctx, s.DB, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		return tx.QueryRow(ctx, `
			WITH due AS (SELECT id FROM sagas WHERE status IN ('RUNNING','COMPENSATING','CLOSING')
			             AND next_run_at <= now() AND lease_until < now()
			             ORDER BY next_run_at LIMIT 1 FOR UPDATE SKIP LOCKED),
			claimed AS (UPDATE sagas SET lease_until = now() + $1, lease_token = lease_token + 1
			            FROM due WHERE sagas.id = due.id RETURNING sagas.*)
			SELECT c.id, c.lease_token, c.account_id, c.payment_id, c.status, c.last_error, c.step, c.attempts, c.traceparent, c.run,
				p.amount, p.currency, e.created_at,
				(SELECT coalesce(sum(amount), 0)::bigint FROM journal_postings WHERE ledger_entry_id = e.id AND ledger_account LIKE 'tax_payable:%')
			FROM claimed c JOIN payments p USING (account_id, payment_id) JOIN ledger_entries e USING (account_id, event_id)`, sagaLease).
			Scan(&g.ID, &g.Token, &g.AccountID, &g.PaymentID, &g.Status, &g.LastError, &g.Step, &g.Attempts, &g.Traceparent, &g.Run,
				&g.Amount, &g.Currency, &g.SettledAt, &g.Tax)
	})
	return g, err
}

// SaveSaga writes progress and gives the lease back. The token check is a
// fence: a runner that froze past its lease cannot overwrite its successor.
// failReason also files the saga in the DLQ; standing, if set, flags the payment.
func (s *Store) SaveSaga(ctx context.Context, g Saga, wait time.Duration, failReason string, standing string) error {
	// READ COMMITTED is enough here: one row, guarded by its token, and no
	// decision based on data read earlier in the transaction.
	return pgx.BeginTxFunc(ctx, s.DB, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `UPDATE sagas SET status = $3, step = $4, attempts = $5, last_error = $6,
			next_run_at = now() + $7, lease_until = '-infinity' WHERE id = $1 AND lease_token = $2`,
			g.ID, g.Token, g.Status, g.Step, g.Attempts, g.LastError, wait)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if standing != "" {
			if _, err := tx.Exec(ctx, `UPDATE payments SET standing = $3 WHERE account_id = $1 AND payment_id = $2`,
				g.AccountID, g.PaymentID, standing); err != nil {
				return err
			}
		}
		if failReason == "" {
			return nil
		}
		var payload []byte
		if err := tx.QueryRow(ctx, `SELECT e.payload FROM events e JOIN sagas s USING (account_id, event_id) WHERE s.id = $1`, g.ID).Scan(&payload); err != nil {
			return err
		}
		return toDLQ(ctx, tx, "main_dlq", failReason, g.LastError, "", payload, g.Traceparent, &g.ID)
	})
}

// ---- audit ---------------------------------------------------------------------

// Verify re-derives everything that must be true about the books from the raw
// rows. It returns one line per broken rule; no lines means the books hold.
func (s *Store) Verify(ctx context.Context) (bad []string, err error) {
	err = s.snapshot(ctx, func(tx pgx.Tx) error {
		bad, err = verify(ctx, tx)
		return err
	})
	return bad, err
}

func verify(ctx context.Context, tx pgx.Tx) ([]string, error) {
	var bad []string
	checks := map[string]string{
		"an entry does not sum to zero":    `SELECT count(*) FROM (SELECT 1 FROM journal_postings GROUP BY ledger_entry_id, currency HAVING sum(amount) <> 0) x`,
		"an entry has fewer than two legs": `SELECT count(*) FROM ledger_entries e WHERE (SELECT count(*) FROM journal_postings p WHERE p.ledger_entry_id = e.id) < 2`,
		"a balance is missing or differs from its postings": `SELECT count(*) FROM account_balances b
			FULL JOIN (SELECT ledger_account, currency, sum(amount)::bigint AS total, count(*) AS n FROM journal_postings
			           WHERE ledger_account LIKE 'customer_cash:%' GROUP BY 1, 2) p
			ON p.ledger_account = 'customer_cash:' || b.account_id AND p.currency = b.currency
			WHERE (b.balance, b.version) IS DISTINCT FROM (p.total, p.n)`,
		// The credits of a settlement add up to the payment, whatever the tax was.
		// Extra legs that balance each other would still raise this sum.
		"a settlement differs from its payment": `SELECT count(*) FROM payments p JOIN ledger_entries e USING (account_id, payment_id)
			WHERE e.kind = 'SETTLEMENT' AND EXISTS (SELECT 1 FROM journal_postings j WHERE j.ledger_entry_id = e.id
			  HAVING (sum(amount) FILTER (WHERE amount > 0), sum(amount) FILTER (WHERE ledger_account = 'customer_cash:' || p.account_id), min(j.currency), max(j.currency))
			         IS DISTINCT FROM (p.amount::numeric, -p.amount::numeric, p.currency, p.currency))`,
		"an entry uses an account that does not exist": `SELECT count(*) FROM journal_postings j JOIN ledger_entries e ON e.id = j.ledger_entry_id
			WHERE ledger_account NOT IN ('customer_cash:' || e.account_id, 'revenue_clearing') AND ledger_account NOT LIKE 'tax\_payable:__'`,
		// Events, payments and entries must each find the others.
		"an applied event has no payment": `SELECT count(*) FROM events e WHERE status = 'APPLIED'
			AND NOT EXISTS (SELECT 1 FROM payments p WHERE (p.account_id, p.payment_id) = (e.account_id, e.payment_id))`,
		"a payment has no event that created it": `SELECT count(*) FROM payments p WHERE NOT EXISTS (SELECT 1 FROM events e
			WHERE (e.account_id, e.payment_id, e.type, e.status) = (p.account_id, p.payment_id, 'PAYMENT_CREATED', 'APPLIED'))`,
		"an entry has no event behind it": `SELECT count(*) FROM ledger_entries l WHERE NOT EXISTS (SELECT 1 FROM events e
			WHERE (e.account_id, e.event_id, e.payment_id, e.status) = (l.account_id, l.event_id, l.payment_id, 'APPLIED'))`,
		"a refund entry and a refunded payment do not match": `SELECT count(*) FROM payments p WHERE (state = 'REFUNDED') <>
			EXISTS (SELECT 1 FROM ledger_entries e WHERE (e.account_id, e.payment_id, e.kind) = (p.account_id, p.payment_id, 'REFUND'))`,
		"a refund does not undo its settlement": `SELECT count(*) FROM (SELECT 1 FROM payments p
			JOIN ledger_entries e USING (account_id, payment_id) JOIN journal_postings j ON j.ledger_entry_id = e.id
			WHERE p.state = 'REFUNDED' GROUP BY p.account_id, p.payment_id, j.ledger_account, j.currency HAVING sum(j.amount) <> 0) x`,
		"an unsettled payment has entries":          `SELECT count(*) FROM payments p JOIN ledger_entries e USING (account_id, payment_id) WHERE p.state = 'CREATED'`,
		"a settled payment has no settlement entry": `SELECT count(*) FROM payments p WHERE state <> 'CREATED' AND NOT EXISTS (SELECT 1 FROM ledger_entries e WHERE (e.account_id, e.payment_id, e.kind) = (p.account_id, p.payment_id, 'SETTLEMENT'))`,
		"a settlement has no saga":                  `SELECT count(*) FROM ledger_entries e WHERE kind = 'SETTLEMENT' AND NOT EXISTS (SELECT 1 FROM sagas s WHERE (s.account_id, s.event_id) = (e.account_id, e.event_id))`,
		"a high-risk payment has no audit record":   `SELECT count(*) FROM payments p WHERE risk = 'HIGH_COMPLIANCE_RISK' AND NOT EXISTS (SELECT 1 FROM compliance_audit a WHERE a.account_id = p.account_id AND a.record::json->>'payment_id' = p.payment_id)`,
	}
	for rule, q := range checks {
		var n int64
		if err := tx.QueryRow(ctx, q).Scan(&n); err != nil {
			return nil, err
		}
		if n > 0 {
			bad = append(bad, fmt.Sprintf("%s (%d)", rule, n))
		}
	}
	// The provider's own message is the evidence for what each payment should be.
	rows, err := tx.Query(ctx, `SELECT e.payload, e.fingerprint, p.amount, p.currency FROM events e
		JOIN payments p USING (account_id, payment_id) WHERE e.status = 'APPLIED'`)
	if err != nil {
		return nil, err
	}
	var payload []byte
	var fingerprint, currency string
	var amount int64
	_, err = pgx.ForEachRow(rows, []any{&payload, &fingerprint, &amount, &currency}, func() error {
		ev, err := event.Parse(payload)
		if err != nil || ev.Fingerprint() != fingerprint || ev.Amount != amount || ev.Currency != currency {
			bad = append(bad, fmt.Sprintf("payment %s of %s differs from the message that made it", ev.PaymentID, ev.AccountID))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	rows, err = tx.Query(ctx, `SELECT account_id, seq, record, prev_hash, hash FROM compliance_audit ORDER BY account_id, seq`)
	if err != nil {
		return nil, err
	}
	var acc, record, prev, hash, lastAcc, lastHash string
	var seq, lastSeq int64
	_, err = pgx.ForEachRow(rows, []any{&acc, &seq, &record, &prev, &hash}, func() error {
		if acc != lastAcc {
			lastAcc, lastHash, lastSeq = acc, "", 0
		}
		if seq != lastSeq+1 || prev != lastHash || hash != chainHash(acc, seq, prev, record) {
			bad = append(bad, fmt.Sprintf("audit chain of %s breaks at record %d", acc, seq))
		}
		lastHash, lastSeq = hash, seq
		return nil
	})
	return bad, err
}
