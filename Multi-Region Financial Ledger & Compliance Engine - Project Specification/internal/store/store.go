// Package store owns every PostgreSQL transaction.
package store

import (
	"context"
	"crypto/sha256"
	_ "embed"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/trace"

	"ledger/internal/obs"
)

//go:embed schema.sql
var schema string

type Store struct {
	DB      *pgxpool.Pool
	HoldTTL time.Duration // how long an out-of-order event may wait
}

func Open(ctx context.Context, url string, holdTTL time.Duration) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, err
	}
	cfg.MaxConns = 32
	// Make the strict level the default, so forgetting to ask for it is safe.
	cfg.ConnConfig.RuntimeParams["default_transaction_isolation"] = "serializable"
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	return &Store{DB: db, HoldTTL: holdTTL}, db.Ping(ctx)
}

// Migrate applies the schema, unless it is already there. The advisory lock makes
// workers that start together take turns. The check comes first because even a
// CREATE ... IF NOT EXISTS takes table locks, and those can deadlock with the
// transactions of workers that are already busy.
func (s *Store) Migrate(ctx context.Context) error {
	version := fmt.Sprintf("%x", sha256.Sum256([]byte(schema)))
	return pgx.BeginTxFunc(ctx, s.DB, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(4242)`); err != nil {
			return err
		}
		var applied string
		err := tx.QueryRow(ctx, `SELECT coalesce(obj_description(to_regclass('events')), '')`).Scan(&applied)
		if err != nil || applied == version {
			return err
		}
		_, err = tx.Exec(ctx, schema+`; COMMENT ON TABLE events IS '`+version+`'`)
		return err
	})
}

// Serializable runs fn and retries it when PostgreSQL reports a conflict.
//
// SERIALIZABLE does not make transactions wait politely. It lets them run and
// aborts one if the result could not have come from running them one by one.
// So the retry loop is not optional: without it, conflicts become errors.
// fn may run several times and must not touch anything but tx.
func (s *Store) Serializable(ctx context.Context, partition string, fn func(pgx.Tx) error) error {
	for attempt := 0; ; attempt++ {
		err := pgx.BeginTxFunc(ctx, s.DB, pgx.TxOptions{IsoLevel: pgx.Serializable}, fn)
		if err == nil || !isConflict(err) || attempt == 50 {
			return err
		}
		obs.LockContention.WithLabelValues(partition).Inc()
		trace.SpanFromContext(ctx).AddEvent("conflict with another transaction, trying again")
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(1+rand.IntN(5<<min(attempt, 5))) * time.Millisecond):
		}
	}
}

// snapshot runs reads against one frozen view of the data. Live writers cannot
// make its queries disagree with each other, and it never conflicts with them.
func (s *Store) snapshot(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, s.DB, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, fn)
}

func isConflict(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && (pg.Code == "40001" || pg.Code == "40P01")
}

// IsMessageFault separates "this message can never work" (bad data, broken
// constraint) from "the database is having a bad day". Only the first belongs
// in the DLQ. If an outage counted, one restart of PostgreSQL would move every
// queued payment there.
func IsMessageFault(err error) bool {
	var pg *pgconn.PgError
	return errors.As(err, &pg) && len(pg.Code) == 5 && (pg.Code[:2] == "22" || pg.Code[:2] == "23")
}
