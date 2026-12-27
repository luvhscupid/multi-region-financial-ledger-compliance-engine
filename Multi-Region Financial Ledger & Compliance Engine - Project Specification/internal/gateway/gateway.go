// Package gateway is the front door. It answers in a few milliseconds because
// it does only four things: prove who sent this, check the shape, claim the
// event ID, and put the bytes in the buffer. It has no database connection.
package gateway

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"ledger/internal/event"
	"ledger/internal/obs"
	"ledger/internal/queue"
)

const (
	MaxBody  = 64 << 10
	MaxDrift = 300 * time.Second
)

type Gateway struct {
	Queue   *queue.Queue
	Secrets map[string][]byte // provider -> shared secret

	rates    atomic.Pointer[[]float64] // drained messages/s per partition
	pressure atomic.Bool
}

// Sign computes the signature. The timestamp is inside the signed text: if it
// were only a header, an attacker could replay an old body with a new time.
func Sign(secret []byte, timestamp string, body []byte) string {
	m := hmac.New(sha256.New, secret)
	m.Write([]byte(timestamp + "."))
	m.Write(body)
	return hex.EncodeToString(m.Sum(nil))
}

func (g *Gateway) authentic(r *http.Request, body []byte) bool {
	ts := r.Header.Get("X-Signature-Timestamp")
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return false
	}
	// Whole seconds on both sides, so exactly 300 passes and 301 does not.
	drift := time.Now().Unix() - sec
	limit := int64(MaxDrift / time.Second)
	if drift > limit || drift < -limit {
		return false
	}
	secret, known := g.Secrets[r.Header.Get("X-Provider")]
	want := Sign(secret, ts, body)
	// hmac.Equal takes the same time wherever the first difference is, so the
	// response time does not help anyone guess a signature.
	return hmac.Equal([]byte(want), []byte(strings.ToLower(r.Header.Get("X-Signature")))) && known
}

type reply struct {
	code       int
	body       any
	retryAfter int
}

func problem(code int, name, detail string) reply {
	return reply{code: code, body: map[string]string{"error": name, "detail": detail}}
}

func (g *Gateway) Webhook(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ctx, span := obs.Start(r.Context(), r.Header.Get("traceparent"), "gateway: webhook", trace.SpanKindServer)
	tp := span.Traceparent()
	rep := g.handle(w, r.WithContext(ctx), tp)
	span.SetAttributes(attribute.Int("http.response.status_code", rep.code))
	defer span.Finish(nil)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("traceparent", tp)
	if rep.retryAfter > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(rep.retryAfter))
	}
	w.WriteHeader(rep.code)
	json.NewEncoder(w).Encode(rep.body)
	obs.HTTPDuration.WithLabelValues("/v1/webhooks", strconv.Itoa(rep.code)).Observe(time.Since(start).Seconds())
}

func (g *Gateway) handle(w http.ResponseWriter, r *http.Request, tp string) reply {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, MaxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			return problem(413, "TOO_LARGE", "limit is 64 KiB")
		}
		return problem(400, "UNREADABLE", "body could not be read")
	}

	// 1. Who sent it? Nothing below may run for a stranger. One vague answer
	// for every cause, so probing teaches nothing.
	if !g.authentic(r, body) {
		return problem(401, "UNAUTHORIZED", "bad signature, unknown provider, or timestamp outside 300 s")
	}

	// 2. Is it the kind of bytes we accept?
	mt, params, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || mt != "application/json" || (params["charset"] != "" && !strings.EqualFold(params["charset"], "utf-8")) {
		return problem(400, "BAD_CONTENT_TYPE", "send application/json in UTF-8")
	}
	ev, err := event.Parse(body)
	if errors.Is(err, event.ErrEncoding) {
		return problem(400, "BAD_ENCODING", err.Error())
	}

	// 3. Signed but unusable: a real provider has a real problem, so keep the
	// evidence for an operator. Strangers never get here to fill the DLQ.
	var rej *event.Reject
	if errors.As(err, &rej) {
		return g.poison(r.Context(), body, rej.Code, rej.Detail, tp)
	}

	// 4. Claim the event ID and publish, as one step. A new payment is the
	// first thing to drop under load: nothing has happened for it yet, and the
	// provider sends it again. Settlements finish work that already started.
	priority := queue.Normal
	if ev.Type == event.Created {
		priority = queue.Low
		if g.pressure.Load() {
			priority = queue.Refuse
		}
	}
	ctx, span := obs.Start(r.Context(), "", "redis: claim and store", trace.SpanKindProducer, attribute.String("event.type", ev.Type))
	res, err := g.Queue.Publish(ctx, ev, body, span.Traceparent(), priority)
	span.SetAttributes(attribute.String("verdict", string(res.Verdict)))
	span.Finish(err)
	if err != nil {
		// Not buffered means not accepted. A 202 here would be a lie that
		// loses a payment.
		slog.Error("publish", "err", err, "trace_id", obs.TraceID(tp))
		return reply{503, map[string]string{"error": "BUFFER_UNAVAILABLE"}, 2}
	}
	switch res.Verdict {
	case queue.Accepted:
		return reply{code: 202, body: map[string]string{"status": "ACCEPTED", "event_id": ev.EventID}}
	case queue.InFlight:
		return problem(409, "IN_FLIGHT", "this event is already being processed")
	case queue.Done:
		return reply{code: 200, body: json.RawMessage(res.Result)}
	case queue.Mismatch:
		return g.poison(r.Context(), body, "EVENT_ID_REUSED", "same event_id arrived with different content", tp)
	case queue.RateLimited:
		return reply{429, map[string]string{"error": "RATE_LIMITED"}, int(res.N)}
	default: // Shed
		return reply{429, map[string]string{"error": "OVERLOADED"}, g.retryAfter(ev.AccountID, res.N)}
	}
}

func (g *Gateway) poison(ctx context.Context, body []byte, code, detail, tp string) reply {
	if err := g.Queue.Poison(ctx, body, code, detail, tp); err != nil {
		return reply{503, map[string]string{"error": "BUFFER_UNAVAILABLE"}, 2}
	}
	return problem(422, code, detail)
}

// retryAfter answers "how long until there is room?" from how fast the workers
// are emptying this partition right now, instead of a fixed guess.
func (g *Gateway) retryAfter(account string, backlog int64) int {
	rate := 0.0
	if rates := g.rates.Load(); rates != nil {
		rate = (*rates)[g.Queue.Partition(account)]
	}
	excess := float64(backlog-g.Queue.Limits.Soft) + 1
	if rate < 0.1 { // not draining at all
		return 30
	}
	return int(min(60, max(1, math.Ceil(excess/rate))))
}

// Watch samples the backlog and drain rate once a second.
func (g *Gateway) Watch(ctx context.Context) {
	rates := make([]float64, g.Queue.Partitions)
	var last []int64
	at := time.Now()
	for ; ctx.Err() == nil; time.Sleep(time.Second) {
		depth, drained, err := g.Queue.Depths(ctx)
		if err != nil {
			continue
		}
		dt := time.Since(at).Seconds()
		at = time.Now()
		next := make([]float64, len(rates))
		for p := range rates {
			obs.Backlog.WithLabelValues(strconv.Itoa(p)).Set(float64(depth[p]))
			if last != nil {
				// Smoothed, so one quiet second does not swing the answer.
				next[p] = 0.7*rates[p] + 0.3*float64(drained[p]-last[p])/dt
			}
		}
		rates, last = next, drained
		g.rates.Store(&next)
		g.pressure.Store(g.Queue.MemoryPressure(ctx))
	}
}
