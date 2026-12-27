package gateway

import (
	"testing"

	"ledger/internal/queue"
)

// The expected value comes from another program, not from this code:
// printf '1700000000.{"a":1}' | openssl dgst -sha256 -hmac test-secret
func TestSignIsHMACSHA256(t *testing.T) {
	const want = "8cb2c3355fca388e9ac2caec004f4d5d7045d74937ab5faad61dc11682247a9f"
	if got := Sign([]byte("test-secret"), "1700000000", []byte(`{"a":1}`)); got != want {
		t.Errorf("got %s", got)
	}
}

func TestRetryAfter(t *testing.T) {
	g := &Gateway{Queue: &queue.Queue{Partitions: 1, Limits: queue.Limits{Soft: 100}}}
	for _, c := range []struct {
		rate    float64
		backlog int64
		want    int
	}{{0, 500, 30}, {10, 199, 10}, {10, 119, 2}, {100, 101, 1}, {1, 5000, 60}} {
		g.rates.Store(&[]float64{c.rate})
		if got := g.retryAfter("a", c.backlog); got != c.want {
			t.Errorf("rate %v, backlog %d: got %d, want %d", c.rate, c.backlog, got, c.want)
		}
	}
}
