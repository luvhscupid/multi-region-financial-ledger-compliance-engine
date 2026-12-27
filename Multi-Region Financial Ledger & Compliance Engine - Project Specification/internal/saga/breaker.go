package saga

import (
	"errors"
	"sync"
	"time"
)

var ErrOpen = errors.New("circuit breaker is open")

// Breaker stops calling a service that keeps failing. The timeout protects one
// call; the breaker protects all the calls after it. Without it, every saga
// would spend its own 3 seconds finding out that the CRM is down.
//
//	closed --N failures in a row--> open --cooldown--> half-open (one probe)
//	   ^------------ probe succeeds ---------------------------'
type Breaker struct {
	Threshold int
	Cooldown  time.Duration

	mu        sync.Mutex
	failures  int
	openUntil time.Time
	probing   bool
}

func (b *Breaker) Do(call func() error) error {
	b.mu.Lock()
	if b.failures >= b.Threshold {
		if time.Now().Before(b.openUntil) || b.probing {
			b.mu.Unlock()
			return ErrOpen
		}
		b.probing = true
	}
	b.mu.Unlock()

	err := call()

	b.mu.Lock()
	defer b.mu.Unlock()
	b.probing = false
	if err == nil {
		b.failures = 0
		return nil
	}
	if b.failures++; b.failures >= b.Threshold {
		b.openUntil = time.Now().Add(b.Cooldown)
	}
	return err
}
