package saga

import (
	"bytes"
	"errors"
	"testing"
	"time"
)

func TestBreaker(t *testing.T) {
	b := &Breaker{Threshold: 2, Cooldown: 30 * time.Millisecond}
	boom, calls := errors.New("boom"), 0
	fail := func() error { calls++; return boom }
	b.Do(fail)
	b.Do(fail)
	if err := b.Do(fail); err != ErrOpen || calls != 2 {
		t.Fatalf("should be open without calling: %v, %d calls", err, calls)
	}
	time.Sleep(40 * time.Millisecond)
	if err := b.Do(fail); err != boom {
		t.Fatalf("cooldown over, one probe allowed: %v", err)
	}
	if err := b.Do(fail); err != ErrOpen {
		t.Fatalf("failed probe reopens: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	b.Do(func() error { return nil })
	if err := b.Do(fail); err != boom {
		t.Fatalf("a good probe closes it: %v", err)
	}
}

func TestPDF(t *testing.T) {
	doc := ReceiptPDF([]string{"Receipt (test) \\ 1", "Total 5.00 EUR"})
	if !bytes.HasPrefix(doc, []byte("%PDF-1.4")) || !bytes.Contains(doc, []byte(`Receipt \(test\) \\ 1`)) {
		t.Fatalf("%s", doc)
	}
}
