package event

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func payload(amount string) []byte {
	return []byte(fmt.Sprintf(`{"event_id":"e1","account_id":"a1","payment_id":"p1","type":"PAYMENT_SETTLED","amount":%s,"currency":"EUR"}`, amount))
}

func TestAmounts(t *testing.T) {
	good := map[string]int64{`"100.00"`: 10000, `100.00`: 10000, `"0.1"`: 10, `7`: 700}
	for in, want := range good {
		if ev, err := Parse(payload(in)); err != nil || ev.Amount != want {
			t.Errorf("%s: got %d, %v; want %d", in, ev.Amount, err, want)
		}
	}
	for _, in := range []string{`"NaN"`, `null`, `-5`, `"-5.00"`, `0`, `"0.00"`, `1e9`, `"1,000"`, `"1.234"`, `""`, `{}`, `[1]`, `true`, `"Infinity"`, `99999999999999999999`} {
		var r *Reject
		if _, err := Parse(payload(in)); !errors.As(err, &r) || r.Code != "INVALID_AMOUNT" {
			t.Errorf("%s: want INVALID_AMOUNT, got %v", in, err)
		}
	}
}

func TestFormatAmount(t *testing.T) {
	for want, got := range map[string]string{"119.00 EUR": FormatAmount(11900, "EUR"), "0.05 USD": FormatAmount(5, "USD"),
		"0.00 EUR": FormatAmount(0, "EUR"), "500 JPY": FormatAmount(500, "JPY")} {
		if got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}

func TestDepth(t *testing.T) {
	for _, open := range []string{`{"a":`, `[`} {
		var r *Reject
		if _, err := Parse([]byte(strings.Repeat(open, 500))); !errors.As(err, &r) || r.Code != "NESTING_TOO_DEEP" {
			t.Errorf("%s x500: got %v", open, err)
		}
	}
	// Brackets inside a string are text, not nesting.
	p := strings.Replace(string(payload("1")), `"e1"`, `"e1","note":"`+strings.Repeat(`[{\"`, 100)+`"`, 1)
	if _, err := Parse([]byte(p)); err != nil {
		t.Errorf("brackets in a string: %v", err)
	}
}

func TestEncodingAndFingerprint(t *testing.T) {
	if _, err := Parse([]byte("{\"event_id\":\"\xff\"}")); !errors.Is(err, ErrEncoding) {
		t.Errorf("invalid UTF-8: got %v", err)
	}
	a, _ := Parse(payload(`"5.00"`))
	b, _ := Parse([]byte(`{ "currency":"EUR", "amount":5, "type":"PAYMENT_SETTLED","payment_id":"p1","account_id":"a1","event_id":"e1"}`))
	c, _ := Parse(payload(`"5.01"`))
	if a.Fingerprint() != b.Fingerprint() || a.Fingerprint() == c.Fingerprint() {
		t.Error("fingerprint must follow meaning, not bytes")
	}
}

// go test -fuzz=FuzzParse ./internal/event
func FuzzParse(f *testing.F) {
	f.Add(payload(`"1.00"`))
	f.Add([]byte(strings.Repeat("[", 500)))
	f.Fuzz(func(t *testing.T, b []byte) {
		if ev, err := Parse(b); err == nil && (ev.Amount <= 0 || ev.Amount > MaxMinorUnits) {
			t.Fatalf("accepted amount %d", ev.Amount)
		}
	})
}
