// Package event turns untrusted bytes into a small, strict Event.
//
// Everything here runs after the signature check and before anything is
// queued, so it must be cheap and must never crash on hostile input.
package event

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

const (
	Created  = "PAYMENT_CREATED"
	Settled  = "PAYMENT_SETTLED"
	Refunded = "PAYMENT_REFUNDED"

	MaxDepth = 32 // our schema needs 1; 32 leaves room for provider extras
	// Amounts are whole minor units (cents). The cap keeps tax arithmetic
	// (amount * basis points) far away from int64 overflow.
	MaxMinorUnits = 1_000_000_000_000
)

// Decimal places per currency. JPY has none, so "10.50" JPY is an error.
var exponents = map[string]int{"USD": 2, "EUR": 2, "GBP": 2, "JPY": 0}

type Event struct {
	EventID        string
	AccountID      string
	PaymentID      string
	Type           string
	Amount         int64 // minor units, always > 0
	Currency       string
	BillingCountry string // PAYMENT_CREATED only
	CustomerIP     string // PAYMENT_CREATED only: the customer's IP, not the caller's
}

// Reject says why a payload can never be processed as it stands.
type Reject struct{ Code, Detail string }

func (r *Reject) Error() string { return r.Code + ": " + r.Detail }

func reject(code, format string, a ...any) error {
	return &Reject{code, fmt.Sprintf(format, a...)}
}

// ErrEncoding is a transport problem (400), not a schema problem (422 + DLQ).
var ErrEncoding = errors.New("payload is not valid UTF-8")

var (
	idRe     = regexp.MustCompile(`^[A-Za-z0-9_\-]{1,64}$`)
	amountRe = regexp.MustCompile(`^(0|[1-9][0-9]{0,12})(\.[0-9]{1,4})?$`)
	ccRe     = regexp.MustCompile(`^[A-Z]{2}$`)
)

// checkDepth walks the bytes once and allocates nothing. It runs before the
// JSON decoder, so a 500-level payload is refused before any object is built.
func checkDepth(raw []byte) error {
	depth, inString, escaped := 0, false, false
	for _, c := range raw {
		switch {
		case escaped:
			escaped = false
		case inString && c == '\\':
			escaped = true
		case c == '"':
			inString = !inString
		case inString:
		case c == '{' || c == '[':
			if depth++; depth > MaxDepth {
				return reject("NESTING_TOO_DEEP", "more than %d levels", MaxDepth)
			}
		case c == '}' || c == ']':
			depth--
		}
	}
	return nil
}

// Parse validates and decodes one payload.
func Parse(raw []byte) (Event, error) {
	if !utf8.Valid(raw) {
		return Event{}, ErrEncoding
	}
	if err := checkDepth(raw); err != nil {
		return Event{}, err
	}
	var w struct {
		EventID        string          `json:"event_id"`
		AccountID      string          `json:"account_id"`
		PaymentID      string          `json:"payment_id"`
		Type           string          `json:"type"`
		Amount         json.RawMessage `json:"amount"` // kept raw: never a float
		Currency       string          `json:"currency"`
		BillingCountry string          `json:"billing_country"`
		CustomerIP     string          `json:"customer_ip"`
	}
	if err := json.Unmarshal(raw, &w); err != nil {
		return Event{}, reject("INVALID_JSON", "%v", err)
	}
	for name, v := range map[string]string{"event_id": w.EventID, "account_id": w.AccountID, "payment_id": w.PaymentID} {
		if !idRe.MatchString(v) {
			return Event{}, reject("INVALID_FIELD", "%s must be 1-64 letters, digits, _ or -", name)
		}
	}
	switch w.Type {
	case Created, Settled, Refunded:
	default:
		return Event{}, reject("UNKNOWN_TYPE", "%q", w.Type)
	}
	amount, err := parseAmount(w.Amount, w.Currency)
	if err != nil {
		return Event{}, err
	}
	if w.Type == Created {
		if !ccRe.MatchString(w.BillingCountry) {
			return Event{}, reject("INVALID_FIELD", "billing_country must be a two-letter code")
		}
		if _, err := netip.ParseAddr(w.CustomerIP); err != nil {
			return Event{}, reject("INVALID_FIELD", "customer_ip is not an IP address")
		}
	}
	return Event{w.EventID, w.AccountID, w.PaymentID, w.Type, amount, w.Currency, w.BillingCountry, w.CustomerIP}, nil
}

// parseAmount accepts "100.00" or 100.00 and works on the digits themselves.
// A float64 cannot hold 0.10 exactly, so money never passes through one.
func parseAmount(raw json.RawMessage, currency string) (int64, error) {
	exp, ok := exponents[currency]
	if !ok {
		return 0, reject("INVALID_CURRENCY", "%q", currency)
	}
	s := strings.Trim(string(raw), `"`)
	if !amountRe.MatchString(s) { // catches null, "", NaN, -5, 1e9, [], {}
		return 0, reject("INVALID_AMOUNT", "%.40q is not a plain positive decimal", s)
	}
	whole, frac, _ := strings.Cut(s, ".")
	if len(frac) > exp {
		return 0, reject("INVALID_AMOUNT", "%s allows %d decimal places", currency, exp)
	}
	n, err := strconv.ParseInt(whole+frac+strings.Repeat("0", exp-len(frac)), 10, 64)
	if err != nil || n == 0 || n > MaxMinorUnits {
		return 0, reject("INVALID_AMOUNT", "%s is out of range", s)
	}
	return n, nil
}

// FormatAmount writes minor units the way people read them: "119.00 EUR".
func FormatAmount(minor int64, currency string) string {
	exp := exponents[currency]
	if exp == 0 {
		return fmt.Sprintf("%d %s", minor, currency)
	}
	digits := fmt.Sprintf("%0*d", exp+1, minor)
	return digits[:len(digits)-exp] + "." + digits[len(digits)-exp:] + " " + currency
}

// Fingerprint identifies the meaning of an event, not its bytes. A provider
// may re-serialise a retry with other whitespace or key order; that is still
// the same event. The same ID with another amount is not.
func (e Event) Fingerprint() string {
	sum := sha256.Sum256([]byte(strings.Join([]string{
		e.EventID, e.AccountID, e.PaymentID, e.Type, strconv.FormatInt(e.Amount, 10),
		e.Currency, e.BillingCountry, e.CustomerIP}, "\x1f")))
	return hex.EncodeToString(sum[:])
}
