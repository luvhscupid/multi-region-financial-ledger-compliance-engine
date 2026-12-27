package tax

import "testing"

func TestAssess(t *testing.T) {
	cases := []struct {
		billing, ip, jurisdiction string
		tax                       int64
		risk                      bool
	}{
		{"DE", "198.51.100.7", "DE", 1900, false}, // both Germany
		{"US", "198.51.100.7", "DE", 1900, true},  // the spec's example: US bill, EU IP
		{"DE", "192.0.2.1", "DE", 1900, true},     // the higher rate is the billing one
		{"US", "192.0.2.1", "US", 0, false},
		{"US", "8.8.8.8", "US", 0, true}, // IP not in the table
		{"ZZ", "198.51.100.7", "DE", 1900, true},
	}
	for _, c := range cases {
		d := Assess(11900, c.billing, c.ip)
		if d.Jurisdiction != c.jurisdiction || d.Tax != c.tax || d.HighRisk != c.risk {
			t.Errorf("%s/%s: %+v", c.billing, c.ip, d)
		}
	}
}
