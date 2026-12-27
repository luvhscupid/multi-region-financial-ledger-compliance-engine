// Package tax decides which rate applies when the billing country and the
// customer's IP country disagree.
//
// The rates and the IP table are SAMPLE DATA for the exercise. A real system
// loads dated rates from a tax provider and uses a real geolocation database.
package tax

import "net/netip"

// Standard rate in basis points (1900 = 19%).
var rates = map[string]int64{"US": 0, "DE": 1900, "FR": 2000, "GB": 2000, "JP": 1000}

// The three blocks reserved for documentation (RFC 5737), one per "country".
var geo = []struct {
	net     netip.Prefix
	country string
}{
	{netip.MustParsePrefix("192.0.2.0/24"), "US"},
	{netip.MustParsePrefix("198.51.100.0/24"), "DE"},
	{netip.MustParsePrefix("203.0.113.0/24"), "FR"},
}

type Decision struct {
	Jurisdiction string // whose tax is owed
	RateBP       int64
	Tax          int64 // minor units, already inside the gross amount
	IPCountry    string
	HighRisk     bool
}

func countryOf(ip string) string {
	if addr, err := netip.ParseAddr(ip); err == nil {
		for _, g := range geo {
			if g.net.Contains(addr) {
				return g.country
			}
		}
	}
	return "??"
}

// Assess compares billing country and IP country. On a mismatch it flags the
// payment and takes the higher of the two rates. A country we cannot resolve
// counts as a mismatch: "we do not know" must not look like "all fine".
func Assess(gross int64, billing, ip string) Decision {
	d := Decision{Jurisdiction: billing, IPCountry: countryOf(ip), RateBP: rates[billing]}
	_, known := rates[billing]
	d.HighRisk = !known || d.IPCountry != billing
	if r := rates[d.IPCountry]; r > d.RateBP {
		d.Jurisdiction, d.RateBP = d.IPCountry, r
	}
	// The customer has already paid the gross amount, so tax is taken out of
	// it, not added on top: tax = gross * rate / (100% + rate), half up.
	div := 10000 + d.RateBP
	d.Tax = (gross*d.RateBP + div/2) / div
	return d
}
