package e2e

// These tests look at the running system that ./run.sh starts, not at a copy.
// They fail when a graph or a trace would be empty.

import (
	"encoding/json"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"
)

func live(t *testing.T, name string) string {
	v := os.Getenv(name)
	if v == "" {
		t.Skip("needs the running system: use ./run.sh test")
	}
	return v
}

// liveStack sends to the running gateway and has nothing else.
func liveStack(t *testing.T) *stack {
	return &stack{t: t, gateway: live(t, "LIVE_GATEWAY_URL"), secret: "local-demo-secret", run: strconv.FormatUint(rand.Uint64(), 36)}
}

func getJSON(t *testing.T, u string, into any) int {
	t.Helper()
	r, err := http.Get(u)
	must(t, err)
	defer r.Body.Close()
	b, _ := io.ReadAll(r.Body)
	json.Unmarshal(b, into)
	return r.StatusCode
}

// Every graph on the dashboard, asked through Grafana itself, must have a value
// while payments are flowing. A renamed metric or a broken file fails here.
func TestDashboardHasData(t *testing.T) {
	s := liveStack(t)
	grafana := live(t, "GRAFANA_URL")
	var d struct {
		Dashboard struct {
			Panels []struct {
				Title   string
				Targets []struct{ Expr string }
			}
		}
	}
	if code := getJSON(t, grafana+"/api/dashboards/uid/ledger", &d); code != 200 || len(d.Dashboard.Panels) < 8 {
		t.Fatalf("dashboard: HTTP %d, %d panels", code, len(d.Dashboard.Panels))
	}
	hasValue := func(expr string) bool {
		var res struct {
			Data struct {
				Result []struct{ Value [2]any }
			}
		}
		getJSON(t, grafana+"/api/datasources/proxy/uid/prometheus/api/v1/query?query="+url.QueryEscape(expr), &res)
		for _, r := range res.Data.Result {
			text, _ := r.Value[1].(string)
			if v, err := strconv.ParseFloat(text, 64); err == nil && !math.IsNaN(v) {
				return true
			}
		}
		return false
	}
	missing := map[string]string{}
	for i, deadline := 0, time.Now().Add(60*time.Second); ; i++ {
		p := "live" + s.run + strconv.Itoa(i)
		s.accept(s.event("CREATED", p, p, "1.00"), s.event("SETTLED", p, p, "1.00"))
		clear(missing)
		for _, p := range d.Dashboard.Panels {
			for _, q := range p.Targets {
				if !hasValue(q.Expr) {
					missing[p.Title] = q.Expr
				}
			}
		}
		if len(missing) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("graphs without data: %v", missing)
		}
		time.Sleep(time.Second)
	}
}
