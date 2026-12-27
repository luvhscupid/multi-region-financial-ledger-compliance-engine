package e2e

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	collector "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	tracepb "go.opentelemetry.io/proto/otlp/trace/v1"
	"google.golang.org/protobuf/proto"
)

// spans is a tiny trace collector, so a test can look at every span as sent.
type spans struct {
	mu  sync.Mutex
	all []*tracepb.Span
	srv *httptest.Server
}

func collect(t *testing.T) *spans {
	c := &spans{}
	c.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var req collector.ExportTraceServiceRequest
		if err := proto.Unmarshal(b, &req); err != nil {
			t.Errorf("not OTLP: %v", err)
		}
		c.mu.Lock()
		defer c.mu.Unlock()
		for _, rs := range req.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				c.all = append(c.all, ss.Spans...)
			}
		}
	}))
	t.Cleanup(c.srv.Close)
	return c
}

// of returns the spans of one trace by name.
func (c *spans) of(traceID string) map[string][]*tracepb.Span {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := map[string][]*tracepb.Span{}
	for _, s := range c.all {
		if hex.EncodeToString(s.TraceId) == traceID {
			out[s.Name] = append(out[s.Name], s)
		}
	}
	return out
}

const traceID, callerSpan = "4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7"

func traced(r *http.Request) { r.Header.Set("traceparent", "00-"+traceID+"-"+callerSpan+"-01") }

// One payment is one tree, from the gateway to the last outside call.
func TestOnePaymentIsOneTrace(t *testing.T) {
	c := collect(t)
	s := newStack(t, "OTEL_EXPORTER_OTLP_ENDPOINT="+c.srv.URL, "OTEL_BSP_SCHEDULE_DELAY=100")
	s.worker()
	s.accept(s.event("CREATED", "acc_secret", "pay_secret", "123.45"))
	b, _ := json.Marshal(s.event("SETTLED", "acc_secret", "pay_secret", "123.45"))
	s.want("accepted", s.raw(b, 0, traced).StatusCode, 202)

	parent := map[string]string{ // span -> the span it must hang under
		"redis: claim and store": "gateway: webhook", "worker: handle event": "redis: claim and store",
		"postgres: ledger transaction": "worker: handle event", "saga: crm": "postgres: ledger transaction",
		"saga: receipt": "postgres: ledger transaction", "saga: notification": "postgres: ledger transaction"}
	s.eventually("all spans", func() bool { return len(c.of(traceID)) == len(parent)+1 })
	got := c.of(traceID)
	s.want("the gateway hangs under the caller", hex.EncodeToString(got["gateway: webhook"][0].ParentSpanId), callerSpan)
	for child, p := range parent {
		s.want(child+" hangs under "+p, string(got[child][0].ParentSpanId) == string(got[p][0].SpanId), true)
		s.want(child+" starts later", got[child][0].StartTimeUnixNano >= got[p][0].StartTimeUnixNano, true)
	}
}

// Failures are where private data leaks: an error text can hold a whole URL.
func TestTracesHoldNoCustomerData(t *testing.T) {
	c := collect(t)
	s := newStack(t, "OTEL_EXPORTER_OTLP_ENDPOINT="+c.srv.URL, "OTEL_BSP_SCHEDULE_DELAY=100")
	s.worker("DOWNSTREAM_TIMEOUT=300ms")
	s.faults(`{"crm":"hang","objects":"fail","oncall":"fail"}`)
	s.accept(s.event("CREATED", "acc_secret", "pay_secret", "123.45"), s.event("SETTLED", "acc_secret", "pay_secret", "123.45"))
	s.send(s.event("SETTLED", "acc_secret", "pay_secret", "NaN"))
	seen := func(want string) func() bool {
		return func() bool {
			c.mu.Lock()
			defer c.mu.Unlock()
			return slices.ContainsFunc(c.all, func(s *tracepb.Span) bool { return s.Name == want && s.Status.GetMessage() != "" })
		}
	}
	s.eventually("a failed CRM call", seen("saga: crm"))
	s.faults(`{"objects":"fail","oncall":"fail"}`)
	s.eventually("a failed receipt", seen("saga: receipt"))
	s.eventually("a failed alert", seen("saga: on-call alert"))
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, span := range c.all {
		text := span.String()
		for _, private := range []string{"acc_secret", "pay_secret", "123.45", "12345", "198.51.100.7"} {
			if strings.Contains(text, private) {
				t.Errorf("%q in a span: %s", private, text)
			}
		}
	}
}

// The collector accepts connections and never answers, and its queue is tiny.
// Payments must not notice.
func TestDeadTraceCollector(t *testing.T) {
	hole, err := net.Listen("tcp", "127.0.0.1:0")
	must(t, err)
	defer hole.Close()
	s := newStack(t, "OTEL_EXPORTER_OTLP_ENDPOINT=http://"+hole.Addr().String(),
		"OTEL_BSP_SCHEDULE_DELAY=50", "OTEL_BSP_MAX_QUEUE_SIZE=20", "OTEL_BSP_MAX_EXPORT_BATCH_SIZE=10")
	w := s.worker()
	const n = 200
	var slowest time.Duration
	start := time.Now()
	for i := range n {
		id := strconv.Itoa(i)
		for _, typ := range []string{"CREATED", "SETTLED"} {
			at := time.Now()
			s.accept(s.event(typ, "a"+id, "p"+id, "1.00"))
			slowest = max(slowest, time.Since(at))
		}
	}
	s.eventually("all payments finished", func() bool { return s.count(`SELECT count(*) FROM sagas WHERE status = 'COMPLETED'`) == n })
	took := time.Since(start)
	at := time.Now()
	w.Process.Signal(syscall.SIGTERM)
	<-w.done
	t.Logf("%d payments in %v, slowest answer %v, worker stopped in %v", n, took.Round(time.Millisecond), slowest.Round(time.Millisecond), time.Since(at).Round(time.Millisecond))
	if slowest > 500*time.Millisecond || took > 20*time.Second || time.Since(at) > 5*time.Second {
		t.Error("a dead collector slowed the payments down")
	}
	s.booksHold()
}

// The running system: the trace must arrive in Jaeger, whole.
func TestTraceArrivesInJaeger(t *testing.T) {
	s := liveStack(t)
	jaeger := live(t, "JAEGER_URL")
	p, id := "trace"+s.run, fmt.Sprintf("%032x", time.Now().UnixNano())
	s.accept(s.event("CREATED", p, p, "1.00"))
	b, _ := json.Marshal(s.event("SETTLED", p, p, "1.00"))
	s.raw(b, 0, func(r *http.Request) { r.Header.Set("traceparent", "00-"+id+"-"+callerSpan+"-01") })
	var names []string
	s.within(30*time.Second, "7 spans in Jaeger", func() bool {
		var res struct {
			Data []struct {
				Spans []struct{ OperationName string }
			}
		}
		getJSON(t, jaeger+"/api/traces/"+id, &res)
		names = nil
		for _, d := range res.Data {
			for _, s := range d.Spans {
				names = append(names, s.OperationName)
			}
		}
		return len(names) >= 7
	})
	for _, want := range []string{"gateway: webhook", "worker: handle event", "postgres: ledger transaction", "saga: crm", "saga: receipt", "saga: notification"} {
		s.want(want, slices.Contains(names, want), true)
	}
}
