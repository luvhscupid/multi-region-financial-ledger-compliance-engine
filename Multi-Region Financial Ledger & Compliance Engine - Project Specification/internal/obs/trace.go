package obs

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// StartTracing sends spans to OTEL_EXPORTER_OTLP_ENDPOINT, or nowhere if that is
// not set. The IDs are made and passed on either way.
//
// Tracing may never slow a payment down. Finished spans go into a queue in
// memory, and one background goroutine sends them. If the collector is slow or
// dead the queue fills up, and new spans are thrown away, not waited for.
func StartTracing(ctx context.Context, service string, ratio float64) (stop func()) {
	opts := []sdk.TracerProviderOption{
		sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", service))),
		// Whoever starts a trace decides if it is recorded, and every later step
		// follows. So a trace is complete or absent, never half there.
		sdk.WithSampler(sdk.ParentBased(sdk.TraceIDRatioBased(ratio))),
	}
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" {
		if exp, err := otlptracehttp.New(ctx); err != nil {
			slog.Warn("tracing is off", "err", err)
		} else {
			opts = append(opts, sdk.WithBatcher(exp))
		}
	}
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { slog.Warn("traces not sent", "err", err) }))
	provider := sdk.NewTracerProvider(opts...)
	otel.SetTracerProvider(provider)
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		provider.Shutdown(ctx)
	}
}

type Span struct{ trace.Span }

// Start opens a span under a traceparent that arrived as text: from a header, a
// message or a database row. An empty or broken one starts a new trace.
//
// Do not put customer data in names or attributes: no account, payment, amount
// or IP address. Traces are read by more people than the ledger is.
func Start(ctx context.Context, traceparent, name string, kind trace.SpanKind, attrs ...attribute.KeyValue) (context.Context, Span) {
	if traceparent != "" {
		ctx = propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
	}
	ctx, span := otel.Tracer("ledger").Start(ctx, name, trace.WithSpanKind(kind), trace.WithAttributes(attrs...))
	return ctx, Span{span}
}

// Traceparent is this span as text, to hand to the next step.
func (s Span) Traceparent() string {
	c := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(trace.ContextWithSpan(context.Background(), s), c)
	return c["traceparent"]
}

// Finish closes the span. It records the kind of failure and not the message,
// because an error text can hold a URL with a customer's account in it.
func (s Span) Finish(err error) {
	if err != nil {
		reason := "failed"
		var n net.Error
		if errors.As(err, &n) && n.Timeout() {
			reason = "timeout"
		}
		s.SetStatus(codes.Error, reason)
	}
	s.End()
}

// TraceID picks the trace ID out of a traceparent, for logs.
func TraceID(traceparent string) string {
	ctx := propagation.TraceContext{}.Extract(context.Background(), propagation.MapCarrier{"traceparent": traceparent})
	if id := trace.SpanContextFromContext(ctx).TraceID(); id.IsValid() {
		return id.String()
	}
	return ""
}
