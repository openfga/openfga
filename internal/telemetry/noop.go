package telemetry

import (
	"context"

	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/embedded"
	"go.opentelemetry.io/otel/trace/noop"
)

var (
	defaultNoopTracerProvider trace.TracerProvider = noopTracerProvider{}
	defaultNoopTracer         trace.Tracer         = noopTracer{}
	disabledSpan              trace.Span           = noop.Span{}
)

type noopTracerProvider struct {
	embedded.TracerProvider
}

type noopTracer struct {
	embedded.Tracer
}

// NewNoopTracerProvider returns a trace.TracerProvider whose Tracer.Start
// returns the input context unchanged alongside a non-recording no-op span,
// avoiding trace.SpanFromContext walks and trace.ContextWithSpan allocations
// when tracing is disabled.
func NewNoopTracerProvider() trace.TracerProvider {
	return defaultNoopTracerProvider
}

func (noopTracerProvider) Tracer(_ string, _ ...trace.TracerOption) trace.Tracer {
	return defaultNoopTracer
}

func (noopTracer) Start(ctx context.Context, _ string, _ ...trace.SpanStartOption) (context.Context, trace.Span) {
	return ctx, disabledSpan
}
