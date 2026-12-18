package telemetry

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestResolveOTLPSecurity(t *testing.T) {
	tests := []struct {
		name         string
		configSecure bool
		schemeSecure bool
		expected     bool
	}{
		{
			name:         "both_false",
			configSecure: false,
			schemeSecure: false,
			expected:     false,
		},
		{
			name:         "config_secure_only",
			configSecure: true,
			schemeSecure: false,
			expected:     true,
		},
		{
			name:         "scheme_secure_only",
			configSecure: false,
			schemeSecure: true,
			expected:     true,
		},
		{
			name:         "both_secure",
			configSecure: true,
			schemeSecure: true,
			expected:     true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ResolveOTLPSecurity(tt.configSecure, tt.schemeSecure)
			if got != tt.expected {
				t.Errorf("ResolveOTLPSecurity(%v, %v) = %v, want %v", tt.configSecure, tt.schemeSecure, got, tt.expected)
			}
		})
	}
}

func TestParseOTLPEndpoint(t *testing.T) {
	tests := []struct {
		name             string
		input            string
		expectedEndpoint string
		expectedSecure   bool
	}{
		{
			name:             "bare_host_port",
			input:            "collector.example.com:4317",
			expectedEndpoint: "collector.example.com:4317",
			expectedSecure:   false,
		},
		{
			name:             "http_scheme",
			input:            "http://collector.example.com:4317",
			expectedEndpoint: "collector.example.com:4317",
			expectedSecure:   false,
		},
		{
			name:             "https_scheme",
			input:            "https://collector.example.com:4317",
			expectedEndpoint: "collector.example.com:4317",
			expectedSecure:   true,
		},
		{
			name:             "http_k8s_service_dns",
			input:            "http://k8se-otel.k8se-apps.svc.cluster.local:4317",
			expectedEndpoint: "k8se-otel.k8se-apps.svc.cluster.local:4317",
			expectedSecure:   false,
		},
		{
			name:             "bare_ipv4_unspecified",
			input:            "0.0.0.0:4317",
			expectedEndpoint: "0.0.0.0:4317",
			expectedSecure:   false,
		},
		{
			name:             "http_localhost",
			input:            "http://localhost:4317",
			expectedEndpoint: "localhost:4317",
			expectedSecure:   false,
		},
		{
			name:             "https_no_port",
			input:            "https://collector.example.com",
			expectedEndpoint: "collector.example.com",
			expectedSecure:   true,
		},
		{
			name:             "http_no_port",
			input:            "http://collector.example.com",
			expectedEndpoint: "collector.example.com",
			expectedSecure:   false,
		},
		{
			name:             "http_with_path",
			input:            "http://collector.example.com:4317/v1/traces",
			expectedEndpoint: "collector.example.com:4317",
			expectedSecure:   false,
		},
		{
			name:             "https_with_path",
			input:            "https://collector.example.com:4317/v1/traces",
			expectedEndpoint: "collector.example.com:4317",
			expectedSecure:   true,
		},
		{
			name:             "http_ipv6",
			input:            "http://[::1]:4317",
			expectedEndpoint: "[::1]:4317",
			expectedSecure:   false,
		},
		{
			name:             "https_ipv6",
			input:            "https://[::1]:4317",
			expectedEndpoint: "[::1]:4317",
			expectedSecure:   true,
		},
		{
			name:             "empty_string",
			input:            "",
			expectedEndpoint: "",
			expectedSecure:   false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			endpoint, secure := ParseOTLPEndpoint(tt.input)
			if endpoint != tt.expectedEndpoint {
				t.Errorf("ParseOTLPEndpoint(%q) endpoint = %q, want %q", tt.input, endpoint, tt.expectedEndpoint)
			}
			if secure != tt.expectedSecure {
				t.Errorf("ParseOTLPEndpoint(%q) secure = %v, want %v", tt.input, secure, tt.expectedSecure)
			}
		})
	}
}

func TestResolveSampler(t *testing.T) {
	tests := []struct {
		name            string
		samplerName     string
		ratio           float64
		descriptionMust []string // substrings that must appear in Description()
	}{
		{
			name:            "always_on",
			samplerName:     "always_on",
			ratio:           0.5,
			descriptionMust: []string{"AlwaysOnSampler"},
		},
		{
			name:            "always_off",
			samplerName:     "always_off",
			ratio:           0.5,
			descriptionMust: []string{"AlwaysOffSampler"},
		},
		{
			name:            "traceidratio",
			samplerName:     "traceidratio",
			ratio:           0.5,
			descriptionMust: []string{"TraceIDRatioBased", "0.5"},
		},
		{
			name:            "parentbased_always_on",
			samplerName:     "parentbased_always_on",
			ratio:           0.5,
			descriptionMust: []string{"ParentBased", "AlwaysOnSampler"},
		},
		{
			name:            "parentbased_always_off",
			samplerName:     "parentbased_always_off",
			ratio:           0.5,
			descriptionMust: []string{"ParentBased", "AlwaysOffSampler"},
		},
		{
			name:            "parentbased_traceidratio",
			samplerName:     "parentbased_traceidratio",
			ratio:           0.3,
			descriptionMust: []string{"ParentBased", "TraceIDRatioBased", "0.3"},
		},
		{
			name:            "uppercase_always_on",
			samplerName:     "ALWAYS_ON",
			ratio:           0.5,
			descriptionMust: []string{"AlwaysOnSampler"},
		},
		{
			name:            "mixed_case_parentbased",
			samplerName:     "ParentBased_TraceIDRatio",
			ratio:           0.5,
			descriptionMust: []string{"TraceIDRatioBased", "0.5"},
		},
		{
			name:            "unknown_falls_back_to_traceidratio",
			samplerName:     "jaeger_remote",
			ratio:           0.5,
			descriptionMust: []string{"TraceIDRatioBased", "0.5"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sampler := ResolveSampler(tt.samplerName, tt.ratio)
			desc := sampler.Description()
			for _, must := range tt.descriptionMust {
				if !strings.Contains(desc, must) {
					t.Errorf("ResolveSampler(%q, %v).Description() = %q, want it to contain %q", tt.samplerName, tt.ratio, desc, must)
				}
			}
		})
	}
}

func TestNewNoopTracerProvider(t *testing.T) {
	tp := NewNoopTracerProvider()
	tracer := tp.Tracer("openfga/test")

	baseCtx := context.Background()
	gotCtx, span := tracer.Start(baseCtx, "check")
	if gotCtx != baseCtx {
		t.Fatal("Start must return input context unchanged")
	}
	require.False(t, span.IsRecording())

	// Propagated parent span context on the incoming ctx must remain visible
	// via trace.SpanFromContext because Start does not wrap ctx.
	parentSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	parentCtx := trace.ContextWithRemoteSpanContext(baseCtx, parentSC)
	gotParentCtx, parentSpan := tracer.Start(parentCtx, "check-with-parent")
	if gotParentCtx != parentCtx {
		t.Fatal("Start must return parent context unchanged")
	}
	require.False(t, parentSpan.IsRecording())
	require.Equal(t, parentSC, trace.SpanFromContext(gotParentCtx).SpanContext())

	// Non-recording span operations must be safe no-ops.
	span.SetAttributes(attribute.String("k", "v"))
	span.RecordError(context.Canceled)
	span.SetStatus(codes.Error, "err")
	span.AddEvent("evt")
	span.End()

	// Verify tracers obtained via otel.Tracer before SetTracerProvider
	// delegate to NewNoopTracerProvider without wrapping context or allocating.
	globalTracer := otel.Tracer("openfga/test-disabled-tracer")
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(NewNoopTracerProvider())
	t.Cleanup(func() {
		otel.SetTracerProvider(prev)
	})

	gotGlobalCtx, globalSpan := globalTracer.Start(parentCtx, "check-global")
	if gotGlobalCtx != parentCtx {
		t.Fatal("global Tracer.Start must return parent context unchanged")
	}
	require.False(t, globalSpan.IsRecording())
	require.Equal(t, parentSC, trace.SpanFromContext(gotGlobalCtx).SpanContext())
	globalSpan.End()

	allocs := testing.AllocsPerRun(1000, func() {
		_, s := globalTracer.Start(parentCtx, "check-alloc")
		s.End()
	})
	require.Zero(t, allocs, "expected zero allocations per Start/End when using NewNoopTracerProvider")
}

func BenchmarkNoopTracerProviderStart(b *testing.B) {
	parentSC := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID: trace.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		SpanID:  trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		Remote:  true,
	})
	baseCtx := trace.ContextWithRemoteSpanContext(context.Background(), parentSC)

	for _, tc := range []struct {
		name string
		tr   trace.Tracer
	}{
		{name: "passthrough", tr: NewNoopTracerProvider().Tracer("bench")},
		{name: "otel_noop", tr: noop.NewTracerProvider().Tracer("bench")},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				c1, s1 := tc.tr.Start(baseCtx, "step-1")
				c2, s2 := tc.tr.Start(c1, "step-2")
				c3, s3 := tc.tr.Start(c2, "step-3")
				c4, s4 := tc.tr.Start(c3, "step-4")
				c5, s5 := tc.tr.Start(c4, "step-5")
				s5.End()
				s4.End()
				s3.End()
				s2.End()
				s1.End()
				_ = c5
			}
		})
	}
}
