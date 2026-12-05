package logger

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	grpc_ctxtags "github.com/grpc-ecosystem/go-grpc-middleware/tags"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/bridges/otelzap"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/log/logtest"
	"go.opentelemetry.io/otel/trace"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func TestWithoutContext(t *testing.T) {
	for _, tc := range []struct {
		name          string
		expectedLevel zapcore.Level
	}{
		{
			name:          "Info",
			expectedLevel: zapcore.InfoLevel,
		},
		{
			name:          "Debug",
			expectedLevel: zapcore.DebugLevel,
		},
		{
			name:          "Warn",
			expectedLevel: zapcore.WarnLevel,
		},
		{
			name:          "Error",
			expectedLevel: zapcore.ErrorLevel,
		},
	} {
		observerLogger, logs := observer.New(zap.DebugLevel)
		dut := ZapLogger{Logger: zap.New(observerLogger)}
		const testMessage = "ABC"
		switch tc.name {
		case "Info":
			dut.Info(testMessage)
		case "Debug":
			dut.Debug(testMessage)
		case "Warn":
			dut.Warn(testMessage)
		case "Error":
			dut.Error(testMessage)
		default:
			t.Errorf("%s: Unknown name", tc.name)
		}
		require.Equal(t, 1, logs.Len())

		actualMessage := logs.All()[0]
		require.Equal(t, testMessage, actualMessage.Message)

		expectedZapFields := map[string]interface{}{}
		require.Equal(t, expectedZapFields, actualMessage.ContextMap())
		require.Equal(t, tc.expectedLevel, actualMessage.Level)
	}
}

func TestWithContext(t *testing.T) {
	for _, tc := range []struct {
		name          string
		expectedLevel zapcore.Level
	}{
		{
			name:          "InfoWithContext",
			expectedLevel: zapcore.InfoLevel,
		},
		{
			name:          "DebugWithContext",
			expectedLevel: zapcore.DebugLevel,
		},
		{
			name:          "WarnWithContext",
			expectedLevel: zapcore.WarnLevel,
		},
		{
			name:          "ErrorWithContext",
			expectedLevel: zapcore.ErrorLevel,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observerLogger, logs := observer.New(zap.DebugLevel)
			dut := ZapLogger{Logger: zap.New(observerLogger)}
			const testMessage = "ABC"
			switch tc.name {
			case "InfoWithContext":
				dut.InfoWithContext(context.Background(), testMessage)
			case "DebugWithContext":
				dut.DebugWithContext(context.Background(), testMessage)
			case "WarnWithContext":
				dut.WarnWithContext(context.Background(), testMessage)
			case "ErrorWithContext":
				dut.ErrorWithContext(context.Background(), testMessage)
			default:
				t.Errorf("%s: Unknown name", tc.name)
			}
			require.Equal(t, 1, logs.Len())

			actualMessage := logs.All()[0]
			require.Equal(t, testMessage, actualMessage.Message)
			require.Equal(t, tc.expectedLevel, actualMessage.Level)

			// Without an OTEL core the context must not be attached as a field.
			expectedZapFields := map[string]interface{}{}
			require.Equal(t, expectedZapFields, actualMessage.ContextMap())
		})
	}
}

func TestContextFilterCore(t *testing.T) {
	observerCore, logs := observer.New(zap.DebugLevel)
	filtered := &contextFilterCore{Core: observerCore}

	log := zap.New(filtered)
	log.Info("test",
		zap.String("keep", "value"),
		zap.Any("ctx", context.Background()),
		zap.Any("otherCtx", context.TODO()),
	)

	require.Equal(t, 1, logs.Len())

	entry := logs.All()[0]
	require.Equal(t, "test", entry.Message)

	// Context fields are stripped regardless of key; other fields remain.
	contextMap := entry.ContextMap()
	require.Contains(t, contextMap, "keep")
	require.NotContains(t, contextMap, "ctx")
	require.NotContains(t, contextMap, "otherCtx")

	// A non-context field is kept even when keyed "ctx".
	log.Info("test2", zap.String("ctx", "not-a-context"))
	require.Equal(t, 2, logs.Len())
	require.Contains(t, logs.All()[1].ContextMap(), "ctx")
}

func TestFilterContextFieldsNoCopy(t *testing.T) {
	fields := []zapcore.Field{
		zap.String("a", "1"),
		zap.String("b", "2"),
	}

	// With no context field present, the input slice is returned as-is.
	filtered := filterContextFields(fields)
	require.Equal(t, &fields[0], &filtered[0])
	require.Len(t, filtered, 2)
}

func TestContextFilterCoreWith(t *testing.T) {
	observerCore, logs := observer.New(zap.DebugLevel)
	filtered := &contextFilterCore{Core: observerCore}

	// With should also strip "ctx" from persistent fields.
	log := zap.New(filtered).With(
		zap.String("persistent", "yes"),
		zap.Any("ctx", context.Background()),
	)
	log.Info("test")

	require.Equal(t, 1, logs.Len())

	contextMap := logs.All()[0].ContextMap()
	require.Contains(t, contextMap, "persistent")
	require.NotContains(t, contextMap, "ctx")
}

// newOTELTestLogger builds a logger via NewLogger with an otelzap core backed
// by a logtest recorder, writing stdout output to a temp file to keep test
// output clean.
func newOTELTestLogger(t *testing.T, level string) (*ZapLogger, *logtest.Recorder) {
	t.Helper()

	recorder := logtest.NewRecorder()
	core := otelzap.NewCore("openfga", otelzap.WithLoggerProvider(recorder))

	l, err := NewLogger(
		WithLevel(level),
		WithOTELCore(core),
		WithOutputPaths(filepath.Join(t.TempDir(), "out.log")),
	)
	require.NoError(t, err)

	return l, recorder
}

func allRecords(recording logtest.Recording) []logtest.Record {
	var records []logtest.Record
	for _, recs := range recording {
		records = append(records, recs...)
	}
	return records
}

func TestOTELCoreReceivesSpanContext(t *testing.T) {
	l, recorder := newOTELTestLogger(t, "info")

	spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x01},
		SpanID:     trace.SpanID{0x02},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanCtx)

	l.InfoWithContext(ctx, "hello")

	records := allRecords(recorder.Result())
	require.Len(t, records, 1)

	// The bridge must emit the record with the request context so the SDK can
	// attach the trace/span IDs for log-trace correlation.
	gotSpanCtx := trace.SpanContextFromContext(records[0].Context)
	require.Equal(t, spanCtx.TraceID(), gotSpanCtx.TraceID())
	require.Equal(t, spanCtx.SpanID(), gotSpanCtx.SpanID())
}

func TestOTELCoreRespectsLogLevel(t *testing.T) {
	l, recorder := newOTELTestLogger(t, "warn")

	l.InfoWithContext(context.Background(), "below the configured level")
	require.Empty(t, allRecords(recorder.Result()))

	l.WarnWithContext(context.Background(), "at the configured level")
	require.Len(t, allRecords(recorder.Result()), 1)
}

// countLines returns the number of log lines written to the given file.
func countLines(t *testing.T, path string) int {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	return strings.Count(string(data), "\n")
}

func TestDefaultPathSamplingUnchanged(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out.log")
	l, err := NewLogger(WithLevel("info"), WithOutputPaths(out))
	require.NoError(t, err)
	require.False(t, l.hasOTELCore)

	// With no OTEL core the built core is left untouched, so the production
	// sampler still drops repeated identical messages beyond its budget.
	const total = 500
	for i := 0; i < total; i++ {
		l.Info("repeated message")
	}
	lines := countLines(t, out)
	require.GreaterOrEqual(t, lines, 100)
	require.Less(t, lines, total)
}

func TestTeeDeliversToBothCores(t *testing.T) {
	recorder := logtest.NewRecorder()
	core := otelzap.NewCore("openfga", otelzap.WithLoggerProvider(recorder))

	out := filepath.Join(t.TempDir(), "out.log")
	l, err := NewLogger(WithLevel("info"), WithOTELCore(core), WithOutputPaths(out))
	require.NoError(t, err)

	l.Info("delivered")

	require.Equal(t, 1, countLines(t, out))
	require.Len(t, allRecords(recorder.Result()), 1)
}

func TestSamplingAppliesToBothSinks(t *testing.T) {
	recorder := logtest.NewRecorder()
	core := otelzap.NewCore("openfga", otelzap.WithLoggerProvider(recorder))

	out := filepath.Join(t.TempDir(), "out.log")
	l, err := NewLogger(WithLevel("info"), WithOTELCore(core), WithOutputPaths(out))
	require.NoError(t, err)

	const total = 500
	for i := 0; i < total; i++ {
		l.InfoWithContext(context.Background(), "repeated message")
	}

	// The sampler wraps the tee, so both sinks receive the identical sampled
	// stream: every record the OTEL core exports also reaches stdout, and both
	// are below the unsampled total for repeated identical messages.
	records := allRecords(recorder.Result())
	lines := countLines(t, out)
	require.Len(t, records, lines)
	require.GreaterOrEqual(t, lines, 100)
	require.Less(t, lines, total)
}

func TestHasOTELCorePropagatesThroughWith(t *testing.T) {
	l, recorder := newOTELTestLogger(t, "info")

	spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{0x03},
		SpanID:     trace.SpanID{0x04},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanCtx)

	child := l.With(zap.String("persistent", "value"))
	require.True(t, child.(*ZapLogger).hasOTELCore)

	child.InfoWithContext(ctx, "hello")

	records := allRecords(recorder.Result())
	require.Len(t, records, 1)

	gotSpanCtx := trace.SpanContextFromContext(records[0].Context)
	require.Equal(t, spanCtx.TraceID(), gotSpanCtx.TraceID())
	require.Equal(t, spanCtx.SpanID(), gotSpanCtx.SpanID())
}

const fatalHookChildEnv = "OPENFGA_TEST_FATAL_HOOK_CHILD"

// TestFatalHook verifies via a subprocess that WithFatalHook runs the hook
// after the fatal entry is written and before os.Exit, and that the option is
// inert when unset. Os.Exit cannot be asserted in-process.
func TestFatalHook(t *testing.T) {
	if mode := os.Getenv(fatalHookChildEnv); mode != "" {
		var opts []OptionLogger
		if mode == "with-hook" {
			opts = append(opts, WithFatalHook(func() {
				fmt.Fprintln(os.Stderr, "fatal-hook-ran")
			}))
		}
		l, err := NewLogger(opts...)
		if err != nil {
			t.Fatalf("NewLogger: %v", err)
		}
		l.Fatal("boom")
		return
	}

	for _, tc := range []struct {
		name     string
		mode     string
		expected bool
	}{
		{name: "hook runs before exit", mode: "with-hook", expected: true},
		{name: "inert when unset", mode: "no-hook", expected: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], "-test.run=^TestFatalHook$") //nolint:gosec // os.Args[0] is the test binary
			cmd.Env = append(os.Environ(), fatalHookChildEnv+"="+tc.mode)
			cmd.Stdout = io.Discard
			var stderr bytes.Buffer
			cmd.Stderr = &stderr

			err := cmd.Run()
			var exitErr *exec.ExitError
			require.ErrorAs(t, err, &exitErr)
			require.NotEqual(t, 0, exitErr.ExitCode())
			require.Equal(t, tc.expected, strings.Contains(stderr.String(), "fatal-hook-ran"))
		})
	}
}

func TestWithFields(t *testing.T) {
	observerLogger, logs := observer.New(zap.DebugLevel)
	logger := ZapLogger{Logger: zap.New(observerLogger)}

	const testMessage = "ABC"

	newLogger := logger.With(
		zap.String("TestOption", "Message"),
	)

	newLogger.Info(testMessage)

	// Check that child message carries the context fields
	expectedZapFields := map[string]interface{}{
		"TestOption": "Message",
	}
	childMessage := logs.All()[0]
	require.Equal(t, expectedZapFields, childMessage.ContextMap())

	// Check that parent message does not carry the context fields
	logger.Info(testMessage)
	parentMessage := logs.All()[1]
	require.Empty(t, parentMessage.ContextMap())
}

func TestOTELCoreConvertsRawMessage(t *testing.T) {
	recorder := logtest.NewRecorder()
	core := otelzap.NewCore("openfga", otelzap.WithLoggerProvider(recorder))
	out := filepath.Join(t.TempDir(), "out.log")

	l, err := NewLogger(
		WithFormat("json"),
		WithLevel("info"),
		WithOTELCore(core),
		WithOutputPaths(out),
	)
	require.NoError(t, err)

	child := l.With(zap.Reflect("persistent_raw", json.RawMessage(`{"p":1}`)))
	child.InfoWithContext(
		context.Background(),
		"raw",
		zap.Reflect("raw_request", json.RawMessage(`{"a":1}`)),
	)

	// OTLP receives JSON strings rather than byte-int arrays.
	records := allRecords(recorder.Result())
	require.Len(t, records, 1)

	attrs := make(map[string]attribute.Value, len(records[0].Attributes))
	for _, kv := range records[0].Attributes {
		attrs[string(kv.Key)] = kv.Value
	}
	require.Contains(t, attrs, "persistent_raw")
	require.Equal(t, attribute.STRING, attrs["persistent_raw"].Type())
	require.Equal(t, `{"p":1}`, attrs["persistent_raw"].AsString())

	require.Contains(t, attrs, "raw_request")
	require.Equal(t, attribute.STRING, attrs["raw_request"].Type())
	require.Equal(t, `{"a":1}`, attrs["raw_request"].AsString())

	// Stdout still emits embedded JSON objects.
	data, err := os.ReadFile(out)
	require.NoError(t, err)
	var line struct {
		PersistentRaw json.RawMessage `json:"persistent_raw"`
		RawRequest    json.RawMessage `json:"raw_request"`
	}
	require.NoError(t, json.Unmarshal(bytes.TrimSpace(data), &line))
	require.Equal(t, `{"p":1}`, string(line.PersistentRaw))
	require.Equal(t, `{"a":1}`, string(line.RawRequest))

	// With no json.RawMessage field present, convertRawMessageFields does not copy.
	plain := []zapcore.Field{zap.String("a", "1"), zap.Reflect("b", struct{ X int }{X: 1})}
	got := convertRawMessageFields(plain)
	require.Equal(t, &plain[0], &got[0])
}

func TestJSONFormatOTELNoCallerAttributes(t *testing.T) {
	recorder := logtest.NewRecorder()
	core := otelzap.NewCore("openfga", otelzap.WithLoggerProvider(recorder))

	l, err := NewLogger(
		WithFormat("json"),
		WithLevel("info"),
		WithOTELCore(core),
		WithOutputPaths(filepath.Join(t.TempDir(), "out.log")),
	)
	require.NoError(t, err)

	l.InfoWithContext(context.Background(), "hello")

	records := allRecords(recorder.Result())
	require.Len(t, records, 1)
	for _, attr := range records[0].Attributes {
		require.Falsef(t, strings.HasPrefix(string(attr.Key), "code."),
			"unexpected caller attribute %q=%v", attr.Key, attr.Value)
	}
}

func TestWithContextConcurrentSharedSlice(t *testing.T) {
	const workers = 20

	t.Run("with OTEL core", func(t *testing.T) {
		l, recorder := newOTELTestLogger(t, "info")

		sentinel := zap.String("sentinel", "untouched")
		backing := []zap.Field{zap.String("shared", "v"), sentinel, sentinel, sentinel}
		shared := backing[:1]

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := range workers {
			go func(id int) {
				defer wg.Done()
				<-start

				spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
					TraceID:    trace.TraceID{byte(id + 1)},
					SpanID:     trace.SpanID{byte(id + 1)},
					TraceFlags: trace.FlagsSampled,
				})
				ctx := trace.ContextWithSpanContext(context.Background(), spanCtx)
				ctx = grpc_ctxtags.SetInContext(ctx, grpc_ctxtags.NewTags().Set("worker", id))

				l.InfoWithContext(ctx, fmt.Sprintf("info-%d", id), shared...)
				l.ErrorWithContext(ctx, fmt.Sprintf("error-%d", id), shared...)
			}(i)
		}
		close(start)
		wg.Wait()

		// Caller's spare-capacity backing array must not be modified.
		require.Equal(t, sentinel, backing[1])
		require.Equal(t, sentinel, backing[2])
		require.Equal(t, sentinel, backing[3])

		// Every emitted record must retain its own worker's span context.
		records := allRecords(recorder.Result())
		require.Len(t, records, 2*workers)

		for _, rec := range records {
			body := rec.Body.AsString()
			prefix, idStr, ok := strings.Cut(body, "-")
			require.True(t, ok, "unexpected body %q", body)
			id, err := strconv.Atoi(idStr)
			require.NoError(t, err)

			gotSpanCtx := trace.SpanContextFromContext(rec.Context)
			require.Equal(t, trace.TraceID{byte(id + 1)}, gotSpanCtx.TraceID())
			require.Equal(t, trace.SpanID{byte(id + 1)}, gotSpanCtx.SpanID())

			if prefix == "error" {
				foundWorkerTag := false
				for _, attr := range rec.Attributes {
					if string(attr.Key) == "worker" {
						require.Equal(t, int64(id), attr.Value.AsInt64())
						foundWorkerTag = true
					}
				}
				require.True(t, foundWorkerTag, "missing ctxzap worker tag on %q", body)
			}
		}
	})

	t.Run("ErrorWithContext without OTEL core", func(t *testing.T) {
		l, err := NewLogger(
			WithLevel("info"),
			WithOutputPaths(filepath.Join(t.TempDir(), "out.log")),
		)
		require.NoError(t, err)

		sentinel := zap.String("sentinel", "untouched")
		backing := []zap.Field{zap.String("shared", "v"), sentinel, sentinel}
		shared := backing[:1]

		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := range workers {
			go func(id int) {
				defer wg.Done()
				<-start

				ctx := grpc_ctxtags.SetInContext(context.Background(), grpc_ctxtags.NewTags().Set("worker", id))
				l.ErrorWithContext(ctx, fmt.Sprintf("err-%d", id), shared...)
			}(i)
		}
		close(start)
		wg.Wait()

		require.Equal(t, sentinel, backing[1])
		require.Equal(t, sentinel, backing[2])
	})
}
