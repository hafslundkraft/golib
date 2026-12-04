package telemetry

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/contrib/processors/minsev"
	"go.opentelemetry.io/otel/codes"
	metricsdk "go.opentelemetry.io/otel/sdk/metric"
	tracesdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
)

func TestHTTPMiddleware_spanNames(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {})

	tests := map[string]struct {
		handler  func(mw func(http.Handler) http.Handler) http.Handler
		path     string
		wantName string
		// wantRoute is the expected http.route attribute; empty means absent.
		wantRoute string
	}{
		"wrapping the mux": {
			handler: func(mw func(http.Handler) http.Handler) http.Handler {
				mux := http.NewServeMux()
				mux.Handle("GET /my-app/{id}", ok)
				return mw(mux)
			},
			path:      "/my-app/42",
			wantName:  "GET /my-app/{id}",
			wantRoute: "/my-app/{id}",
		},
		"wrapping a route": {
			handler: func(mw func(http.Handler) http.Handler) http.Handler {
				mux := http.NewServeMux()
				mux.Handle("GET /my-app/{id}", mw(ok))
				return mux
			},
			path:      "/my-app/42",
			wantName:  "GET /my-app/{id}",
			wantRoute: "/my-app/{id}",
		},
		"wrapping the mux, unmatched path": {
			handler: func(mw func(http.Handler) http.Handler) http.Handler {
				mux := http.NewServeMux()
				mux.Handle("GET /my-app/{id}", ok)
				return mw(mux)
			},
			path:     "/unknown",
			wantName: "GET 404 Not Found",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sr := tracetest.NewSpanRecorder()
			tel := &Provider{
				propagator:     newPropagator(),
				tracerProvider: tracesdk.NewTracerProvider(tracesdk.WithSpanProcessor(sr)),
				meterProvider:  metricsdk.NewMeterProvider(),
			}

			h := tt.handler(tel.HTTPMiddleware())
			h.ServeHTTP(
				httptest.NewRecorder(),
				httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, http.NoBody),
			)

			spans := sr.Ended()
			require.Len(t, spans, 1)
			require.Equal(t, tt.wantName, spans[0].Name())

			var route string
			for _, kv := range spans[0].Attributes() {
				if kv.Key == semconv.HTTPRouteKey {
					route = kv.Value.AsString()
				}
			}
			require.Equal(t, tt.wantRoute, route)
		})
	}
}

func TestProvider(t *testing.T) {
	ctx := t.Context()
	tel, shutdown := New(ctx,
		WithLocal(true),
		WithAttributes(map[string]string{
			"app": "test",
			"env": os.Getenv("ENV"),
		}),
	)
	require.NotNil(t, shutdown)
	require.NotNil(t, tel)

	log := tel.Logger()

	spanCtx, span := tel.tracer.Start(ctx, "test")
	require.NotNil(t, span)
	require.NotNil(t, spanCtx)
	span.SetStatus(codes.Error, "err")

	log.DebugContext(spanCtx, "testing testing", "some-field", "some-value")
	log.ErrorContext(spanCtx, "testing testing")
	log.WarnContext(spanCtx, "testing testing")

	span.End()

	counter, err := tel.Meter().Int64Counter("test-counter")
	require.NoError(t, err)
	counter.Add(ctx, 42)

	require.NoError(t, shutdown(ctx))
}

func TestProvider_withLocalWriter(t *testing.T) {
	//nolint:thelper // synctest.Test takes a test function, not a helper
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		var buf bytes.Buffer
		tel, shutdown := New(ctx,
			WithLocalWriter(&buf),
			WithLocalColors(false),
			WithTestIDGenerator(),
			WithAttributes(map[string]string{
				"app": "test",
			}),
		)
		require.NotNil(t, shutdown)
		require.NotNil(t, tel)

		spanCtx, span := tel.tracer.Start(ctx, "test")
		require.NotNil(t, span)
		require.NotNil(t, spanCtx)
		span.SetStatus(codes.Error, "err")

		tel.Logger().DebugContext(ctx, "testing testing", "some-field", "some-value")

		counter, err := tel.Meter().Int64Counter("test-counter")
		require.NoError(t, err)
		counter.Add(ctx, 42)

		span.End()

		require.NoError(t, shutdown(ctx))

		expectedContents := []string{
			// Log line
			`sev=DEBUG msg="testing testing" app="test" some-field="some-value"`,

			// Trace
			`[trace] id=8bef2b2824b41029c148c2769d143fcf name="test"`,
			"start=2000-01-01T",
			"status=Error",

			// Metric
			"[metric] 2000-01-01T",
			"name=test-counter value=42",
		}

		loggedContent := buf.Bytes()
		for _, e := range expectedContents {
			if !bytes.Contains(loggedContent, []byte(e)) {
				t.Errorf("Expected log to contain %q, but it did not. Full log:\n%s", e, loggedContent)
			}
		}
		require.NotContains(t, string(loggedContent), "happi.via",
			"local mode should not emit the stdout dedup marker")
	})
}

func TestProvider_withEndpoint(t *testing.T) {
	ctx := t.Context()

	var mu sync.Mutex
	var gotPaths []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		gotPaths = append(gotPaths, r.URL.Path)
		mu.Unlock()
		// An empty 200 body is a valid (empty) OTLP export response.
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// WithEndpoint overrides the OTLP endpoint for all signals, so the OTLP
	// exporters should send to the test server rather than the default one
	// derived from OTEL_EXPORTER_OTLP_ENDPOINT. Every signal goes to its own
	// default path on that host.
	tel, shutdown := New(ctx, WithEndpoint(srv.Listener.Addr().String()), WithInsecure())
	require.NotNil(t, tel)

	_, span := tel.Tracer().Start(ctx, "test")
	span.End()

	counter, err := tel.Meter().Int64Counter("test-counter")
	require.NoError(t, err)
	counter.Add(ctx, 42)

	tel.Logger().InfoContext(ctx, "test-line")

	// Shutdown flushes the batched log and span processors and the periodic
	// metric reader, forcing the exports to the overridden endpoint.
	require.NoError(t, shutdown(ctx))

	mu.Lock()
	defer mu.Unlock()
	require.ElementsMatch(t, []string{"/v1/traces", "/v1/metrics", "/v1/logs"}, gotPaths,
		"expected every signal to be exported to its default path on the overridden endpoint")
}

func TestProvider_withHTTPClient(t *testing.T) {
	ctx := t.Context()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// An empty 200 body is a valid (empty) OTLP export response.
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	// A custom client whose RoundTripper records that it was invoked, proving
	// the OTLP exporters export through the provided client.
	rt := &countingRoundTripper{next: http.DefaultTransport}
	client := &http.Client{Transport: rt}

	tel, shutdown := New(ctx, WithEndpoint(srv.Listener.Addr().String()), WithInsecure(), WithHTTPClient(client))
	require.NotNil(t, tel)

	_, span := tel.Tracer().Start(ctx, "test")
	span.End()

	counter, err := tel.Meter().Int64Counter("test-counter")
	require.NoError(t, err)
	counter.Add(ctx, 42)

	// Shutdown flushes the batched span processor and the periodic metric
	// reader, forcing the exports through the custom client.
	require.NoError(t, shutdown(ctx))

	require.Positive(t, rt.calls.Load(), "expected exports to go through the custom HTTP client")
}

type countingRoundTripper struct {
	next  http.RoundTripper
	calls atomic.Int64
}

func (rt *countingRoundTripper) RoundTrip(r *http.Request) (*http.Response, error) {
	rt.calls.Add(1)
	resp, err := rt.next.RoundTrip(r)
	if err != nil {
		return nil, fmt.Errorf("counting round tripper: %w", err)
	}
	return resp, nil
}

func TestProvider_withMinSeverity(t *testing.T) {
	ctx := t.Context()
	var buf bytes.Buffer
	tel, shutdown := New(ctx,
		WithLocalWriter(&buf),
		WithLocalColors(false),
		WithMinSeverity(minsev.SeverityWarn),
	)

	log := tel.Logger()
	log.DebugContext(ctx, "debug-line")
	log.InfoContext(ctx, "info-line")
	log.WarnContext(ctx, "warn-line")
	log.ErrorContext(ctx, "error-line")

	require.NoError(t, shutdown(ctx))

	out := buf.String()
	require.NotContains(t, out, "debug-line")
	require.NotContains(t, out, "info-line")
	require.Contains(t, out, "warn-line")
	require.Contains(t, out, "error-line")
}
