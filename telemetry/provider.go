package telemetry

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"os"
	"sort"
	"strings"

	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/contrib/processors/minsev"
	"go.opentelemetry.io/otel/exporters/otlp/otlplog/otlploghttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	logsdk "go.opentelemetry.io/otel/sdk/log"
	metricsdk "go.opentelemetry.io/otel/sdk/metric"
	tracesdk "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.37.0"
	"go.opentelemetry.io/otel/trace"
)

const happiTelemetryName = "happi-telemetry"

// Provider is the telemetry provider. Contains handles for logging, metrics and
// traces.
type Provider struct {
	propagator propagation.TextMapPropagator

	tracer         trace.Tracer
	meter          metric.Meter
	logger         *slog.Logger
	tracerProvider *tracesdk.TracerProvider
	meterProvider  *metricsdk.MeterProvider
	loggerProvider *logsdk.LoggerProvider
}

type config struct {
	localW      io.Writer
	local       bool
	localColors bool
	attributes  map[string]string
	testIDGen   bool
	minSeverity minsev.Severitier
	endpoint    string
	insecure    bool
	httpClient  *http.Client
}

func (c *config) localWriter() io.Writer {
	if c.localW != nil {
		return c.localW
	}
	return os.Stdout
}

// New creates a telemetry provider for the OpenTelemetry stack.
//
// The caller should call the returned shutdown function to make sure remaining
// data is flushed and resources are freed.
func New(ctx context.Context, opts ...OptionFunc) (provider *Provider, shutdown func(ctx context.Context) error) {
	cfg := config{localColors: true}
	for _, opt := range opts {
		opt(&cfg)
	}

	shutdownFuncs := make([]func(context.Context) error, 0, 3)

	shutdown = func(ctx context.Context) error {
		var err error
		for _, fn := range shutdownFuncs {
			err = errors.Join(err, fn(ctx))
		}
		shutdownFuncs = nil
		return err
	}

	lp := newLoggerProvider(ctx, &cfg)
	shutdownFuncs = append(shutdownFuncs, lp.Shutdown)
	tp := newTracerProvider(ctx, &cfg)
	shutdownFuncs = append(shutdownFuncs, tp.Shutdown)
	mp := newMeterProvider(ctx, &cfg)
	shutdownFuncs = append(shutdownFuncs, mp.Shutdown)

	propagator := newPropagator()

	logger := otelslog.NewLogger("github.com/hafslundkraft/golib/telemetry", otelslog.WithLoggerProvider(lp))

	// Sort attribute keys for deterministic ordering
	keys := make([]string, 0, len(cfg.attributes))
	for k := range cfg.attributes {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		logger = logger.With(k, cfg.attributes[k])
	}

	return &Provider{
		propagator: propagator,

		tracerProvider: tp,
		meterProvider:  mp,
		loggerProvider: lp,

		tracer: tp.Tracer(happiTelemetryName),
		meter:  mp.Meter(happiTelemetryName),
		logger: logger,
	}, shutdown
}

// Logger returns the logger
func (p *Provider) Logger() *slog.Logger {
	return p.logger
}

// Meter returns the meter
func (p *Provider) Meter() metric.Meter {
	return p.meter
}

// Tracer returns the tracer
func (p *Provider) Tracer() trace.Tracer {
	return p.tracer
}

// MeterProvider returns the meter provider
func (p *Provider) MeterProvider() metric.MeterProvider {
	return p.meterProvider
}

// TracerProvider returns the tracer provider
func (p *Provider) TracerProvider() trace.TracerProvider {
	return p.tracerProvider
}

// LoggerProvider returns the logger provider
func (p *Provider) LoggerProvider() log.LoggerProvider {
	return p.loggerProvider
}

// routeResolver looks up the route pattern for a request without serving it.
// *http.ServeMux implements it.
type routeResolver interface {
	Handler(r *http.Request) (h http.Handler, pattern string)
}

// HTTPMiddleware constructs a plain http middleware that instruments incoming
// requests with traces and metrics.
//
// It can wrap a single route handler or a whole *http.ServeMux. When it wraps
// a mux directly, the route is resolved before the span starts, so span names
// and http.route are correct. Other middleware placed between this one and the
// mux hides the mux, and spans are then named "<METHOD> 404 Not Found".
func (p *Provider) HTTPMiddleware() func(http.Handler) http.Handler {
	otelMW := otelhttp.NewMiddleware("http-server",
		otelhttp.WithPropagators(p.propagator),
		otelhttp.WithTracerProvider(p.tracerProvider),
		otelhttp.WithMeterProvider(p.meterProvider),
		otelhttp.WithSpanNameFormatter(func(operation string, r *http.Request) string {
			if r.Pattern == "" {
				return r.Method + " 404 Not Found"
			}
			return r.Pattern
		}),
	)
	return func(h http.Handler) http.Handler {
		instrumented := otelMW(labelerMiddleware(h))

		// A mux only sets r.Pattern once it routes the request, which is after
		// the span has been named and the labeler has run. Resolve it up front.
		router, ok := h.(routeResolver)
		if !ok {
			return instrumented
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Pattern == "" {
				if _, pattern := router.Handler(r); pattern != "" {
					r = r.WithContext(r.Context())
					r.Pattern = pattern
				}
			}
			instrumented.ServeHTTP(w, r)
		})
	}
}

func labelerMiddleware(next http.Handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		labeler, _ := otelhttp.LabelerFromContext(r.Context())

		// Stripping the method to leave only the route
		_, route, found := strings.Cut(r.Pattern, " ")
		if found {
			labeler.Add(semconv.HTTPRoute(route))
		} else if r.Pattern != "" {
			labeler.Add(semconv.HTTPRoute(r.Pattern))
		}

		next.ServeHTTP(w, r)
	}
}

// HTTPTransport constructs an instrumented RoundTripper. Add this to an HTTP
// client to instrument outgoing HTTP calls.
func (p *Provider) HTTPTransport(rt http.RoundTripper) *otelhttp.Transport {
	return otelhttp.NewTransport(rt,
		otelhttp.WithPropagators(p.propagator),
		otelhttp.WithTracerProvider(p.tracerProvider),
		otelhttp.WithMeterProvider(p.meterProvider),
	)
}

func newPropagator() propagation.TextMapPropagator {
	return propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	)
}

func newTracerProvider(ctx context.Context, cfg *config) *tracesdk.TracerProvider {
	var otlpOpts []otlptracehttp.Option
	if cfg.endpoint != "" {
		otlpOpts = append(otlpOpts, otlptracehttp.WithEndpoint(cfg.endpoint))
	}
	if cfg.insecure {
		otlpOpts = append(otlpOpts, otlptracehttp.WithInsecure())
	}
	if cfg.httpClient != nil {
		otlpOpts = append(otlpOpts, otlptracehttp.WithHTTPClient(cfg.httpClient))
	}
	otlpExporter, err := otlptracehttp.New(ctx, otlpOpts...)
	if err != nil {
		panic(err)
	}

	var exporter tracesdk.SpanExporter = otlpExporter
	if cfg.local {
		exporter = &LineTraceExporter{Colors: cfg.localColors, w: cfg.localWriter()}
	}

	opts := []tracesdk.TracerProviderOption{tracesdk.WithBatcher(exporter)}
	if cfg.testIDGen {
		opts = append(opts, tracesdk.WithIDGenerator(singleIDGenerator{}))
	}

	return tracesdk.NewTracerProvider(opts...)
}

func newMeterProvider(ctx context.Context, cfg *config) *metricsdk.MeterProvider {
	var otlpOpts []otlpmetrichttp.Option
	if cfg.endpoint != "" {
		otlpOpts = append(otlpOpts, otlpmetrichttp.WithEndpoint(cfg.endpoint))
	}
	if cfg.insecure {
		otlpOpts = append(otlpOpts, otlpmetrichttp.WithInsecure())
	}
	if cfg.httpClient != nil {
		otlpOpts = append(otlpOpts, otlpmetrichttp.WithHTTPClient(cfg.httpClient))
	}
	otlpExporter, err := otlpmetrichttp.New(ctx, otlpOpts...)
	if err != nil {
		panic(err)
	}

	var exporter metricsdk.Exporter = otlpExporter
	if cfg.local {
		exporter = &LineMetricExporter{Colors: cfg.localColors, w: cfg.localWriter()}
	}

	return metricsdk.NewMeterProvider(metricsdk.WithReader(metricsdk.NewPeriodicReader(exporter)))
}

func newLoggerProvider(ctx context.Context, cfg *config) *logsdk.LoggerProvider {
	var processors []logsdk.Processor
	if cfg.local {
		processors = append(processors, logsdk.NewBatchProcessor(&LineLogExporter{
			Colors: cfg.localColors,
			w:      cfg.localWriter(),
		}))
	} else {
		var otlpOpts []otlploghttp.Option
		if cfg.endpoint != "" {
			otlpOpts = append(otlpOpts, otlploghttp.WithEndpoint(cfg.endpoint))
		}
		if cfg.insecure {
			otlpOpts = append(otlpOpts, otlploghttp.WithInsecure())
		}
		if cfg.httpClient != nil {
			otlpOpts = append(otlpOpts, otlploghttp.WithHTTPClient(cfg.httpClient))
		}
		otlpLogExporter, err := otlploghttp.New(ctx, otlpOpts...)
		if err != nil {
			panic(err)
		}
		processors = append(processors,
			logsdk.NewBatchProcessor(otlpLogExporter),
			logsdk.NewBatchProcessor(&LineLogExporter{
				IncludeViaMarker: true,
				w:                cfg.localWriter(),
			}),
		)
	}

	opts := make([]logsdk.LoggerProviderOption, 0, len(processors))
	for _, p := range processors {
		if cfg.minSeverity != nil {
			p = minsev.NewLogProcessor(p, cfg.minSeverity)
		}
		opts = append(opts, logsdk.WithProcessor(p))
	}
	return logsdk.NewLoggerProvider(opts...)
}
