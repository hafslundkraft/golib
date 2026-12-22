package kafkarator

import (
	"context"
	"encoding/base64"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"golang.org/x/oauth2"
)

func staticTokenSource(token string) oauth2.TokenSource {
	return oauth2.StaticTokenSource(&oauth2.Token{AccessToken: token, Expiry: time.Now().Add(time.Hour)})
}

// countingTokenSource returns "token-1", "token-2" and so on.
type countingTokenSource struct {
	n atomic.Int64
}

func (s *countingTokenSource) Token() (*oauth2.Token, error) {
	return &oauth2.Token{
		AccessToken: "token-" + strconv.FormatInt(s.n.Add(1), 10),
		Expiry:      time.Now().Add(time.Hour),
	}, nil
}

// failingTokenSource fails the way a Keycloak token request does when the
// client may not request the scope.
type failingTokenSource struct{}

func (failingTokenSource) Token() (*oauth2.Token, error) {
	return nil, &oauth2.RetrieveError{ErrorCode: "invalid_scope", ErrorDescription: "Invalid scopes: karapace_schema_read"}
}

// registryStub is a Schema Registry that records the Authorization header of
// each request and answers every request for the latest schema.
type registryStub struct {
	*httptest.Server

	mu      sync.Mutex
	headers []string
}

func newRegistryStub(t *testing.T) *registryStub {
	t.Helper()

	s := &registryStub{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.headers = append(s.headers, r.Header.Get("Authorization"))
		s.mu.Unlock()

		w.Header().Set("Content-Type", "application/vnd.schemaregistry.v1+json")
		_, _ = w.Write([]byte(`{"id":1,"version":1,"subject":"s","schema":"\"string\""}`))
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *registryStub) authHeaders() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.headers...)
}

func connectionWithRegistry(t *testing.T, cfg *Config, opts ...Option) SchemaRegistryClient {
	t.Helper()

	conn, err := NewConnection(cfg, newMockTelemetry(), opts...)
	require.NoError(t, err)
	require.NotNil(t, conn.SchemaRegistryClient())
	return conn.SchemaRegistryClient()
}

func TestSchemaRegistryAuth_Token(t *testing.T) {
	registry := newRegistryStub(t)
	ts := &countingTokenSource{}

	client := connectionWithRegistry(t, &Config{
		AuthMode:             AuthToken,
		Broker:               "broker:9092",
		SchemaRegistryConfig: SchemaRegistryConfig{SchemaRegistryURL: registry.URL},
	}, WithTokenSource(ts))

	// Distinct subjects, so the client's cache does not answer the second.
	_, err := client.GetLatestSchemaMetadata(context.Background(), "a")
	require.NoError(t, err)
	_, err = client.GetLatestSchemaMetadata(context.Background(), "b")
	require.NoError(t, err)

	// Each request asks the token source, so a refreshed token is used.
	assert.Equal(t, []string{"Bearer token-1", "Bearer token-2"}, registry.authHeaders())
}

// A failed token request fails the Schema Registry request with the token
// endpoint's error, and nothing is sent without a token.
func TestSchemaRegistryAuth_TokenError(t *testing.T) {
	registry := newRegistryStub(t)

	client := connectionWithRegistry(t, &Config{
		AuthMode:             AuthToken,
		Broker:               "broker:9092",
		SchemaRegistryConfig: SchemaRegistryConfig{SchemaRegistryURL: registry.URL},
	}, WithTokenSource(failingTokenSource{}))

	_, err := client.GetLatestSchemaMetadata(context.Background(), "a")
	require.Error(t, err)

	var retrieveErr *oauth2.RetrieveError
	require.ErrorAs(t, err, &retrieveErr)
	assert.Equal(t, "invalid_scope", retrieveErr.ErrorCode)
	assert.Empty(t, registry.authHeaders())
}

func TestSchemaRegistryAuth_Password(t *testing.T) {
	registry := newRegistryStub(t)

	client := connectionWithRegistry(t, &Config{
		AuthMode:             AuthPassword,
		Broker:               "broker:9092",
		Username:             "user",
		Password:             "secret",
		SchemaRegistryConfig: SchemaRegistryConfig{SchemaRegistryURL: registry.URL},
	}, WithTokenSource(staticTokenSource("unused")))

	_, err := client.GetLatestSchemaMetadata(context.Background(), "a")
	require.NoError(t, err)

	want := "Basic " + base64.StdEncoding.EncodeToString([]byte("user:secret"))
	assert.Equal(t, []string{want}, registry.authHeaders())
}

func TestSchemaRegistryAuth_None(t *testing.T) {
	registry := newRegistryStub(t)

	client := connectionWithRegistry(t, &Config{
		AuthMode:             AuthNone,
		Broker:               "broker:9092",
		Username:             "user",
		Password:             "secret",
		SchemaRegistryConfig: SchemaRegistryConfig{SchemaRegistryURL: registry.URL},
	})

	_, err := client.GetLatestSchemaMetadata(context.Background(), "a")
	require.NoError(t, err)

	assert.Equal(t, []string{""}, registry.authHeaders())
}

func TestNewConnectionRecordsInfoMetric(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	provider := sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
	t.Cleanup(func() { _ = provider.Shutdown(context.Background()) })

	tel := &mockTelemetry{
		tracer: newMockTelemetry().Tracer(),
		meter:  provider.Meter("test"),
		logger: newMockTelemetry().Logger(),
	}

	_, err := NewConnection(&Config{AuthMode: AuthToken, Broker: "broker:9092"}, tel,
		WithTokenSource(staticTokenSource("abc")))
	require.NoError(t, err)

	var rm metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(context.Background(), &rm))

	gauge := findInfoGauge(t, rm)
	require.Len(t, gauge.DataPoints, 1)

	point := gauge.DataPoints[0]
	assert.Equal(t, int64(1), point.Value)

	assert.Equal(t, 2, point.Attributes.Len())
	method, _ := point.Attributes.Value(attribute.Key("auth_method"))
	assert.Equal(t, "token", method.AsString())
	version, ok := point.Attributes.Value(attribute.Key("version"))
	require.True(t, ok)
	assert.NotEmpty(t, version.AsString())
}

func findInfoGauge(t *testing.T, rm metricdata.ResourceMetrics) metricdata.Gauge[int64] {
	t.Helper()

	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != infoMetricName {
				continue
			}
			gauge, ok := m.Data.(metricdata.Gauge[int64])
			require.True(t, ok, "%s should be an int64 gauge, got %T", infoMetricName, m.Data)
			return gauge
		}
	}
	t.Fatalf("metric %s not recorded", infoMetricName)
	return metricdata.Gauge[int64]{}
}
