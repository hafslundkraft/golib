package kafkarator

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	sr "github.com/confluentinc/confluent-kafka-go/v2/schemaregistry"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/oauth2"
)

const (
	subjectNameStringSpan = "schema_registry.subject_name"
	idStringSpan          = "schema_registry.schema_id"
)

type confluentSchemaRegistryClient interface {
	GetBySubjectAndID(subject string, id int) (sr.SchemaInfo, error)
	GetLatestSchemaMetadata(subject string) (sr.SchemaMetadata, error)
}

// SchemaRegistryClient is an interface for interacting with the schema registry, allowing for easier testing and abstraction over the actual client implementation.
// wraps confluent's sr.Client with methods that include context and tracing
type SchemaRegistryClient interface {
	GetBySubjectAndID(ctx context.Context, subject string, id int) (sr.SchemaInfo, error)
	GetLatestSchemaMetadata(ctx context.Context, subject string) (sr.SchemaMetadata, error)
}

type tracedSchemaRegistryClient struct {
	client confluentSchemaRegistryClient
	tracer trace.Tracer
}

type telemetryHTTPTransporter interface {
	HTTPTransport(rt http.RoundTripper) http.RoundTripper
}

// schemaRegistryAuth holds the credentials the Schema Registry client sends.
// At most one of the fields is set; the zero value sends none.
type schemaRegistryAuth struct {
	// basic is the username and password for basic auth.
	basic *basicCredentials

	// tokens supplies bearer tokens. It is called for each request, so it
	// should cache its tokens.
	tokens oauth2.TokenSource
}

type basicCredentials struct {
	username string
	password string
}

// newSchemaRegistryAuth returns the Schema Registry credentials for cfg.AuthMode.
// ts is the token source for [AuthToken], and is ignored by the other modes.
func newSchemaRegistryAuth(cfg *Config, ts oauth2.TokenSource) (schemaRegistryAuth, error) {
	switch cfg.AuthMode {
	case AuthNone:
		return schemaRegistryAuth{}, nil
	case AuthPassword:
		return schemaRegistryAuth{basic: &basicCredentials{username: cfg.Username, password: cfg.Password}}, nil
	case AuthToken:
		if ts == nil {
			return schemaRegistryAuth{}, errors.New("auth mode token requires a token source")
		}
		return schemaRegistryAuth{tokens: ts}, nil
	default:
		return schemaRegistryAuth{}, fmt.Errorf("unsupported auth mode %d", cfg.AuthMode)
	}
}

func newSchemaRegistryClient(
	cfg *SchemaRegistryConfig,
	auth schemaRegistryAuth,
	tel TelemetryProvider,
) (SchemaRegistryClient, error) {
	if cfg == nil {
		return nil, fmt.Errorf("schema registry config was not provided")
	}
	if cfg.SchemaRegistryURL == "" {
		return nil, fmt.Errorf("schema registry url is empty")
	}

	if tel == nil {
		return nil, fmt.Errorf("telemetry provider was not provided")
	}

	var cfgSR *sr.Config
	switch {
	case auth.basic != nil:
		cfgSR = sr.NewConfigWithBasicAuthentication(
			cfg.SchemaRegistryURL, auth.basic.username, auth.basic.password,
		)
	case auth.tokens != nil:
		cfgSR = sr.NewConfig(cfg.SchemaRegistryURL)
		cfgSR.BearerAuthCredentialsSource = "CUSTOM"
		cfgSR.AuthenticationHeaderProvider = &bearerHeaderProvider{tokens: auth.tokens}
	default:
		cfgSR = sr.NewConfig(cfg.SchemaRegistryURL)
	}
	cfgSR.HTTPClient = instrumentHTTPClient(cfgSR.HTTPClient, tel)
	srClient, err := sr.NewClient(cfgSR)
	if err != nil {
		return nil, fmt.Errorf("create schema registry client (url=%s): %w",
			cfg.SchemaRegistryURL,
			err,
		)
	}
	return &tracedSchemaRegistryClient{
		client: srClient,
		tracer: tel.Tracer(),
	}, nil
}

// bearerHeaderProvider sets the Authorization header of Schema Registry
// requests to a bearer token from tokens, which the client asks for on every
// request.
type bearerHeaderProvider struct {
	tokens oauth2.TokenSource
}

func (p *bearerHeaderProvider) GetAuthenticationHeader() (string, error) {
	tok, err := p.tokens.Token()
	if err != nil {
		return "", fmt.Errorf("get schema registry token: %w", err)
	}
	if tok.AccessToken == "" {
		return "", errors.New("get schema registry token: empty access token")
	}
	return "Bearer " + tok.AccessToken, nil
}

// GetIdentityPoolID returns "", which leaves out the Confluent Cloud identity
// pool header.
func (*bearerHeaderProvider) GetIdentityPoolID() (string, error) {
	return "", nil
}

// GetLogicalCluster returns "", which leaves out the Confluent Cloud logical
// cluster header.
func (*bearerHeaderProvider) GetLogicalCluster() (string, error) {
	return "", nil
}

func (c *tracedSchemaRegistryClient) GetBySubjectAndID(
	ctx context.Context,
	subject string,
	id int,
) (sr.SchemaInfo, error) {
	_, span := c.tracer.Start(ctx, "schema_registry.get_by_subject_and_id", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	span.SetAttributes(
		attribute.String(subjectNameStringSpan, subject),
		attribute.Int(idStringSpan, id),
	)

	info, err := c.client.GetBySubjectAndID(subject, id)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return sr.SchemaInfo{}, fmt.Errorf("traced SR GetSubjectAndID error (subject=%s, id=%d): %w", subject, id, err)
	}

	return info, nil
}

func (c *tracedSchemaRegistryClient) GetLatestSchemaMetadata(
	ctx context.Context,
	subject string,
) (sr.SchemaMetadata, error) {
	_, span := c.tracer.Start(
		ctx,
		"schema_registry.get_latest_schema_metadata",
		trace.WithSpanKind(trace.SpanKindClient),
	)
	defer span.End()

	meta, err := c.client.GetLatestSchemaMetadata(subject)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
		return sr.SchemaMetadata{}, fmt.Errorf("traced SR GetLatestSchemaMetadata error (subject=%s): %w", subject, err)
	}

	span.SetAttributes(attribute.String(subjectNameStringSpan, subject))
	span.SetAttributes(attribute.Int(idStringSpan, meta.ID))
	return meta, nil
}

func instrumentHTTPClient(base *http.Client, tel TelemetryProvider) *http.Client {
	if base == nil {
		base = http.DefaultClient
	}

	c := *base

	rt := c.Transport
	if rt == nil {
		rt = http.DefaultTransport
	}

	if t, ok := tel.(telemetryHTTPTransporter); ok {
		c.Transport = t.HTTPTransport(rt)
		return &c
	}

	c.Transport = otelhttp.NewTransport(rt)

	return &c
}
