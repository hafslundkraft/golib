package kafkarator

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"golang.org/x/oauth2"

	"github.com/hafslundkraft/golib/identity"
)

// schemaRegistryScope is the scope requested for the Keycloak token used with
// [AuthToken]. It adds the Schema Registry roles to the token, which Kafka
// ignores. If the workload's client may not request it, Keycloak refuses the
// token with invalid_scope.
const schemaRegistryScope = "karapace_schema_read"

// tokenRequestTimeout bounds each request to Keycloak for a token.
const tokenRequestTimeout = 10 * time.Second

// kafkaTokenAudience returns the resource requested for the Keycloak token
// used with [AuthToken]: the host of the first bootstrap server in broker,
// without the port, such as kafka-snappi-dev.k.aivencloud.com. Keycloak sets
// the token's audience to it, and Kafka and the Schema Registry, which runs on
// the same host, accept only tokens with that audience.
//
// It returns an error if broker names no host.
func kafkaTokenAudience(broker string) (string, error) {
	first, _, _ := strings.Cut(broker, ",")
	host := strings.TrimSpace(first)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	if host == "" {
		return "", fmt.Errorf("cannot take Kafka's token audience from broker %q", broker)
	}
	return host, nil
}

// newWorkloadTokenSource returns a token source for the workload's Keycloak
// tokens with the audience of the Kafka service at broker and the Schema
// Registry scope. It reads the Happi platform's configuration from the
// environment and fails if it is missing.
//
// Tokens are cached until shortly before they expire. The source's Token
// returns the token endpoint's error, such as an [oauth2.RetrieveError] with
// ErrorCode invalid_scope, and requests no token without the scope.
func newWorkloadTokenSource(broker string) (oauth2.TokenSource, error) {
	audience, err := kafkaTokenAudience(broker)
	if err != nil {
		return nil, err
	}

	cred, err := identity.NewWorkloadCredential()
	if err != nil {
		return nil, fmt.Errorf("init workload credential: %w", err)
	}

	// The pod's service account token is sent to this URL as the client
	// assertion, and identity accepts any scheme.
	if u, err := url.Parse(cred.TokenURL); err != nil || u.Scheme != "https" {
		return nil, fmt.Errorf("token URL must be https, got %q", cred.TokenURL)
	}

	// The token source keeps ctx for its lifetime and takes its HTTP client
	// from it. Token takes no context, so the client's timeout is what bounds
	// a refresh.
	httpClient := &http.Client{Timeout: tokenRequestTimeout}
	ctx := context.WithValue(context.Background(), oauth2.HTTPClient, httpClient)

	return cred.TokenSource(ctx,
		identity.WithResource(audience),
		identity.WithScopes(schemaRegistryScope),
	), nil
}
