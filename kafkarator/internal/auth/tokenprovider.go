package auth

import (
	"context"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// AccessTokenProvider provides OAuth access tokens for Kafka SASL/OAUTHBEARER authentication.
type AccessTokenProvider interface {
	// GetAccessToken returns a valid OAuth access token or an error.
	GetAccessToken(ctx context.Context) (kafka.OAuthBearerToken, error)
}
