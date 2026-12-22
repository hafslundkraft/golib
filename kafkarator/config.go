package kafkarator

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
)

// DefaultMaxPollIntervalMs is the default value in milliseconds for
// Config.MaxPollIntervalMs. Matches the librdkafka default and the value used
// by hafslund.happi.py (5 minutes).
const DefaultMaxPollIntervalMs = 300_000

const (
	// envBroker is the environment variable for Kafka broker addresses
	// (comma-separated). The broker is verified against the system's trusted
	// CAs.
	envBroker = "SNAPPI_KAFKA_BROKER"

	// envDeprecatedBroker is read for the broker addresses if envBroker is
	// unset or blank.
	envDeprecatedBroker = "KAFKA_BROKER"

	// envDeprecatedCACert is the environment variable for the CA certificate
	// that verifies the broker at envDeprecatedBroker. Optional, and read only
	// together with envDeprecatedBroker.
	envDeprecatedCACert = "KAFKA_CA_CERT"

	// envAuthMethod is the environment variable that selects the
	// authentication method against Kafka and the Schema Registry.
	envAuthMethod = "SNAPPI_KAFKA_AUTH_METHOD"

	// envKafkaUser is the username for Kafka and the Schema Registry with
	// [AuthPassword].
	envKafkaUser = "KAFKA_USERNAME"

	// envKafkaPassword is the password for Kafka and the Schema Registry with
	// [AuthPassword].
	// #nosec G101 -- This is an environment variable *name*, not a credential.
	envKafkaPassword = "KAFKA_PASSWORD"

	// envSchemaRegistryURL is the URL for the Aiven Schema Registry
	envSchemaRegistryURL = "SNAPPI_KAFKA_SCHEMA_REGISTRY_URL"

	// envDeprecatedSchemaRegistryURL is read for the Schema Registry URL if
	// envSchemaRegistryURL is unset or blank.
	envDeprecatedSchemaRegistryURL = "KAFKA_SCHEMA_REGISTRY_URL"

	// envHappiWorkloadName is the name of the workload on the happi platform.
	envHappiWorkloadName = "HAPPI_WORKLOAD_NAME"

	// envHappiSystemName is the name of the system on the happi platform.
	envHappiSystemName = "HAPPI_SYSTEM_NAME"

	// envHappiEnvName is the name of the environment on the happi platform, e.g. "dev", "prod", etc.
	envHappiEnvName = "HAPPI_ENV"
)

// SchemaRegistryConfig contains the config for the schema registry
type SchemaRegistryConfig struct {
	// SchemaRegistryURL is the URL for the schema registry URL
	SchemaRegistryURL string
}

// AuthMode indicates which type of authentication (if any) should
// be used against Kafka and the Schema Registry.
type AuthMode int

const (
	// AuthNotSet indicates that the authentication mode has not been set.
	// [NewConnection] rejects it.
	AuthNotSet AuthMode = iota

	// AuthNone connects to Kafka without TLS and authentication, and to the
	// Schema Registry without authentication. It is meant for tests against a
	// local Kafka.
	AuthNone

	// AuthPassword authenticates with [Config.Username] and [Config.Password]:
	// SASL SCRAM-SHA-512 over TLS against Kafka, and basic auth against the
	// Schema Registry.
	AuthPassword

	// AuthToken authenticates with a Happi workload token from Keycloak: SASL
	// OAUTHBEARER over TLS against Kafka, and a bearer token against the Schema
	// Registry. The token is refreshed before it expires.
	AuthToken
)

// String returns the value of SNAPPI_KAFKA_AUTH_METHOD that selects m:
// "none", "password" or "token". AuthNotSet and unknown values give "".
func (m AuthMode) String() string {
	switch m {
	case AuthNone:
		return "none"
	case AuthPassword:
		return "password"
	case AuthToken:
		return "token"
	default:
		return ""
	}
}

// parseAuthMode returns the AuthMode for a value of SNAPPI_KAFKA_AUTH_METHOD.
// An empty value gives [AuthPassword].
func parseAuthMode(value string) (AuthMode, error) {
	switch value {
	case "":
		return AuthPassword, nil
	case "none":
		return AuthNone, nil
	case "password":
		return AuthPassword, nil
	case "token":
		return AuthToken, nil
	default:
		return AuthNotSet, fmt.Errorf(
			"invalid value %q for %s: must be one of token, password or none",
			value, envAuthMethod,
		)
	}
}

// Config contains all necessary configuration needed to connect to Kafka.
type Config struct {
	// Broker is the Kafka broker
	Broker string

	// AuthMode is the authentication method against Kafka and the Schema
	// Registry.
	AuthMode AuthMode

	// CACert is the CA certificate that verifies the Kafka broker: a file
	// path, a PEM or a base64-encoded PEM. If empty, the system's trusted CAs
	// are used. It is not used with [AuthNone] or for the Schema Registry.
	CACert string

	// Username and Password authenticate against Kafka and the Schema
	// Registry with [AuthPassword]. Other modes ignore them.
	Username string
	Password string

	// Schema registry configuration
	SchemaRegistryConfig SchemaRegistryConfig

	// Env is the environment name on the happi platform, e.g. "dev", "prod", etc. Used for consumer group generation.
	Env string

	// SystemName is the name of the system on the happi platform. Used for consumer group generation.
	SystemName string

	// WorkloadName is the name of the workload on the happi platform. Used for consumer group generation.
	WorkloadName string

	// MaxPollIntervalMs is the maximum time in milliseconds between consumer poll calls before
	// the consumer is considered failed and removed from the group (librdkafka
	// `max.poll.interval.ms`). Increase this when consumers do heavy per-message work (e.g.
	// claim-check readers fetching large S3/Parquet payloads). If zero, DefaultMaxPollIntervalMs
	// (300000 ms / 5 minutes) is used.
	MaxPollIntervalMs int
}

// ConfigFromEnvVars returns a Config read from the environment.
//
// SNAPPI_KAFKA_AUTH_METHOD selects [Config.AuthMode]: "token", "password" or
// "none". If it is unset or empty, the mode is [AuthPassword].
// SNAPPI_KAFKA_BROKER, HAPPI_SYSTEM_NAME, HAPPI_WORKLOAD_NAME and HAPPI_ENV are
// required, and so are KAFKA_USERNAME and KAFKA_PASSWORD with "password".
// SNAPPI_KAFKA_SCHEMA_REGISTRY_URL is optional. [Config.CACert] is left empty,
// so the broker is verified against the system's trusted CAs.
//
// It returns an error if SNAPPI_KAFKA_AUTH_METHOD has another value or a
// required variable is unset or empty.
//
// If SNAPPI_KAFKA_BROKER is unset or blank, the broker is read from the
// deprecated KAFKA_BROKER, and [Config.CACert] from KAFKA_CA_CERT, which is
// optional. If SNAPPI_KAFKA_SCHEMA_REGISTRY_URL is unset or blank, the URL is
// read from the deprecated KAFKA_SCHEMA_REGISTRY_URL. When it uses a deprecated
// variable, ConfigFromEnvVars logs a warning to [slog.Default].
func ConfigFromEnvVars() (*Config, error) {
	cfg := Config{}

	authMode, err := parseAuthMode(strings.TrimSpace(os.Getenv(envAuthMethod)))
	if err != nil {
		return &Config{}, err
	}

	cfg.AuthMode = authMode

	cfg.Broker, cfg.CACert = brokerFromEnv()
	if cfg.Broker == "" {
		return &Config{}, fmt.Errorf("env is not set (%s)", envBroker)
	}

	if authMode == AuthPassword {
		cfg.Username = os.Getenv(envKafkaUser)
		if cfg.Username == "" {
			return &Config{}, fmt.Errorf("environment variable %s is not set (required by %s=%s)",
				envKafkaUser, envAuthMethod, authMode)
		}

		cfg.Password = os.Getenv(envKafkaPassword)
		if cfg.Password == "" {
			return &Config{}, fmt.Errorf("environment variable %s is not set (required by %s=%s)",
				envKafkaPassword, envAuthMethod, authMode)
		}
	}

	// The Schema Registry is optional. Without a URL, NewConnection creates a
	// Connection without a Schema Registry client.
	cfg.SchemaRegistryConfig.SchemaRegistryURL = schemaRegistryURLFromEnv()

	cfg.SystemName = strings.TrimSpace(os.Getenv(envHappiSystemName))
	cfg.WorkloadName = strings.TrimSpace(os.Getenv(envHappiWorkloadName))
	cfg.Env = strings.TrimSpace(os.Getenv(envHappiEnvName))

	if cfg.SystemName == "" {
		return &Config{}, fmt.Errorf("environment variable %s is not set or is empty", envHappiSystemName)
	}

	if cfg.WorkloadName == "" {
		return &Config{}, fmt.Errorf("environment variable %s is not set or is empty", envHappiWorkloadName)
	}

	if cfg.Env == "" {
		return &Config{}, fmt.Errorf("environment variable %s is not set or is empty", envHappiEnvName)
	}

	return &cfg, nil
}

// brokerFromEnv returns the broker addresses and the CA certificate that
// verifies them. SNAPPI_KAFKA_BROKER comes without a CA certificate. If it is
// unset or blank, KAFKA_BROKER and KAFKA_CA_CERT are returned, and a warning is
// logged if either is set.
func brokerFromEnv() (broker, caCert string) {
	if broker := strings.TrimSpace(os.Getenv(envBroker)); broker != "" {
		// The broker at SNAPPI_KAFKA_BROKER has a certificate from a public
		// CA. KAFKA_CA_CERT holds the CA of the broker at KAFKA_BROKER and
		// would fail to verify it.
		return broker, ""
	}

	broker = os.Getenv(envDeprecatedBroker)
	caCert = os.Getenv(envDeprecatedCACert)

	var used []string
	if strings.TrimSpace(broker) != "" {
		used = append(used, envDeprecatedBroker)
	}
	if strings.TrimSpace(caCert) != "" {
		used = append(used, envDeprecatedCACert)
	}
	if len(used) > 0 {
		verb := "is"
		if len(used) > 1 {
			verb = "are"
		}
		warnDeprecated(fmt.Sprintf(
			"%s %s deprecated: set %s instead, whose certificate is verified against the system's trusted CAs",
			strings.Join(used, " and "), verb, envBroker,
		))
	}

	return broker, caCert
}

// schemaRegistryURLFromEnv returns the Schema Registry URL from
// SNAPPI_KAFKA_SCHEMA_REGISTRY_URL. If it is unset or blank, the URL from
// KAFKA_SCHEMA_REGISTRY_URL is returned, and a warning is logged if it is set.
func schemaRegistryURLFromEnv() string {
	if url := strings.TrimSpace(os.Getenv(envSchemaRegistryURL)); url != "" {
		return url
	}

	url := os.Getenv(envDeprecatedSchemaRegistryURL)
	if strings.TrimSpace(url) != "" {
		warnDeprecated(fmt.Sprintf("%s is deprecated: set %s instead",
			envDeprecatedSchemaRegistryURL, envSchemaRegistryURL))
	}

	return url
}

// warnDeprecated logs msg about a deprecated environment variable as a
// warning. ConfigFromEnvVars has no [TelemetryProvider], so the warning goes to
// the default slog logger.
func warnDeprecated(msg string) {
	slog.Default().WarnContext(context.Background(), msg)
}
