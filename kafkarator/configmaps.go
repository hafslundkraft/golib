package kafkarator

import (
	"encoding/base64"
	"errors"
	"fmt"
	"log"
	"os"
	"strings"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
)

// buildKafkaConfigMap returns the librdkafka connection and authentication
// settings for c.AuthMode.
func buildKafkaConfigMap(
	c *Config,
) (*kafka.ConfigMap, error) {
	switch c.AuthMode {
	case AuthNone:
		return &kafka.ConfigMap{
			"bootstrap.servers": c.Broker,
		}, nil

	case AuthPassword:
		if c.Username == "" || c.Password == "" {
			return nil, fmt.Errorf("auth mode %s requires a username and a password", c.AuthMode)
		}
		conf := &kafka.ConfigMap{
			"bootstrap.servers": c.Broker,
			"security.protocol": "SASL_SSL",
			"sasl.mechanisms":   "SCRAM-SHA-512",
			"sasl.username":     c.Username,
			"sasl.password":     c.Password,
		}
		return conf, setCALocation(conf, c.CACert)

	case AuthToken:
		conf := &kafka.ConfigMap{
			"bootstrap.servers": c.Broker,
			"security.protocol": "SASL_SSL",
			"sasl.mechanisms":   "OAUTHBEARER",
		}
		return conf, setCALocation(conf, c.CACert)

	case AuthNotSet:
		return nil, errors.New("auth mode not set")

	default:
		return nil, fmt.Errorf("unknown auth mode %d", c.AuthMode)
	}
}

// setCALocation points conf at caCert for verifying the broker. If caCert is
// empty, conf is left alone, and librdkafka uses the system's trusted CAs.
func setCALocation(conf *kafka.ConfigMap, caCert string) error {
	if strings.TrimSpace(caCert) == "" {
		return nil
	}

	resolvedCA, err := resolveCertPath(caCert, "kafka-ca-cert-")
	if err != nil {
		return fmt.Errorf("failed to resolve CA cert: %w", err)
	}

	(*conf)["ssl.ca.location"] = resolvedCA
	return nil
}

func cloneConfigMap(src *kafka.ConfigMap) kafka.ConfigMap {
	dst := make(kafka.ConfigMap, len(*src))

	for k, v := range *src {
		dst[k] = v
	}

	return dst
}

// applyConsumerConfig sets the consumer-specific keys on a base ConfigMap.
// If maxPollIntervalMs is <= 0, DefaultMaxPollIntervalMs is applied.
func applyConsumerConfig(
	conf kafka.ConfigMap,
	groupID string,
	autoOffsetReset AutoOffsetReset,
	maxPollIntervalMs int,
) {
	conf["group.id"] = groupID
	conf["auto.offset.reset"] = string(autoOffsetReset)
	// Offsets are committed explicitly via CommitFunc
	conf["enable.auto.commit"] = false

	if maxPollIntervalMs <= 0 {
		maxPollIntervalMs = DefaultMaxPollIntervalMs
	}
	conf["max.poll.interval.ms"] = maxPollIntervalMs
}

func resolveCertPath(certEnv, prefix string) (string, error) {
	certEnv = strings.TrimSpace(certEnv)
	if certEnv == "" {
		return "", fmt.Errorf("KAFKA_CA_CERT is empty")
	}

	// Replace escaped newlines (VERY important for K8s/Helm)
	certEnv = strings.ReplaceAll(certEnv, `\n`, "\n")

	// Already a file path
	if fi, err := os.Stat(certEnv); err == nil && !fi.IsDir() {
		return certEnv, nil
	}

	writeTemp := func(content string) (string, error) {
		tmpFile, err := os.CreateTemp("", prefix)
		if err != nil {
			return "", fmt.Errorf("failed to create temp cert file: %w", err)
		}
		defer func() {
			if cerr := tmpFile.Close(); cerr != nil {
				log.Printf("failed to close temp cert file %q: %v", tmpFile.Name(), cerr)
			}
		}()

		if _, err := tmpFile.WriteString(content); err != nil {
			return "", fmt.Errorf("failed to write cert content: %w", err)
		}
		return tmpFile.Name(), nil
	}

	// PEM content
	if strings.Contains(certEnv, "BEGIN CERTIFICATE") {
		return writeTemp(certEnv)
	}

	// Base64 PEM (edge cases)
	clean := strings.ReplaceAll(certEnv, "\n", "")
	if decoded, err := base64.StdEncoding.DecodeString(clean); err == nil {
		decodedStr := strings.TrimSpace(string(decoded))
		if strings.Contains(decodedStr, "BEGIN CERTIFICATE") {
			return writeTemp(decodedStr)
		}
	}

	return "", fmt.Errorf(
		"KAFKA_CA_CERT is not a file, PEM, or base64 PEM (starts with %.30q)",
		certEnv,
	)
}
