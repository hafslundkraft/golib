package kafkarator

import (
	"os"
	"testing"

	"github.com/confluentinc/confluent-kafka-go/v2/kafka"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestApplyConsumerConfig_DefaultsMaxPollInterval(t *testing.T) {
	conf := kafka.ConfigMap{}

	applyConsumerConfig(conf, "my-group", OffsetEarliest, 0)

	assert.Equal(t, "my-group", conf["group.id"])
	assert.Equal(t, string(OffsetEarliest), conf["auto.offset.reset"])
	assert.Equal(t, DefaultMaxPollIntervalMs, conf["max.poll.interval.ms"])
	assert.Equal(t, 300_000, conf["max.poll.interval.ms"],
		"default max.poll.interval.ms should be 5 minutes (300000 ms)")
}

func TestApplyConsumerConfig_NegativeMaxPollIntervalUsesDefault(t *testing.T) {
	conf := kafka.ConfigMap{}

	applyConsumerConfig(conf, "my-group", OffsetLatest, -1)

	assert.Equal(t, DefaultMaxPollIntervalMs, conf["max.poll.interval.ms"])
}

func TestApplyConsumerConfig_UsesProvidedMaxPollInterval(t *testing.T) {
	conf := kafka.ConfigMap{}

	applyConsumerConfig(conf, "my-group", OffsetLatest, 600_000)

	assert.Equal(t, "my-group", conf["group.id"])
	assert.Equal(t, string(OffsetLatest), conf["auto.offset.reset"])
	assert.Equal(t, 600_000, conf["max.poll.interval.ms"])
}

func TestApplyConsumerConfig_PreservesExistingBaseKeys(t *testing.T) {
	conf := kafka.ConfigMap{
		"bootstrap.servers": "broker:9092",
		"security.protocol": "SSL",
	}

	applyConsumerConfig(conf, "g", OffsetEarliest, 1000)

	assert.Equal(t, "broker:9092", conf["bootstrap.servers"])
	assert.Equal(t, "SSL", conf["security.protocol"])
	assert.Equal(t, 1000, conf["max.poll.interval.ms"])
}

func TestBuildKafkaConfigMap_None(t *testing.T) {
	conf, err := buildKafkaConfigMap(&Config{AuthMode: AuthNone, Broker: "broker:9092", CACert: testCAPEM})

	require.NoError(t, err)
	assert.Equal(t, kafka.ConfigMap{"bootstrap.servers": "broker:9092"}, *conf)
}

func TestBuildKafkaConfigMap_Password(t *testing.T) {
	conf, err := buildKafkaConfigMap(&Config{
		AuthMode: AuthPassword,
		Broker:   "broker:9092",
		Username: "user",
		Password: "secret",
	})

	require.NoError(t, err)
	assert.Equal(t, kafka.ConfigMap{
		"bootstrap.servers": "broker:9092",
		"security.protocol": "SASL_SSL",
		"sasl.mechanisms":   "SCRAM-SHA-512",
		"sasl.username":     "user",
		"sasl.password":     "secret",
	}, *conf)
}

func TestBuildKafkaConfigMap_PasswordRequiresCredentials(t *testing.T) {
	_, err := buildKafkaConfigMap(&Config{AuthMode: AuthPassword, Broker: "broker:9092", Username: "user"})

	require.Error(t, err)
}

func TestBuildKafkaConfigMap_Token(t *testing.T) {
	conf, err := buildKafkaConfigMap(&Config{
		AuthMode: AuthToken,
		Broker:   "broker:9092",
		Username: "ignored",
		Password: "ignored",
	})

	require.NoError(t, err)
	assert.Equal(t, kafka.ConfigMap{
		"bootstrap.servers": "broker:9092",
		"security.protocol": "SASL_SSL",
		"sasl.mechanisms":   "OAUTHBEARER",
	}, *conf)
}

// A CA certificate is written to a file that ssl.ca.location points at.
func TestBuildKafkaConfigMap_CACert(t *testing.T) {
	for _, mode := range []AuthMode{AuthPassword, AuthToken} {
		t.Run(mode.String(), func(t *testing.T) {
			conf, err := buildKafkaConfigMap(&Config{
				AuthMode: mode,
				Broker:   "broker:9092",
				Username: "user",
				Password: "secret",
				CACert:   testCAPEM,
			})
			require.NoError(t, err)

			location, ok := (*conf)["ssl.ca.location"].(string)
			require.True(t, ok, "ssl.ca.location should be set")
			t.Cleanup(func() { _ = os.Remove(location) })

			content, err := os.ReadFile(location)
			require.NoError(t, err)
			assert.Equal(t, testCAPEM, string(content))
		})
	}
}

func TestBuildKafkaConfigMap_RejectsAuthNotSet(t *testing.T) {
	_, err := buildKafkaConfigMap(&Config{Broker: "broker:9092"})

	require.Error(t, err)
}

const testCAPEM = "-----BEGIN CERTIFICATE-----\nfake\n-----END CERTIFICATE-----"
