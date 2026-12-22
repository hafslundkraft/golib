package kafkarator

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestKafkaTokenAudienceIsBrokerHost(t *testing.T) {
	tests := map[string]struct {
		broker string
		want   string
	}{
		"host and port":   {"kafka-snappi-dev.k.aivencloud.com:23110", "kafka-snappi-dev.k.aivencloud.com"},
		"host only":       {"kafka-snappi-dev.k.aivencloud.com", "kafka-snappi-dev.k.aivencloud.com"},
		"several brokers": {" a.example:9092, b.example:9092", "a.example"},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := kafkaTokenAudience(tc.broker)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestKafkaTokenAudienceRejectsBrokerWithoutHost(t *testing.T) {
	for _, broker := range []string{"", " ", ":9092"} {
		t.Run(broker, func(t *testing.T) {
			_, err := kafkaTokenAudience(broker)
			require.Error(t, err)
		})
	}
}
