package kafkarator

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestWithReaderAutoOffsetReset_InvalidReturnsError verifies that passing an
// invalid AutoOffsetReset returns a non-nil option that yields an error when
// applied, rather than returning a nil option (which would panic when invoked).
func TestWithReaderAutoOffsetReset_InvalidReturnsError(t *testing.T) {
	opt := WithReaderAutoOffsetReset(AutoOffsetReset("bogus"))
	require.NotNil(t, opt, "option must not be nil (would cause nil-func panic)")

	ro := defaultReaderOptions()
	err := opt(&ro)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "WithReaderAutoOffsetReset")
}

func TestWithReaderAutoOffsetReset_ValidSucceeds(t *testing.T) {
	opt := WithReaderAutoOffsetReset(OffsetLatest)
	require.NotNil(t, opt)

	ro := defaultReaderOptions()
	require.NoError(t, opt(&ro))
	assert.Equal(t, OffsetLatest, ro.autoOffsetReset)
}

func TestWithProcessorAutoOffsetReset_InvalidReturnsError(t *testing.T) {
	opt := WithProcessorAutoOffsetReset(AutoOffsetReset("bogus"))
	require.NotNil(t, opt, "option must not be nil (would cause nil-func panic)")

	cfg := defaultProcessorConfig()
	err := opt(&cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "WithProcessorAutoOffsetReset")
}

func TestWithProcessorAutoOffsetReset_ValidSucceeds(t *testing.T) {
	opt := WithProcessorAutoOffsetReset(OffsetLatest)
	require.NotNil(t, opt)

	cfg := defaultProcessorConfig()
	require.NoError(t, opt(&cfg))
	assert.Equal(t, OffsetLatest, cfg.autoOffsetReset)
}

func TestWithProcessorReadTimeout_NegativeReturnsError(t *testing.T) {
	opt := WithProcessorReadTimeout(-1 * time.Second)
	cfg := defaultProcessorConfig()

	err := opt(&cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "WithProcessorReadTimeout")
	// The default must remain untouched on error.
	assert.Equal(t, 10*time.Second, cfg.readTimeout)
}

func TestWithProcessorReadTimeout_ZeroAndPositiveOK(t *testing.T) {
	cfg := defaultProcessorConfig()
	require.NoError(t, WithProcessorReadTimeout(0)(&cfg))
	assert.Equal(t, time.Duration(0), cfg.readTimeout)

	require.NoError(t, WithProcessorReadTimeout(3*time.Second)(&cfg))
	assert.Equal(t, 3*time.Second, cfg.readTimeout)
}

func TestWithProcessorMaxMessages_InvalidReturnsError(t *testing.T) {
	cfg := defaultProcessorConfig()
	err := WithProcessorMaxMessages(0)(&cfg)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "WithProcessorMaxMessages")

	err = WithProcessorMaxMessages(-5)(&cfg)
	require.Error(t, err)
	// The default must remain untouched on error.
	assert.Equal(t, 10, cfg.maxMessages)
}

func TestWithProcessorMaxMessages_ValidSucceeds(t *testing.T) {
	cfg := defaultProcessorConfig()
	require.NoError(t, WithProcessorMaxMessages(42)(&cfg))
	assert.Equal(t, 42, cfg.maxMessages)
}

// With AuthToken and no WithTokenSource, NewConnection needs the Happi
// platform's identity configuration and fails without it.
func TestNewConnectionTokenWithoutTokenSource(t *testing.T) {
	t.Setenv("HAPPI_IDP_ISSUER_URL", "")

	cfg := &Config{
		AuthMode: AuthToken,
		Broker:   "broker:9092",
	}

	_, err := NewConnection(cfg, newMockTelemetry())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "token source")
}

// WithTokenSource lets AuthToken work without the Happi platform's identity
// configuration.
func TestNewConnectionTokenWithTokenSource(t *testing.T) {
	t.Setenv("HAPPI_IDP_ISSUER_URL", "")

	cfg := &Config{
		AuthMode: AuthToken,
		Broker:   "broker:9092",
	}

	conn, err := NewConnection(cfg, newMockTelemetry(), WithTokenSource(staticTokenSource("abc")))
	require.NoError(t, err)
	assert.NotNil(t, conn.tokenProvider)
}

func TestNewConnectionRejectsAuthNotSet(t *testing.T) {
	_, err := NewConnection(&Config{Broker: "broker:9092"}, newMockTelemetry())
	require.Error(t, err)
}
