package kafkarator

import (
	"bytes"
	"log/slog"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func withEnv(t *testing.T, env map[string]string, fn func()) {
	t.Helper()

	orig := map[string]string{}
	for k := range env {
		orig[k] = os.Getenv(k)
	}

	for k, v := range env {
		if v == "" {
			_ = os.Unsetenv(k)
		} else {
			_ = os.Setenv(k, v)
		}
	}

	defer func() {
		for k, v := range orig {
			if v == "" {
				_ = os.Unsetenv(k)
			} else {
				_ = os.Setenv(k, v)
			}
		}
	}()
	fn()
}

// baseEnv returns the variables ConfigFromEnvVars requires with every auth
// mode, with SNAPPI_KAFKA_AUTH_METHOD and the optional variables unset.
func baseEnv() map[string]string {
	return map[string]string{
		envHappiEnvName:                "test",
		envHappiSystemName:             "system",
		envHappiWorkloadName:           "workload",
		envBroker:                      "broker:9090",
		envDeprecatedBroker:            "",
		envDeprecatedCACert:            "",
		envAuthMethod:                  "",
		envSchemaRegistryURL:           "",
		envDeprecatedSchemaRegistryURL: "",
		envKafkaUser:                   "",
		envKafkaPassword:               "",
	}
}

func envWith(overrides map[string]string) map[string]string {
	env := baseEnv()
	for k, v := range overrides {
		env[k] = v
	}
	return env
}

func TestConfigFromEnvVars_Password(t *testing.T) {
	withEnv(t, envWith(map[string]string{
		envAuthMethod:        "password",
		envKafkaUser:         "user",
		envKafkaPassword:     "secret",
		envSchemaRegistryURL: "https://registry:8081",
	}), func() {
		cfg, err := ConfigFromEnvVars()

		require.NoError(t, err)
		assert.Equal(t, AuthPassword, cfg.AuthMode)
		assert.Equal(t, "user", cfg.Username)
		assert.Equal(t, "secret", cfg.Password)
		assert.Equal(t, "https://registry:8081", cfg.SchemaRegistryConfig.SchemaRegistryURL)
		assert.Equal(t, "broker:9090", cfg.Broker)
		assert.Equal(t, "test", cfg.Env)
		assert.Empty(t, cfg.CACert)
	})
}

// An unset SNAPPI_KAFKA_AUTH_METHOD selects password.
func TestConfigFromEnvVars_DefaultsToPassword(t *testing.T) {
	withEnv(t, envWith(map[string]string{
		envKafkaUser:     "user",
		envKafkaPassword: "secret",
	}), func() {
		cfg, err := ConfigFromEnvVars()

		require.NoError(t, err)
		assert.Equal(t, AuthPassword, cfg.AuthMode)
	})
}

func TestConfigFromEnvVars_PasswordRequiresCredentials(t *testing.T) {
	tests := []struct {
		name    string
		env     map[string]string
		missing string
	}{
		{
			name:    "no username",
			env:     map[string]string{envAuthMethod: "password", envKafkaPassword: "secret"},
			missing: envKafkaUser,
		},
		{
			name:    "no password",
			env:     map[string]string{envAuthMethod: "password", envKafkaUser: "user"},
			missing: envKafkaPassword,
		},
		{
			name:    "default mode, no password",
			env:     map[string]string{envKafkaUser: "user"},
			missing: envKafkaPassword,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			withEnv(t, envWith(tt.env), func() {
				_, err := ConfigFromEnvVars()

				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.missing)
			})
		})
	}
}

// Token and none need no username or password, and ignore them if set.
func TestConfigFromEnvVars_TokenAndNone(t *testing.T) {
	tests := []struct {
		value string
		want  AuthMode
	}{
		{value: "token", want: AuthToken},
		{value: "none", want: AuthNone},
	}

	for _, tt := range tests {
		t.Run(tt.value, func(t *testing.T) {
			withEnv(t, envWith(map[string]string{envAuthMethod: tt.value}), func() {
				cfg, err := ConfigFromEnvVars()

				require.NoError(t, err)
				assert.Equal(t, tt.want, cfg.AuthMode)
				assert.Empty(t, cfg.Username)
				assert.Empty(t, cfg.Password)
			})

			withEnv(t, envWith(map[string]string{
				envAuthMethod:    tt.value,
				envKafkaUser:     "user",
				envKafkaPassword: "secret",
			}), func() {
				cfg, err := ConfigFromEnvVars()

				require.NoError(t, err)
				assert.Empty(t, cfg.Username)
				assert.Empty(t, cfg.Password)
			})
		})
	}
}

func TestConfigFromEnvVars_InvalidAuthMethod(t *testing.T) {
	for _, value := range []string{"sasl", "tls", "noauth", "oauthbearer", "Token"} {
		t.Run(value, func(t *testing.T) {
			withEnv(t, envWith(map[string]string{
				envAuthMethod:    value,
				envKafkaUser:     "user",
				envKafkaPassword: "secret",
			}), func() {
				_, err := ConfigFromEnvVars()

				require.Error(t, err)
				assert.Contains(t, err.Error(), envAuthMethod)
				assert.Contains(t, err.Error(), value)
			})
		})
	}
}

// KAFKA_AUTH_TYPE does not affect the auth mode.
func TestConfigFromEnvVars_IgnoresKafkaAuthType(t *testing.T) {
	withEnv(t, envWith(map[string]string{
		"KAFKA_AUTH_TYPE": "noauth",
		envKafkaUser:      "user",
		envKafkaPassword:  "secret",
	}), func() {
		cfg, err := ConfigFromEnvVars()

		require.NoError(t, err)
		assert.Equal(t, AuthPassword, cfg.AuthMode)
	})
}

// captureDeprecationWarnings makes the default slog logger write to a buffer
// while fn runs, and returns the messages of the warnings about deprecated
// variables.
func captureDeprecationWarnings(t *testing.T, fn func()) []string {
	t.Helper()

	var buf bytes.Buffer
	orig := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey {
				return slog.Attr{}
			}
			return a
		},
	})))
	defer slog.SetDefault(orig)

	fn()

	var warnings []string
	for _, line := range strings.Split(buf.String(), "\n") {
		if strings.Contains(line, "level=WARN") && strings.Contains(line, "deprecated") {
			warnings = append(warnings, line)
		}
	}
	return warnings
}

// SNAPPI_KAFKA_BROKER comes without a CA certificate, even if KAFKA_CA_CERT is
// set, and KAFKA_BROKER is ignored.
func TestConfigFromEnvVars_SnappiBroker(t *testing.T) {
	withEnv(t, envWith(map[string]string{
		envAuthMethod:       "token",
		envBroker:           " new.example:443 ",
		envDeprecatedBroker: "old.example:23110",
		envDeprecatedCACert: "ca.pem",
	}), func() {
		warnings := captureDeprecationWarnings(t, func() {
			cfg, err := ConfigFromEnvVars()

			require.NoError(t, err)
			assert.Equal(t, "new.example:443", cfg.Broker)
			assert.Empty(t, cfg.CACert)
		})
		assert.Empty(t, warnings)
	})
}

// Without SNAPPI_KAFKA_BROKER, KAFKA_BROKER and KAFKA_CA_CERT are used, with a
// warning.
func TestConfigFromEnvVars_DeprecatedBroker(t *testing.T) {
	tests := map[string]struct {
		snappiBroker string
		caCert       string
		wantWarning  string
	}{
		"with CA":    {caCert: "ca.pem", wantWarning: "KAFKA_BROKER and KAFKA_CA_CERT are deprecated"},
		"without CA": {wantWarning: "KAFKA_BROKER is deprecated"},
		"blank SNAPPI, with CA": {
			snappiBroker: "  ",
			caCert:       "ca.pem",
			wantWarning:  "KAFKA_BROKER and KAFKA_CA_CERT are deprecated",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			withEnv(t, envWith(map[string]string{
				envAuthMethod:       "token",
				envBroker:           tt.snappiBroker,
				envDeprecatedBroker: "old.example:23110",
				envDeprecatedCACert: tt.caCert,
			}), func() {
				warnings := captureDeprecationWarnings(t, func() {
					cfg, err := ConfigFromEnvVars()

					require.NoError(t, err)
					assert.Equal(t, "old.example:23110", cfg.Broker)
					assert.Equal(t, tt.caCert, cfg.CACert)
				})
				require.Len(t, warnings, 1)
				assert.Contains(t, warnings[0], tt.wantWarning)
				assert.Contains(t, warnings[0], envBroker)
			})
		})
	}
}

func TestConfigFromEnvVars_MissingBroker(t *testing.T) {
	withEnv(t, envWith(map[string]string{
		envAuthMethod: "none",
		envBroker:     "",
	}), func() {
		_, err := ConfigFromEnvVars()

		require.Error(t, err)
		assert.Contains(t, err.Error(), envBroker)
	})
}

func TestConfigFromEnvVars_SchemaRegistryURL(t *testing.T) {
	tests := map[string]struct {
		url, deprecatedURL string
		want               string
		wantWarning        bool
	}{
		"SNAPPI": {url: "https://sr.example", want: "https://sr.example"},
		"SNAPPI wins": {
			url:           "https://sr.example",
			deprecatedURL: "https://old-sr.example",
			want:          "https://sr.example",
		},
		"deprecated": {deprecatedURL: "https://old-sr.example", want: "https://old-sr.example", wantWarning: true},
		"blank SNAPPI": {
			url:           " ",
			deprecatedURL: "https://old-sr.example",
			want:          "https://old-sr.example",
			wantWarning:   true,
		},
		"neither is set": {want: ""},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			withEnv(t, envWith(map[string]string{
				envAuthMethod:                  "none",
				envSchemaRegistryURL:           tt.url,
				envDeprecatedSchemaRegistryURL: tt.deprecatedURL,
			}), func() {
				warnings := captureDeprecationWarnings(t, func() {
					cfg, err := ConfigFromEnvVars()

					require.NoError(t, err)
					assert.Equal(t, tt.want, cfg.SchemaRegistryConfig.SchemaRegistryURL)
				})
				if !tt.wantWarning {
					assert.Empty(t, warnings)
					return
				}
				require.Len(t, warnings, 1)
				assert.Contains(t, warnings[0], "KAFKA_SCHEMA_REGISTRY_URL is deprecated")
				assert.Contains(t, warnings[0], envSchemaRegistryURL)
			})
		})
	}
}

// The token's audience is the host of the broker ConfigFromEnvVars chose.
func TestConfigFromEnvVars_TokenAudienceFollowsBroker(t *testing.T) {
	tests := map[string]struct {
		snappiBroker string
		want         string
	}{
		"SNAPPI_KAFKA_BROKER": {snappiBroker: "new.example:443", want: "new.example"},
		"KAFKA_BROKER":        {want: "old.example"},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			withEnv(t, envWith(map[string]string{
				envAuthMethod:       "token",
				envBroker:           tt.snappiBroker,
				envDeprecatedBroker: "old.example:23110",
			}), func() {
				cfg, err := ConfigFromEnvVars()
				require.NoError(t, err)

				got, err := kafkaTokenAudience(cfg.Broker)
				require.NoError(t, err)
				assert.Equal(t, tt.want, got)
			})
		})
	}
}

// With no Schema Registry URL set the Config has no Schema Registry URL, and
// NewConnection creates no Schema Registry client.
func TestConfigFromEnvVars_NoSchemaRegistry(t *testing.T) {
	withEnv(t, envWith(map[string]string{
		envKafkaUser:     "user",
		envKafkaPassword: "secret",
	}), func() {
		cfg, err := ConfigFromEnvVars()

		require.NoError(t, err)
		assert.Empty(t, cfg.SchemaRegistryConfig.SchemaRegistryURL)
	})
}

func TestAuthModeString(t *testing.T) {
	assert.Equal(t, "none", AuthNone.String())
	assert.Equal(t, "password", AuthPassword.String())
	assert.Equal(t, "token", AuthToken.String())
	assert.Empty(t, AuthNotSet.String())
}
