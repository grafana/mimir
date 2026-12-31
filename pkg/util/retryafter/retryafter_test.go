// SPDX-License-Identifier: AGPL-3.0-only

package retryafter

import (
	"flag"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConfig_Validate(t *testing.T) {
	tests := map[string]struct {
		cfg         Config
		expectedErr error
	}{
		"should pass with default config": {
			cfg: func() Config {
				cfg := Config{}
				cfg.RegisterFlagsWithPrefix("", flag.NewFlagSet("test", flag.PanicOnError), true, "429/5xx errors")
				return cfg
			}(),
			expectedErr: nil,
		},
		"should pass with min and max backoff equal to 1s": {
			cfg: Config{
				MinBackoff: 1 * time.Second,
				MaxBackoff: 1 * time.Second,
			},
			expectedErr: nil,
		},
		"should fail if min backoff is 0": {
			cfg: Config{
				MinBackoff: 0,
				MaxBackoff: 3 * time.Second,
			},
			expectedErr: ErrNonPositiveMinBackoffDuration,
		},
		"should fail if min backoff is negative": {
			cfg: Config{
				MinBackoff: -1 * time.Second,
				MaxBackoff: 5 * time.Second,
			},
			expectedErr: ErrNonPositiveMinBackoffDuration,
		},
		"should fail if max backoff is 0": {
			cfg: Config{
				MinBackoff: 3 * time.Second,
				MaxBackoff: 0,
			},
			expectedErr: ErrNonPositiveMaxBackoffDuration,
		},
		"should fail if max backoff is negative": {
			cfg: Config{
				MinBackoff: 3 * time.Second,
				MaxBackoff: -1,
			},
			expectedErr: ErrNonPositiveMaxBackoffDuration,
		},
		"should fail if min backoff is not a whole number of seconds": {
			cfg: Config{
				MinBackoff: 1500 * time.Millisecond,
				MaxBackoff: 5 * time.Second,
			},
			expectedErr: ErrFractionalMinBackoffDuration,
		},
		"should fail if max backoff is not a whole number of seconds": {
			cfg: Config{
				MinBackoff: 3 * time.Second,
				MaxBackoff: 5500 * time.Millisecond,
			},
			expectedErr: ErrFractionalMaxBackoffDuration,
		},
		"should fail if min backoff is greater than max backoff": {
			cfg: Config{
				MinBackoff: 10 * time.Second,
				MaxBackoff: 5 * time.Second,
			},
			expectedErr: ErrMinBackoffAboveMaxBackoff,
		},
	}

	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			assert.Equal(t, testData.expectedErr, testData.cfg.Validate())
		})
	}
}

func TestConfig_Seconds(t *testing.T) {
	testCases := []struct {
		name          string
		retryAttempt  string
		cfg           Config
		minRetryAfter int
		maxRetryAfter int
	}{
		{
			name:          "no Retry-Attempt set, default Retry-Attempt to 1",
			cfg:           Config{MinBackoff: 5 * time.Second, MaxBackoff: 8 * time.Second},
			minRetryAfter: 5,
			maxRetryAfter: 7,
		},
		{
			name:          "Retry-Attempt is not an integer, default Retry-Attempt to 1",
			retryAttempt:  "not-an-integer",
			cfg:           Config{MinBackoff: 3 * time.Second, MaxBackoff: 8 * time.Second},
			minRetryAfter: 3,
			maxRetryAfter: 4,
		},
		{
			name:          "Retry-Attempt is float, default Retry-Attempt to 1",
			retryAttempt:  "3.50",
			cfg:           Config{MinBackoff: 2 * time.Second, MaxBackoff: 64 * time.Second},
			minRetryAfter: 2,
			maxRetryAfter: 3,
		},
		{
			name:          "Retry-Attempt a list of integers, default Retry-Attempt to 1",
			retryAttempt:  "[1, 2, 3]",
			cfg:           Config{MinBackoff: 1 * time.Second, MaxBackoff: 64 * time.Second},
			minRetryAfter: 1,
			maxRetryAfter: 3,
		},
		{
			name:          "Retry-Attempt is negative, default Retry-Attempt to 1",
			retryAttempt:  "-1",
			cfg:           Config{MinBackoff: 4 * time.Second, MaxBackoff: 16 * time.Second},
			minRetryAfter: 4,
			maxRetryAfter: 6,
		},
		{
			name:          "valid Retry-Attempt set to 2",
			retryAttempt:  "2",
			cfg:           Config{MinBackoff: 2 * time.Second, MaxBackoff: 64 * time.Second},
			minRetryAfter: 4 - 0.5*4,
			maxRetryAfter: 4 + 0.5*4,
		},
		{
			name:          "valid Retry-Attempt set to 3",
			retryAttempt:  "3",
			cfg:           Config{MinBackoff: 2 * time.Second, MaxBackoff: 64 * time.Second},
			minRetryAfter: 8 - 0.5*8,
			maxRetryAfter: 8 + 0.5*8,
		},
		{
			name:          "Retry-Attempt set higher than MaxBackoff",
			retryAttempt:  "8",
			cfg:           Config{MinBackoff: 3 * time.Second, MaxBackoff: 8 * time.Second},
			minRetryAfter: 8 * 0.5,
			maxRetryAfter: 8,
		},
		{
			name:          "Retry-Attempt set to a very high value (MaxInt64)",
			retryAttempt:  "9223372036854775807",
			cfg:           Config{MinBackoff: 3 * time.Second, MaxBackoff: 8 * time.Second},
			minRetryAfter: 4,
			maxRetryAfter: 8,
		},
		{
			name:          "Retry-Attempt set to a too high value fails to parse the value (MaxInt64+1)",
			retryAttempt:  "9223372036854775808",
			cfg:           Config{MinBackoff: 3 * time.Second, MaxBackoff: 8 * time.Second},
			minRetryAfter: 2,
			maxRetryAfter: 4,
		},
		{
			name:          "MinBackoff and MaxBackoff set to <1s",
			retryAttempt:  "3",
			cfg:           Config{MinBackoff: 3 * time.Millisecond, MaxBackoff: 8 * time.Millisecond},
			minRetryAfter: 0,
			maxRetryAfter: 0,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			retryAfter := tc.cfg.Seconds(tc.retryAttempt)

			retryAfterInt, err := strconv.Atoi(retryAfter)
			assert.NoError(t, err)
			assert.GreaterOrEqual(t, retryAfterInt, tc.minRetryAfter)
			assert.LessOrEqual(t, retryAfterInt, tc.maxRetryAfter)
		})
	}
}

func TestConfig_RegisterRetryTargetHeaderFlag(t *testing.T) {
	newFlagSet := func(cfg *Config) *flag.FlagSet {
		fs := flag.NewFlagSet("test", flag.PanicOnError)
		cfg.RegisterFlagsWithPrefix("retry-after-header.", fs, false, "429 errors")
		cfg.RegisterRetryTargetHeaderFlag("retry-target-header.enabled", fs)
		return fs
	}

	var defaults Config
	require.NoError(t, newFlagSet(&defaults).Parse(nil))
	assert.False(t, defaults.RetryTargetHeaderEnabled)

	var enabled Config
	require.NoError(t, newFlagSet(&enabled).Parse([]string{"-retry-target-header.enabled=true"}))
	assert.True(t, enabled.RetryTargetHeaderEnabled)
	assert.False(t, enabled.Enabled, "the retry target flag must not enable the Retry-After header")
}
