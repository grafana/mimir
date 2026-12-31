// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	apierror "github.com/grafana/mimir/pkg/api/error"
)

func TestQueryMiddleware_Errors(t *testing.T) {
	tests := map[string]struct {
		err              error
		expectedErrorMsg string
	}{
		"err-mimir-max-total-query-length has a correct message": {
			err:              newMaxTotalQueryLengthError(time.Hour, time.Minute),
			expectedErrorMsg: "the total query time range exceeds the limit (query length: 1h0m0s, limit: 1m0s) (err-mimir-max-total-query-length). To adjust the related per-tenant limit, configure -query-frontend.max-total-query-length, or contact your service administrator.",
		},
		"err-mimir-max-query-expression-size-bytes has a correct message": {
			err:              newMaxQueryExpressionSizeBytesError(10, 20),
			expectedErrorMsg: "the raw query size in bytes exceeds the limit (query size: 10, limit: 20) (err-mimir-max-query-expression-size-bytes). To adjust the related per-tenant limit, configure -query-frontend.max-query-expression-size-bytes, or contact your service administrator.",
		},
		"err-mimir-query-blocked has a correct message": {
			err:              newQueryBlockedError(""),
			expectedErrorMsg: "the request has been blocked by the cluster administrator (err-mimir-query-blocked)",
		},
		"err-mimir-query-blocked has a correct message with reason": {
			err:              newQueryBlockedError("because the query appears to be misconfigured"),
			expectedErrorMsg: "the request has been blocked by the cluster administrator because the query appears to be misconfigured (err-mimir-query-blocked)",
		},
		"err-mimir-query-limited has a correct message": {
			err:              newQueryLimitedError(time.Minute, "tenant-a", ""),
			expectedErrorMsg: "the query has been limited by the cluster administrator, and is being run more frequently than the allowed frequency 1m0s against tenant tenant-a (err-mimir-query-limited)",
		},
		"err-mimir-query-limited has a correct message with reason": {
			err:              newQueryLimitedError(time.Minute, "tenant-a", "the query is expensive and should not run more than once a minute"),
			expectedErrorMsg: "the query has been limited by the cluster administrator, and is being run more frequently than the allowed frequency 1m0s against tenant tenant-a the query is expensive and should not run more than once a minute (err-mimir-query-limited)",
		},
	}
	for testName, testData := range tests {
		t.Run(testName, func(t *testing.T) {
			assert.Equal(t, testData.expectedErrorMsg, testData.err.Error())
		})
	}
}

func TestNewQueryLimitedError_RetryAfter(t *testing.T) {
	require.Equal(t, apierror.RetryAfterWait{Wait: 5 * time.Minute}, apierror.RetryHintFromError(newQueryLimitedError(5*time.Minute, "tenant-a", "")))
	require.Nil(t, apierror.RetryHintFromError(newQueryLimitedError(0, "tenant-a", "")), "an allowed frequency of 0 gives no wait to send")
	require.Empty(t, apierror.RetryTargetFromError(newQueryLimitedError(5*time.Minute, "tenant-a", "")), "a limited query must never be retried in another zone")
}
