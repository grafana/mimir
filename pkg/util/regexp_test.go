// SPDX-License-Identifier: AGPL-3.0-only

package util

import (
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
)

// The regexp parser factors out common prefixes of alternatives. It must not treat a case-insensitive
// prefix and the same case-sensitive one as equal.
func TestFastRegexMatcher_CaseInsensitiveAlternativePrefix(t *testing.T) {
	testCases := []struct {
		pattern, value string
		expected       bool
	}{
		{pattern: `(?i:a)x|A`, value: "A", expected: true},
		{pattern: `(?i:a)x|A`, value: "ax", expected: true},
		{pattern: `(?i:a)x|A`, value: "AX", expected: false},
		{pattern: `(?i:a)x|A`, value: "a", expected: false},
		{pattern: `(?i:api)-.*|API.*`, value: "API", expected: true},
		{pattern: `(?i:api)-.*|API.*`, value: "api-1", expected: true},
		{pattern: `(?i:api)-.*|API.*`, value: "api", expected: false},
		{pattern: `API.*|(?i:api)-.*`, value: "api-1", expected: true},
		{pattern: `K(?i).b|K\s.*`, value: "K b", expected: true},
	}

	for _, tc := range testCases {
		t.Run(tc.pattern+"/"+tc.value, func(t *testing.T) {
			m, err := labels.NewFastRegexMatcher(tc.pattern)
			require.NoError(t, err)
			require.Equal(t, tc.expected, m.MatchString(tc.value))
		})
	}
}
