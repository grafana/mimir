// SPDX-License-Identifier: AGPL-3.0-only

package requestoptions

import (
	"testing"

	"github.com/stretchr/testify/require"

	apierror "github.com/grafana/mimir/pkg/api/error"
)

func TestParseUseStartTimestamps(t *testing.T) {
	tests := []struct {
		name            string
		header          string
		expectedPointer *bool
		expectedError   string
	}{
		{name: "absent"},
		{name: "disabled", header: "false", expectedPointer: new(false)},
		{name: "enabled", header: "true", expectedPointer: new(true)},
		{name: "uppercase enabled", header: "TRUE", expectedPointer: new(true)},
		{name: "numeric enabled", header: "1", expectedPointer: new(true)},
		{name: "numeric disabled", header: "0", expectedPointer: new(false)},
		{name: "invalid", header: "invalid", expectedError: `invalid value "invalid" for X-Prometheus-Use-Start-Timestamps header: must be a boolean`},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parsed, err := ParseUseStartTimestamps(tc.header)
			if tc.expectedError != "" {
				require.EqualError(t, err, tc.expectedError)
				require.Equal(t, apierror.TypeBadData, apierror.TypeForError(err, apierror.TypeNone))
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectedPointer, parsed)
		})
	}
}
