// SPDX-License-Identifier: AGPL-3.0-only

package validation

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
)

func TestGroupLabelFromLabels(t *testing.T) {
	labels := []mimirpb.LabelAdapter{{Name: "job", Value: "api"}, {Name: "group", Value: "blue"}}
	require.Equal(t, "blue", GroupLabelFromLabels("group", labels))
	require.Empty(t, GroupLabelFromLabels("unknown", labels))
	require.Empty(t, GroupLabelFromLabels("", labels))
	require.Empty(t, GroupLabelFromLabels("group", nil))
}
