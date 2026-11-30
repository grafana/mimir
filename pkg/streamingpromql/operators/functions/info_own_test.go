// SPDX-License-Identifier: AGPL-3.0-only

package functions

import (
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"

	querierapi "github.com/grafana/mimir/pkg/querier/api"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

// Distinct inner series whose labels' hashes collide both take the join, by a collision, since the hash can't tell which
// of them a looked-up series with that hash is; an inner series whose hash is its own still matches. The hash collides
// a and b, which real hashes do at 64-bit odds only.
func TestOwnMatchByHash_InnerSeriesCollision(t *testing.T) {
	a := labels.FromStrings("__name__", "up", "instance", "x", "job", "a")
	b := labels.FromStrings("__name__", "up", "instance", "y", "job", "b")
	c := labels.FromStrings("__name__", "up", "instance", "z", "job", "c")
	hash := func(lbls labels.Labels) uint64 {
		if lbls.Get("job") == "c" {
			return 2
		}
		return 1
	}
	series := []querierapi.NativeSeriesResource{{LabelsHash: 1}, {LabelsHash: 2}}
	inner := []types.SeriesMetadata{{Labels: a}, {Labels: b}, {Labels: c}}
	match := ownMatchByHash(series, inner, []int{0, 1, 2}, hash)

	for i, want := range []int{ownMatchCollided, ownMatchCollided, 1} {
		j, found := match(i)
		require.True(t, found)
		require.Equal(t, want, j, inner[i].Labels.String())
	}
}
