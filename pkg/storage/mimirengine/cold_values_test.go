// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestColdLabelValuesRespectTenantTimeAndBlockMembership(t *testing.T) {
	block, err := writeColdBlock(t.TempDir(), 1, []frozenSeries{
		frozen("a", [][2]string{{"__name__", "up"}, {"id", "alpha_old"}, {"pod", "alpha"}}, [2]int64{1, 2}),
		frozen("a", [][2]string{{"__name__", "up"}, {"id", "alpha_new"}, {"pod", "alpha"}}, [2]int64{50, 60}),
		frozen("a", [][2]string{{"__name__", "up"}, {"id", "beta"}, {"pod", "beta"}}, [2]int64{1, 2}),
		frozen("a", [][2]string{{"__name__", "up"}, {"id", "gamma"}, {"pod", "gamma"}}, [2]int64{1, 2}),
		frozen("a", [][2]string{{"__name__", "up"}, {"id", "empty"}, {"pod", ""}}, [2]int64{1, 2}),
		frozen("a", [][2]string{{"__name__", "up"}, {"id", "absent"}}, [2]int64{1, 2}),
		frozen("b", [][2]string{{"__name__", "up"}, {"pod", "other_tenant"}}, [2]int64{1, 2}),
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, block.close()) })
	for _, window := range []struct {
		name       string
		start, end int64
		want       []string
	}{
		{"range_all", 0, 100, []string{"", "alpha", "beta", "gamma"}},
		{"range_old", 0, 3, []string{"", "alpha", "beta", "gamma"}},
		{"range_new", 50, 60, []string{"alpha"}},
		{"range_gap", 10, 20, nil},
	} {
		for _, matcher := range []LabelMatcher{
			{Type: MatchEqual, Name: "pod", Value: "alpha"},
			{Type: MatchEqual, Name: "pod", Value: "beta"},
			{Type: MatchEqual, Name: "pod", Value: "missing"},
			{Type: MatchEqual, Name: "pod", Value: ""},
			{Type: MatchRegex, Name: "pod", Value: "alpha|beta"},
			{Type: MatchRegex, Name: "pod", Value: "(|alpha)"},
			{Type: MatchRegex, Name: "pod", Value: "^$"},
			{Type: MatchRegex, Name: "pod", Value: "a.*"},
			{Type: MatchNotEqual, Name: "pod", Value: "beta"},
		} {
			for _, limit := range []valueLimit{0, 1, 2} {
				t.Run(fmt.Sprintf("%s/%d=%q/limit%d", window.name, matcher.Type, matcher.Value, limit), func(t *testing.T) {
					compiled, err := compileMatchers([]LabelMatcher{matcher})
					require.NoError(t, err)
					var want []string
					for _, value := range window.want {
						if compiled[0].matchesValue(value) {
							want = append(want, value)
						}
					}
					values := map[string]struct{}{}
					w := dataWindow(window.start, window.end)
					w.coldLabelValues(coldView{block}, "a", "pod", compiled, values, limit)
					count := len(want)
					if limit > 0 {
						count = min(count, int(limit))
					}
					require.Len(t, values, count)
					for value := range values {
						require.Contains(t, want, value)
					}
				})
			}
		}
	}
}

func TestColdLabelValuesVerifyPostingHashCollisions(t *testing.T) {
	series := []frozenSeries{
		frozen("tenant", [][2]string{{"__name__", "up"}, {"pod", "other"}}, [2]int64{1, 2}),
		frozen("tenant", [][2]string{{"__name__", "up"}, {"pod", "wanted"}}, [2]int64{1, 2}),
	}
	// A selective finite set takes direct postings instead of the small-dictionary fallback.
	for n := range 16 {
		series = append(series, frozen("tenant", [][2]string{{"__name__", "up"}, {"pod", fmt.Sprintf("filler-%d", n)}}, [2]int64{1, 2}))
	}
	written, err := writeColdBlock(t.TempDir(), 1, series)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, written.close()) })
	// A copy, because the block's file is mapped read-only. It is never closed: it has no mapping to release.
	block, err := parseColdBlock(1, bytes.Clone(written.data), "", false)
	require.NoError(t, err)
	table := block.tenant("tenant")
	offset, count := block.postingRef(table, "__name__", "up")
	require.Equal(t, len(series), count)
	wantedOffset, count := block.postingRef(table, "pod", "wanted")
	require.Equal(t, 1, count)
	low, high := block.nameRange(table, block.localIDs["pod"])
	for index := low; index < high; index++ {
		_, _, entryOffset := block.entry(table, index)
		if entryOffset == wantedOffset {
			// A hash collision puts rejected values before the requested value in one bucket.
			binary.LittleEndian.PutUint32(block.data[table.postingsTable+index*16+12:], offset)
		}
	}
	w := dataWindow(0, 10)
	for _, matcher := range []LabelMatcher{
		{Type: MatchEqual, Name: "pod", Value: "wanted"},
		{Type: MatchRegex, Name: "pod", Value: "wanted|missing"},
	} {
		t.Run(matcher.Value, func(t *testing.T) {
			compiled, err := compileMatchers([]LabelMatcher{matcher})
			require.NoError(t, err)
			values := map[string]struct{}{}
			w.coldLabelValues(coldView{block}, "tenant", "pod", compiled, values, 0)
			require.Equal(t, []string{"wanted"}, sortedKeys(values))
		})
	}
}
