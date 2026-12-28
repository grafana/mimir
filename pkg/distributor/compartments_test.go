// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
)

func TestIndexesByReadCompartment(t *testing.T) {
	userID := "user-1"

	req := &mimirpb.WriteRequest{
		Timeseries: []mimirpb.PreallocTimeseries{
			makeTimeseries([]string{model.MetricNameLabel, "metric_a"}, makeSamples(1000, 1), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "metric_b"}, makeSamples(1000, 2), nil, nil),
			makeTimeseries([]string{model.MetricNameLabel, "metric_c"}, makeSamples(1000, 3), nil, nil),
		},
		Metadata: []*mimirpb.MetricMetadata{
			{MetricFamilyName: "metric_a", Type: mimirpb.COUNTER},
			{MetricFamilyName: "metric_b", Type: mimirpb.GAUGE},
		},
	}

	t.Run("groups items by compartment, keeping series+metadata of a metric together", func(t *testing.T) {
		router := compartmentsTestRouter(3)

		indexes, initialMetadataIndex := indexesByReadCompartment(router, userID, req)
		assert.Equal(t, 3, initialMetadataIndex)
		require.Len(t, indexes, 3)

		// metric_a: series index 0, metadata index 3. metric_b: series index 1, metadata index 4.
		itemMetricNames := []string{"metric_a", "metric_b", "metric_c", "metric_a", "metric_b"}
		expectedIndexes := make([][]int, 3)
		for idx, metricName := range itemMetricNames {
			compartment := router.CompartmentForMetric(userID, metricName)
			expectedIndexes[compartment] = append(expectedIndexes[compartment], idx)
		}
		assert.Equal(t, expectedIndexes, indexes)

		for _, compartmentIndexes := range indexes {
			assert.Equal(t, slices.Contains(compartmentIndexes, 0), slices.Contains(compartmentIndexes, 3), "metric_a series and metadata must share a compartment")
			assert.Equal(t, slices.Contains(compartmentIndexes, 1), slices.Contains(compartmentIndexes, 4), "metric_b series and metadata must share a compartment")
		}
	})

	t.Run("series without __name__ are assigned a deterministic compartment", func(t *testing.T) {
		noNameReq := &mimirpb.WriteRequest{
			Timeseries: []mimirpb.PreallocTimeseries{
				makeTimeseries([]string{"foo", "bar"}, makeSamples(1000, 1), nil, nil),
			},
		}

		indexes, _ := indexesByReadCompartment(compartmentsTestRouter(3), userID, noNameReq)

		total := 0
		for _, compartmentIndexes := range indexes {
			total += len(compartmentIndexes)
		}
		assert.Equal(t, 1, total)
	})
}

func TestReadCompartmentRequestsError(t *testing.T) {
	const totalSeries = 10

	badDataErr := newPartitionPushError(errors.New("bad data"), mimirpb.ERROR_CAUSE_BAD_DATA)
	otherBadDataErr := newPartitionPushError(errors.New("other bad data"), mimirpb.ERROR_CAUSE_BAD_DATA)
	unknownErr := newPartitionPushError(errors.New("unknown"), mimirpb.ERROR_CAUSE_UNKNOWN)

	t.Run("write failures", func(t *testing.T) {
		assert.False(t, isReadCompartmentWriteFailure(nil))
		assert.False(t, isReadCompartmentWriteFailure(newActiveSeriesLimitedError(5, 5, http.StatusTooManyRequests, 5)))
		assert.False(t, isReadCompartmentWriteFailure(badDataErr))
		assert.True(t, isReadCompartmentWriteFailure(unknownErr))
		assert.True(t, isReadCompartmentWriteFailure(errors.New("failed to enforce max series limit")))
	})

	t.Run("no errors", func(t *testing.T) {
		assert.NoError(t, readCompartmentRequestsError([]error{nil, nil}, totalSeries))
	})

	t.Run("adds up the max series limit rejections of all read compartments", func(t *testing.T) {
		err := readCompartmentRequestsError([]error{
			newActiveSeriesLimitedError(4, 2, http.StatusTooManyRequests, 3),
			nil,
			newActiveSeriesLimitedError(5, 5, http.StatusTooManyRequests, 7),
		}, totalSeries)

		assert.Equal(t, newActiveSeriesLimitedInReadCompartmentsError(totalSeries, 7, http.StatusTooManyRequests, 10), err)
		var limitErr activeSeriesLimitedError
		require.ErrorAs(t, err, &limitErr)
		assert.True(t, limitErr.IsSoft(), "the request is partially accepted")
	})

	t.Run("rejects the whole request when all read compartments reject all their series", func(t *testing.T) {
		err := readCompartmentRequestsError([]error{
			newActiveSeriesLimitedError(4, 4, http.StatusTooManyRequests, 4),
			newActiveSeriesLimitedError(6, 6, http.StatusTooManyRequests, 6),
		}, totalSeries)

		var limitErr activeSeriesLimitedError
		require.ErrorAs(t, err, &limitErr)
		assert.False(t, limitErr.IsSoft())
	})

	t.Run("a write error takes precedence over the max series limit rejections", func(t *testing.T) {
		err := readCompartmentRequestsError([]error{
			newActiveSeriesLimitedError(4, 2, http.StatusTooManyRequests, 3),
			badDataErr,
		}, totalSeries)

		assert.Equal(t, badDataErr, err)
	})

	t.Run("joins the write errors of all read compartments", func(t *testing.T) {
		err := readCompartmentRequestsError([]error{badDataErr, nil, otherBadDataErr}, totalSeries)

		require.ErrorIs(t, err, badDataErr)
		require.ErrorIs(t, err, otherBadDataErr)
		assert.True(t, isIngestionClientError(err))
	})
}
