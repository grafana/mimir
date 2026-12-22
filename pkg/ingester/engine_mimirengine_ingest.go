// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/storage/mimirengine"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/validation"
)

func (e mimirengineEngine) Ingest(ctx *ingestContext, timeseries []mimirpb.PreallocTimeseries) error {
	minTime, maxTime := mimirengineAppendTimeBounds(ctx)
	histogramsEnabled := ctx.i.limits.NativeHistogramsIngestionEnabled(ctx.userID)
	exemplarsEnabled := ctx.i.limits.MaxGlobalExemplarsPerUser(ctx.userID) > 0
	var floats, remaining []int
	for index, series := range timeseries {
		if len(series.Samples) > 0 && series.CreatedTimestamp == 0 &&
			(!histogramsEnabled || len(series.Histograms) == 0) &&
			(!exemplarsEnabled || len(series.Exemplars) == 0) {
			floats = append(floats, index)
		} else {
			remaining = append(remaining, index)
		}
	}

	if len(floats) > 0 {
		sink := newMimirEngineFloatSink(ctx, func(index int) []mimirpb.LabelAdapter { return timeseries[index].Labels })

		leftover, ingested, err := e.AppendFloats(timeseries, floats, remaining, minTime, maxTime, ctx.startAppend.UnixMilli(), ctx.isOTLP, sink)
		ctx.stats.succeededSamplesCount += ingested
		if err != nil {
			return err
		}
		remaining = append(remaining, leftover...)
	}
	if len(remaining) == 0 {
		return finishMimirEngineFastIngest(ctx)
	}
	// Exemplars can refer to series created by an earlier entry in the same request.
	slices.Sort(remaining)
	selected := make([]mimirpb.PreallocTimeseries, len(remaining))
	for i, index := range remaining {
		selected[i] = timeseries[index]
	}
	return e.ingestThroughAppender(ctx, selected)
}

func (e mimirengineEngine) ReadRecord(content []byte, version int) directIngestRecord {
	if version != 2 {
		return nil
	}
	record, err := mimirengine.ReadRW2(content, ingest.V2CommonSymbols.GetSlice(), ingest.V2RecordSymbolOffset)
	if err != nil {
		return nil
	}
	if !record.Complete() {
		record.Release()
		return nil
	}
	return mimirengineRecord{RW2Record: record, engine: e, recordSize: int64(len(content))}
}

type mimirengineRecord struct {
	*mimirengine.RW2Record
	engine     mimirengineEngine
	recordSize int64
}

func (r mimirengineRecord) size() int64                             { return r.recordSize }
func (r mimirengineRecord) numSeries() int                          { return r.Len() }
func (r mimirengineRecord) metadata() []*mimirpb.MetricMetadata     { return r.Metadata() }
func (r mimirengineRecord) minTimestamp() int64                     { return r.MinTimestamp() }
func (r mimirengineRecord) source() mimirpb.WriteRequest_SourceEnum { return r.Source() }

func (r mimirengineRecord) groupLabel(limits *validation.Overrides, userID string) string {
	groupLabel := limits.SeparateMetricsGroupLabel(userID)
	if groupLabel == "" {
		return ""
	}
	return r.LabelValue(0, groupLabel)
}

var mimirengineSubsetBuffers = sync.Pool{New: func() any { return new([]byte) }}

func (r mimirengineRecord) ingest(ctx *ingestContext, _ tenantEngine) error {
	minTime, maxTime := mimirengineAppendTimeBounds(ctx)
	sink := newMimirEngineFloatSink(ctx, func(index int) []mimirpb.LabelAdapter {
		labels, _ := r.Series(index)
		return labels
	})

	leftover, ingested, err := r.engine.AppendRW2(r.RW2Record, minTime, maxTime, ctx.startAppend.UnixMilli(), ctx.isOTLP, sink)
	ctx.stats.succeededSamplesCount += ingested
	if err != nil {
		return err
	}
	if len(leftover) == 0 {
		return finishMimirEngineFastIngest(ctx)
	}

	slices.Sort(leftover)
	buffer := mimirengineSubsetBuffers.Get().(*[]byte)
	defer mimirengineSubsetBuffers.Put(buffer)
	*buffer = r.Subset(leftover, (*buffer)[:0])
	var request mimirpb.PreallocWriteRequest
	defer func() {
		request.FreeBuffer()
		mimirpb.ReuseSlice(request.Timeseries)
	}()
	if err := ingest.DeserializeRecordContent(*buffer, &request, 2); err != nil {
		return fmt.Errorf("decode remaining series: %w", err)
	}
	return r.engine.ingestThroughAppender(ctx, request.Timeseries)
}

func mimirengineAppendTimeBounds(ctx *ingestContext) (int64, int64) {
	limits := ctx.i.limits
	minTime := int64(math.MinInt64)
	if grace := limits.PastGracePeriod(ctx.userID); grace > 0 {
		minTime = ctx.startAppend.Add(-grace).Add(-limits.OutOfOrderTimeWindow(ctx.userID)).UnixMilli()
	}
	return minTime, ctx.startAppend.Add(limits.CreationGracePeriod(ctx.userID)).UnixMilli()
}

func finishMimirEngineFastIngest(ctx *ingestContext) error {
	ctx.i.metrics.appenderAddDuration.Observe(time.Since(ctx.startAppend).Seconds())
	ctx.i.metrics.appenderCommitDuration.Observe(0)
	return nil
}

func (e mimirengineEngine) ingestThroughAppender(ctx *ingestContext, timeseries []mimirpb.PreallocTimeseries) error {
	app := e.Appender(ctx)
	minTime, minTimeAvailable := e.Head().MinInOrderAppendTime()
	var ingested []mimirengine.IngestedSeries
	err := ctx.i.pushSamplesToAppender(
		ctx.userID, timeseries, app, ctx.startAppend, ctx.stats, ctx.errProcessor,
		ctx.updateFirstPartial, nil, ctx.i.limits.OutOfOrderTimeWindow(ctx.userID),
		minTimeAvailable, minTime, ctx.isOTLP, func(ref storage.SeriesRef, buckets int) {
			ingested = append(ingested, mimirengine.IngestedSeries{Ref: ref, HistogramBuckets: buckets})
		},
	)
	if err != nil {
		if rollbackErr := app.Rollback(); rollbackErr != nil {
			err = errors.Join(err, fmt.Errorf("roll back the appender: %w", rollbackErr))
		}
		return err
	}

	startCommit := time.Now()
	ctx.i.metrics.appenderAddDuration.Observe(startCommit.Sub(ctx.startAppend).Seconds())
	if err := app.Commit(); err != nil {
		return err
	}
	ctx.i.metrics.appenderCommitDuration.Observe(time.Since(startCommit).Seconds())
	// The same request may already have drops from the float path.
	dropped := app.CommitStats().DiscardedSamples
	total := &ctx.stats.commitDroppedSamples
	if total.SameTimestampSameValue == nil && total.SameTimestampDifferentValue == nil {
		*total = dropped
	} else {
		total.SameTimestampSameValue = append(total.SameTimestampSameValue, dropped.SameTimestampSameValue...)
		total.SameTimestampDifferentValue = append(total.SameTimestampDifferentValue, dropped.SameTimestampDifferentValue...)
	}
	e.MarkIngested(ingested, ctx.startAppend.UnixMilli(), ctx.isOTLP)
	return nil
}

type mimirengineFloatSink struct {
	ctx    *ingestContext
	labels func(index int) []mimirpb.LabelAdapter
}

func newMimirEngineFloatSink(ctx *ingestContext, labels func(int) []mimirpb.LabelAdapter) mimirengineFloatSink {
	return mimirengineFloatSink{ctx: ctx, labels: labels}
}

func (s mimirengineFloatSink) Error(index int, err error, timestampMs int64) bool {
	soft := s.ctx.errProcessor.ProcessErr(err, timestampMs, s.labels(index))
	// Like pushSamplesToAppender, drop a sample older than the past grace period without failing the push, though the
	// processor has no case for it: as a server error, the partition would retry the record forever.
	return soft || errors.Is(err, globalerror.SampleTooFarInPast)
}

func (s mimirengineFloatSink) DiscardedSamples(dropped storage.DiscardedSampleStats) {
	s.ctx.stats.commitDroppedSamples = dropped
}

func (s mimirengineFloatSink) NeedsLabels() bool                              { return false }
func (s mimirengineFloatSink) Ingested(int, labels.Labels, storage.SeriesRef) {}

var _ tenantEngine = mimirengineEngine{}
var _ directIngestRecord = mimirengineRecord{}
