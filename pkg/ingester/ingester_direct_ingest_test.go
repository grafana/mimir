// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/util/validation"
)

func TestIngester_IngestRecord(t *testing.T) {
	i := prepareHealthyIngester(t, nil)

	t.Run("decoded fallback creates tenant", func(t *testing.T) {
		const tenant = "decoded"
		ctx := user.InjectOrgID(t.Context(), tenant)
		require.Nil(t, i.getTSDB(tenant))

		req := mockWriteRequest(t, labels.FromStrings("__name__", "fallback"), 1, time.Now().UnixMilli())
		defer mimirpb.ReuseSlice(req.Timeseries)
		content, err := req.Marshal()
		require.NoError(t, err)
		require.NoError(t, i.IngestRecord(ctx, content, 1))
		require.EqualValues(t, 1, i.getTSDB(tenant).Head().NumSeries())
	})

	t.Run("malformed record", func(t *testing.T) {
		const tenant = "malformed"
		ctx := user.InjectOrgID(t.Context(), tenant)
		require.ErrorIs(t, i.IngestRecord(ctx, []byte{0xff}, 1), ingest.ErrMalformedRecord)
		require.Nil(t, i.getTSDB(tenant))
	})

	t.Run("unsupported record version", func(t *testing.T) {
		const tenant = "unsupported"
		ctx := user.InjectOrgID(t.Context(), tenant)
		req := mockWriteRequest(t, labels.FromStrings("__name__", "unsupported"), 1, time.Now().UnixMilli())
		defer mimirpb.ReuseSlice(req.Timeseries)
		content, err := req.Marshal()
		require.NoError(t, err)

		// The consumer skips a record on the first error and picks the skip reason from the second.
		err = i.IngestRecord(ctx, content, 99)
		require.ErrorIs(t, err, ingest.ErrMalformedRecord)
		require.ErrorAs(t, err, &ingest.UnsupportedRecordVersionError{})
		require.Nil(t, i.getTSDB(tenant))
	})

	t.Run("direct ingest and fallback for an existing tenant", func(t *testing.T) {
		const tenant = "direct"
		ctx := user.InjectOrgID(t.Context(), tenant)
		req := mockWriteRequest(t, labels.FromStrings("__name__", "direct"), 1, time.Now().UnixMilli())
		defer mimirpb.ReuseSlice(req.Timeseries)

		db, err := i.createTSDB(tenant, 0)
		require.NoError(t, err)
		record := &testDirectIngestRecord{decoded: req, engine: db.engine()}
		db.db = testDirectIngestEngine{tenantEngine: db.engine(), record: record, content: "direct"}

		i.tsdbsMtx.Lock()
		i.tsdbs[tenant] = db
		i.tsdbsMtx.Unlock()

		fallback := mockWriteRequest(t, labels.FromStrings("__name__", "fallback"), 1, time.Now().UnixMilli())
		defer mimirpb.ReuseSlice(fallback.Timeseries)
		content, err := fallback.Marshal()
		require.NoError(t, err)

		consumer := ingest.NewPusherConsumer(i, ingest.KafkaConfig{},
			ingest.NewPusherConsumerMetrics(prometheus.NewPedanticRegistry()), log.NewNopLogger(),
			ingest.WithRecordIngester(i))
		records := []*kgo.Record{
			{
				Context: t.Context(),
				Key:     []byte(tenant),
				Headers: []kgo.RecordHeader{ingest.RecordVersionHeader(2)},
				// These bytes only work through the fake engine's ReadRecord.
				Value: []byte("direct"),
			},
			{
				Context: t.Context(),
				Key:     []byte(tenant),
				Headers: []kgo.RecordHeader{ingest.RecordVersionHeader(1)},
				Value:   content,
			},
		}
		require.NoError(t, consumer.Consume(t.Context(), slices.Values(records)))
		require.Equal(t, 1, record.ingests)
		require.Equal(t, 1, record.releases)
		require.EqualValues(t, 2, db.Head().NumSeries())

		db.stateMtx.Lock()
		db.state = forceCompacting
		db.forcedCompactionMaxTime = math.MaxInt64
		db.stateMtx.Unlock()
		defer func() {
			db.stateMtx.Lock()
			db.state = active
			db.stateMtx.Unlock()
		}()

		require.ErrorContains(t, i.IngestRecord(ctx, []byte("direct"), 2), errTSDBForcedCompaction.Error())
		require.Equal(t, 1, record.ingests)
		require.Equal(t, 2, record.releases)
	})
}

func TestIngester_IngestRecordByteLimit(t *testing.T) {
	var maxPushBytes atomic.Int64
	cfg := defaultIngesterTestConfig(t)
	cfg.InstanceLimitsFn = func() *InstanceLimits {
		return &InstanceLimits{MaxInflightPushRequestsBytes: maxPushBytes.Load()}
	}
	r := createAndStartRing(t, cfg.IngesterRing.ToRingConfig())
	i, _, _ := createTestIngesterWithIngestStorage(t, &cfg, validation.NewOverrides(defaultLimitsTestConfig(), nil), r, nil, nil)
	startAndWaitHealthy(t, i, r)

	now := time.Now().UnixMilli()
	series := func(name, value string, timestamp int64) mimirpb.PreallocTimeseries {
		return mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels:  []mimirpb.LabelAdapter{{Name: "__name__", Value: name}, {Name: "label", Value: value}},
			Samples: []mimirpb.Sample{{TimestampMs: timestamp, Value: 1}},
		}}
	}
	encode := func(t *testing.T, req *mimirpb.WriteRequest, version int) []byte {
		t.Helper()
		records, _, err := ingest.RecordSerializerFromVersion(version).ToRecords("test", 0, "tenant", req, 1<<20)
		require.NoError(t, err)
		require.Len(t, records, 1)
		return records[0].Value
	}

	t.Run("oversized raw record uses the decoded split", func(t *testing.T) {
		const tenant = "raw"
		ctx := user.InjectOrgID(t.Context(), tenant)
		db, err := i.createTSDB(tenant, 0)
		require.NoError(t, err)

		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			series("first", strings.Repeat("a", 100), now),
			series("second", strings.Repeat("b", 100), now),
		}}
		content := encode(t, req, 2)
		single := &mimirpb.WriteRequest{Timeseries: req.Timeseries[1:]}
		maxPushBytes.Store(int64(single.Size()))
		t.Cleanup(func() { maxPushBytes.Store(0) })
		require.Greater(t, int64(len(content)), maxPushBytes.Load())

		record := &testDirectIngestRecord{decoded: req, engine: db.engine()}
		db.db = testDirectIngestEngine{tenantEngine: db.engine(), record: record, content: string(content)}
		i.tsdbsMtx.Lock()
		i.tsdbs[tenant] = db
		i.tsdbsMtx.Unlock()

		require.NoError(t, i.IngestRecord(ctx, content, 2))
		require.Zero(t, record.ingests)
		require.Zero(t, record.releases)
		require.EqualValues(t, 2, db.Head().NumSeries())
	})

	t.Run("engine-reported size exceeds the limit despite fitting on the wire", func(t *testing.T) {
		const tenant = "expanded"
		ctx := user.InjectOrgID(t.Context(), tenant)
		value := strings.Repeat("shared", 60)
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			series("first", value, now),
			series("second", value, now),
		}}
		content := encode(t, req, 2)
		single := &mimirpb.WriteRequest{Timeseries: req.Timeseries[1:]}
		maxPushBytes.Store(int64(max(len(content), single.Size())))
		t.Cleanup(func() { maxPushBytes.Store(0) })
		require.LessOrEqual(t, int64(len(content)), maxPushBytes.Load())
		require.Greater(t, int64(req.Size()), maxPushBytes.Load())

		db, err := i.createTSDB(tenant, 0)
		require.NoError(t, err)
		record := &testDirectIngestRecord{decoded: req, engine: db.engine()}
		db.db = testDirectIngestEngine{tenantEngine: db.engine(), record: record, content: string(content)}
		i.tsdbsMtx.Lock()
		i.tsdbs[tenant] = db
		i.tsdbsMtx.Unlock()

		require.NoError(t, i.IngestRecord(ctx, content, 2))
		require.Zero(t, record.ingests)
		require.Equal(t, 1, record.releases)
		require.EqualValues(t, 2, db.Head().NumSeries())
	})

	t.Run("oversized entry leaves the whole record unapplied", func(t *testing.T) {
		const tenant = "oversized-entry"
		ctx := user.InjectOrgID(t.Context(), tenant)
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			series("fits", "value", now),
			series("too_big", strings.Repeat("a", 200), now),
		}}
		maxPushBytes.Store(128)
		t.Cleanup(func() { maxPushBytes.Store(0) })

		err := i.IngestRecord(ctx, encode(t, req, 1), 1)
		require.ErrorContains(t, err, "above the limit of 128 bytes")
		require.False(t, mimirpb.IsClientError(err))
		require.Nil(t, i.getTSDB(tenant))
	})

	t.Run("temporary contention still returns a retryable error", func(t *testing.T) {
		const tenant = "contended"
		ctx := user.InjectOrgID(t.Context(), tenant)
		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			series("fits_exactly", "value", now),
		}}
		content := encode(t, req, 1)
		maxPushBytes.Store(int64(req.Size()))
		t.Cleanup(func() { maxPushBytes.Store(0) })

		i.inflightPushRequestsBytes.Add(1)
		err := i.IngestRecord(ctx, content, 1)
		i.inflightPushRequestsBytes.Sub(1)
		require.ErrorContains(t, err, errMaxInflightRequestsBytesReached.Error())
		require.False(t, mimirpb.IsClientError(err))
		require.Nil(t, i.getTSDB(tenant))

		require.NoError(t, i.IngestRecord(ctx, content, 1))
		require.EqualValues(t, 1, i.getTSDB(tenant).Head().NumSeries())
	})

	t.Run("client error in one part does not drop later writes", func(t *testing.T) {
		const tenant = "client-error"
		ctx := user.InjectOrgID(t.Context(), tenant)
		initial := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			series("existing", strings.Repeat("a", 100), now),
		}}
		require.NoError(t, i.IngestRecord(ctx, encode(t, initial, 1), 1))

		req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{
			series("existing", strings.Repeat("a", 100), now-1),
			series("accepted", strings.Repeat("b", 100), now),
		}}
		single := &mimirpb.WriteRequest{Timeseries: req.Timeseries[:1]}
		maxPushBytes.Store(int64(single.Size()))
		t.Cleanup(func() { maxPushBytes.Store(0) })

		err := i.IngestRecord(ctx, encode(t, req, 1), 1)
		require.ErrorContains(t, err, "err-mimir-sample-out-of-order")
		require.True(t, mimirpb.IsClientError(err))
		require.EqualValues(t, 2, i.getTSDB(tenant).Head().NumSeries())
	})
}

type testDirectIngestEngine struct {
	tenantEngine
	record  *testDirectIngestRecord
	content string
}

func (e testDirectIngestEngine) ReadRecord(content []byte, version int) directIngestRecord {
	if version == 2 && string(content) == e.content {
		return e.record
	}
	return nil
}

type testDirectIngestRecord struct {
	decoded *mimirpb.WriteRequest
	engine  tenantEngine

	ingests, releases int
}

func (r *testDirectIngestRecord) size() int64                             { return int64(r.decoded.Size()) }
func (r *testDirectIngestRecord) numSeries() int                          { return len(r.decoded.Timeseries) }
func (r *testDirectIngestRecord) metadata() []*mimirpb.MetricMetadata     { return r.decoded.Metadata }
func (r *testDirectIngestRecord) minTimestamp() int64                     { return r.decoded.MinTimestamp() }
func (r *testDirectIngestRecord) source() mimirpb.WriteRequest_SourceEnum { return r.decoded.Source }
func (r *testDirectIngestRecord) groupLabel(limits *validation.Overrides, userID string) string {
	return validation.GroupLabel(limits, userID, r.decoded.Timeseries)
}

func (r *testDirectIngestRecord) ingest(ctx *ingestContext, _ tenantEngine) error {
	r.ingests++
	return r.engine.Ingest(ctx, r.decoded.Timeseries)
}

func (r *testDirectIngestRecord) Release() { r.releases++ }
