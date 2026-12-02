// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"math"
	"slices"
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

	t.Run("direct ingest and fallback for an existing tenant", func(t *testing.T) {
		const tenant = "direct"
		ctx := user.InjectOrgID(t.Context(), tenant)
		req := mockWriteRequest(t, labels.FromStrings("__name__", "direct"), 1, time.Now().UnixMilli())
		defer mimirpb.ReuseSlice(req.Timeseries)

		db, err := i.createTSDB(tenant, 0, true)
		require.NoError(t, err)
		record := &testDirectIngestRecord{decoded: req, engine: db.engine()}
		db.db = testDirectIngestEngine{tenantEngine: db.engine(), record: record}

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

type testDirectIngestEngine struct {
	tenantEngine
	record *testDirectIngestRecord
}

func (e testDirectIngestEngine) ReadRecord(content []byte, version int) directIngestRecord {
	if version == 2 && string(content) == "direct" {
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
