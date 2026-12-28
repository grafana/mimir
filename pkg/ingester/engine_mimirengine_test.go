// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/services"
	"github.com/grafana/dskit/test"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/atomic"
	"google.golang.org/grpc"

	asmodel "github.com/grafana/mimir/pkg/ingester/activeseries/model"
	"github.com/grafana/mimir/pkg/ingester/client"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/storage/mimirengine"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/util/validation"
)

// Without a WAL, a tenant the engine opens without a clean shutdown's snapshot lost its head: the
// ingester then replays Kafka from the retention period rather than from the stored offset.
func TestIngester_MimirEngineResetsKafkaOffsetsAfterUncleanShutdown(t *testing.T) {
	for name, clean := range map[string]bool{"clean shutdown": true, "unclean shutdown": false} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			engine, err := mimirengine.OpenEngine(filepath.Join(dataDir, userID), userID, mimirengine.EngineOptions{Shards: 2})
			require.NoError(t, err)
			app := engine.Appender(context.Background())
			_, err = app.Append(0, labels.FromStrings(model.MetricNameLabel, "up"), 0, 1000, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
			require.NoError(t, app.Commit())
			if clean {
				require.NoError(t, engine.Close())
			} else {
				// Its data files are there, but no snapshot of its head.
				require.NoError(t, os.WriteFile(filepath.Join(dataDir, userID, "chunks-in-progress"), []byte("x"), 0o644))
			}
			offsetFile := filepath.Join(dataDir, "kafka-offset.json")
			require.NoError(t, os.WriteFile(offsetFile, []byte(`{"version":1,"partition_id":0,"offset":42}`), 0o644))

			cfg := defaultIngesterTestConfig(t)
			cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
			ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, defaultLimitsTestConfig(), nil, dataDir, nil)
			require.NoError(t, err)
			startAndWaitHealthy(t, ingester, r)
			t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester)) })

			_, err = os.Stat(offsetFile)
			if clean {
				require.NoError(t, err, "a clean shutdown keeps the stored offset")
				require.Equal(t, uint64(1), ingester.getTSDB(userID).Head().NumSeries())
			} else {
				require.ErrorIs(t, err, os.ErrNotExist, "an unclean shutdown removes the stored offset")
			}
		})
	}
}

// Tenants restored from snapshots taken while ingesting miss what came after them: the ingester replays Kafka from the
// oldest, or from the retention period for an offset file one of them has no offset for.
func TestIngester_MimirEngineRewindsKafkaOffsetsToCheckpoints(t *testing.T) {
	for name, tc := range map[string]struct {
		checkpoints []string
		expected    int64
	}{
		"to the oldest checkpoint":          {checkpoints: []string{`{"kafka-offset.json":30}`, `{"kafka-offset.json":20}`}, expected: 20},
		"without a checkpoint for the file": {checkpoints: []string{`{"kafka-offset.json":30}`, `{}`}, expected: -1},
	} {
		t.Run(name, func(t *testing.T) {
			dataDir := t.TempDir()
			for index, checkpoint := range tc.checkpoints {
				tenant := fmt.Sprintf("user-%d", index)
				engine, err := mimirengine.OpenEngine(filepath.Join(dataDir, tenant), tenant, mimirengine.EngineOptions{Shards: 2, Checkpoints: true})
				require.NoError(t, err)
				t.Cleanup(func() { _ = engine.Close() })
				app := engine.Appender(context.Background())
				_, err = app.Append(0, labels.FromStrings(model.MetricNameLabel, "up"), 0, 1000, 1, nil, nil, storage.AppendV2Options{})
				require.NoError(t, err)
				require.NoError(t, app.Commit())
				// The engine stays open, like one that crashed.
				require.NoError(t, engine.Checkpoint(context.Background(), []byte(checkpoint), 0))
			}
			offsetFile := filepath.Join(dataDir, "kafka-offset.json")
			require.NoError(t, os.WriteFile(offsetFile, []byte(`{"version":1,"partition_id":0,"offset":42}`), 0o644))

			cfg := defaultIngesterTestConfig(t)
			cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
			ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, defaultLimitsTestConfig(), nil, dataDir, nil)
			require.NoError(t, err)
			startAndWaitHealthy(t, ingester, r)
			t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester)) })

			for index := range tc.checkpoints {
				require.Equal(t, uint64(1), ingester.getTSDB(fmt.Sprintf("user-%d", index)).Head().NumSeries())
			}
			offset, ok := ingest.ReadOffsetFile(offsetFile, 0, ingester.logger)
			if tc.expected < 0 {
				require.False(t, ok, "the offset file is removed")
				return
			}
			require.True(t, ok)
			require.Equal(t, tc.expected, offset)
		})
	}
}

func TestIngester_MimirEngineRestartsWithTenantOpenedAfterSnapshotRound(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval = time.Hour
	dataDir := t.TempDir()
	before, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, defaultLimitsTestConfig(), nil, dataDir, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, before, ring)
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), before)) })

	writeOffset := func(offset int64) {
		t.Helper()
		require.NoError(t, ingest.WriteOffsetFile(filepath.Join(dataDir, "kafka-offset.json"), 0, offset, before.logger))
	}
	push := func(i *Ingester, tenantID string) {
		t.Helper()
		ctx := user.InjectOrgID(t.Context(), tenantID)
		req := mimirpb.ToWriteRequest([][]mimirpb.LabelAdapter{{{Name: model.MetricNameLabel, Value: "up"}}}, []mimirpb.Sample{{TimestampMs: 1000, Value: 1}}, nil, nil, mimirpb.API)
		_, err := i.Push(ctx, req)
		require.NoError(t, err)
	}

	writeOffset(40)
	push(before, "existing-tenant")
	require.NoError(t, before.snapshotMimirEngineHeads(t.Context(), 0))

	writeOffset(60)
	push(before, "new-tenant")
	writeOffset(80)

	// Copy the state before a graceful shutdown can write the new tenant's head.
	crashDir := t.TempDir()
	require.NoError(t, os.CopyFS(crashDir, os.DirFS(dataDir)))
	after, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, defaultLimitsTestConfig(), nil, crashDir, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, after, ring)
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), after)) })

	offset, ok := ingest.ReadOffsetFile(filepath.Join(crashDir, "kafka-offset.json"), 0, after.logger)
	require.True(t, ok, "a new tenant should not force a rewind to the retention period")
	require.Equal(t, int64(40), offset)
	require.Equal(t, uint64(1), after.getTSDB("existing-tenant").Head().NumSeries())
	fresh := after.getTSDB("new-tenant")
	require.JSONEq(t, `{"kafka-offset.json":60}`, string(fresh.db.(mimirengineEngine).RestoredCheckpoint()))
	require.Zero(t, fresh.Head().NumSeries())
	push(after, "new-tenant") // Replay the write that followed the empty checkpoint.
	require.Equal(t, uint64(1), fresh.Head().NumSeries())
}

// Each tenant's checkpoint has the offsets committed before it started.
func TestIngester_MimirEngineSnapshotsHeadsWithTheCommittedOffsets(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	dataDir := t.TempDir()
	reg := prometheus.NewPedanticRegistry()
	ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, defaultLimitsTestConfig(), nil, dataDir, reg)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester)) })
	ctx := user.InjectOrgID(context.Background(), userID)
	req := mimirpb.ToWriteRequest([][]mimirpb.LabelAdapter{{{Name: model.MetricNameLabel, Value: "up"}}}, []mimirpb.Sample{{TimestampMs: 1000, Value: 1}}, nil, nil, mimirpb.API)
	_, err = ingester.Push(ctx, req)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dataDir, "kafka-offset.json"), []byte(`{"version":1,"partition_id":0,"offset":42}`), 0o644))

	require.NoError(t, ingester.snapshotMimirEngineHeads(t.Context(), 0))
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
		# HELP cortex_ingester_mimirengine_head_snapshots_total Total number of tenants' heads the MimirEngine snapshotted while ingesting, by outcome.
		# TYPE cortex_ingester_mimirengine_head_snapshots_total counter
		cortex_ingester_mimirengine_head_snapshots_total{outcome="failure"} 0
		cortex_ingester_mimirengine_head_snapshots_total{outcome="success"} 1
	`), "cortex_ingester_mimirengine_head_snapshots_total"))
	require.Equal(t, 1, testutil.CollectAndCount(ingester.metrics.mimirengineSnapshotRoundDuration))

	crashed, err := mimirengine.OpenEngine(filepath.Join(dataDir, userID), userID, mimirengine.EngineOptions{Shards: 2, Checkpoints: true})
	require.NoError(t, err)
	t.Cleanup(func() { _ = crashed.Close() })
	require.JSONEq(t, `{"kafka-offset.json":42}`, string(crashed.RestoredCheckpoint()))
	require.Equal(t, uint64(1), crashed.NumSeries())
}

func TestIngester_MimirEngineCheckpointsAfterStartupReplay(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval = time.Hour
	cfg.BlocksStorageConfig.TSDB.Dir = t.TempDir()
	cfg.IngestStorageConfig.KafkaConfig.ConsumerGroupOffsetCommitFileEnforced = true
	cfg.IngestStorageConfig.KafkaConfig.ConsumerGroupOffsetCommitInterval = time.Hour
	offsetFile := "kafka-offset.json"

	engine, err := mimirengine.OpenEngine(filepath.Join(cfg.BlocksStorageConfig.TSDB.Dir, userID), userID, mimirengine.EngineOptions{Shards: 2})
	require.NoError(t, err)
	now := time.Now().UnixMilli()
	app := engine.Appender(t.Context())
	_, err = app.Append(0, labels.FromStrings(model.MetricNameLabel, "already_consumed"), 0, now, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	require.NoError(t, engine.Close())

	ingester, _, _ := createTestIngesterWithIngestStorage(t, &cfg, validation.NewOverrides(defaultLimitsTestConfig(), nil), nil, nil, nil)
	writer := ingest.NewWriter(cfg.IngestStorageConfig.KafkaConfig, log.NewNopLogger(), nil)
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), writer))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), writer)) })
	for _, name := range []string{"already_consumed", "replayed_at_startup"} {
		req := mimirpb.ToWriteRequest([][]mimirpb.LabelAdapter{{{Name: model.MetricNameLabel, Value: name}}}, []mimirpb.Sample{{TimestampMs: now, Value: 1}}, nil, nil, mimirpb.API)
		require.NoError(t, writer.WriteSync(t.Context(), cfg.IngestStorageConfig.KafkaConfig.Topic, ingester.ingestPartitionID, userID, req))
	}
	require.NoError(t, ingest.WriteOffsetFile(filepath.Join(cfg.BlocksStorageConfig.TSDB.Dir, offsetFile), ingester.ingestPartitionID, 0, ingester.logger))
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), ingester))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester)) })

	// Copy the live files to simulate a crash before either a periodic snapshot or a clean shutdown.
	crashDir := t.TempDir()
	require.NoError(t, os.CopyFS(crashDir, os.DirFS(cfg.BlocksStorageConfig.TSDB.Dir)))
	require.NoError(t, ingest.WriteOffsetFile(filepath.Join(crashDir, offsetFile), ingester.ingestPartitionID, 1, ingester.logger))
	restartCfg := defaultIngesterTestConfig(t)
	restartCfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	restarted, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, restartCfg, defaultLimitsTestConfig(), nil, crashDir, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, restarted, ring)
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), restarted)) })

	db := restarted.getTSDB(userID)
	require.NotNil(t, db)
	require.JSONEq(t, `{"kafka-offset.json":1}`, string(db.db.(mimirengineEngine).RestoredCheckpoint()), "the checkpoint records the offset the replay consumed to")
	require.Equal(t, uint64(2), db.Head().NumSeries(), "the checkpoint includes the replayed series")
	offset, ok := ingest.ReadOffsetFile(filepath.Join(crashDir, offsetFile), restarted.ingestPartitionID, restarted.logger)
	require.True(t, ok, "the recovered head should keep a Kafka resume offset")
	require.Equal(t, int64(1), offset)
}

// An ingester stopped while it replays Kafka at startup still closes its mimirengine TSDBs, so
// the next start restores their heads instead of replaying the retention period.
func TestIngester_MimirEngineSnapshotsWhenStoppedWhileStarting(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.BlocksStorageConfig.TSDB.Dir = t.TempDir()
	tenantDir := filepath.Join(cfg.BlocksStorageConfig.TSDB.Dir, userID)
	engine, err := mimirengine.OpenEngine(tenantDir, userID, mimirengine.EngineOptions{Shards: 2})
	require.NoError(t, err)
	app := engine.Appender(context.Background())
	_, err = app.Append(0, labels.FromStrings(model.MetricNameLabel, "up"), 0, 1000, 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())
	require.NoError(t, engine.Close())

	ingester, kafkaCluster, _ := createTestIngesterWithIngestStorage(t, &cfg, validation.NewOverrides(defaultLimitsTestConfig(), nil), nil, nil, nil)
	// A pending record makes startup wait on replay even when the broker has no other traffic.
	kafkaCfg := cfg.IngestStorageConfig.KafkaConfig
	writer := ingest.NewWriter(kafkaCfg, log.NewNopLogger(), nil)
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), writer))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), writer)) })
	req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{{TimeSeries: &mimirpb.TimeSeries{
		Labels:  []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "pending"}},
		Samples: []mimirpb.Sample{{TimestampMs: time.Now().UnixMilli(), Value: 1}},
	}}}}
	require.NoError(t, writer.WriteSync(t.Context(), kafkaCfg.Topic, ingester.ingestPartitionID, userID, req))

	// Fetches fail, so the ingester never finishes replaying its partition.
	kafkaCluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		kafkaCluster.KeepControl()
		return nil, errors.New("mocked error"), true
	})
	require.NoError(t, ingester.StartAsync(context.Background()))
	test.Poll(t, 10*time.Second, true, func() interface{} {
		return ingester.State() == services.Starting && ingester.getTSDB(userID) != nil
	})
	ingester.StopAsync()
	require.Error(t, ingester.AwaitTerminated(context.Background()), "it failed to start")

	restored, err := mimirengine.OpenEngine(tenantDir, userID, mimirengine.EngineOptions{Shards: 2})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, restored.Close()) })
	require.True(t, restored.Restored(), "closed while starting, the head was snapshotted again")
	require.Equal(t, uint64(1), restored.NumSeries())
}

func TestValidateMimirEngine(t *testing.T) {
	valid := func() (mimir_tsdb.TSDBConfig, Config, ingest.Config) {
		var tsdbCfg mimir_tsdb.TSDBConfig
		flagext.DefaultValues(&tsdbCfg)
		tsdbCfg.Engine = mimir_tsdb.EngineMimirEngine
		tsdbCfg.ShipInterval = 0
		var ingesterCfg Config
		flagext.DefaultValues(&ingesterCfg)
		ingesterCfg.PushGrpcMethodEnabled = false
		var ingestCfg ingest.Config
		flagext.DefaultValues(&ingestCfg)
		ingestCfg.Enabled = true
		ingestCfg.KafkaConfig.ConsumerGroupOffsetCommitFileEnforced = true
		return tsdbCfg, ingesterCfg, ingestCfg
	}
	tsdbCfg, ingesterCfg, ingestCfg := valid()
	require.NoError(t, ValidateMimirEngine(tsdbCfg, ingesterCfg, ingestCfg))

	for name, breakIt := range map[string]func(*mimir_tsdb.TSDBConfig, *Config, *ingest.Config){
		"ingest storage disabled": func(_ *mimir_tsdb.TSDBConfig, _ *Config, c *ingest.Config) { c.Enabled = false },
		"gRPC push enabled":       func(_ *mimir_tsdb.TSDBConfig, c *Config, _ *ingest.Config) { c.PushGrpcMethodEnabled = true },
		"offset file not enforced": func(_ *mimir_tsdb.TSDBConfig, _ *Config, c *ingest.Config) {
			c.KafkaConfig.ConsumerGroupOffsetCommitFileEnforced = false
		},
		"block shipping":              func(c *mimir_tsdb.TSDBConfig, _ *Config, _ *ingest.Config) { c.ShipInterval = 1 },
		"flush blocks on shutdown":    func(c *mimir_tsdb.TSDBConfig, _ *Config, _ *ingest.Config) { c.FlushBlocksOnShutdown = true },
		"offset catalogue":            func(c *mimir_tsdb.TSDBConfig, _ *Config, _ *ingest.Config) { c.OffsetCatalogue.Enabled = true },
		"memory snapshot on shutdown": func(c *mimir_tsdb.TSDBConfig, _ *Config, _ *ingest.Config) { c.MemorySnapshotOnShutdown = true },
	} {
		t.Run(name, func(t *testing.T) {
			tsdbCfg, ingesterCfg, ingestCfg := valid()
			breakIt(&tsdbCfg, &ingesterCfg, &ingestCfg)
			require.Error(t, ValidateMimirEngine(tsdbCfg, ingesterCfg, ingestCfg))
		})
	}

	// The Prometheus engine has none of these constraints.
	tsdbCfg, ingesterCfg, ingestCfg = valid()
	tsdbCfg.Engine = mimir_tsdb.EnginePrometheus
	ingestCfg.Enabled = false
	require.NoError(t, ValidateMimirEngine(tsdbCfg, ingesterCfg, ingestCfg))
}

// The engine reports a tenant's active series to cost attribution as the tracker does, for series becoming active,
// going idle, and growing their histograms.

// recordingStream keeps the marshaled bytes of the response messages it is sent, as the messages' slices are reused.
type recordingStream struct {
	grpc.ServerStream
	ctx      context.Context
	messages [][]byte
}

func (s *recordingStream) Send(response *client.QueryStreamResponse) error {
	encoded, err := response.Marshal()
	if err != nil {
		return err
	}
	s.messages = append(s.messages, encoded)
	return nil
}

func (s *recordingStream) Context() context.Context { return s.ctx }

// The mimirengine builds the streamed response itself: it has to send what sendStreamingQuerySeries and
// sendStreamingQueryChunks send for the same querier, message for message.
func TestIngester_MimirEngineStreamsTheSameResponseAsTheGenericPath(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	limitsCfg := defaultLimitsTestConfig()
	limitsCfg.NativeHistogramsIngestionEnabled = true
	ingester, r, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limitsCfg, nil, t.TempDir(), nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, ingester, r)
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester)) })

	ctx := user.InjectOrgID(context.Background(), userID)
	now := time.Now().UnixMilli()
	// Series with floats, with histograms and with both, with many samples so the chunks cut, and enough of them for
	// more than one batch of each kind.
	var series []mimirpb.PreallocTimeseries
	for n := range 300 {
		ts := &mimirpb.TimeSeries{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: fmt.Sprintf("metric_%d", n%3)}, {Name: "pod", Value: fmt.Sprintf("pod-%03d", n)}}}
		for sample := range 130 {
			if n%5 == 4 {
				ts.Histograms = append(ts.Histograms, mimirpb.FromHistogramToHistogramProto(now-int64(130-sample)*1000, streamTestHistogram(sample)))
			} else {
				ts.Samples = append(ts.Samples, mimirpb.Sample{TimestampMs: now - int64(130-sample)*1000, Value: float64(sample * n)})
			}
		}
		series = append(series, mimirpb.PreallocTimeseries{TimeSeries: ts})
	}
	_, err = ingester.Push(ctx, &mimirpb.WriteRequest{Timeseries: series, Source: mimirpb.API})
	require.NoError(t, err)

	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	hints := initSelectHints(now-1_000_000, now+1000)
	hints = configSelectHintsWithDisabledTrimming(hints)
	matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", "metric_.*")}

	q, err := db.ChunkQuerier(hints.Start, hints.End)
	require.NoError(t, err)
	t.Cleanup(func() { _ = q.Close() })

	const chunksBatchSize = 7
	viaEngine := &recordingStream{ctx: ctx}
	stats, err := db.engine().queryStream(hints, matchers, false, chunksBatchSize, viaEngine)
	require.NoError(t, err)

	generic := &recordingStream{ctx: ctx}
	allSeries, count, err := sendStreamingQuerySeries(ctx, q, hints, matchers, generic)
	require.NoError(t, err)
	samples, chunks, batches, err := sendStreamingQueryChunks(allSeries, generic, chunksBatchSize)
	require.NoError(t, err)

	require.Equal(t, count, stats.Series)
	require.Equal(t, samples, stats.Samples)
	require.Equal(t, chunks, stats.Chunks)
	require.Equal(t, batches, stats.Batches)
	require.Greater(t, len(generic.messages), 3)
	require.Equal(t, generic.messages, viaEngine.messages)

	// Again, with the slices the first response kept.
	again := &recordingStream{ctx: ctx}
	_, err = db.engine().queryStream(hints, matchers, true, chunksBatchSize, again)
	require.NoError(t, err)
	require.Equal(t, generic.messages, again.messages)
}

func TestMimirEngineDenseStream(t *testing.T) {
	const samples = 2048
	e := denseStreamEngine(t, 9, samples)
	matchers := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "dense")}
	ctx := t.Context()
	for _, tc := range []struct {
		name       string
		start, end int64
	}{
		{"open histogram", 0, samples - 1},
		{"completed chunks only", 93, samples - 48},
		{"short range", samples - 8, samples - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, err := e.ChunkQuerier(tc.start, tc.end)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, q.Close()) })
			hints := initSelectHints(tc.start, tc.end)
			const batchSize = 3
			want := &recordingStream{ctx: ctx}
			all, count, err := sendStreamingQuerySeries(ctx, q, hints, matchers, want)
			require.NoError(t, err)
			n, chunks, batches, err := sendStreamingQueryChunks(all, want, batchSize)
			require.NoError(t, err)
			require.Equal(t, 9, count)
			require.Equal(t, int(tc.end-tc.start+1)*count, chunks)

			engine := mimirengineEngine{mimirengineHead: &mimirengineHead{Engine: e}}
			// A failed send must leave the next request's scratch clean.
			failed := &failingQueryStream{mockQueryStreamServer: mockQueryStreamServer{ctx: ctx}}
			failed.send = func(r *client.QueryStreamResponse) error {
				if len(r.StreamingSeriesChunks) > 0 {
					return context.Canceled
				}
				return nil
			}
			_, err = engine.queryStream(hints, matchers, false, batchSize, failed)
			require.ErrorIs(t, err, context.Canceled)

			got := &recordingStream{ctx: ctx}
			stats, err := engine.queryStream(hints, matchers, false, batchSize, got)
			require.NoError(t, err)
			require.Equal(t, streamStats{Series: count, Chunks: chunks, Samples: n, Batches: batches}, stats)
			require.Equal(t, want.messages, got.messages)
		})
	}
}

func streamTestHistogram(base int) *histogram.Histogram {
	return &histogram.Histogram{
		Count:           uint64(2*base + 3),
		Sum:             float64(base) + 1.5,
		ZeroThreshold:   0.001,
		PositiveSpans:   []histogram.Span{{Offset: 0, Length: 2}},
		PositiveBuckets: []int64{int64(base) + 1, 1},
	}
}

func TestIngester_MimirEngineIngestsAnExistingAndNewSeriesFromOneRecord(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.ActiveSeriesMetrics.Enabled = true
	i, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, defaultLimitsTestConfig(), nil, t.TempDir(), nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, i, ring)

	ctx := user.InjectOrgID(t.Context(), "synthetic-tenant")
	now := time.Now().UnixMilli()
	makeSeries := func(name string, timestamp int64) mimirpb.PreallocTimeseries {
		return mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels:  []mimirpb.LabelAdapter{{Name: "__name__", Value: name}},
			Samples: []mimirpb.Sample{{TimestampMs: timestamp, Value: 1}},
		}}
	}
	initial := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{makeSeries("existing", now)}}
	initialBytes, err := initial.Marshal()
	require.NoError(t, err)
	require.NoError(t, i.IngestRecord(ctx, initialBytes, 1))

	req := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{makeSeries("existing", now+1), makeSeries("new_series", now+1)}}
	rw2, err := mimirpb.FromWriteRequestToRW2Request(req, ingest.V2CommonSymbols, ingest.V2RecordSymbolOffset)
	require.NoError(t, err)
	content, err := rw2.Marshal()
	require.NoError(t, err)

	db := i.getTSDB("synthetic-tenant")
	require.NotNil(t, db)
	record := db.engine().ReadRecord(content, 2)
	require.NotNil(t, record)
	record.Release()
	require.NoError(t, i.IngestRecord(ctx, content, 2))
	require.Equal(t, 2, db.db.activeSeriesCounts(time.Now()).Total)

	q, err := db.ChunkQuerier(now, now+1)
	require.NoError(t, err)
	defer q.Close()
	for name, expected := range map[string][]int64{"existing": {now, now + 1}, "new_series": {now + 1}} {
		set := q.Select(ctx, false, nil, labels.MustNewMatcher(labels.MatchEqual, "__name__", name))
		require.True(t, set.Next())
		chunks := set.At().Iterator(nil)
		var timestamps []int64
		for chunks.Next() {
			it := chunks.At().Chunk.Iterator(nil)
			for it.Next() == chunkenc.ValFloat {
				ts, _ := it.At()
				timestamps = append(timestamps, ts)
			}
			require.NoError(t, it.Err())
		}
		require.Equal(t, expected, timestamps)
		require.NoError(t, chunks.Err())
		require.False(t, set.Next())
		require.NoError(t, set.Err())
	}
}

// A sample can be within the past grace period when it is written, and older than it when an ingester ingests it, as
// when it replays Kafka after a restart. Like the Prometheus TSDB, the MimirEngine drops it and ingests the rest: as a
// server error, the partition would retry the record forever.
func TestIngester_MimirEngineDropsSamplesOlderThanThePastGracePeriod(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	limits := defaultLimitsTestConfig()
	limits.PastGracePeriod = model.Duration(10 * time.Minute)
	i, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, t.TempDir(), nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, i, ring)

	ctx := user.InjectOrgID(t.Context(), "synthetic-tenant")
	now := time.Now().UnixMilli()
	tooOld := now - (11 * time.Minute).Milliseconds()
	makeSeries := func(name string, timestamps ...int64) mimirpb.PreallocTimeseries {
		series := &mimirpb.TimeSeries{Labels: []mimirpb.LabelAdapter{{Name: "__name__", Value: name}}}
		for _, ts := range timestamps {
			series.Samples = append(series.Samples, mimirpb.Sample{TimestampMs: ts, Value: 1})
		}
		return mimirpb.PreallocTimeseries{TimeSeries: series}
	}
	// The series exist, so the floats take the engine's fast path.
	initial := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{makeSeries("first", now), makeSeries("second", now)}}
	initialBytes, err := initial.Marshal()
	require.NoError(t, err)
	require.NoError(t, i.IngestRecord(ctx, initialBytes, 1))

	decoded := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{makeSeries("first", tooOld), makeSeries("second", now+1)}}
	decodedBytes, err := decoded.Marshal()
	require.NoError(t, err)
	require.NoError(t, i.IngestRecord(ctx, decodedBytes, 1))

	direct := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{makeSeries("first", tooOld+1), makeSeries("second", now+2)}}
	rw2, err := mimirpb.FromWriteRequestToRW2Request(direct, ingest.V2CommonSymbols, ingest.V2RecordSymbolOffset)
	require.NoError(t, err)
	directBytes, err := rw2.Marshal()
	require.NoError(t, err)
	require.NotNil(t, i.getTSDB("synthetic-tenant").engine().ReadRecord(directBytes, 2))
	require.NoError(t, i.IngestRecord(ctx, directBytes, 2))

	q, err := i.getTSDB("synthetic-tenant").ChunkQuerier(tooOld, now+2)
	require.NoError(t, err)
	defer q.Close()
	for name, expected := range map[string][]int64{"first": {now}, "second": {now, now + 1, now + 2}} {
		set := q.Select(ctx, false, nil, labels.MustNewMatcher(labels.MatchEqual, "__name__", name))
		require.True(t, set.Next())
		chunks := set.At().Iterator(nil)
		var timestamps []int64
		for chunks.Next() {
			it := chunks.At().Chunk.Iterator(nil)
			for it.Next() == chunkenc.ValFloat {
				ts, _ := it.At()
				timestamps = append(timestamps, ts)
			}
			require.NoError(t, it.Err())
		}
		require.NoError(t, chunks.Err())
		require.Equal(t, expected, timestamps, name)
		require.False(t, set.Next())
	}
}

// A request can have a series in more than one entry, which the Prometheus TSDB appends in order. The MimirEngine appends
// some entries on its fast path and the others through an appender after: a series' later entry must not be appended
// before an earlier one, whose samples would then be out of order.
func TestIngester_MimirEngineAppendsTheEntriesOfASeriesInRequestOrder(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	limits := defaultLimitsTestConfig()
	limits.MaxGlobalExemplarsPerUser = 100
	limits.NativeHistogramsIngestionEnabled = true
	require.Zero(t, limits.OutOfOrderTimeWindow)
	i, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, t.TempDir(), nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, i, ring)

	now := time.Now().UnixMilli()
	floats := func(name string, ts int64, v float64) mimirpb.PreallocTimeseries {
		return mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels:  []mimirpb.LabelAdapter{{Name: "__name__", Value: name}},
			Samples: []mimirpb.Sample{{TimestampMs: ts, Value: v}},
		}}
	}
	withExemplar := func(series mimirpb.PreallocTimeseries) mimirpb.PreallocTimeseries {
		series.Exemplars = []mimirpb.Exemplar{{Labels: []mimirpb.LabelAdapter{{Name: "trace_id", Value: "1"}}, TimestampMs: series.Samples[0].TimestampMs, Value: 1}}
		return series
	}
	withCreatedTimestamp := func(series mimirpb.PreallocTimeseries, ct int64) mimirpb.PreallocTimeseries {
		series.CreatedTimestamp = ct
		return series
	}
	histogramAt := func(name string, ts int64) mimirpb.PreallocTimeseries {
		return mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels:     []mimirpb.LabelAdapter{{Name: "__name__", Value: name}},
			Histograms: []mimirpb.Histogram{mimirpb.FromHistogramToHistogramProto(ts, streamTestHistogram(1))},
		}}
	}
	stale := math.Float64frombits(value.StaleNaN)

	for name, testCase := range map[string]struct {
		// Whether the series has a sample before the request, so that its later entry takes the fast path.
		existing bool
		entries  func(series string) []mimirpb.PreallocTimeseries
		expected []int64
	}{
		"earlier entry with an exemplar": {
			existing: true,
			entries: func(series string) []mimirpb.PreallocTimeseries {
				return []mimirpb.PreallocTimeseries{withExemplar(floats(series, now+1, 1)), floats(series, now+2, 2)}
			},
			expected: []int64{now, now + 1, now + 2},
		},
		"earlier entry with a stale marker": {
			existing: true,
			entries: func(series string) []mimirpb.PreallocTimeseries {
				return []mimirpb.PreallocTimeseries{floats(series, now+1, stale), floats(series, now+2, 2)}
			},
			expected: []int64{now, now + 1, now + 2},
		},
		"earlier entry with a created timestamp": {
			existing: true,
			entries: func(series string) []mimirpb.PreallocTimeseries {
				return []mimirpb.PreallocTimeseries{withCreatedTimestamp(floats(series, now+2, 1), now+1), floats(series, now+3, 2)}
			},
			expected: []int64{now, now + 1, now + 2, now + 3},
		},
		"earlier entry with a histogram": {
			existing: true,
			entries: func(series string) []mimirpb.PreallocTimeseries {
				return []mimirpb.PreallocTimeseries{histogramAt(series, now+1), floats(series, now+2, 2)}
			},
			expected: []int64{now, now + 1, now + 2},
		},
		"new series with an exemplar in its earlier entry": {
			entries: func(series string) []mimirpb.PreallocTimeseries {
				return []mimirpb.PreallocTimeseries{withExemplar(floats(series, now+1, 1)), floats(series, now+2, 2)}
			},
			expected: []int64{now + 1, now + 2},
		},
		"new series": {
			entries: func(series string) []mimirpb.PreallocTimeseries {
				return []mimirpb.PreallocTimeseries{floats(series, now+1, 1), floats(series, now+2, 2)}
			},
			expected: []int64{now + 1, now + 2},
		},
	} {
		for _, version := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s, record version %d", name, version), func(t *testing.T) {
				tenant := fmt.Sprintf("tenant-%s-%d", strings.ReplaceAll(name, " ", "-"), version)
				ctx := user.InjectOrgID(t.Context(), tenant)
				// Another series gives the head its first sample, which the fast path needs.
				initial := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{floats("other", now, 1)}}
				if testCase.existing {
					initial.Timeseries = append(initial.Timeseries, floats("series", now, 1))
				}
				initialBytes, err := initial.Marshal()
				require.NoError(t, err)
				require.NoError(t, i.IngestRecord(ctx, initialBytes, 1))

				req := &mimirpb.WriteRequest{Timeseries: testCase.entries("series")}
				content, err := req.Marshal()
				require.NoError(t, err)
				if version == 2 {
					rw2, err := mimirpb.FromWriteRequestToRW2Request(req, ingest.V2CommonSymbols, ingest.V2RecordSymbolOffset)
					require.NoError(t, err)
					content, err = rw2.Marshal()
					require.NoError(t, err)
					record := i.getTSDB(tenant).engine().ReadRecord(content, 2)
					require.NotNil(t, record)
					record.Release()
				}
				require.NoError(t, i.IngestRecord(ctx, content, version))

				q, err := i.getTSDB(tenant).ChunkQuerier(now, now+10)
				require.NoError(t, err)
				defer q.Close()
				set := q.Select(ctx, false, nil, labels.MustNewMatcher(labels.MatchEqual, "__name__", "series"))
				require.True(t, set.Next())
				chunks := set.At().Iterator(nil)
				var timestamps []int64
				for chunks.Next() {
					it := chunks.At().Chunk.Iterator(nil)
					for it.Next() != chunkenc.ValNone {
						timestamps = append(timestamps, it.AtT())
					}
					require.NoError(t, it.Err())
				}
				require.NoError(t, chunks.Err())
				require.Equal(t, testCase.expected, timestamps)
				require.False(t, set.Next())
			})
		}
	}
}

// After an unclean shutdown without a snapshot, the ingester replays Kafka from the retention period. Its checkpoint after
// the replay records the offset it replayed to, so that a crash before the next periodic snapshot resumes from there
// rather than replaying the retention period again.
func TestIngester_MimirEngineCheckpointsTheReplayedOffsetAfterAnUncleanShutdown(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval = time.Hour
	cfg.BlocksStorageConfig.TSDB.Dir = t.TempDir()
	cfg.IngestStorageConfig.KafkaConfig.ConsumerGroupOffsetCommitFileEnforced = true
	cfg.IngestStorageConfig.KafkaConfig.ProducerRecordVersion = 2
	// The committer doesn't write the offset file before the checkpoint after the replay.
	cfg.IngestStorageConfig.KafkaConfig.ConsumerGroupOffsetCommitInterval = time.Hour
	offsetFile := "kafka-offset.json"

	// The tenant's data files are there, but no snapshot of its head.
	engine, err := mimirengine.OpenEngine(filepath.Join(cfg.BlocksStorageConfig.TSDB.Dir, userID), userID, mimirengine.EngineOptions{Shards: 2})
	require.NoError(t, err)
	app := engine.Appender(t.Context())
	_, err = app.Append(0, labels.FromStrings(model.MetricNameLabel, "first"), 0, time.Now().UnixMilli(), 1, nil, nil, storage.AppendV2Options{})
	require.NoError(t, err)
	require.NoError(t, app.Commit())

	reg := prometheus.NewRegistry()
	ingester, _, _ := createTestIngesterWithIngestStorage(t, &cfg, validation.NewOverrides(defaultLimitsTestConfig(), nil), nil, reg, nil)
	writer := ingest.NewWriter(cfg.IngestStorageConfig.KafkaConfig, log.NewNopLogger(), nil)
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), writer))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), writer)) })
	now := time.Now().UnixMilli()
	for _, name := range []string{"first", "second"} {
		req := mimirpb.ToWriteRequest([][]mimirpb.LabelAdapter{{{Name: model.MetricNameLabel, Value: name}}}, []mimirpb.Sample{{TimestampMs: now, Value: 1}}, nil, nil, mimirpb.API)
		require.NoError(t, writer.WriteSync(t.Context(), cfg.IngestStorageConfig.KafkaConfig.Topic, ingester.ingestPartitionID, userID, req))
	}
	require.NoError(t, ingest.WriteOffsetFile(filepath.Join(cfg.BlocksStorageConfig.TSDB.Dir, offsetFile), ingester.ingestPartitionID, 1, ingester.logger))
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), ingester))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester)) })
	require.Equal(t, uint64(2), ingester.getTSDB(userID).Head().NumSeries(), "the ingester replayed the partition from its start")

	gathered, err := reg.Gather()
	require.NoError(t, err)
	var rawRecords uint64
	for _, family := range gathered {
		if family.GetName() != "cortex_ingest_storage_reader_pusher_processing_time_seconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "content" && label.GetValue() == "record" {
					rawRecords += metric.GetHistogram().GetSampleCount()
				}
			}
		}
	}
	require.EqualValues(t, 2, rawRecords, "the Kafka reader delivered both records through IngestRecord")

	// Copy the live files to simulate a crash before either a periodic snapshot or a clean shutdown.
	crashDir := t.TempDir()
	require.NoError(t, os.CopyFS(crashDir, os.DirFS(cfg.BlocksStorageConfig.TSDB.Dir)))
	restartCfg := defaultIngesterTestConfig(t)
	restartCfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	restarted, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, restartCfg, defaultLimitsTestConfig(), nil, crashDir, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, restarted, ring)
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), restarted)) })

	db := restarted.getTSDB(userID)
	require.NotNil(t, db)
	require.JSONEq(t, `{"kafka-offset.json":1}`, string(db.db.(mimirengineEngine).RestoredCheckpoint()), "the checkpoint records the replayed offset")
}

// A head restored from a checkpoint misses the records after its offset until the startup replay brings them back, and
// an ingester down longer than the head compaction idle timeout restores it idle. Flushing it then would reject the
// replayed samples older than its max time as out of bounds, even those in order for their series, which the ingester
// had accepted before the crash.
func TestIngester_MimirEngineKeepsTheSamplesReplayedAfterACheckpointWhenTheRestoredHeadIsIdle(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval = time.Hour
	cfg.BlocksStorageConfig.TSDB.HeadCompactionIdleTimeout = time.Hour
	// The test runs the compaction itself: the compaction loop must not tick in the meantime.
	cfg.BlocksStorageConfig.TSDB.HeadCompactionInterval = time.Hour
	cfg.BlocksStorageConfig.TSDB.HeadCompactionIntervalWhileStarting = time.Hour
	cfg.BlocksStorageConfig.TSDB.Dir = t.TempDir()
	cfg.IngestStorageConfig.KafkaConfig.ConsumerGroupOffsetCommitFileEnforced = true
	limits := defaultLimitsTestConfig()
	require.Zero(t, limits.OutOfOrderTimeWindow)

	// Older than the idle timeout and its jitter.
	base := time.Now().Add(-2 * time.Hour).UnixMilli()
	series := func(name string, ts int64) mimirpb.PreallocTimeseries {
		return mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
			Labels:  []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: name}},
			Samples: []mimirpb.Sample{{TimestampMs: ts, Value: 1}},
		}}
	}
	checkpointed := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{series("a", base-10_000), series("b", base+10_000)}}
	// In order for its series, and within the hour before the head's max time that the ingester accepted it in.
	afterCheckpoint := &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{series("a", base)}}

	// The head of the crashed ingester, checkpointed with the first record.
	crashedDir := t.TempDir()
	crashed, err := mimirengine.OpenEngine(crashedDir, userID, mimirengine.EngineOptions{Shards: 2, Checkpoints: true})
	require.NoError(t, err)
	app := crashed.Appender(t.Context())
	for _, s := range checkpointed.Timeseries {
		_, err = app.Append(0, mimirpb.FromLabelAdaptersToLabels(s.Labels), 0, s.Samples[0].TimestampMs, s.Samples[0].Value, nil, nil, storage.AppendV2Options{})
		require.NoError(t, err)
	}
	require.NoError(t, app.Commit())
	require.NoError(t, crashed.Checkpoint(t.Context(), []byte(`{"kafka-offset.json":0}`), 0))
	require.NoError(t, os.CopyFS(filepath.Join(cfg.BlocksStorageConfig.TSDB.Dir, userID), os.DirFS(crashedDir)))
	require.NoError(t, crashed.Close())

	ingester, kafkaCluster, _ := createTestIngesterWithIngestStorage(t, &cfg, validation.NewOverrides(limits, nil), nil, nil, nil)
	writer := ingest.NewWriter(cfg.IngestStorageConfig.KafkaConfig, log.NewNopLogger(), nil)
	require.NoError(t, services.StartAndAwaitRunning(t.Context(), writer))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), writer)) })
	for _, req := range []*mimirpb.WriteRequest{checkpointed, afterCheckpoint} {
		require.NoError(t, writer.WriteSync(t.Context(), cfg.IngestStorageConfig.KafkaConfig.Topic, ingester.ingestPartitionID, userID, req))
	}
	// The crashed ingester had consumed both records.
	require.NoError(t, ingest.WriteOffsetFile(filepath.Join(cfg.BlocksStorageConfig.TSDB.Dir, "kafka-offset.json"), ingester.ingestPartitionID, 1, ingester.logger))

	// Hold the replay until the compaction ran.
	failFetch := atomic.NewBool(true)
	kafkaCluster.ControlKey(int16(kmsg.Fetch), func(kmsg.Request) (kmsg.Response, error, bool) {
		kafkaCluster.KeepControl()
		if failFetch.Load() {
			return nil, errors.New("mocked error"), true
		}
		return nil, nil, false
	})
	require.NoError(t, ingester.StartAsync(context.Background()))
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), ingester)) })
	test.Poll(t, 10*time.Second, services.Starting, func() interface{} { return ingester.ingestReader.State() })

	db := ingester.getTSDB(userID)
	require.NotNil(t, db)
	require.JSONEq(t, `{"kafka-offset.json":0}`, string(db.db.(mimirengineEngine).RestoredCheckpoint()))
	require.True(t, db.isIdle(time.Now(), ingester.compactionIdleTimeout), "the restored head is idle")
	require.Equal(t, services.Starting, ingester.State())
	ingester.compactBlocks(t.Context(), false, 0, nil)
	ingester.compactBlocks(t.Context(), true, time.Now().Add(-cfg.ActiveSeriesMetrics.IdleTimeout).UnixMilli(), nil)

	failFetch.Store(false)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	require.NoError(t, ingester.AwaitRunning(ctx))

	q, err := db.ChunkQuerier(base-time.Hour.Milliseconds(), base+time.Hour.Milliseconds())
	require.NoError(t, err)
	defer q.Close()
	for name, expected := range map[string][]int64{"a": {base - 10_000, base}, "b": {base + 10_000}} {
		set := q.Select(t.Context(), false, nil, labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, name))
		require.True(t, set.Next(), name)
		chunks := set.At().Iterator(nil)
		var timestamps []int64
		for chunks.Next() {
			it := chunks.At().Chunk.Iterator(nil)
			for it.Next() == chunkenc.ValFloat {
				ts, _ := it.At()
				timestamps = append(timestamps, ts)
			}
			require.NoError(t, it.Err())
		}
		require.NoError(t, chunks.Err())
		require.Equal(t, expected, timestamps, name)
		require.False(t, set.Next())
		require.NoError(t, set.Err())
	}
}

func TestMimirEngineSkipsPrometheusLookupPlanning(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning.Enabled = true
	i := requireActiveIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
	require.False(t, i.cfg.BlocksStorageConfig.TSDB.IndexLookupPlanning.Enabled)
	require.Nil(t, i.statisticsService)
	db, err := i.getOrCreateTSDB(userID)
	require.NoError(t, err)
	require.Nil(t, db.plannerProvider)
}

func TestMimirEngineLabelValuesCardinalityBatches(t *testing.T) {
	srv := &mockLabelValuesCardinalityServer{context: t.Context()}
	counts := map[string]map[string]uint64{
		"unused": {"skip": 0},
		"job":    {"api": 2, "web": 1},
		"zone":   {"a": 3},
	}
	require.NoError(t, sendLabelValuesCounts([]string{"unused", "job", "zone"}, counts, 3, srv))
	require.Len(t, srv.SentResponses, 3)
	require.ElementsMatch(t, []client.LabelValuesCardinalityResponse{
		{Items: []*client.LabelValueSeriesCount{{LabelName: "job", LabelValueSeries: map[string]uint64{"api": 2}}}},
		{Items: []*client.LabelValueSeriesCount{{LabelName: "job", LabelValueSeries: map[string]uint64{"web": 1}}}},
	}, srv.SentResponses[:2])
	require.Equal(t, []*client.LabelValueSeriesCount{{LabelName: "zone", LabelValueSeries: counts["zone"]}}, srv.SentResponses[2].Items)
}

func TestIngester_MimirEngineAppenderActivity(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.ActiveSeriesMetrics.Enabled = true
	limits := defaultLimitsTestConfig()
	limits.OutOfOrderTimeWindow = model.Duration(time.Hour)
	limits.NativeHistogramsIngestionEnabled = true
	i, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, t.TempDir(), nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, i, ring)
	ctx := user.InjectOrgID(t.Context(), userID)
	series := func(name string, samples ...mimirpb.Sample) mimirpb.PreallocTimeseries {
		return writeRequestForSeries(singleTimeseries, labels.FromStrings("__name__", name), samples).Timeseries[0]
	}
	mixed := series("mixed", mimirpb.Sample{TimestampMs: 300, Value: 1})
	mixed.Histograms = []mimirpb.Histogram{mimirpb.FromHistogramToHistogramProto(200, streamTestHistogram(1))}
	hist := series("histogram")
	hist.Histograms = []mimirpb.Histogram{mimirpb.FromHistogramToHistogramProto(300, streamTestHistogram(1))}
	req := &mimirpb.WriteRequest{Source: mimirpb.OTLP, Timeseries: []mimirpb.PreallocTimeseries{
		mixed, hist,
		series("floats", mimirpb.Sample{TimestampMs: 200, Value: 1}, mimirpb.Sample{TimestampMs: 300, Value: 2}),
		series("rejected", mimirpb.Sample{TimestampMs: math.MaxInt64}),
	}}
	_, err = i.Push(ctx, req)
	require.Error(t, err)
	counts := i.getTSDB(userID).engine().activeSeriesCounts(time.Now())
	require.Equal(t, 3, counts.Total)
	require.Equal(t, 3, counts.OTLP)
	require.Equal(t, 1, counts.NativeHistograms)
	require.Equal(t, 2, counts.NativeHistogramBuckets)
}

func TestMimirEngineActiveSeriesBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	srv := &mockActiveSeriesServer{ctx: ctx}
	batch := newActiveSeriesBatch(srv, true)
	defer batch.release()

	lbls := []mimirpb.LabelAdapter{{Name: "job", Value: "api"}}
	require.NoError(t, batch.add(lbls, 4))
	lbls[0].Value = "db"
	require.NoError(t, batch.add(lbls, 8))
	require.NoError(t, batch.flush())
	require.NoError(t, batch.flush())
	require.Len(t, srv.responses, 1)
	require.Len(t, srv.responses[0].Metric, 2)
	require.Equal(t, "api", srv.responses[0].Metric[0].Labels[0].Value)
	require.Equal(t, "db", srv.responses[0].Metric[1].Labels[0].Value)
	require.Equal(t, []uint64{4, 8}, srv.responses[0].BucketCount)

	require.NoError(t, batch.add(lbls, 2))
	cancel()
	require.ErrorIs(t, batch.flush(), context.Canceled)
}

func TestMimirEngineActiveSeriesCutoff(t *testing.T) {
	for _, enabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("enabled=%t", enabled), func(t *testing.T) {
			cfg := defaultIngesterTestConfig(t)
			cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
			cfg.ActiveSeriesMetrics.Enabled = enabled
			cfg.ActiveSeriesMetrics.IdleTimeout = time.Hour
			i := requireActiveIngesterWithBlocksStorage(t, cfg, prometheus.NewRegistry())
			ctx := user.InjectOrgID(t.Context(), userID)
			_, err := i.Push(ctx, mockWriteRequest(t, labels.FromStrings("__name__", "requests", "job", "api"), 1, time.Now().UnixMilli()))
			require.NoError(t, err)
			db := i.getTSDB(userID).engine().(mimirengineEngine)
			custom, err := asmodel.NewCustomTrackersConfig(map[string]string{"api": `{job="api"}`})
			require.NoError(t, err)
			require.Empty(t, db.reloadActiveSeriesConfig(custom, nil))
			now := time.Now()
			check := func(want int) {
				t.Helper()
				counts := db.activeSeriesCounts(now)
				require.Equal(t, want, counts.Total)
				require.Equal(t, []trackerCounts{{Total: want}}, counts.Trackers)
				idx := db.IndexAt(db.activeCutoffMs(now))
				defer idx.Close()
				active, err := idx.IsLabelValueActive(ctx, "job", "api")
				require.NoError(t, err)
				require.Equal(t, want > 0, active)
				for _, activeOnly := range []bool{false, true} {
					srv := &mockLabelValuesCardinalityServer{context: ctx}
					require.NoError(t, db.queryLabelValuesCardinality([]string{"job"}, nil, activeOnly, srv))
					if activeOnly && want == 0 {
						require.Empty(t, srv.SentResponses)
						continue
					}
					require.Len(t, srv.SentResponses, 1)
					require.Equal(t, []*client.LabelValueSeriesCount{{LabelName: "job", LabelValueSeries: map[string]uint64{"api": 1}}}, srv.SentResponses[0].Items)
				}
				srv := &mockActiveSeriesServer{ctx: ctx}
				require.NoError(t, i.ActiveSeries(&client.ActiveSeriesRequest{Matchers: []*client.LabelMatcher{{Name: "job", Value: "api", Type: client.EQUAL}}}, srv))
				require.Len(t, srv.responses, want)
			}
			if enabled {
				check(1)
			} else {
				check(0)
			}
			require.Zero(t, db.purgeAndCountActiveSeries(now.Add(2*time.Hour)))
			// Refreshing with an earlier timestamp must not bring the expired series back.
			check(0)
			require.Equal(t, []string{"api"}, db.reloadActiveSeriesConfig(asmodel.CustomTrackersConfig{}, nil))
		})
	}
}

func TestIngester_MimirEngineCommitStats(t *testing.T) {
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	limits := defaultLimitsTestConfig()
	limits.NativeHistogramsIngestionEnabled = true
	limits.OutOfOrderTimeWindow = model.Duration(time.Hour)
	i, ring, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, limits, nil, t.TempDir(), prometheus.NewRegistry())
	require.NoError(t, err)
	startAndWaitHealthy(t, i, ring)

	for _, path := range []string{"appender", "floats", "rw2"} {
		t.Run(path, func(t *testing.T) {
			ctx := user.InjectOrgID(t.Context(), path)
			metric := labels.FromStrings("__name__", "temperature")
			if path != "appender" {
				// Only existing series can take the float and direct RW2 paths.
				_, err := i.Push(ctx, writeRequestForSeries(singleTimeseries, metric, []mimirpb.Sample{{TimestampMs: 100, Value: 1}}))
				require.NoError(t, err)
			}
			push := func(req *mimirpb.WriteRequest) {
				t.Helper()
				if path != "rw2" {
					_, err := i.Push(ctx, req)
					require.NoError(t, err)
					return
				}
				rw2, err := mimirpb.FromWriteRequestToRW2Request(req, ingest.V2CommonSymbols, ingest.V2RecordSymbolOffset)
				require.NoError(t, err)
				content, err := rw2.Marshal()
				require.NoError(t, err)
				record := i.getTSDB(path).engine().ReadRecord(content, 2)
				require.NotNil(t, record)
				record.Release()
				require.NoError(t, i.IngestRecord(ctx, content, 2))
			}
			req := writeRequestForSeries(singleTimeseries, metric, []mimirpb.Sample{
				{TimestampMs: 300, Value: 1}, {TimestampMs: 300, Value: 1}, {TimestampMs: 300, Value: 2},
				{TimestampMs: 200, Value: 3}, {TimestampMs: 200, Value: 3}, {TimestampMs: 200, Value: 4},
			})
			push(req)
			check := func(stored, same, different float64) {
				t.Helper()
				require.Equal(t, stored, testutil.ToFloat64(i.metrics.ingestedSamples.WithLabelValues(path)))
				require.Equal(t, same, testutil.ToFloat64(i.metrics.discarded.sameValueForTimestamp.WithLabelValues(path, "")))
				require.Equal(t, different, testutil.ToFloat64(i.metrics.discarded.newValueForTimestamp.WithLabelValues(path, "")))
				require.Zero(t, testutil.ToFloat64(i.metrics.ingestedSamplesFail.WithLabelValues(path)))
			}
			stored := 3.0
			if path == "appender" {
				stored = 2
			}
			check(stored, 2, 2)

			// The histogram takes the appender path after the float path has recorded a drop.
			mixed := writeRequestForSeries(singleTimeseries, metric, []mimirpb.Sample{{TimestampMs: 300, Value: 1}})
			hist := histogramWriteRequestForSeries(singleTimeseries, labels.FromStrings("__name__", "latency"), []histogramPoint{{400, 1}, {400, 1}, {400, 2}, {350, 1}, {350, 1}, {350, 2}})
			mixed.Timeseries = append(mixed.Timeseries, hist.Timeseries...)
			push(mixed)
			check(stored+2, 5, 4)
		})
	}
}

func TestIngester_MimirEngineMigratesPrometheusAtStartup(t *testing.T) {
	dir := t.TempDir()
	db, err := tsdb.Open(filepath.Join(dir, userID), nil, nil, tsdb.DefaultOptions(), nil)
	require.NoError(t, err)
	db.DisableCompactions()
	a := db.Appender(t.Context())
	now := time.Now()
	_, err = a.Append(0, labels.FromStrings("__name__", "old"), now.Add(-2*time.Hour).UnixMilli(), 1)
	require.NoError(t, err)
	_, err = a.Append(0, labels.FromStrings("__name__", "up"), now.Add(-30*time.Minute).UnixMilli(), 1)
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	require.NoError(t, db.CompactHead(tsdb.NewRangeHead(db.Head(), db.Head().MinTime(), db.Head().MaxTime())))
	require.Len(t, db.Blocks(), 1)
	a = db.Appender(t.Context())
	_, err = a.Append(0, labels.FromStrings("__name__", "up"), now.UnixMilli(), 1)
	require.NoError(t, err)
	require.NoError(t, a.Commit())
	require.NoError(t, db.Close())
	offset := filepath.Join(dir, "kafka-offset.json")
	require.NoError(t, os.WriteFile(offset, []byte(`{"version":1,"partition_id":0,"offset":42}`), 0644))
	cfg := defaultIngesterTestConfig(t)
	cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
	cfg.BlocksStorageConfig.TSDB.MimirEngineMigrationLookback = time.Hour
	i, r, err := prepareIngesterWithBlocksStorageAndLimits(t, cfg, defaultLimitsTestConfig(), nil, dir, nil)
	require.NoError(t, err)
	startAndWaitHealthy(t, i, r)
	t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), i)) })
	require.EqualValues(t, 1, i.getTSDB(userID).Head().NumSeries())
	got, ok := ingest.ReadOffsetFile(offset, 0, i.logger)
	require.True(t, ok)
	require.EqualValues(t, 42, got)
}
