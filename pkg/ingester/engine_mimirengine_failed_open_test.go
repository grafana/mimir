// SPDX-License-Identifier: AGPL-3.0-only

package ingester

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/storage/mimirengine"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/util/validation"
)

// A tenant restored from a checkpoint, or opened without a snapshot, misses the records the crashed ingester consumed
// after it: the startup rewinds the Kafka offset to the checkpoint, or replays the retention period. When another
// tenant fails to open, the ingester closes the tenants it opened before either happens, and their heads must not
// then pass for complete at the next start: the records they miss must still be replayed.
func TestIngester_MimirEngineReplaysWhatTheRestoredHeadsMissAfterAnotherTenantFailedToOpen(t *testing.T) {
	for name, checkpointed := range map[string]bool{"restored from a checkpoint": true, "without a snapshot": false} {
		t.Run(name, func(t *testing.T) {
			const (
				restoredTenant = "tenant-a"
				failingTenant  = "tenant-b"
				offsetFile     = "kafka-offset.json"
			)
			cfg := defaultIngesterTestConfig(t)
			cfg.BlocksStorageConfig.TSDB.Engine = mimir_tsdb.EngineMimirEngine
			cfg.BlocksStorageConfig.TSDB.MimirEngineSnapshotInterval = time.Hour
			cfg.BlocksStorageConfig.TSDB.Dir = t.TempDir()
			cfg.IngestStorageConfig.KafkaConfig.ConsumerGroupOffsetCommitFileEnforced = true
			cfg.IngestStorageConfig.KafkaConfig.ConsumerGroupOffsetCommitInterval = time.Hour
			dataDir := cfg.BlocksStorageConfig.TSDB.Dir

			base := time.Now().UnixMilli()
			record := func(ts int64) *mimirpb.WriteRequest {
				return &mimirpb.WriteRequest{Timeseries: []mimirpb.PreallocTimeseries{{TimeSeries: &mimirpb.TimeSeries{
					Labels:  []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "a"}},
					Samples: []mimirpb.Sample{{TimestampMs: ts, Value: 1}},
				}}}}
			}
			// The crashed ingester consumed both records; its head was checkpointed after the first, or never.
			records := []*mimirpb.WriteRequest{record(base - 10_000), record(base)}
			crashed, err := mimirengine.OpenEngine(t.TempDir(), restoredTenant, mimirengine.EngineOptions{Shards: 2, Checkpoints: true})
			require.NoError(t, err)
			app := crashed.Appender(t.Context())
			_, err = app.Append(0, labels.FromStrings(model.MetricNameLabel, "a"), 0, base-10_000, 1, nil, nil, storage.AppendV2Options{})
			require.NoError(t, err)
			require.NoError(t, app.Commit())
			if checkpointed {
				require.NoError(t, crashed.Checkpoint(t.Context(), []byte(`{"kafka-offset.json":0}`), 0))
			}
			require.NoError(t, os.CopyFS(filepath.Join(dataDir, restoredTenant), os.DirFS(crashed.Dir())))
			require.NoError(t, crashed.Close())

			// The other tenant's engine directory can't be read, like after a disk error.
			require.NoError(t, os.MkdirAll(filepath.Join(dataDir, failingTenant), 0o755))
			require.NoError(t, os.WriteFile(filepath.Join(dataDir, failingTenant, "mimirengine"), []byte("x"), 0o644))

			overrides := validation.NewOverrides(defaultLimitsTestConfig(), nil)
			ingestersRing := createAndStartRing(t, cfg.IngesterRing.ToRingConfig())
			first, _, partitionRing := createTestIngesterWithIngestStorage(t, &cfg, overrides, ingestersRing, nil, nil)
			// The ingester fails to start: nothing else stops the subservice it watches.
			t.Cleanup(first.mimirengineSnapshotService.StopAsync)
			writer := ingest.NewWriter(cfg.IngestStorageConfig.KafkaConfig, log.NewNopLogger(), nil)
			require.NoError(t, services.StartAndAwaitRunning(t.Context(), writer))
			t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), writer)) })
			for _, req := range records {
				require.NoError(t, writer.WriteSync(t.Context(), cfg.IngestStorageConfig.KafkaConfig.Topic, first.ingestPartitionID, restoredTenant, req))
			}
			require.NoError(t, ingest.WriteOffsetFile(filepath.Join(dataDir, offsetFile), first.ingestPartitionID, 1, first.logger))

			err = services.StartAndAwaitRunning(t.Context(), first)
			require.ErrorContains(t, err, failingTenant, "the other tenant fails to open")

			// The disk is repaired, and the ingester starts again.
			require.NoError(t, os.RemoveAll(filepath.Join(dataDir, failingTenant)))
			second, err := New(cfg, overrides, ingestersRing, partitionRing, nil, nil, nil, log.NewNopLogger())
			require.NoError(t, err)
			stopWatchedSubservicesOnCleanup(t, second)
			require.NoError(t, services.StartAndAwaitRunning(t.Context(), second))
			t.Cleanup(func() { require.NoError(t, services.StopAndAwaitTerminated(context.Background(), second)) })

			db := second.getTSDB(restoredTenant)
			require.NotNil(t, db)
			q, err := db.ChunkQuerier(base-time.Hour.Milliseconds(), base+time.Hour.Milliseconds())
			require.NoError(t, err)
			defer q.Close()
			var timestamps []int64
			set := q.Select(t.Context(), false, nil, labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "a"))
			for set.Next() {
				chunks := set.At().Iterator(nil)
				for chunks.Next() {
					it := chunks.At().Chunk.Iterator(nil)
					for it.Next() == chunkenc.ValFloat {
						ts, _ := it.At()
						timestamps = append(timestamps, ts)
					}
					require.NoError(t, it.Err())
				}
				require.NoError(t, chunks.Err())
			}
			require.NoError(t, set.Err())
			require.Equal(t, []int64{base - 10_000, base}, timestamps, "the samples the crashed ingester had consumed")
		})
	}
}
