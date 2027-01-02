// SPDX-License-Identifier: AGPL-3.0-only

package usagetracker

import (
	"context"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/kv/consul"
	"github.com/grafana/dskit/ring"
	"github.com/grafana/dskit/services"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"go.uber.org/atomic"

	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/usagetracker/hll"
	"github.com/grafana/mimir/pkg/usagetracker/usagetrackerpb"
	utiltest "github.com/grafana/mimir/pkg/util/test"
)

const eventsTopic = "usage-tracker-events"
const snapshotsMetadataTopic = "usage-tracker-snapshots-metadata"

var noRejected = []uint64{}

func TestPartitionHandler(t *testing.T) {
	const tenantID = "tenant-1"
	oneSeriesPerShard := func() []uint64 {
		series := make([]uint64, shards)
		for s := range series {
			series[s] = uint64(s)
		}
		return series
	}

	startPartitionHandlerTrackTwoSeriesAndShutDown := func(t *testing.T, h *partitionHandlerTestHelper) *partitionHandler {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()

		p := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, p))
		requireTrackSeries(t, p, tenantID, []uint64{1, 2}, noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{1, 2}})
		require.NoError(t, p.publishSnapshot(ctx))
		h.expectEvents(t, expectedSnapshotEvent{})
		require.NoError(t, services.StopAndAwaitTerminated(ctx, p))
		return p
	}

	t.Run("track series and publish events", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 4
		ph := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))

		requirePerTenantSeries(t, ph, map[string]uint64{})
		requireTrackSeries(t, ph, tenantID, []uint64{1, 2, 3}, []uint64{3}) // limit is 4, but current limit is 2 (because it's halfway)
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{1, 2}})

		require.NoError(t, testutil.CollectAndCompare(h.reg, strings.NewReader(`
			# HELP cortex_usage_tracker_active_series Number of active series tracker for each user.
        	# TYPE cortex_usage_tracker_active_series gauge
			cortex_usage_tracker_active_series{partition="0",pidx="0",user="tenant-1"} 2
		`), "cortex_usage_tracker_active_series"))

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))

		// No snapshot was published, yet the new partitionHandler consumes last events on creation.
		ph = h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("events are only published when new series are tracked", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 4
		ph := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))

		requireTrackSeries(t, ph, tenantID, []uint64{1}, nil)
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 1})
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{1}})

		// Track 1 again, this should not publish an event.
		requireTrackSeries(t, ph, tenantID, []uint64{1}, nil)

		// Track 2, this should publish an event.
		requireTrackSeries(t, ph, tenantID, []uint64{2}, nil)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{2}})

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("create and load snapshots", func(t *testing.T) {
		for maxFileSize, expectedSnapshotFiles := range map[int]int{
			10e3: 1,
			100:  6, // If the snapshot file size changes, we need to update this value.
		} {
			t.Run("maxFileSize="+strconv.Itoa(maxFileSize), func(t *testing.T) {
				t.Parallel()

				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()

				h := newPartitionHandlerTestHelper(t)
				h.limiter[tenantID] = 0 // no limit.

				// First partitionHandler is created, tracks some series and creates a snapshot.
				ph1 := h.newHandler(t, func(cfg *Config) {
					cfg.TargetSnapshotFileSizeBytes = maxFileSize
				})
				require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
				requireTrackSeries(t, ph1, tenantID, oneSeriesPerShard(), noRejected)
				h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, oneSeriesPerShard()})
				require.NoError(t, ph1.publishSnapshot(ctx))
				for i := 0; i < expectedSnapshotFiles; i++ {
					h.expectEvents(t, expectedSnapshotEvent{})
				}
				require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))

				snapshotFiles := 0
				require.NoError(t, h.snapshotsBucket.Iter(context.Background(), "", func(name string) error {
					snapshotFiles++
					return nil
				}))
				require.Equal(t, expectedSnapshotFiles, snapshotFiles, "There should be exactly %d snapshot files created, got %d", expectedSnapshotFiles, snapshotFiles)

				// New partitionHandler is created, loads the snapshot and should contain the same series.
				// Since we generated one series per shard, we're checking here that all shards are loaded.
				ph2 := h.newHandler(t)
				require.NoError(t, services.StartAndAwaitRunning(ctx, ph2))
				requirePerTenantSeries(t, ph2, map[string]uint64{tenantID: shards})
				requireTrackSeries(t, ph2, tenantID, []uint64{shards / 2, shards * 2}, noRejected)

				// The series shards/2 is already tracked, so it should not be published again.
				h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{shards * 2}})
				requirePerTenantSeries(t, ph2, map[string]uint64{tenantID: shards + 1})

				require.NoError(t, services.StopAndAwaitTerminated(ctx, ph2))
			})
		}
	})

	t.Run("received series are snapshotted and loaded", func(t *testing.T) {
		// The small target size splits the snapshot into many files, and the received series go in the last one,
		// alone when they don't fit in the target size with the data of the last shards.
		const otherTenantID = "other"
		for maxFileSize, receivedSeriesWithData := range map[int]bool{10e3: true, 100: false} {
			t.Run("maxFileSize="+strconv.Itoa(maxFileSize), func(t *testing.T) {
				t.Parallel()

				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()

				h := newPartitionHandlerTestHelper(t)
				h.limiter[tenantID] = 2 * shards
				configure := func(cfg *Config) {
					cfg.TargetSnapshotFileSizeBytes = maxFileSize
					cfg.ReceivedSeriesEstimationEnabled = true
					require.NoError(t, cfg.ReceivedSeriesEstimationHashSalt.Set("salt"))
				}
				estimate := func(p *partitionHandler, tenantID string) float64 {
					p.store.mtx.RLock()
					defer p.store.mtx.RUnlock()
					return p.store.tenants[tenantID].receivedSeries.Load().Estimate(unixMinute(time.Now()), hll.NewSketch(p.store.receivedSeries.precision))
				}

				ph1 := h.newHandler(t, configure)
				require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
				// Some series are rejected, they are still received.
				rejected, err := ph1.store.trackSeries(ctx, tenantID, seriesRange(0, 10*shards), time.Now())
				require.NoError(t, err)
				require.NotEmpty(t, rejected)
				// Fewer series than the first tenant, so that loading them into the wrong tenant fails.
				_, err = ph1.store.trackSeries(ctx, otherTenantID, seriesRange(0, 5*shards), time.Now())
				require.NoError(t, err)
				require.NoError(t, ph1.publishSnapshot(ctx))
				require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))
				require.InEpsilon(t, 10*shards, estimate(ph1, tenantID), 0.1)

				// The filenames start with the timestamp, so the bucket lists the last file last.
				var files []usagetrackerpb.SnapshotFile
				require.NoError(t, h.snapshotsBucket.Iter(ctx, "", func(name string) error {
					r, err := h.snapshotsBucket.Get(ctx, name)
					require.NoError(t, err)
					defer r.Close()
					data, err := io.ReadAll(r)
					require.NoError(t, err)
					var file usagetrackerpb.SnapshotFile
					require.NoError(t, file.Unmarshal(data))
					files = append(files, file)
					return nil
				}))
				require.NotEmpty(t, files)
				last := files[len(files)-1]
				for _, file := range files[:len(files)-1] {
					require.Empty(t, file.ReceivedSeries)
				}
				require.NotEmpty(t, last.ReceivedSeries)
				require.Equal(t, receivedSeriesWithData, len(last.Data) > 0)

				ph2 := h.newHandler(t, configure)
				require.NoError(t, services.StartAndAwaitRunning(ctx, ph2))
				require.Equal(t, estimate(ph1, tenantID), estimate(ph2, tenantID))
				require.Equal(t, estimate(ph1, otherTenantID), estimate(ph2, otherTenantID))
				require.NoError(t, services.StopAndAwaitTerminated(ctx, ph2))
			})
		}
	})

	t.Run("snapshot is loaded after the shard count changes", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 0 // no limit.

		const otherNumShards = 2 * shards
		// Enough series to have some in every shard of every count used below.
		series := make([]uint64, 4*otherNumShards)
		for i := range series {
			series[i] = uint64(i)
		}

		// First partitionHandler has the default shard count, so it publishes a v1 snapshot.
		ph := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		// Track one series first, so that the snapshot doesn't point at offset 0 of the events topic:
		// on load, offset 0 means that there's no snapshot, and the events alone would rebuild the state.
		requireTrackSeries(t, ph, tenantID, series[:1], noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, series[:1]})
		requireTrackSeries(t, ph, tenantID, slices.Clone(series[1:]), noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, slices.Clone(series[1:])})
		require.Eventually(t, func() bool { return ph.lastPublishedEventOffset.Load() > 0 }, 5*time.Second, 10*time.Millisecond)
		require.NoError(t, ph.publishSnapshot(ctx))
		h.expectEvents(t, expectedSnapshotEvent{})
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))

		// Change the shard count, then change it back, as a rollback of the change would.
		for _, numShards := range []int{otherNumShards, shards} {
			ph = h.newHandler(t, func(cfg *Config) { cfg.NumShards = numShards })
			require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
			requirePerTenantSeries(t, ph, map[string]uint64{tenantID: uint64(len(series))})

			// Every loaded series is in the shard where tracking it looks for it, so only the new
			// series is created.
			newSeries := uint64(len(series))
			requireTrackSeries(t, ph, tenantID, append(slices.Clone(series), newSeries), noRejected)
			h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{newSeries}})
			series = append(series, newSeries)
			requirePerTenantSeries(t, ph, map[string]uint64{tenantID: uint64(len(series))})

			require.NoError(t, ph.publishSnapshot(ctx))
			h.expectEvents(t, expectedSnapshotEvent{})
			require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
		}
	})

	t.Run("snapshot is loaded for the correct partition", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 0 // no limit.

		// First partitionHandler is created, tracks some series and creates a snapshot.
		ph1 := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
		requireTrackSeries(t, ph1, tenantID, oneSeriesPerShard(), noRejected)
		require.NoError(t, ph1.publishSnapshot(ctx))
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))

		// Different partition, it should not load the snapshot.
		differentPartitionHandler := h.newHandlerForPartitionID(t, 1)
		require.NoError(t, services.StartAndAwaitRunning(ctx, differentPartitionHandler))
		requirePerTenantSeries(t, differentPartitionHandler, map[string]uint64{})
		// Track series for a different tenant in this partition.
		differentSeriesSet := make([]uint64, 10*shards)
		for i := range differentSeriesSet {
			differentSeriesSet[i] = uint64(i + 1000) // Different series set.
		}
		requireTrackSeries(t, differentPartitionHandler, "different-tenant", differentSeriesSet, noRejected)
		requirePerTenantSeries(t, differentPartitionHandler, map[string]uint64{"different-tenant": 10 * shards})
		// Publish a snapshot for this partition.
		require.NoError(t, differentPartitionHandler.publishSnapshot(ctx))
		require.NoError(t, services.StopAndAwaitTerminated(ctx, differentPartitionHandler))

		snapshotFiles := 0
		require.NoError(t, h.snapshotsBucket.Iter(context.Background(), "", func(name string) error {
			snapshotFiles++
			return nil
		}))
		require.Equal(t, 2, snapshotFiles, "There should be exactly 2 snapshot files created, got %d", snapshotFiles)

		// New partitionHandler is created, it should load the snapshot for the correct partition.
		ph2 := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph2))
		requirePerTenantSeries(t, ph2, map[string]uint64{tenantID: shards})
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph2))
	})

	t.Run("snapshot events are loaded continuously", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 10

		// First partitionHandler is created, tracks some series and creates a snapshot.
		ph1 := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
		requireTrackSeries(t, ph1, tenantID, []uint64{1, 2}, noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{1, 2}})

		// New partitionHandler is created it loads the events.
		// We need to create this partitionHandler on a different instance because otherwise own events are ignored.
		ph2 := h.newHandler(t, func(cfg *Config) {
			cfg.InstanceRing.InstanceID = "usage-tracker-zone-b-1"
			cfg.InstanceRing.InstanceZone = "zone-b" // Doesn't necessarily need to be different.
		})
		consumedEvents := make(chan string, 10)
		ph2.onConsumeEvent = func(typ string) { consumedEvents <- typ }
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph2))
		requirePerTenantSeries(t, ph2, map[string]uint64{tenantID: 2})
		// We artificially reset its state, let's say it didn't receive any requests for series 1 and 2 for a while.
		ph2.store.cleanup(time.Now().Add(2 * ph2.cfg.IdleTimeout))
		requirePerTenantSeries(t, ph2, map[string]uint64{})

		// ph2 publishes a snapshot of its current state. ph2 should sync.
		require.NoError(t, ph1.publishSnapshot(ctx))
		h.expectEvents(t, expectedSnapshotEvent{})

		// Wait until ph2 receives the snapshot event.
		select {
		case typ := <-consumedEvents:
			require.Equal(t, eventTypeSnapshot, typ, "expected ph2 to consume snapshot event, got %s", typ)
		case <-time.After(10 * time.Second):
			t.Fatal("timeout waiting for ph2 to consume snapshot event")
		}

		// onConsumeEvent fires as soon as the snapshot event is enqueued in the
		// snapshotsFromEvents channel (inside processSnapshotEventAsync), but the
		// actual store update happens asynchronously in loadSnapshotsFromEvents.
		// Checking state immediately after the channel signal is a race; use
		// Eventually to wait for the load to complete.
		require.Eventually(t, func() bool {
			ph2.store.mtx.RLock()
			defer ph2.store.mtx.RUnlock()
			tenant, ok := ph2.store.tenants[tenantID]
			return ok && tenant.series.Load() == 2
		}, 5*time.Second, 10*time.Millisecond, "expected ph2 to have 2 series for %s after snapshot load", tenantID)

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph2))
	})

	t.Run("events published after snapshot are correctly consumed", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 10

		// First partitionHandler is created, tracks some series and creates a snapshot.
		ph := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		requireTrackSeries(t, ph, tenantID, []uint64{1, 2}, noRejected)
		// Consume the series created events.
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{1, 2}})

		// Publish a snapshot manually.
		require.NoError(t, ph.publishSnapshot(ctx))

		// Expect a snapshot event, consume it.
		h.expectEvents(t, expectedSnapshotEvent{})

		// Track one more series after the snapshot.
		requireTrackSeries(t, ph, tenantID, []uint64{3}, noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{3}})
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 3})

		// Shutdown this partitionHandler (not really needed to be done yet).
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))

		// New partitionHandler is created it should load 2 series from the snapshot and 1 series from the event.
		ph = h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 3})
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("only last snapshot and the events after it are processed", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 10

		// First partitionHandler is created, tracks some series and creates a snapshot.
		ph := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		requireTrackSeries(t, ph, tenantID, []uint64{1}, noRejected)
		requireTrackSeries(t, ph, tenantID, []uint64{2}, noRejected)
		requireTrackSeries(t, ph, tenantID, []uint64{3}, noRejected)
		// Consume the series created events.
		h.expectEvents(t,
			expectedSeriesCreatedEvent{tenantID, []uint64{1}},
			expectedSeriesCreatedEvent{tenantID, []uint64{2}},
			expectedSeriesCreatedEvent{tenantID, []uint64{3}},
		)
		// Publish a snapshot manually and consume the event.
		require.NoError(t, ph.publishSnapshot(ctx))
		h.expectEvents(t, expectedSnapshotEvent{})
		// Publish another event.
		requireTrackSeries(t, ph, tenantID, []uint64{4, 5}, noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{4, 5}})
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 5})

		// *** Reset the partitionHandler ***
		// This simulates some time passing and series expired.
		ph.store.cleanup(time.Now().Add(2 * ph.cfg.IdleTimeout))
		// We should now have 0 series again (tenant is fully deleted).
		requirePerTenantSeries(t, ph, map[string]uint64{})

		// Track different series.
		requireTrackSeries(t, ph, tenantID, []uint64{100, 200, 300}, noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{100, 200, 300}})

		// Publish a a snapshot and consume the event.
		require.NoError(t, ph.publishSnapshot(ctx))
		h.expectEvents(t, expectedSnapshotEvent{})

		// Track some more series.
		requireTrackSeries(t, ph, tenantID, []uint64{400, 500}, noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{400, 500}})

		// Shutdown this partitionHandler (not really needed to be done yet).
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))

		// New partitionHandler is created it should load 3 series {100, 200, 300} from the snapshot and 2 series {300, 400} from the event.
		// We don't load the series {1, 2, 3, 4, 5} from the previous snapshot/events.
		ph = h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 5})
		// Since the limit is 10 and currentLimit is 8 (after loading 5 series), by sending series {1, 2, 3, 4, 5, 100, 200, 300, 400, 500} we can accept 3 more series (up to 8 total), so we accept {1, 2, 3} and reject {4, 5}.
		requireTrackSeries(t, ph, tenantID, []uint64{1, 2, 3, 4, 5, 100, 200, 300, 400, 500}, []uint64{4, 5})

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("partition handler startup waits until snapshot is loaded", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3

		// First partitionHandler is created, tracks some series and creates a snapshot and it's shut down.
		startPartitionHandlerTrackTwoSeriesAndShutDown(t, h)

		// New partitionHandler is created, loads the snapshot and should contain the same series.
		ph := h.newHandler(t)
		// This partitionHandler has a slow bucket reader.
		unblock := make(chan struct{})
		running := make(chan struct{})
		ph.snapshotsBucket = &slowBucket{ph.snapshotsBucket, unblock}

		go func() {
			assert.NoError(t, services.StartAndAwaitRunning(ctx, ph))
			close(running)
		}()
		// Wait a little bit.
		time.Sleep(500 * time.Millisecond)

		// While partition handler is starting the per-tenant metrics should not be registered yet.
		descs := make(chan *prometheus.Desc)
		go func() {
			h.reg.Describe(descs)
			close(descs)
		}()
		for desc := range descs {
			assert.NotContains(t, desc.String(), activeSeriesMetricName, "partition handler should not register per-tenant metrics while starting")
		}

		// Unblock the bucket reader, so it can load the snapshot.
		close(unblock)

		select {
		case <-time.After(5 * time.Second):
			t.Fatal("timeout waiting for partition handler to start")
		case <-running:
			requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
			require.NoError(t, testutil.CollectAndCompare(h.reg, strings.NewReader(`
			# HELP cortex_usage_tracker_active_series Number of active series tracker for each user.
			# TYPE cortex_usage_tracker_active_series gauge
			cortex_usage_tracker_active_series{partition="0",pidx="1",user="tenant-1"} 2
		`), "cortex_usage_tracker_active_series"))
		}

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("snapshot is loaded only once at startup (event is ignored)", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3

		// First partitionHandler is created, tracks some series and creates a snapshot and it's shut down.
		startPartitionHandlerTrackTwoSeriesAndShutDown(t, h)

		// New partitionHandler is created, loads the snapshot and should contain the same series.
		ph := h.newHandler(t)
		// This partitionHandler has a slow bucket reader.
		getCalls := atomic.NewInt64(0)
		ph.snapshotsBucket = &getCounterBucketReader{ph.snapshotsBucket, getCalls}

		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
		require.Equal(t, int64(1), getCalls.Load(), "snapshot should be loaded only once at startup")

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("can skip snapshot loading through config", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3

		// First partitionHandler is created, tracks some series and creates a snapshot and it's shut down.
		startPartitionHandlerTrackTwoSeriesAndShutDown(t, h)

		// New partitionHandler is created that skips snapshot loading at startup.
		ph := h.newHandler(t, func(cfg *Config) {
			cfg.SkipSnapshotLoadingAtStartup = true
		})

		getCalls := atomic.NewInt64(0)
		ph.snapshotsBucket = &getCounterBucketReader{ph.snapshotsBucket, getCalls}

		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
		require.Equal(t, int64(0), getCalls.Load(), "snapshot should not be loaded")

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("snapshot and events are not loaded if they are too old", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3

		// First partitionHandler is created, tracks some series and creates a snapshot and it's shut down.
		startPartitionHandlerTrackTwoSeriesAndShutDown(t, h)

		// Wait 1 second for the snapshot to expire.
		time.Sleep(time.Second)

		// New partitionHandler is created, it has IdleTimeout set to 1 second, which already passed, so old snapshot should not be loaded.
		ph := h.newHandler(t, func(cfg *Config) { cfg.IdleTimeout = time.Second })
		// This partitionHandler has a slow bucket reader.
		getCalls := atomic.NewInt64(0)
		ph.snapshotsBucket = &getCounterBucketReader{ph.snapshotsBucket, getCalls}

		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		requirePerTenantSeries(t, ph, map[string]uint64{}) // Should be empty.
		require.Equal(t, int64(0), getCalls.Load(), "snapshot should not be loaded because it's too old")

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("snapshot is loaded after Kafka reports lost snapshot records", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3
		publishTwoSnapshotRecordsAndKeepTheLast(ctx, t, h, tenantID)

		// Fake data loss. kfake can't drop records from the end of a log, so instead it tells the client that record 1
		// was lost: the client reports ErrDataLoss and resumes at offset 0.
		dataLoss := h.injectDataLoss(snapshotsMetadataTopic, 1, 0, nil)
		// Record 1 really still exists. It plays the part of the last record left after real data loss. Reads from
		// offset 0 get no records, so the snapshot only loads if the code reads offset 1 (end - 1) itself.
		h.cluster.ControlKey(kmsg.Fetch.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
			if !dataLoss.answeredEpoch.Load() {
				return nil, nil, false
			}
			resp, ok := noRecordsFetchResponse(req.(*kmsg.FetchRequest), snapshotsMetadataTopic, h.cluster.TopicInfo(snapshotsMetadataTopic).TopicID, func(offset int64) bool { return offset < 1 })
			if ok {
				h.cluster.KeepControl() // Keep answering: the client fetches again after each empty response.
			}
			return resp, nil, ok
		})

		// New partitionHandler with a long idle timeout, so waiting for the snapshot record would exceed the test timeout.
		ph := h.newHandler(t, func(cfg *Config) { cfg.IdleTimeout = time.Hour })
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		dataLoss.requireInjected(t)
		require.False(t, ph.loadedLastSnapshotTimestamp.IsZero(), "the snapshot should be loaded after the data loss")
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("startup continues without a snapshot when Kafka lost all snapshot records", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3
		publishTwoSnapshotRecordsAndKeepTheLast(ctx, t, h, tenantID)

		// Report data loss only after the snapshot loading looked up the first offset after the idle timeout, which it does
		// before reading. After the data loss, both lookups say the partition is empty: the end offset is still 2, and
		// there is no record after the idle timeout, as when Kafka lost the only record.
		var lookedUpOffsetAfter, listedEmpty atomic.Bool
		dataLoss := h.injectDataLoss(snapshotsMetadataTopic, 1, 0, lookedUpOffsetAfter.Load)
		h.cluster.ControlKey(kmsg.ListOffsets.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
			listReq := req.(*kmsg.ListOffsetsRequest)
			if len(listReq.Topics) != 1 || listReq.Topics[0].Topic != snapshotsMetadataTopic {
				return nil, nil, false
			}
			if !dataLoss.answeredEpoch.Load() {
				if listReq.Topics[0].Partitions[0].Timestamp >= 0 {
					lookedUpOffsetAfter.Store(true)
				}
				return nil, nil, false
			}
			listedEmpty.Store(true)
			h.cluster.KeepControl() // Answer both lookups: the end offset and the first offset after the idle timeout.
			return listOffsetsResponse(listReq, 2), nil, true
		})

		ph := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		dataLoss.requireInjected(t)
		require.True(t, listedEmpty.Load(), "the offset lookups after the data loss should have been answered")
		require.True(t, ph.loadedLastSnapshotTimestamp.IsZero(), "no snapshot should be loaded")
		require.Equal(t, float64(0), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))
		// Series are still loaded from the events topic.
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("startup doesn't wait for events that Kafka lost", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3

		// Publish one series created event, at offset 0, and no snapshot.
		ph1 := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
		requireTrackSeries(t, ph1, tenantID, []uint64{1, 2}, noRejected)
		h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{1, 2}})
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))
		// Close the helper's reader, so only the new partition handler fetches the events topic.
		h.eventsKafkaReader.Close()

		// The first end offset lookup says the log ends at offset 6, as it did before Kafka lost records.
		var listedEndOffset atomic.Bool
		h.cluster.ControlKey(kmsg.ListOffsets.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
			listReq := req.(*kmsg.ListOffsetsRequest)
			if len(listReq.Topics) != 1 || listReq.Topics[0].Topic != eventsTopic || listReq.Topics[0].Partitions[0].Timestamp != -1 {
				return nil, nil, false
			}
			listedEndOffset.Store(true)
			return listOffsetsResponse(listReq, 6), nil, true
		})
		// After reading offset 0, Kafka reports that the log now ends at offset 0, so offsets 1 to 5 never arrive.
		dataLoss := h.injectDataLoss(eventsTopic, 1, 0, listedEndOffset.Load)

		// New partitionHandler with a long idle timeout, so waiting for the lost events would exceed the test timeout.
		ph := h.newHandler(t, func(cfg *Config) { cfg.IdleTimeout = time.Hour })
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		require.True(t, listedEndOffset.Load(), "the first end offset lookup should have been answered")
		dataLoss.requireInjected(t)
		require.Equal(t, float64(0), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
		// The client resumed at offset 0, so the event there was loaded again before start-up completed.
		require.Equal(t, float64(2), testutil.ToFloat64(ph.seriesCreatedEventsReceived))
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("startup doesn't wait for events that Kafka lost before the first event was read", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 10

		// Publish three series created events, at offsets 0, 1 and 2, and no snapshot.
		ph1 := h.newHandler(t)
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
		for _, series := range []uint64{1, 2, 3} {
			requireTrackSeries(t, ph1, tenantID, []uint64{series}, noRejected)
			h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{series}})
		}
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))
		// Close the helper's reader: it's at offset 3 and would get the injected data loss instead of the new handler.
		h.eventsKafkaReader.Close()

		// The idle timeout lookups say loading starts at offset 2. Then Kafka reports that the log ends at offset 1, so
		// the client resumes at offset 1 before any event was read, and offsets 1 and 2 never arrive.
		var listedOffsetAfter, listedEndOffsetAfterDataLoss atomic.Bool
		dataLoss := h.injectDataLoss(eventsTopic, 2, 1, listedOffsetAfter.Load)
		topicID := h.cluster.TopicInfo(eventsTopic).TopicID
		h.cluster.ControlKey(kmsg.Fetch.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
			h.cluster.KeepControl()
			if !dataLoss.answeredEpoch.Load() {
				return nil, nil, false
			}
			resp, ok := noRecordsFetchResponse(req.(*kmsg.FetchRequest), eventsTopic, topicID, func(offset int64) bool { return offset >= 1 })
			return resp, nil, ok
		})
		h.cluster.ControlKey(kmsg.ListOffsets.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
			h.cluster.KeepControl()
			listReq := req.(*kmsg.ListOffsetsRequest)
			if len(listReq.Topics) != 1 || listReq.Topics[0].Topic != eventsTopic {
				return nil, nil, false
			}
			switch timestamp := listReq.Topics[0].Partitions[0].Timestamp; {
			case timestamp >= 0:
				listedOffsetAfter.Store(true)
				resp := listOffsetsResponse(listReq, 2)
				// The client needs the leader epoch to detect data loss.
				resp.Topics[0].Partitions[0].LeaderEpoch = 0
				return resp, nil, true
			case timestamp == -1 && dataLoss.answeredEpoch.Load():
				listedEndOffsetAfterDataLoss.Store(true)
				return listOffsetsResponse(listReq, 1), nil, true
			}
			return nil, nil, false
		})

		// New partitionHandler with a long idle timeout, so waiting for the lost events would exceed the test timeout.
		ph := h.newHandler(t, func(cfg *Config) { cfg.IdleTimeout = time.Hour })
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		require.True(t, listedOffsetAfter.Load(), "the offset after idle timeout lookups should have been answered")
		dataLoss.requireInjected(t)
		require.True(t, listedEndOffsetAfterDataLoss.Load(), "the end offset lookup after the data loss should have been answered")
		require.Equal(t, float64(0), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))
		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	for name, skipSnapshotLoading := range map[string]bool{
		"snapshot events aren't ignored after Kafka lost events while loading them":                        false,
		"snapshot events are ignored after Kafka lost events while loading them, if snapshots are skipped": true,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			h := newPartitionHandlerTestHelper(t)
			h.limiter[tenantID] = 10

			// Publish two series created events, at offsets 0 and 1, and a snapshot. Its events offset is 1, and its
			// snapshot event is at offset 2.
			ph1 := h.newHandler(t)
			require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
			for _, series := range []uint64{1, 2} {
				requireTrackSeries(t, ph1, tenantID, []uint64{series}, noRejected)
				h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{series}})
			}
			require.Eventually(t, func() bool { return ph1.lastPublishedEventOffset.Load() == 1 }, 5*time.Second, 10*time.Millisecond, "the second event should be recorded as published")
			require.NoError(t, ph1.publishSnapshot(ctx))
			h.expectEvents(t, expectedSnapshotEvent{})
			require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))
			// Stop the helper's reader, so only the new partition handler fetches the events topic.
			h.eventsKafkaReader.PauseFetchPartitions(map[string][]int32{eventsTopic: {0}})

			// The first end offset lookup says the log ends at offset 6, as it did before Kafka lost records.
			var listedEndOffset atomic.Bool
			h.cluster.ControlKey(kmsg.ListOffsets.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
				listReq := req.(*kmsg.ListOffsetsRequest)
				if len(listReq.Topics) != 1 || listReq.Topics[0].Topic != eventsTopic || listReq.Topics[0].Partitions[0].Timestamp != -1 {
					return nil, nil, false
				}
				listedEndOffset.Store(true)
				return listOffsetsResponse(listReq, 6), nil, true
			})
			// After reading offset 2, Kafka reports that the log now ends at offset 2, so the client resumes at offset 2.
			dataLoss := h.injectDataLoss(eventsTopic, 3, 2, nil)

			// New partitionHandler with a long idle timeout, so waiting for the lost events would exceed the test timeout.
			ph := h.newHandler(t, func(cfg *Config) {
				cfg.IdleTimeout = time.Hour
				cfg.SkipSnapshotLoadingAtStartup = skipSnapshotLoading
			})
			require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
			require.True(t, listedEndOffset.Load(), "the first end offset lookup should have been answered")
			dataLoss.requireInjected(t)
			require.Equal(t, float64(0), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))
			requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
			if skipSnapshotLoading {
				// No snapshot is loaded at start-up, from the snapshot record or from the events.
				require.Equal(t, float64(0), testutil.ToFloat64(ph.snapshotEventsReceived))
			} else {
				// The snapshot's last snapshot event offset is 2. The events from offset 2 on replace the lost ones, so
				// the snapshot event among them is loaded before start-up completes.
				require.Equal(t, int64(1), ph.ignoreSnapshotEventsUntil)
				require.Equal(t, float64(1), testutil.ToFloat64(ph.snapshotEventsReceived))
			}
			require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
		})
	}

	// The loaded snapshot's snapshot events are past the end of the events topic when Kafka lost them. The snapshot
	// events that the topic holds from the snapshot's time on are then newer than the snapshot, and the ones published
	// later reuse the lost offsets. kfake can't drop records from the end of a log, so the snapshot record is
	// published again with higher offsets instead, as if it was taken when the topic was longer.
	for name, tc := range map[string]struct {
		eventsOffset, lastSnapshotEventOffset int64
		expectedSnapshotEventsLoaded          float64
	}{
		// The topic's last event is at offset 2, before the events offset, and the snapshot's snapshot events are gone:
		// the snapshot event at offset 2 is newer than the snapshot.
		"topic ends before the snapshot's events offset": {eventsOffset: 10, lastSnapshotEventOffset: 12, expectedSnapshotEventsLoaded: 1},
		// Same, but the snapshot was taken after Kafka lost events, so its snapshot event is still there, at offset 2.
		"topic ends before the snapshot's events offset, after its last snapshot event": {eventsOffset: 10, lastSnapshotEventOffset: 2, expectedSnapshotEventsLoaded: 0},
		// The topic's last event is at offset 2, after the events offset: the snapshot event there is the snapshot's own.
		"topic ends before the snapshot's last snapshot event": {eventsOffset: 1, lastSnapshotEventOffset: 5, expectedSnapshotEventsLoaded: 0},
	} {
		t.Run("snapshot events aren't ignored after Kafka lost the snapshot's own: "+name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			h := newPartitionHandlerTestHelper(t)
			h.limiter[tenantID] = 10

			// Publish two series created events, at offsets 0 and 1, and a snapshot. Its events offset is 1, and its
			// snapshot event is at offset 2.
			ph1 := h.newHandler(t)
			require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
			for _, series := range []uint64{1, 2} {
				requireTrackSeries(t, ph1, tenantID, []uint64{series}, noRejected)
				h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{series}})
			}
			require.Eventually(t, func() bool { return ph1.lastPublishedEventOffset.Load() == 1 }, 5*time.Second, 10*time.Millisecond, "the second event should be recorded as published")
			require.NoError(t, ph1.publishSnapshot(ctx))
			h.expectEvents(t, expectedSnapshotEvent{})
			require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))

			// Publish the snapshot record again with the offsets of the test case.
			snapshotsReader, err := kgo.NewClient(kgo.SeedBrokers(h.cluster.ListenAddrs()...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
				snapshotsMetadataTopic: {0: kgo.NewOffset().AtStart()},
			}))
			require.NoError(t, err)
			defer snapshotsReader.Close()
			fetches := snapshotsReader.PollFetches(ctx)
			require.NoError(t, fetches.Err())
			records := fetches.Records()
			require.Len(t, records, 1)
			var snapshot usagetrackerpb.SnapshotRecord
			require.NoError(t, snapshot.Unmarshal(records[0].Value))
			require.Equal(t, int64(1), snapshot.LastEventOffsetPublishedBeforeSnapshot)
			require.Equal(t, int64(2), snapshot.LastSnapshotEventOffset)
			snapshot.LastEventOffsetPublishedBeforeSnapshot = tc.eventsOffset
			snapshot.LastSnapshotEventOffset = tc.lastSnapshotEventOffset
			data, err := snapshot.Marshal()
			require.NoError(t, err)
			require.NoError(t, h.snapshotsKafkaWriter.ProduceSync(ctx, &kgo.Record{Topic: snapshotsMetadataTopic, Partition: 0, Headers: records[0].Headers, Value: data}).FirstErr())

			// New partitionHandler with a long idle timeout, so waiting for the lost events would exceed the test timeout.
			ph := h.newHandler(t, func(cfg *Config) { cfg.IdleTimeout = time.Hour })
			require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
			require.Equal(t, float64(0), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))
			requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})
			require.Equal(t, tc.expectedSnapshotEventsLoaded, testutil.ToFloat64(ph.snapshotEventsReceived))
			// The topic's last event is at offset 2, so no snapshot event published from now on is ignored.
			require.LessOrEqual(t, ph.ignoreSnapshotEventsUntil, int64(2))

			require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
		})
	}

	// The events topic ends at or before the snapshot's events offset when Kafka lost the events published after it,
	// the snapshot events included. There are no events to load, but the events published after start-up must still be
	// consumed. The end offset is faked because kfake can't drop records from the end of a log.
	for name, fakeEndOffset := range map[string]int64{
		"events topic is empty":                                 0,
		"events topic ends before the snapshot's events offset": 1,
		"events topic ends at the snapshot's events offset":     2,
	} {
		t.Run("events are consumed after startup when Kafka lost the events after the snapshot: "+name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()

			h := newPartitionHandlerTestHelper(t)
			h.limiter[tenantID] = 10

			// Publish two series created events, at offsets 0 and 1, and a snapshot. Its events offset is 1, and its
			// snapshot event is at offset 2.
			ph1 := h.newHandler(t)
			require.NoError(t, services.StartAndAwaitRunning(ctx, ph1))
			for _, series := range []uint64{1, 2} {
				requireTrackSeries(t, ph1, tenantID, []uint64{series}, noRejected)
				h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{series}})
			}
			// The snapshot takes its events offset from the produce callbacks, which run after the events reach Kafka.
			require.Eventually(t, func() bool { return ph1.lastPublishedEventOffset.Load() == 1 }, 5*time.Second, 10*time.Millisecond, "the second event should be recorded as published")
			require.NoError(t, ph1.publishSnapshot(ctx))
			h.expectEvents(t, expectedSnapshotEvent{})
			require.NoError(t, services.StopAndAwaitTerminated(ctx, ph1))

			// The first end offset lookup on the events topic, which loadEvents does before reading, says the topic ends
			// at fakeEndOffset, as if Kafka lost the events from there on. Later lookups get the real answer.
			var listedEndOffset atomic.Bool
			h.cluster.ControlKey(kmsg.ListOffsets.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
				listReq := req.(*kmsg.ListOffsetsRequest)
				if len(listReq.Topics) != 1 || listReq.Topics[0].Topic != eventsTopic || listReq.Topics[0].Partitions[0].Timestamp != -1 {
					return nil, nil, false
				}
				listedEndOffset.Store(true)
				return listOffsetsResponse(listReq, fakeEndOffset), nil, true
			})
			// Until start-up is over, fetches from fakeEndOffset on get no records, as fetches from the end of a log do.
			var started atomic.Bool
			topicID := h.cluster.TopicInfo(eventsTopic).TopicID
			h.cluster.ControlKey(kmsg.Fetch.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
				if started.Load() {
					return nil, nil, false
				}
				h.cluster.KeepControl()
				resp, ok := noRecordsFetchResponse(req.(*kmsg.FetchRequest), eventsTopic, topicID, func(offset int64) bool { return offset >= fakeEndOffset })
				return resp, nil, ok
			})

			// New partitionHandler with a long idle timeout: waiting for an event at start-up would exceed the test timeout.
			ph := h.newHandler(t, func(cfg *Config) { cfg.IdleTimeout = time.Hour })
			consumedEvents := make(chan string, 10)
			ph.onConsumeEvent = func(typ string) { consumedEvents <- typ }
			require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
			started.Store(true)
			require.True(t, listedEndOffset.Load(), "the first end offset lookup should have been answered")
			require.Equal(t, float64(0), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))
			requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})

			// Another instance creates a series. ph must receive its event.
			ph2 := h.newHandler(t, func(cfg *Config) {
				cfg.InstanceRing.InstanceID = "usage-tracker-zone-b-1"
				cfg.InstanceRing.InstanceZone = "zone-b"
			})
			require.NoError(t, services.StartAndAwaitRunning(ctx, ph2))
			requireTrackSeries(t, ph2, tenantID, []uint64{3}, noRejected)
			h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{3}})
			select {
			case typ := <-consumedEvents:
				require.Equal(t, eventTypeSeriesCreated, typ)
			case <-time.After(10 * time.Second):
				t.Fatal("timeout waiting for ph to consume the series created event")
			}
			requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 3})
			// The snapshot's last snapshot event offset is 2, past the faked end. Snapshot events published from now on
			// reuse the lost offsets, so they must not be ignored.
			require.LessOrEqual(t, ph.ignoreSnapshotEventsUntil, fakeEndOffset-1)

			require.NoError(t, services.StopAndAwaitTerminated(ctx, ph2))
			require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
		})
	}

	t.Run("startup doesn't wait for snapshot records that were deleted by retention", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3

		// First partitionHandler tracks some series, creates a snapshot, and shuts down.
		startPartitionHandlerTrackTwoSeriesAndShutDown(t, h)

		// Delete all snapshot records, like retention does, so the end offset is not zero but the partition is empty.
		adm := kadm.NewClient(h.snapshotsKafkaWriter)
		endOffsets, err := adm.ListEndOffsets(ctx, snapshotsMetadataTopic)
		require.NoError(t, err)
		require.NoError(t, endOffsets.Error())
		deleted, err := adm.DeleteRecords(ctx, endOffsets.Offsets())
		require.NoError(t, err)
		require.NoError(t, deleted.Error())

		// New partitionHandler with a long idle timeout, so waiting for a snapshot record would exceed the test timeout.
		ph := h.newHandler(t, func(cfg *Config) { cfg.IdleTimeout = time.Hour })

		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		require.Equal(t, float64(0), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))
		// Series are still loaded from the events topic, which wasn't deleted.
		requirePerTenantSeries(t, ph, map[string]uint64{tenantID: 2})

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("snapshot loading timeout at startup is tolerated and flagged", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3

		// First partitionHandler tracks some series, creates a snapshot, and shuts down.
		startPartitionHandlerTrackTwoSeriesAndShutDown(t, h)

		// New partitionHandler with a short idle timeout, so snapshotInterval() (IdleTimeout/2) becomes
		// the deadline for loading the snapshot and events at startup.
		ph := h.newHandler(t, func(cfg *Config) { cfg.IdleTimeout = 4 * time.Second })
		// Bucket reads block until the context is cancelled, so the snapshot load hits the startup deadline.
		ph.snapshotsBucket = &slowBucket{ph.snapshotsBucket, make(chan struct{})}

		// Startup is tolerated (doesn't fail) even though the snapshot couldn't be loaded in time...
		require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
		// ...and the failure is flagged so we can alert on it.
		require.Equal(t, float64(1), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))

		require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))
	})

	t.Run("non-timeout snapshot load error fails startup", func(t *testing.T) {
		t.Parallel()

		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		defer cancel()

		h := newPartitionHandlerTestHelper(t)
		h.limiter[tenantID] = 3

		// First partitionHandler tracks some series, creates a snapshot, and shuts down.
		startPartitionHandlerTrackTwoSeriesAndShutDown(t, h)

		// Fail fast on snapshot download with a non-context error. The default (long) idle timeout keeps
		// the startup deadline from firing, so this is treated as a genuine failure and not tolerated.
		ph := h.newHandler(t, func(cfg *Config) {
			cfg.SnapshotsLoadBackoff.MinBackoff = time.Millisecond
			cfg.SnapshotsLoadBackoff.MaxBackoff = time.Millisecond
			cfg.SnapshotsLoadBackoff.MaxRetries = 2
		})
		ph.snapshotsBucket = &erroringBucket{ph.snapshotsBucket, io.ErrClosedPipe}

		err := services.StartAndAwaitRunning(ctx, ph)
		require.Error(t, err)
		require.NotErrorIs(t, err, snapshotLoadingTookLongerThanDataRangeItCovers)
		// The failure is still flagged for alerting.
		require.Equal(t, float64(1), testutil.ToFloat64(ph.snapshotLoadFailedAtStartup))
	})
}

func requireTrackSeries(t *testing.T, p *partitionHandler, id string, series, rejected []uint64) {
	t.Helper()
	actualRejected, err := p.store.trackSeries(t.Context(), id, series, time.Now())
	require.NoError(t, err, "failed to track series for tenant %s in partition %d", id, p.partitionID)
	if len(rejected) == 0 && len(actualRejected) == 0 {
		return // No series tracked, no rejected series.
	}
	require.ElementsMatch(t, rejected, actualRejected, "wrong rejected series for tenant %s in partition %d", id, p.partitionID)
}

func requirePerTenantSeries(t *testing.T, p *partitionHandler, expected map[string]uint64) {
	t.Helper()
	actual := make(map[string]uint64)
	p.store.mtx.RLock()
	for tenantID, tenant := range p.store.tenants {
		actual[tenantID] = tenant.series.Load()
	}
	p.store.mtx.RUnlock()
	require.Equal(t, expected, actual, "unexpected series counts in partition %d", p.partitionID)
}

func newPartitionHandlerTestHelper(t *testing.T) *partitionHandlerTestHelper {
	consulConfig := consul.Config{
		MaxCasRetries: 100,
		CasRetryDelay: 10 * time.Millisecond,
	}
	ikv, instanceKVCloser := consul.NewInMemoryClientWithConfig(ring.GetCodec(), consulConfig, log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, instanceKVCloser.Close()) })
	pkv, partitionKVCloser := consul.NewInMemoryClientWithConfig(ring.GetPartitionRingCodec(), consulConfig, log.NewNopLogger(), nil)
	t.Cleanup(func() { assert.NoError(t, partitionKVCloser.Close()) })
	cluster := fakeKafkaCluster(t, eventsTopic, snapshotsMetadataTopic)

	cfg := newTestUsageTrackerConfig(t, "usage-tracker-zone-a-0", "zone-a", ikv, pkv, cluster)
	logger := utiltest.NewTestingLogger(t)

	reg := prometheus.NewRegistry()

	// Create Kafka writer for events storage.
	eventsKafkaWriter, err := ingest.NewKafkaWriterClient(cfg.EventsStorageWriter, 20, logger, prometheus.WrapRegistererWith(prometheus.Labels{"component": eventsKafkaWriterComponent}, reg))
	require.NoError(t, err)
	t.Cleanup(eventsKafkaWriter.Close)

	// Create Kafka writer for snapshots metadata storage.
	snapshotsKafkaWriter, err := ingest.NewKafkaWriterClient(cfg.SnapshotsMetadataWriter, 20, logger, prometheus.WrapRegistererWith(prometheus.Labels{"component": snapshotsKafkaWriterComponent}, reg))
	require.NoError(t, err)
	t.Cleanup(snapshotsKafkaWriter.Close)

	snapshotsBucket, err := bucket.NewClient(context.Background(), cfg.SnapshotsStorage, "usage-tracker-snapshots", logger, reg)
	require.NoError(t, err)

	eventsKafkaReader, err := ingest.NewKafkaReaderClient(cfg.EventsStorageReader, ingest.NewKafkaReaderClientMetrics(ingest.ReaderMetricsPrefix, "test-helper", prometheus.NewRegistry()), logger)
	require.NoError(t, err)
	eventsKafkaReader.AddConsumePartitions(map[string]map[int32]kgo.Offset{
		cfg.EventsStorageWriter.Topic: {0: kgo.NewOffset().AtStart()},
	})
	t.Cleanup(eventsKafkaReader.Close)

	return &partitionHandlerTestHelper{
		cfg: cfg,

		ikv:                  ikv,
		pkv:                  pkv,
		eventsKafkaWriter:    eventsKafkaWriter,
		snapshotsKafkaWriter: snapshotsKafkaWriter,
		snapshotsBucket:      snapshotsBucket,
		limiter:              limiterMock{},
		logger:               logger,
		reg:                  reg,

		// Needed to run test helpers.
		eventsKafkaReader: eventsKafkaReader,
		cluster:           cluster,
	}
}

type partitionHandlerTestHelper struct {
	cfg Config

	ikv                  *consul.Client
	pkv                  *consul.Client
	eventsKafkaWriter    *kgo.Client
	snapshotsKafkaWriter *kgo.Client
	snapshotsBucket      objstore.InstrumentedBucket
	limiter              limiterMock
	logger               *utiltest.TestingLogger
	reg                  *prometheus.Registry

	// Needed to run test helpers.
	eventsKafkaReader *kgo.Client
	cluster           *kfake.Cluster

	pidx int // Identify each partitionHandler in the logs.
}

func (h *partitionHandlerTestHelper) newHandler(t *testing.T, maybeConfigure ...func(cfg *Config)) *partitionHandler {
	t.Helper()
	return h.newHandlerForPartitionID(t, 0, maybeConfigure...)
}

func (h *partitionHandlerTestHelper) newHandlerForPartitionID(t *testing.T, partitionID int32, maybeConfigure ...func(cfg *Config)) *partitionHandler {
	t.Helper()
	// Wrap logger to understand test logs easier.
	logger := log.With(h.logger, "pidx", h.pidx)
	// Wrap the registry to allow running two partitionHandler handlers for the same partitionHandler ID (this doesn't happen in usage-tracker).
	reg := prometheus.WrapRegistererWith(prometheus.Labels{"pidx": strconv.Itoa(h.pidx)}, h.reg)
	h.pidx++

	cfg := h.cfg
	for _, configure := range maybeConfigure {
		configure(&cfg)
	}
	instanceRing, err := NewInstanceRingClient(cfg.InstanceRing, logger, reg)
	require.NoError(t, err)
	startServiceAndStopOnCleanup(t, instanceRing)

	p, err := newPartitionHandler(partitionID, cfg, h.pkv, h.eventsKafkaWriter, h.snapshotsKafkaWriter, h.snapshotsBucket, h.limiter, newTestShardFactoryWithShards(cfg.NumShards), logger, reg)
	require.NoError(t, err)
	t.Cleanup(func() {
		if s := p.State(); s == services.Starting || s == services.Running {
			_ = services.StopAndAwaitTerminated(context.Background(), p)
		}
		p.eventsKafkaReader.Close()
		p.snapshotsKafkaReader.Close()
	})
	return p
}

func (h *partitionHandlerTestHelper) expectEvents(t *testing.T, expectedEvents ...any) {
	t.Helper()

	// Use a generous timeout so that slow CI machines don't trip the deadline before
	// the Kafka batch-publish timer fires (typically O(100ms)).
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	i := 0
	for ctx.Err() == nil && i < len(expectedEvents) {
		// Pass ctx (not t.Context()) so the poll is actually bounded by the local
		// deadline.  Using t.Context() caused the loop-condition
		// check and the blocking call used *different* contexts, so a slow delivery
		// could cause the loop to exit early and leave unconsumed records in the
		// stream, corrupting subsequent expectEvents calls.
		fetches := h.eventsKafkaReader.PollRecords(ctx, max(1, len(expectedEvents)-i))
		if ctx.Err() != nil {
			break // deadline expired during the poll; caught by the assertion below
		}
		require.NoError(t, fetches.Err(), "could not fetch events from Kafka, current: %d, expected: %d", i, len(expectedEvents))
		fetches.EachRecord(func(record *kgo.Record) {
			switch expected := expectedEvents[i].(type) {
			case expectedSeriesCreatedEvent:
				typ, ok := recordHeader(record, eventTypeRecordHeader)
				require.True(t, ok, "expected a snapshot event at %d, got no type header", i)
				require.Equal(t, eventTypeSeriesCreated, typ, "expected a series created event at %d, got %s on offset %d", i, typ, record.Offset)

				var ev usagetrackerpb.SeriesCreatedEvent
				require.NoError(t, ev.Unmarshal(record.Value))
				got := expectedSeriesCreatedEvent{
					userID: ev.UserID,
					series: ev.SeriesHashes,
				}
				// Order doesn't matter, so sort the slices.
				slices.Sort(got.series)
				slices.Sort(expected.series)
				require.Equal(t, expected, got, "wrong snapshot event at %d offset %d", i, record.Offset)
			case expectedSnapshotEvent:
				typ, ok := recordHeader(record, eventTypeRecordHeader)
				require.True(t, ok, "expected a snapshot event at %d, got no type header", i)
				require.Equal(t, eventTypeSnapshot, typ, "expected a snapshot event at %d, got %s on offset %d", i, typ, record.Offset)
			}

			i++
		})
	}
	require.Equal(t, len(expectedEvents), i, "expected %d events but only received %d within timeout", len(expectedEvents), i)
}

type expectedSeriesCreatedEvent struct {
	userID string
	series []uint64
}

type expectedSnapshotEvent struct{}

type slowBucket struct {
	objstore.Bucket
	unblock chan struct{}
}

func (s *slowBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	select {
	case <-s.unblock:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return s.Bucket.Get(ctx, name)
}

type getCounterBucketReader struct {
	objstore.Bucket

	getCalls *atomic.Int64
}

func (s *getCounterBucketReader) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	s.getCalls.Inc()
	return s.Bucket.Get(ctx, name)
}

type erroringBucket struct {
	objstore.Bucket
	err error
}

func (b *erroringBucket) Get(context.Context, string) (io.ReadCloser, error) {
	return nil, b.err
}

// publishTwoSnapshotRecordsAndKeepTheLast publishes two snapshot records, at offsets 0 and 1, and deletes the first one,
// like retention does. With a single record left, the snapshots reader starts at the log start with its leader epoch,
// which the client needs to detect data loss.
func publishTwoSnapshotRecordsAndKeepTheLast(ctx context.Context, t *testing.T, h *partitionHandlerTestHelper, tenantID string) {
	t.Helper()
	ph := h.newHandler(t)
	require.NoError(t, services.StartAndAwaitRunning(ctx, ph))
	requireTrackSeries(t, ph, tenantID, []uint64{1, 2}, noRejected)
	h.expectEvents(t, expectedSeriesCreatedEvent{tenantID, []uint64{1, 2}})
	for range 2 {
		require.NoError(t, ph.publishSnapshot(ctx))
		h.expectEvents(t, expectedSnapshotEvent{})
	}
	require.NoError(t, services.StopAndAwaitTerminated(ctx, ph))

	deleted, err := kadm.NewClient(h.snapshotsKafkaWriter).DeleteRecords(ctx, kadm.Offsets{snapshotsMetadataTopic: {0: {Topic: snapshotsMetadataTopic, Partition: 0, At: 1}}})
	require.NoError(t, err)
	require.NoError(t, deleted.Error())
}

type dataLossInjection struct {
	rejectedFetch, answeredEpoch atomic.Bool
}

func (d *dataLossInjection) requireInjected(t *testing.T) {
	t.Helper()
	require.True(t, d.rejectedFetch.Load() && d.answeredEpoch.Load(), "Kafka should have reported data loss")
}

// injectDataLoss makes the fake Kafka act as if the leader of partition 0 of topic changed and records were lost.
// It answers the first fetch from fromOffset with "the leader changed" (FENCED_LEADER_EPOCH), then the client's
// question where its leader epoch ends with epochEndOffset. If epochEndOffset is lower than the offset the client
// fetches, the client reports *kgo.ErrDataLoss and resumes at epochEndOffset. Each answer is given once; later requests
// are handled normally. If ready isn't nil, fetches from fromOffset get no records until ready returns true.
func (h *partitionHandlerTestHelper) injectDataLoss(topic string, fromOffset, epochEndOffset int64, ready func() bool) *dataLossInjection {
	d := &dataLossInjection{}
	topicID := h.cluster.TopicInfo(topic).TopicID
	h.cluster.ControlKey(kmsg.Fetch.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
		fetchReq := req.(*kmsg.FetchRequest)
		fromOffsetOn := func(offset int64) bool { return offset >= fromOffset }
		if ready != nil && !ready() {
			// Keep the control function until it has answered with the error: answering would drop it otherwise.
			h.cluster.KeepControl()
			resp, ok := noRecordsFetchResponse(fetchReq, topic, topicID, fromOffsetOn)
			return resp, nil, ok
		}
		resp, ok := fetchResponseWithError(fetchReq, topic, topicID, fromOffsetOn, kerr.FencedLeaderEpoch.Code)
		if ok {
			d.rejectedFetch.Store(true)
			// Answer only once, also if KeepControl was called while not ready.
			h.cluster.DropControl()
		}
		return resp, nil, ok
	})
	h.cluster.ControlKey(kmsg.OffsetForLeaderEpoch.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
		epochReq := req.(*kmsg.OffsetForLeaderEpochRequest)
		if !d.rejectedFetch.Load() {
			return nil, nil, false
		}
		resp := epochReq.ResponseKind().(*kmsg.OffsetForLeaderEpochResponse)
		for _, reqTopic := range epochReq.Topics {
			if reqTopic.Topic != topic {
				return nil, nil, false
			}
			respTopic := kmsg.NewOffsetForLeaderEpochResponseTopic()
			respTopic.Topic = reqTopic.Topic
			for _, reqPartition := range reqTopic.Partitions {
				respPartition := kmsg.NewOffsetForLeaderEpochResponseTopicPartition()
				respPartition.Partition = reqPartition.Partition
				respPartition.LeaderEpoch = reqPartition.LeaderEpoch
				respPartition.EndOffset = epochEndOffset
				respTopic.Partitions = append(respTopic.Partitions, respPartition)
			}
			resp.Topics = append(resp.Topics, respTopic)
		}
		d.answeredEpoch.Store(true)
		return resp, nil, true
	})
	return d
}

// fetchResponseWithError answers the fetches of partition 0 of topic whose offset matches with errorCode.
// It returns false if the request has no such fetch.
func fetchResponseWithError(fetchReq *kmsg.FetchRequest, topic string, topicID [16]byte, matches func(offset int64) bool, errorCode int16) (*kmsg.FetchResponse, bool) {
	resp := fetchReq.ResponseKind().(*kmsg.FetchResponse)
	for _, reqTopic := range fetchReq.Topics {
		if reqTopic.Topic != topic && reqTopic.TopicID != topicID {
			continue
		}
		for _, reqPartition := range reqTopic.Partitions {
			if reqPartition.Partition != 0 || !matches(reqPartition.FetchOffset) {
				continue
			}
			respTopic := kmsg.NewFetchResponseTopic()
			respTopic.Topic, respTopic.TopicID = reqTopic.Topic, reqTopic.TopicID
			respPartition := kmsg.NewFetchResponseTopicPartition()
			respPartition.Partition = reqPartition.Partition
			respPartition.ErrorCode = errorCode
			respPartition.HighWatermark = reqPartition.FetchOffset
			respPartition.LastStableOffset = reqPartition.FetchOffset
			respTopic.Partitions = append(respTopic.Partitions, respPartition)
			resp.Topics = append(resp.Topics, respTopic)
		}
	}
	return resp, len(resp.Topics) > 0
}

// noRecordsFetchResponse answers the fetches of partition 0 of topic whose offset matches with no records, as if the
// fetched offset were the end of the log.
func noRecordsFetchResponse(fetchReq *kmsg.FetchRequest, topic string, topicID [16]byte, matches func(offset int64) bool) (*kmsg.FetchResponse, bool) {
	return fetchResponseWithError(fetchReq, topic, topicID, matches, 0)
}

// listOffsetsResponse answers an end offset request for a single topic with endOffset for partition 0.
func listOffsetsResponse(listReq *kmsg.ListOffsetsRequest, endOffset int64) *kmsg.ListOffsetsResponse {
	resp := listReq.ResponseKind().(*kmsg.ListOffsetsResponse)
	respTopic := kmsg.NewListOffsetsResponseTopic()
	respTopic.Topic = listReq.Topics[0].Topic
	for _, reqPartition := range listReq.Topics[0].Partitions {
		respPartition := kmsg.NewListOffsetsResponseTopicPartition()
		respPartition.Partition = reqPartition.Partition
		respPartition.Timestamp = -1
		if reqPartition.Partition == 0 {
			respPartition.Offset = endOffset
		}
		respTopic.Partitions = append(respTopic.Partitions, respPartition)
	}
	resp.Topics = append(resp.Topics, respTopic)
	return resp
}

// Checks that data loss errors are returned separately, and that the first other fetch error is returned.
func TestSplitDataLossFromFetchErrors(t *testing.T) {
	errDataLoss := &kgo.ErrDataLoss{Topic: eventsTopic, Partition: 0, ConsumedTo: 10, ResetTo: 5}
	fetches := func(errs ...error) kgo.Fetches {
		partitions := make([]kgo.FetchPartition, 0, len(errs))
		for i, err := range errs {
			partitions = append(partitions, kgo.FetchPartition{Partition: int32(i), Err: err})
		}
		return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: eventsTopic, Partitions: partitions}}}}
	}

	for name, tc := range map[string]struct {
		fetches          kgo.Fetches
		expectedDataLoss *kgo.ErrDataLoss
		expectedErr      error
	}{
		"no errors": {
			fetches: fetches(nil),
		},
		"only data loss": {
			fetches:          fetches(errDataLoss),
			expectedDataLoss: errDataLoss,
		},
		"data loss and another error": {
			fetches:          fetches(errDataLoss, context.DeadlineExceeded),
			expectedDataLoss: errDataLoss,
			expectedErr:      context.DeadlineExceeded,
		},
		"returns the first other error": {
			fetches:     fetches(context.DeadlineExceeded, context.Canceled),
			expectedErr: context.DeadlineExceeded,
		},
	} {
		t.Run(name, func(t *testing.T) {
			dataLoss, err := splitDataLossFromFetchErrors(tc.fetches, log.NewNopLogger())
			require.Equal(t, tc.expectedDataLoss, dataLoss)
			require.ErrorIs(t, err, tc.expectedErr)
		})
	}
}
