// SPDX-License-Identifier: AGPL-3.0-only

package compactor

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/gorilla/mux"
	"github.com/grafana/dskit/middleware"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/mimirtool/client"
	mimir_tsdb "github.com/grafana/mimir/pkg/storage/tsdb"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

func TestMultitenantCompactor_BackfillNoCompactEndToEnd(t *testing.T) {
	const tenantID = "test"

	for name, noCompact := range map[string]bool{"no-compact": true, "plain": false} {
		t.Run(name, func(t *testing.T) {
			inmem := objstore.NewInMemBucket()
			cfgProvider := newMockConfigProvider()
			cfgProvider.blockUploadEnabled[tenantID] = true
			c := &MultitenantCompactor{
				logger:            log.NewNopLogger(),
				bucketClient:      block.BucketWithGlobalMarkers(inmem),
				cfgProvider:       cfgProvider,
				blockUploadBlocks: promauto.With(nil).NewCounterVec(prometheus.CounterOpts{}, []string{tenantID}),
				blockUploadBytes:  promauto.With(nil).NewCounterVec(prometheus.CounterOpts{}, []string{tenantID}),
				blockUploadFiles:  promauto.With(nil).NewCounterVec(prometheus.CounterOpts{}, []string{tenantID}),
			}
			c.compactorCfg.BlockRanges = mimir_tsdb.DurationList{2 * time.Hour, 12 * time.Hour, 24 * time.Hour}

			router := mux.NewRouter()
			router.HandleFunc("/api/v1/upload/block/{block}/start", c.StartBlockUpload).Methods(http.MethodPost)
			router.HandleFunc("/api/v1/upload/block/{block}/files", c.UploadBlockFile).Methods(http.MethodPost)
			router.HandleFunc("/api/v1/upload/block/{block}/finish", c.FinishBlockUpload).Methods(http.MethodPost)
			router.HandleFunc("/api/v1/upload/block/{block}/check", c.GetBlockUploadStateHandler).Methods(http.MethodGet)
			srv := httptest.NewServer(middleware.AuthenticateUser.Wrap(router))
			t.Cleanup(srv.Close)

			id := ulid.MustNew(1000, nil)
			dir := filepath.Join(t.TempDir(), id.String())
			require.NoError(t, os.MkdirAll(filepath.Join(dir, block.ChunksDirname), 0o755))
			require.NoError(t, block.Meta{BlockMeta: tsdb.BlockMeta{
				ULID:    id,
				Version: block.TSDBVersion1,
				MinTime: 1000,
				MaxTime: 2000,
			}}.WriteToDir(log.NewNopLogger(), dir))
			require.NoError(t, os.WriteFile(filepath.Join(dir, block.IndexFilename), []byte("index"), 0o644))
			require.NoError(t, os.WriteFile(filepath.Join(dir, block.ChunksDirname, "000001"), []byte("chunks"), 0o644))

			cli, err := client.New(client.Config{Address: srv.URL, ID: tenantID}, log.NewNopLogger())
			require.NoError(t, err)
			require.NoError(t, cli.BackfillWithOptions(t.Context(), []string{dir}, 0, nil, false, noCompact))

			blockMetaPath := "test/" + id.String() + "/meta.json"
			perBlockMarkerPath := "test/" + id.String() + "/no-compact-mark.json"
			globalMarkerPath := "test/markers/" + id.String() + "-no-compact-mark.json"

			exists, err := inmem.Exists(t.Context(), blockMetaPath)
			require.NoError(t, err)
			assert.True(t, exists, "meta.json should exist")

			perBlockExists, err := inmem.Exists(t.Context(), perBlockMarkerPath)
			require.NoError(t, err)
			globalExists, err := inmem.Exists(t.Context(), globalMarkerPath)
			require.NoError(t, err)

			if !noCompact {
				assert.False(t, perBlockExists, "per-block marker should not exist")
				assert.False(t, globalExists, "global marker should not exist")
				return
			}

			assert.True(t, perBlockExists, "per-block marker should exist")
			assert.True(t, globalExists, "global marker should exist")

			r, err := inmem.Get(t.Context(), perBlockMarkerPath)
			require.NoError(t, err)
			content, err := io.ReadAll(r)
			require.NoError(t, err)
			require.NoError(t, r.Close())

			var mark block.NoCompactMark
			require.NoError(t, json.Unmarshal(content, &mark))
			assert.Equal(t, id, mark.ID)
			assert.Equal(t, block.NoCompactReason("block-upload"), mark.Reason)
			assert.Equal(t, "marked no-compact via block upload API", mark.Details)
		})
	}
}
