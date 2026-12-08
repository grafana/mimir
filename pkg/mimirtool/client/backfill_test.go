// SPDX-License-Identifier: AGPL-3.0-only

package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

func TestGetBlockMeta(t *testing.T) {
	blockID := ulid.MustNew(1000, nil)
	bkt := objstore.NewInMemBucket()

	meta := block.Meta{
		BlockMeta: tsdb.BlockMeta{
			ULID:    blockID,
			Version: 1,
			MinTime: 100,
			MaxTime: 200,
		},
	}
	metaBytes, err := json.Marshal(meta)
	require.NoError(t, err)

	ctx := context.Background()
	prefix := blockID.String()
	require.NoError(t, bkt.Upload(ctx, prefix+"/meta.json", bytes.NewReader(metaBytes)))
	require.NoError(t, bkt.Upload(ctx, prefix+"/index", bytes.NewReader(make([]byte, 1))))
	require.NoError(t, bkt.Upload(ctx, prefix+"/chunks/000001", bytes.NewReader(make([]byte, 2))))
	require.NoError(t, bkt.Upload(ctx, prefix+"/chunks/000002", bytes.NewReader(make([]byte, 3))))

	result, err := GetBlockMeta(ctx, bkt, blockID)
	require.NoError(t, err)

	assert.Equal(t, blockID, result.ULID)
	assert.Equal(t, int64(100), result.MinTime)
	assert.Equal(t, int64(200), result.MaxTime)

	fileSizes := map[string]int64{}
	for _, f := range result.Thanos.Files {
		fileSizes[f.RelPath] = f.SizeBytes
	}
	assert.Len(t, fileSizes, 4)
	assert.Contains(t, fileSizes, "meta.json")
	assert.Equal(t, int64(1), fileSizes["index"])
	assert.Equal(t, int64(2), fileSizes["chunks/000001"])
	assert.Equal(t, int64(3), fileSizes["chunks/000002"])
}

func TestGetBlockMeta_RejectsUnsupportedVersion(t *testing.T) {
	blockID := ulid.MustNew(1000, nil)
	bkt := objstore.NewInMemBucket()

	meta := block.Meta{BlockMeta: tsdb.BlockMeta{ULID: blockID, Version: 99}}
	metaBytes, err := json.Marshal(meta)
	require.NoError(t, err)

	require.NoError(t, bkt.Upload(context.Background(), blockID.String()+"/meta.json", bytes.NewReader(metaBytes)))

	_, err = GetBlockMeta(context.Background(), bkt, blockID)
	require.Error(t, err)
}

func TestBackfillBlock(t *testing.T) {
	blockID := ulid.MustNew(1000, nil)
	prefix := blockID.String()
	indexData := []byte("index-content")
	chunkData := []byte("chunk-content")

	bkt := objstore.NewInMemBucket()
	meta := block.Meta{
		BlockMeta: tsdb.BlockMeta{
			ULID:    blockID,
			Version: 1,
			MinTime: 100,
			MaxTime: 200,
		},
	}
	metaBytes, err := json.Marshal(meta)
	require.NoError(t, err)

	ctx := context.Background()
	require.NoError(t, bkt.Upload(ctx, prefix+"/meta.json", bytes.NewReader(metaBytes)))
	require.NoError(t, bkt.Upload(ctx, prefix+"/index", bytes.NewReader(indexData)))
	require.NoError(t, bkt.Upload(ctx, prefix+"/chunks/000001", bytes.NewReader(chunkData)))

	type recorded struct {
		method   string
		path     string
		rawQuery string
		file     string // "path" query param for file uploads
		body     []byte
	}
	var reqs []recorded

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		reqs = append(reqs, recorded{
			method:   r.Method,
			path:     r.URL.Path,
			rawQuery: r.URL.RawQuery,
			file:     r.URL.Query().Get("path"),
			body:     body,
		})
		if strings.HasSuffix(r.URL.Path, "/check") {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"result":"complete"}`)
		}
	}))
	defer srv.Close()

	c, err := New(Config{Address: srv.URL, ID: "test"}, log.NewNopLogger())
	require.NoError(t, err)

	require.NoError(t, c.BackfillBlock(ctx, bkt, blockID, 0))

	blockPath := "/api/v1/upload/block/" + prefix

	// start, upload index, upload chunk, finish, check
	require.Len(t, reqs, 5)

	assert.Equal(t, http.MethodPost, reqs[0].method)
	assert.Equal(t, blockPath+"/start", reqs[0].path)
	assert.Empty(t, reqs[0].rawQuery)
	var sentMeta block.Meta
	require.NoError(t, json.Unmarshal(reqs[0].body, &sentMeta))
	assert.Equal(t, blockID, sentMeta.ULID)

	uploadedFiles := map[string][]byte{}
	for _, r := range reqs[1:3] {
		assert.Equal(t, http.MethodPost, r.method)
		assert.Equal(t, blockPath+"/files", r.path)
		uploadedFiles[r.file] = r.body
	}
	assert.ElementsMatch(t, []string{"path=index", "path=chunks%2F000001"}, []string{reqs[1].rawQuery, reqs[2].rawQuery})
	assert.Equal(t, indexData, uploadedFiles["index"])
	assert.Equal(t, chunkData, uploadedFiles["chunks/000001"])

	assert.Equal(t, http.MethodPost, reqs[3].method)
	assert.Equal(t, blockPath+"/finish", reqs[3].path)
	assert.Empty(t, reqs[3].rawQuery)

	assert.Equal(t, http.MethodGet, reqs[4].method)
	assert.Equal(t, blockPath+"/check", reqs[4].path)
	assert.Empty(t, reqs[4].rawQuery)
}

func writeTestBlockDir(t *testing.T, parent string, id ulid.ULID) string {
	t.Helper()

	dir := filepath.Join(parent, id.String())
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "chunks"), 0o755))
	meta := block.Meta{BlockMeta: tsdb.BlockMeta{ULID: id, Version: 1, MinTime: 100, MaxTime: 200}}
	require.NoError(t, meta.WriteToDir(log.NewNopLogger(), dir))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "index"), []byte("index-content"), 0o644))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "chunks", "000001"), []byte("chunk-content"), 0o644))
	return dir
}

type recordedRequest struct {
	method   string
	path     string
	rawQuery string
}

type recordingServer struct {
	*httptest.Server

	mtx  sync.Mutex
	reqs []recordedRequest
}

func (s *recordingServer) requests() []recordedRequest {
	s.mtx.Lock()
	defer s.mtx.Unlock()
	return append([]recordedRequest(nil), s.reqs...)
}

// newRecordingServer records every request. The Start response carries the ack header with the
// given value unless it is empty. Start requests for blocks in conflicts get a 409.
func newRecordingServer(t *testing.T, ack string, conflicts ...ulid.ULID) *recordingServer {
	t.Helper()

	s := &recordingServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		s.mtx.Lock()
		s.reqs = append(s.reqs, recordedRequest{method: r.Method, path: r.URL.Path, rawQuery: r.URL.RawQuery})
		s.mtx.Unlock()

		switch {
		case strings.HasSuffix(r.URL.Path, "/start"):
			for _, id := range conflicts {
				if strings.Contains(r.URL.Path, id.String()) {
					w.WriteHeader(http.StatusConflict)
					return
				}
			}
			if ack != "" {
				w.Header().Set("X-Mimir-No-Compact", ack)
			}
		case strings.HasSuffix(r.URL.Path, "/check"):
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprint(w, `{"result":"complete"}`)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func TestBackfillWithOptions_NoCompact(t *testing.T) {
	id1 := ulid.MustNew(1000, nil)
	id2 := ulid.MustNew(2000, nil)

	startPath := func(id ulid.ULID) string { return "/api/v1/upload/block/" + id.String() + "/start" }

	run := func(t *testing.T, srv *recordingServer, blocks []string, dryRun, noCompact bool) error {
		t.Helper()
		c, err := New(Config{Address: srv.URL, ID: "test"}, log.NewNopLogger())
		require.NoError(t, err)
		return c.BackfillWithOptions(t.Context(), blocks, 0, nil, dryRun, noCompact)
	}

	t.Run("ack present, two blocks", func(t *testing.T) {
		parent := t.TempDir()
		blocks := []string{writeTestBlockDir(t, parent, id1), writeTestBlockDir(t, parent, id2)}
		srv := newRecordingServer(t, "true")

		require.NoError(t, run(t, srv, blocks, false, true))

		reqs := srv.requests()
		require.Len(t, reqs, 10)
		assert.Equal(t, startPath(id1), reqs[0].path)
		assert.Equal(t, "no-compact=true", reqs[0].rawQuery)
		assert.Equal(t, startPath(id2), reqs[5].path)
		assert.Equal(t, "no-compact=true", reqs[5].rawQuery)
	})

	t.Run("ack present, one block", func(t *testing.T) {
		blocks := []string{writeTestBlockDir(t, t.TempDir(), id1)}
		srv := newRecordingServer(t, "true")

		require.NoError(t, run(t, srv, blocks, false, true))

		reqs := srv.requests()
		require.Len(t, reqs, 5)
		assert.Equal(t, startPath(id1), reqs[0].path)
		assert.Equal(t, "no-compact=true", reqs[0].rawQuery)
	})

	t.Run("empty block list", func(t *testing.T) {
		srv := newRecordingServer(t, "true")

		require.NoError(t, run(t, srv, nil, false, true))

		assert.Empty(t, srv.requests())
	})

	t.Run("no ack aborts the whole run", func(t *testing.T) {
		parent := t.TempDir()
		blocks := []string{writeTestBlockDir(t, parent, id1), writeTestBlockDir(t, parent, id2)}
		srv := newRecordingServer(t, "")

		err := run(t, srv, blocks, false, true)

		require.ErrorIs(t, err, ErrNoCompactUnsupported)
		require.EqualError(t, err, "server does not support --no-compact")
		assert.Equal(t, []recordedRequest{{method: http.MethodPost, path: startPath(id1), rawQuery: "no-compact=true"}}, srv.requests())
	})

	t.Run("ack value other than true aborts", func(t *testing.T) {
		blocks := []string{writeTestBlockDir(t, t.TempDir(), id1)}
		srv := newRecordingServer(t, "false")

		err := run(t, srv, blocks, false, true)

		require.ErrorIs(t, err, ErrNoCompactUnsupported)
		assert.Len(t, srv.requests(), 1)
	})

	t.Run("conflict on first Start, no ack on second", func(t *testing.T) {
		parent := t.TempDir()
		blocks := []string{writeTestBlockDir(t, parent, id1), writeTestBlockDir(t, parent, id2)}
		srv := newRecordingServer(t, "", id1)

		err := run(t, srv, blocks, false, true)

		require.ErrorIs(t, err, ErrNoCompactUnsupported)
		reqs := srv.requests()
		require.Len(t, reqs, 2)
		assert.Equal(t, startPath(id1), reqs[0].path)
		assert.Equal(t, startPath(id2), reqs[1].path)
	})

	t.Run("conflict on first Start, ack on second", func(t *testing.T) {
		parent := t.TempDir()
		blocks := []string{writeTestBlockDir(t, parent, id1), writeTestBlockDir(t, parent, id2)}
		srv := newRecordingServer(t, "true", id1)

		require.NoError(t, run(t, srv, blocks, false, true))

		assert.Len(t, srv.requests(), 6)
	})

	t.Run("dry run sends nothing", func(t *testing.T) {
		blocks := []string{writeTestBlockDir(t, t.TempDir(), id1)}
		srv := newRecordingServer(t, "true")

		require.NoError(t, run(t, srv, blocks, true, true))

		assert.Empty(t, srv.requests())
	})

	t.Run("unhinted run never sends the hint and ignores the ack", func(t *testing.T) {
		blocks := []string{writeTestBlockDir(t, t.TempDir(), id1)}
		srv := newRecordingServer(t, "")

		require.NoError(t, run(t, srv, blocks, false, false))

		reqs := srv.requests()
		require.Len(t, reqs, 5)
		assert.Equal(t, startPath(id1), reqs[0].path)
		assert.Empty(t, reqs[0].rawQuery)
	})
}

func TestBackfillWithOptions_DoesNotModifyBlockDir(t *testing.T) {
	type fileState struct {
		size  int64
		mode  fs.FileMode
		mtime time.Time
		sum   [sha256.Size]byte
	}
	snapshot := func(t *testing.T, root string) map[string]fileState {
		t.Helper()
		out := map[string]fileState{}
		require.NoError(t, filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			rel, err := filepath.Rel(root, p)
			if err != nil {
				return err
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			st := fileState{size: info.Size(), mode: info.Mode(), mtime: info.ModTime()}
			if !d.IsDir() {
				content, err := os.ReadFile(p)
				if err != nil {
					return err
				}
				st.sum = sha256.Sum256(content)
			}
			out[rel] = st
			return nil
		}))
		return out
	}

	blockDir := writeTestBlockDir(t, t.TempDir(), ulid.MustNew(1000, nil))
	before := snapshot(t, blockDir)

	hinted := newRecordingServer(t, "true")
	c, err := New(Config{Address: hinted.URL, ID: "test"}, log.NewNopLogger())
	require.NoError(t, err)
	require.NoError(t, c.BackfillWithOptions(t.Context(), []string{blockDir}, 0, nil, false, true))
	require.Equal(t, before, snapshot(t, blockDir))

	plain := newRecordingServer(t, "")
	c, err = New(Config{Address: plain.URL, ID: "test"}, log.NewNopLogger())
	require.NoError(t, err)
	require.NoError(t, c.BackfillWithOptions(t.Context(), []string{blockDir}, 0, nil, false, false))
	require.Equal(t, before, snapshot(t, blockDir))
}

func TestBackfillWithOptions_NoCompactLogField(t *testing.T) {
	uploadedLine := func(t *testing.T, noCompact bool) string {
		t.Helper()
		ack := ""
		if noCompact {
			ack = "true"
		}
		srv := newRecordingServer(t, ack)
		var buf bytes.Buffer
		c, err := New(Config{Address: srv.URL, ID: "test"}, log.NewLogfmtLogger(log.NewSyncWriter(&buf)))
		require.NoError(t, err)
		blockDir := writeTestBlockDir(t, t.TempDir(), ulid.MustNew(1000, nil))
		require.NoError(t, c.BackfillWithOptions(t.Context(), []string{blockDir}, 0, nil, false, noCompact))
		for _, line := range strings.Split(buf.String(), "\n") {
			if strings.Contains(line, `msg="block uploaded successfully"`) {
				return line
			}
		}
		require.FailNow(t, "no success line in log output", buf.String())
		return ""
	}

	assert.Contains(t, uploadedLine(t, true), "no_compact=true")
	assert.NotContains(t, uploadedLine(t, false), "no_compact")
}
