// SPDX-License-Identifier: AGPL-3.0-only

package backfill

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"path"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/go-kit/log"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/grafana/dskit/user"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/storage/tsdb/block"
	"github.com/grafana/mimir/pkg/util/validation"
)

const (
	testTenantID = "test"
	testBlockID  = "01G3FZ0JWJYJC0ZM6Y9778P6KD"
)

func TestAPI_Start(t *testing.T) {
	a, bkt := newTestAPI()

	require.Equal(t, http.StatusNotFound, do(t, a.Active, "", "", nil).StatusCode)

	jobID := startJob(t, a)
	assert.Equal(t, []string{markerPath(jobID, PhaseUpload)}, slices.Sorted(maps.Keys(bkt.Objects())))

	resp := do(t, a.Start, "", "", nil)
	require.Equal(t, http.StatusConflict, resp.StatusCode)
	assert.Equal(t, jobID, decodeJobID(t, resp))

	resp = do(t, a.Active, "", "", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, jobID, decodeJobID(t, resp))

	require.Equal(t, http.StatusOK, do(t, a.Cancel, jobID, "", nil).StatusCode)
	require.Equal(t, http.StatusNotFound, do(t, a.Active, "", "", nil).StatusCode)

	nextJobID := startJob(t, a)
	assert.Greater(t, nextJobID, jobID)

	createPhaseMarkers(t, testTenantBucket(t, a), uuid.Must(uuid.NewV7()), map[Phase]PhaseMarker{PhaseUpload: {}})
	resp = do(t, a.Start, "", "", nil)
	require.Equal(t, http.StatusConflict, resp.StatusCode)
	assert.Equal(t, nextJobID, decodeJobID(t, resp))

	resp = do(t, a.Active, "", "", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	assert.Equal(t, nextJobID, decodeJobID(t, resp))
}

func TestAPI_Finish(t *testing.T) {
	a, _ := newTestAPI()
	bkt := testTenantBucket(t, a)
	jobID := startJob(t, a)

	require.Equal(t, http.StatusOK, do(t, a.Finish, jobID, "", nil).StatusCode)
	first, found, err := ReadPhaseMarker(t.Context(), bkt, uuid.MustParse(jobID), PhaseValidate)
	require.NoError(t, err)
	require.True(t, found)
	require.NotZero(t, first.At)

	require.Equal(t, http.StatusOK, do(t, a.Finish, jobID, "", nil).StatusCode)
	second, _, err := ReadPhaseMarker(t.Context(), bkt, uuid.MustParse(jobID), PhaseValidate)
	require.NoError(t, err)
	assert.Equal(t, first, second)

	require.Equal(t, http.StatusOK, do(t, a.Cancel, jobID, "", nil).StatusCode)
	assert.Equal(t, http.StatusConflict, do(t, a.Finish, jobID, "", nil).StatusCode)
}

func TestAPI_Cancel(t *testing.T) {
	cases := map[string]struct {
		markers      map[Phase]PhaseMarker
		expectStatus int
		expectReason string
	}{
		"uploading":  {markers: map[Phase]PhaseMarker{PhaseUpload: {}}, expectStatus: http.StatusOK, expectReason: cancelReasonRequested},
		"validating": {markers: map[Phase]PhaseMarker{PhaseUpload: {}, PhaseValidate: {}}, expectStatus: http.StatusOK, expectReason: cancelReasonRequested},
		"copying":    {markers: map[Phase]PhaseMarker{PhaseUpload: {}, PhaseValidate: {}, PhaseCompact: {}, PhaseCopy: {}}, expectStatus: http.StatusOK, expectReason: cancelReasonRequested},
		"canceled":   {markers: map[Phase]PhaseMarker{PhaseUpload: {}, PhaseCanceled: {Reason: "superseded"}}, expectStatus: http.StatusOK, expectReason: "superseded"},
		"failed":     {markers: map[Phase]PhaseMarker{PhaseUpload: {}, PhaseValidate: {}, PhaseFailed: {}}, expectStatus: http.StatusConflict},
		"succeeded":  {markers: map[Phase]PhaseMarker{PhaseUpload: {}, PhaseCopy: {}, PhaseSucceeded: {}}, expectStatus: http.StatusConflict},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a, _ := newTestAPI()
			bkt := testTenantBucket(t, a)
			jobID := uuid.Must(uuid.NewV7())
			createPhaseMarkers(t, bkt, jobID, tc.markers)

			require.Equal(t, tc.expectStatus, do(t, a.Cancel, jobID.String(), "", nil).StatusCode)

			m, found, err := ReadPhaseMarker(t.Context(), bkt, jobID, PhaseCanceled)
			require.NoError(t, err)
			assert.Equal(t, tc.expectStatus == http.StatusOK, found)
			assert.Equal(t, tc.expectReason, m.Reason)
		})
	}
}

func TestAPI_Status(t *testing.T) {
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	cases := map[string]struct {
		markers map[Phase]PhaseMarker
		expect  string
	}{
		"uploading": {
			markers: map[Phase]PhaseMarker{PhaseUpload: {}},
			expect:  `{"phase": "upload"}`,
		},
		"validating": {
			markers: map[Phase]PhaseMarker{PhaseUpload: {}, PhaseValidate: {At: at}},
			expect:  `{"phase": "validate", "at": "2026-12-01T00:00:00Z"}`,
		},
		"canceled while copying": {
			markers: map[Phase]PhaseMarker{PhaseUpload: {}, PhaseValidate: {At: at}, PhaseCompact: {}, PhaseCopy: {}, PhaseCanceled: {Reason: "superseded", At: at}},
			expect:  `{"phase": "canceled", "reason": "superseded", "at": "2026-12-01T00:00:00Z"}`,
		},
		"canceled after it succeeded": {
			markers: map[Phase]PhaseMarker{PhaseUpload: {}, PhaseCopy: {}, PhaseSucceeded: {At: at}, PhaseCanceled: {Reason: "requested", At: at.Add(time.Second)}},
			expect:  `{"phase": "succeeded", "at": "2026-12-01T00:00:00Z"}`,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a, _ := newTestAPI()
			jobID := uuid.Must(uuid.NewV7())
			createPhaseMarkers(t, testTenantBucket(t, a), jobID, tc.markers)

			resp := do(t, a.Status, jobID.String(), "", nil)
			require.Equal(t, http.StatusOK, resp.StatusCode)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			assert.JSONEq(t, tc.expect, string(body))
		})
	}

	t.Run("marker deleted before it is read", func(t *testing.T) {
		bkt := &testBucket{InMemBucket: objstore.NewInMemBucket()}
		a := NewAPI(validation.MockDefaultOverrides(), bkt, log.NewNopLogger(), nil)
		jobID := uuid.Must(uuid.NewV7())
		createPhaseMarkers(t, testTenantBucket(t, a), jobID, map[Phase]PhaseMarker{PhaseUpload: {}})
		bkt.deleteOnGet.Store(true)

		resp := do(t, a.Status, jobID.String(), "", nil)
		require.Equal(t, http.StatusNotFound, resp.StatusCode)
	})
}

func TestAPI_BlockUpload(t *testing.T) {
	bkt := objstore.NewInMemBucket()
	limits := &sseLimits{Overrides: validation.MockDefaultOverrides(), tenants: map[string]struct{}{}}
	a := NewAPI(limits, bkt, log.NewNopLogger(), nil)

	meta := testMeta()
	metaJSON, err := json.Marshal(meta)
	require.NoError(t, err)

	jobID := uuid.Must(uuid.NewV7()).String()
	require.NoError(t, bkt.Upload(t.Context(), markerPath(jobID, PhaseUpload), strings.NewReader("{}")))

	require.Equal(t, http.StatusOK, do(t, a.StartBlockUpload, jobID, "", bytes.NewReader(metaJSON)).StatusCode)

	for _, f := range meta.Thanos.Files {
		if f.RelPath == block.MetaFilename {
			continue
		}

		content := bytes.NewReader(bytes.Repeat([]byte("x"), int(f.SizeBytes)))
		resp := do(t, a.UploadBlockFile, jobID, "?path="+f.RelPath, content)
		require.Equal(t, http.StatusOK, resp.StatusCode, "uploading %s", f.RelPath)
	}

	require.Equal(t, http.StatusOK, do(t, a.FinishBlockUpload, jobID, "", nil).StatusCode)

	blockPath := path.Join(BucketPrefix, testTenantID, dataPathPrefix, jobID, testBlockID)
	assert.Equal(t, []string{
		path.Join(blockPath, "chunks/000001"),
		path.Join(blockPath, "index"),
		path.Join(blockPath, block.MetaFilename),
		markerPath(jobID, PhaseUpload),
	}, slices.Sorted(maps.Keys(bkt.Objects())))
	assert.Equal(t, map[string]struct{}{testTenantID: {}}, limits.tenants)
}

func TestAPI_BlockUpload_RejectsInvalidMeta(t *testing.T) {
	a, bkt := newTestAPI()

	invalidMeta := testMeta()
	invalidMeta.Version = 0
	invalidJSON, err := json.Marshal(invalidMeta)
	require.NoError(t, err)

	jobID := startJob(t, a)
	resp := do(t, a.StartBlockUpload, jobID, "", bytes.NewReader(invalidJSON))

	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	assert.Equal(t, []string{markerPath(jobID, PhaseUpload)}, slices.Sorted(maps.Keys(bkt.Objects())))
}

func TestAPI_BlockUpload_RequiresUploadingBackfill(t *testing.T) {
	metaJSON, err := json.Marshal(testMeta())
	require.NoError(t, err)

	cases := map[string]struct {
		jobID        string
		olderMarkers map[Phase]PhaseMarker
		markers      map[Phase]PhaseMarker
		expectStatus int
	}{
		"invalid backfill ID": {
			jobID:        uuid.NewString(),
			expectStatus: http.StatusBadRequest,
		},
		"unknown backfill": {
			expectStatus: http.StatusNotFound,
		},
		"only later markers": {
			markers:      map[Phase]PhaseMarker{PhaseValidate: {}, PhaseCanceled: {}},
			expectStatus: http.StatusNotFound,
		},
		"finished": {
			markers:      map[Phase]PhaseMarker{PhaseUpload: {}, PhaseValidate: {}},
			expectStatus: http.StatusGone,
		},
		"superseded by an older backfill": {
			olderMarkers: map[Phase]PhaseMarker{PhaseUpload: {}},
			markers:      map[Phase]PhaseMarker{PhaseUpload: {}},
			expectStatus: http.StatusGone,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			a, bkt := newTestAPI()
			olderJobID := uuid.Must(uuid.NewV7())
			jobID := uuid.Must(uuid.NewV7())
			createPhaseMarkers(t, testTenantBucket(t, a), olderJobID, tc.olderMarkers)
			createPhaseMarkers(t, testTenantBucket(t, a), jobID, tc.markers)
			if tc.jobID == "" {
				tc.jobID = jobID.String()
			}
			before := slices.Sorted(maps.Keys(bkt.Objects()))

			resp := do(t, a.StartBlockUpload, tc.jobID, "", bytes.NewReader(metaJSON))

			require.Equal(t, tc.expectStatus, resp.StatusCode)
			assert.Equal(t, before, slices.Sorted(maps.Keys(bkt.Objects())))
		})
	}
}

func TestAPI_watchBlockRequest(t *testing.T) {
	cases := map[string]struct {
		change      func(t *testing.T, a *API, bkt *testBucket, jobID, olderJobID uuid.UUID)
		expectCause string
	}{
		"finished": {
			change: func(t *testing.T, a *API, _ *testBucket, jobID, _ uuid.UUID) {
				require.Equal(t, http.StatusOK, do(t, a.Finish, jobID.String(), "", nil).StatusCode)
			},
			expectCause: errNoLongerAcceptingBlocks.Error(),
		},
		"superseded by an older backfill": {
			change: func(t *testing.T, a *API, _ *testBucket, _, olderJobID uuid.UUID) {
				createPhaseMarkers(t, testTenantBucket(t, a), olderJobID, map[Phase]PhaseMarker{PhaseUpload: {}})
			},
			expectCause: errNoLongerAcceptingBlocks.Error(),
		},
		"check fails": {
			change: func(_ *testing.T, _ *API, bkt *testBucket, _, _ uuid.UUID) {
				bkt.failIter.Store(true)
			},
			expectCause: "failed to list phase markers: iter failed",
		},
		"check hangs": {
			change: func(_ *testing.T, _ *API, bkt *testBucket, _, _ uuid.UUID) {
				bkt.hangIter.Store(true)
			},
			expectCause: "failed to list phase markers: " + context.DeadlineExceeded.Error(),
		},
		"still uploading": {
			change: func(*testing.T, *API, *testBucket, uuid.UUID, uuid.UUID) {},
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				bkt := &testBucket{InMemBucket: objstore.NewInMemBucket()}
				a := NewAPI(validation.MockDefaultOverrides(), bkt, log.NewNopLogger(), nil)
				olderJobID := uuid.Must(uuid.NewV7())
				jobID := uuid.MustParse(startJob(t, a))
				b := backfillState{bkt: testTenantBucket(t, a), id: jobID, logger: log.NewNopLogger()}

				ctx, cancel := context.WithCancelCause(t.Context())
				done := make(chan struct{})
				go func() {
					defer close(done)
					a.watchBlockRequest(ctx, cancel, b)
				}()
				time.Sleep(BlockRequestCheckInterval)
				synctest.Wait()
				require.NoError(t, context.Cause(ctx))

				tc.change(t, a, bkt, jobID, olderJobID)
				time.Sleep(2 * BlockRequestCheckInterval)
				synctest.Wait()

				if tc.expectCause == "" {
					require.NoError(t, context.Cause(ctx))
					cancel(nil)
					<-done
					return
				}
				<-done
				require.EqualError(t, context.Cause(ctx), tc.expectCause)
			})
		})
	}
}

func TestCancelableBody(t *testing.T) {
	errCanceled := errors.New("canceled")
	cases := map[string]struct {
		cancelBefore bool
		cancelDuring bool
		expectData   string
		expectErr    error
	}{
		"not canceled": {
			expectData: "xxxxx",
		},
		"canceled before a read": {
			cancelBefore: true,
			expectErr:    errCanceled,
		},
		"canceled during a read that returns data and EOF": {
			cancelDuring: true,
			expectErr:    errCanceled,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			data := iotest.DataErrReader(strings.NewReader("xxxxx"))
			r := data
			if tc.cancelDuring {
				r = readerFunc(func(p []byte) (int, error) {
					n, err := data.Read(p)
					cancel(errCanceled)
					return n, err
				})
			}
			if tc.cancelBefore {
				cancel(errCanceled)
			}

			read, err := io.ReadAll(cancelableBody{ReadCloser: io.NopCloser(r), ctx: ctx})

			require.ErrorIs(t, err, tc.expectErr)
			assert.Equal(t, tc.expectData, string(read))
		})
	}
}

func TestBlockResponseWriter(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	cancel(errNoLongerAcceptingBlocks)

	rejected := httptest.NewRecorder()
	http.Error(&blockResponseWriter{ResponseWriter: rejected, ctx: ctx}, "upload failed", http.StatusInternalServerError)
	assert.Equal(t, http.StatusGone, rejected.Code)
	assert.Equal(t, errNoLongerAcceptingBlocks.Error()+"\n", rejected.Body.String())

	stored := httptest.NewRecorder()
	(&blockResponseWriter{ResponseWriter: stored, ctx: ctx}).WriteHeader(http.StatusOK)
	assert.Equal(t, http.StatusOK, stored.Code)

	assert.Same(t, stored, (&blockResponseWriter{ResponseWriter: stored}).Unwrap())
}

type readerFunc func([]byte) (int, error)

func (f readerFunc) Read(p []byte) (int, error) {
	return f(p)
}

type testBucket struct {
	*objstore.InMemBucket
	failIter    atomic.Bool
	hangIter    atomic.Bool
	deleteOnGet atomic.Bool
}

func (b *testBucket) Get(ctx context.Context, name string) (io.ReadCloser, error) {
	if b.deleteOnGet.Load() {
		if err := b.Delete(ctx, name); err != nil {
			return nil, err
		}
	}
	return b.InMemBucket.Get(ctx, name)
}

func (b *testBucket) Iter(ctx context.Context, dir string, f func(string) error, opts ...objstore.IterOption) error {
	if b.failIter.Load() {
		return errors.New("iter failed")
	}
	if b.hangIter.Load() {
		<-ctx.Done()
		return ctx.Err()
	}
	return b.InMemBucket.Iter(ctx, dir, f, opts...)
}

type sseLimits struct {
	*validation.Overrides
	tenants map[string]struct{}
}

func (l *sseLimits) S3SSEType(tenantID string) string {
	l.tenants[tenantID] = struct{}{}
	return l.Overrides.S3SSEType(tenantID)
}

func newTestAPI() (*API, *objstore.InMemBucket) {
	bkt := objstore.NewInMemBucket()
	return NewAPI(validation.MockDefaultOverrides(), bkt, log.NewNopLogger(), nil), bkt
}

func testTenantBucket(t *testing.T, a *API) objstore.Bucket {
	t.Helper()
	bkt, err := a.tenantBucket(user.InjectOrgID(t.Context(), testTenantID))
	require.NoError(t, err)
	return bkt
}

func createPhaseMarkers(t *testing.T, bkt objstore.Bucket, jobID uuid.UUID, markers map[Phase]PhaseMarker) {
	t.Helper()
	for phase, m := range markers {
		require.NoError(t, CreatePhaseMarker(t.Context(), bkt, jobID, phase, m))
	}
}

func markerPath(jobID string, phase Phase) string {
	return path.Join(BucketPrefix, testTenantID, PhaseMarkerPath(uuid.MustParse(jobID), phase))
}

func testMeta() block.Meta {
	start := time.Now().Truncate(time.Hour).Add(-time.Hour)
	return block.Meta{
		BlockMeta: tsdb.BlockMeta{
			ULID:    ulid.MustParse(testBlockID),
			Version: block.TSDBVersion1,
			MinTime: start.UnixMilli(),
			MaxTime: start.UnixMilli() + 1000,
		},
		Thanos: block.ThanosMeta{
			Files: []block.File{
				{RelPath: block.MetaFilename},
				{RelPath: "index", SizeBytes: 5},
				{RelPath: "chunks/000001", SizeBytes: 7},
			},
		},
	}
}

func do(t *testing.T, h http.HandlerFunc, jobID, query string, body io.Reader) *http.Response {
	r := httptest.NewRequestWithContext(user.InjectOrgID(t.Context(), testTenantID), http.MethodPost, "/api/v1/backfill/"+jobID+query, body)
	r = mux.SetURLVars(r, map[string]string{"block": testBlockID, jobPathVar: jobID})

	w := httptest.NewRecorder()
	h(w, r)
	return w.Result()
}

func startJob(t *testing.T, a *API) string {
	t.Helper()

	resp := do(t, a.Start, "", "", nil)
	require.Equal(t, http.StatusOK, resp.StatusCode)

	jobID := decodeJobID(t, resp)
	parsed, err := uuid.Parse(jobID)
	require.NoError(t, err, "job ID must be a UUID, got %q", jobID)
	require.Equal(t, uuid.Version(7), parsed.Version())
	return jobID
}

func decodeJobID(t *testing.T, resp *http.Response) string {
	t.Helper()

	var res startResult
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&res))
	return res.JobID
}
