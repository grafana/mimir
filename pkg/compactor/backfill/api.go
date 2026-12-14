// SPDX-License-Identifier: AGPL-3.0-only

package backfill

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/google/uuid"
	"github.com/gorilla/mux"
	"github.com/grafana/dskit/tenant"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/thanos-io/objstore"

	"github.com/grafana/mimir/pkg/compactor/blockupload"
	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/util"
	util_log "github.com/grafana/mimir/pkg/util/log"
)

const (
	jobPathVar = "job"

	BucketPrefix = bucket.MimirInternalsPrefix + "/backfill"

	// TODO: make this configurable and/or revisit it once backfill validation is implemented.
	maxBlockRange = 24 * time.Hour

	cancelReasonRequested = "requested"

	BlockRequestCheckInterval = time.Minute
)

var (
	errInvalidJobID            = errors.New("invalid backfill job ID")
	errNoActiveBackfill        = errors.New("no active backfill")
	errNoLongerAcceptingBlocks = errors.New("backfill is no longer accepting blocks")
)

type Limits interface {
	blockupload.Limits
	bucket.TenantConfigProvider
}

type startResult struct {
	JobID string `json:"job"`
}

type statusResult struct {
	Phase string `json:"phase"`
	PhaseMarker
}

type API struct {
	bucketClient objstore.Bucket
	limits       Limits
	logger       log.Logger
	upload       *blockupload.BlockUploader
}

func NewAPI(limits Limits, bucketClient objstore.Bucket, logger log.Logger, registerer prometheus.Registerer) *API {
	logger = log.With(logger, "component", "backfill")

	return &API{
		bucketClient: bucket.NewPrefixedBucketClient(bucketClient, BucketPrefix),
		limits:       limits,
		logger:       logger,
		upload: blockupload.New(blockupload.Config{
			MaxBlockRange: maxBlockRange,
		}, limits, prometheus.WrapRegistererWithPrefix("cortex_backfill_upload_", registerer)),
	}
}

// Start starts a backfill, or returns 409 with the ID of the active one.
func (a *API) Start(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	logger := log.With(util_log.WithContext(ctx, a.logger), "operation", "start backfill")
	bkt, err := a.tenantBucket(ctx)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	active, found, err := ActiveBackfill(ctx, bkt)
	if err != nil {
		writeInternalError(w, logger, "failed to find the active backfill", err)
		return
	}
	if found {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		util.WriteJSONResponse(w, startResult{JobID: active.ID.String()})
		return
	}

	jobID, err := uuid.NewV7()
	if err != nil {
		writeInternalError(w, logger, "failed to generate a backfill ID", err)
		return
	}
	if err := CreatePhaseMarker(ctx, bkt, jobID, PhaseUpload, PhaseMarker{}); err != nil {
		writeInternalError(w, logger, "failed to start backfill", err)
		return
	}
	level.Info(log.With(logger, "backfill_job", jobID)).Log("msg", "started backfill operation")

	util.WriteJSONResponse(w, startResult{JobID: jobID.String()})
}

// Active returns the ID of the active backfill.
func (a *API) Active(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	bkt, err := a.tenantBucket(ctx)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	active, found, err := ActiveBackfill(ctx, bkt)
	if err != nil {
		writeInternalError(w, util_log.WithContext(ctx, a.logger), "failed to find the active backfill", err)
		return
	}
	if !found {
		http.Error(w, errNoActiveBackfill.Error(), http.StatusNotFound)
		return
	}

	util.WriteJSONResponse(w, startResult{JobID: active.ID.String()})
}

// Finish ends the uploads and returns. Validation starts later, in the background.
func (a *API) Finish(w http.ResponseWriter, r *http.Request) {
	b, ok := a.loadBackfill(w, r)
	if !ok {
		return
	}
	logger := log.With(b.logger, "operation", "finish backfill")

	if b.phase.IsFinal() {
		http.Error(w, fmt.Sprintf("backfill has ended: %s", b.phase), http.StatusConflict)
		return
	}

	if err := CreatePhaseMarker(r.Context(), b.bkt, b.id, PhaseValidate, PhaseMarker{At: time.Now().UTC()}); err != nil {
		writeInternalError(w, logger, "failed to finish backfill", err)
		return
	}
	level.Info(logger).Log("msg", "upload reported complete")

	w.WriteHeader(http.StatusOK)
}

// Cancel marks an active backfill as canceled and returns. Pending work stops asynchronously.
func (a *API) Cancel(w http.ResponseWriter, r *http.Request) {
	b, ok := a.loadBackfill(w, r)
	if !ok {
		return
	}
	logger := log.With(b.logger, "operation", "cancel backfill")

	if b.phase.IsFinal() && b.phase != PhaseCanceled {
		http.Error(w, fmt.Sprintf("backfill has ended: %s", b.phase), http.StatusConflict)
		return
	}

	if err := CreatePhaseMarker(r.Context(), b.bkt, b.id, PhaseCanceled, PhaseMarker{Reason: cancelReasonRequested, At: time.Now().UTC()}); err != nil {
		writeInternalError(w, logger, "failed to cancel backfill", err)
		return
	}
	level.Info(logger).Log("msg", "backfill canceled")

	w.WriteHeader(http.StatusOK)
}

// TODO
func (a *API) Reset(w http.ResponseWriter, r *http.Request) {
	a.logOperation(w, r, "reset backfill", "backfill reset")
}

// Status returns the current phase of a backfill.
func (a *API) Status(w http.ResponseWriter, r *http.Request) {
	b, ok := a.loadBackfill(w, r)
	if !ok {
		return
	}

	m, found, err := ReadPhaseMarker(r.Context(), b.bkt, b.id, b.phase)
	if err != nil {
		writeInternalError(w, log.With(b.logger, "operation", "backfill status"), "failed to read phase marker", err)
		return
	}
	if !found {
		http.Error(w, ErrBackfillNotFound.Error(), http.StatusNotFound)
		return
	}

	util.WriteJSONResponse(w, statusResult{Phase: b.phase.String(), PhaseMarker: m})
}

// StartBlockUpload is accepted only in the upload phase.
func (a *API) StartBlockUpload(w http.ResponseWriter, r *http.Request) {
	a.serveBlockRequest(w, r, a.upload.StartBlockUpload)
}

// UploadBlockFile is accepted only in the upload phase. Finish or Cancel stops it in flight.
func (a *API) UploadBlockFile(w http.ResponseWriter, r *http.Request) {
	a.serveBlockRequest(w, r, a.upload.UploadBlockFile)
}

// FinishBlockUpload does not validate the block. The backfill operation validates it once every
// block of the job has arrived.
func (a *API) FinishBlockUpload(w http.ResponseWriter, r *http.Request) {
	a.serveBlockRequest(w, r, a.upload.FinishBlockUploadWithoutValidation)
}

func (a *API) serveBlockRequest(w http.ResponseWriter, r *http.Request, handle func(http.ResponseWriter, *http.Request, objstore.Bucket, log.Logger)) {
	b, ok := a.loadBackfill(w, r)
	if !ok {
		return
	}
	if !b.active || b.phase != PhaseUpload {
		http.Error(w, errNoLongerAcceptingBlocks.Error(), http.StatusGone)
		return
	}

	ctx, cancel := context.WithCancelCause(r.Context())
	watchDone := make(chan struct{})
	go func() {
		defer close(watchDone)
		a.watchBlockRequest(ctx, cancel, b)
	}()
	defer func() {
		cancel(nil)
		<-watchDone
	}()

	r = r.WithContext(ctx)
	r.Body = cancelableBody{ReadCloser: r.Body, ctx: ctx}
	handle(&blockResponseWriter{ResponseWriter: w, ctx: ctx}, r, bucket.NewPrefixedBucketClient(b.bkt, DataPrefix(b.id)), b.logger)
}

func (a *API) watchBlockRequest(ctx context.Context, cancel context.CancelCauseFunc, b backfillState) {
	ticker := time.NewTicker(BlockRequestCheckInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}

		checkCtx, cancelCheck := context.WithTimeout(ctx, BlockRequestCheckInterval)
		phase, active, err := CurrentPhase(checkCtx, b.bkt, b.id)
		cancelCheck()
		if err == nil && (!active || phase != PhaseUpload) {
			err = errNoLongerAcceptingBlocks
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			level.Warn(b.logger).Log("msg", "canceling block request", "err", err)
			cancel(err)
			return
		}
	}
}

type backfillState struct {
	bkt    objstore.Bucket
	id     uuid.UUID
	phase  Phase
	active bool
	logger log.Logger
}

func (a *API) loadBackfill(w http.ResponseWriter, r *http.Request) (backfillState, bool) {
	jobID, err := parseJobID(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return backfillState{}, false
	}
	ctx := r.Context()
	bkt, err := a.tenantBucket(ctx)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return backfillState{}, false
	}
	logger := log.With(util_log.WithContext(ctx, a.logger), "backfill_job", jobID)

	checkCtx, cancelCheck := context.WithTimeout(ctx, BlockRequestCheckInterval)
	phase, active, err := CurrentPhase(checkCtx, bkt, jobID)
	cancelCheck()
	if errors.Is(err, ErrBackfillNotFound) {
		http.Error(w, err.Error(), http.StatusNotFound)
		return backfillState{}, false
	}
	if err != nil {
		writeInternalError(w, logger, "failed to read backfill", err)
		return backfillState{}, false
	}

	return backfillState{bkt: bkt, id: jobID, phase: phase, active: active, logger: logger}, true
}

func (a *API) tenantBucket(ctx context.Context) (objstore.Bucket, error) {
	tenantID, err := tenant.TenantID(ctx)
	if err != nil {
		return nil, err
	}
	return bucket.NewUserBucketClient(tenantID, a.bucketClient, a.limits), nil
}

type blockResponseWriter struct {
	http.ResponseWriter
	ctx      context.Context
	rejected bool
}

func (w *blockResponseWriter) WriteHeader(code int) {
	if code >= http.StatusBadRequest && errors.Is(context.Cause(w.ctx), errNoLongerAcceptingBlocks) {
		w.rejected = true
		http.Error(w.ResponseWriter, errNoLongerAcceptingBlocks.Error(), http.StatusGone)
		return
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *blockResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *blockResponseWriter) Write(b []byte) (int, error) {
	if w.rejected {
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

type cancelableBody struct {
	io.ReadCloser
	ctx context.Context
}

func (b cancelableBody) Read(p []byte) (int, error) {
	if err := context.Cause(b.ctx); err != nil {
		return 0, err
	}
	n, err := b.ReadCloser.Read(p)
	if cause := context.Cause(b.ctx); cause != nil {
		return 0, cause
	}
	return n, err
}

func writeInternalError(w http.ResponseWriter, logger log.Logger, msg string, err error) {
	level.Error(logger).Log("msg", msg, "err", err)
	http.Error(w, msg, http.StatusInternalServerError)
}

func (a *API) logOperation(w http.ResponseWriter, r *http.Request, operation, msg string) {
	jobID, err := parseJobID(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	level.Info(log.With(
		util_log.WithContext(r.Context(), a.logger),
		"operation", operation,
		"backfill_job", jobID,
	)).Log("msg", msg)

	w.WriteHeader(http.StatusOK)
}

func parseJobID(r *http.Request) (uuid.UUID, error) {
	parsed, err := parseBackfillID(mux.Vars(r)[jobPathVar])
	if err != nil {
		return uuid.UUID{}, fmt.Errorf("%w: %w", errInvalidJobID, err)
	}

	return parsed, nil
}
