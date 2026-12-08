// SPDX-License-Identifier: AGPL-3.0-only

package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/oklog/ulid/v2"
	"github.com/pkg/errors"
	"github.com/thanos-io/objstore"
	"github.com/thanos-io/objstore/providers/filesystem"

	"github.com/grafana/mimir/pkg/mimirtool/backfill/verify"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

// BackfillWithOptions runs the provided verifier over all blocks before any
// upload begins. If any block fails verification, the method returns the
// aggregated error without issuing any /api/v1/upload/block/... requests.
// If dryRun is true and verification passes, the method returns nil without
// uploading.
//
// Passing a nil verifier is equivalent to passing verify.NewVerifier(logger)
// (no checks registered, every block trivially passes).
//
// If noCompact is true, each block is uploaded with the no-compact hint so the
// compactor marks it no-compact.
func (c *MimirClient) BackfillWithOptions(ctx context.Context, blocks []string, sleepTime time.Duration, verifier *verify.Verifier, dryRun bool, noCompact bool) error {
	if verifier != nil {
		report := verifier.Run(ctx, blocks)
		if report.HasFailures() {
			for _, f := range report.Failures() {
				var logger log.Logger
				switch {
				case f.BlockULID != "":
					logger = log.With(c.logger, "block", f.BlockULID)
				case f.BlockDir != "":
					logger = log.With(c.logger, "blockdir", f.BlockDir)
				default:
					logger = c.logger
				}
				if f.Shard != "" {
					logger = log.With(logger, "shard", f.Shard)
				}
				level.Error(logger).Log("check", f.Check, "msg", f.Err.Error())
			}
			return report.Err()
		}

	}
	if dryRun {
		if verifier != nil {
			level.Info(c.logger).Log("msg", "dry-run: verification passed, skipping uploads", "blocks", len(blocks))
		} else {
			level.Info(c.logger).Log("msg", "dry-run with verification disabled, doing nothing")
		}
		return nil
	}

	// Upload each block
	var succeeded, failed, alreadyExists int

	buckets := make(map[string]objstore.BucketReader, 1)
	for _, b := range blocks {
		logctx := log.With(c.logger, "path", b)

		dir := filepath.Dir(b)
		fsBkt, ok := buckets[dir]
		if !ok {
			var err error
			fsBkt, err = filesystem.NewBucket(dir)
			if err != nil {
				level.Error(logctx).Log("msg", "failed to create filesystem bucket", "err", err)
				failed++
				continue
			}
			buckets[dir] = fsBkt
		}

		blockID, err := ulid.Parse(filepath.Base(b))
		if err != nil {
			level.Error(logctx).Log("msg", "failed to parse block ID from path", "err", err)
			failed++
			continue
		}

		if err := c.backfillBlock(ctx, fsBkt, blockID, logctx, sleepTime, noCompact); err != nil {
			if errors.Is(err, ErrNoCompactUnsupported) {
				level.Error(logctx).Log("msg", "aborting backfill", "err", err)
				return err
			}
			if errors.Is(err, ErrConflict) {
				level.Warn(logctx).Log("msg", "block already exists on the server")
				alreadyExists++
			} else {
				level.Error(logctx).Log("msg", "failed uploading block", "err", err)
				failed++
			}
			continue
		}

		// no logging, backfillBlock already logged result.
		succeeded++
	}

	level.Info(c.logger).Log("msg", "finished uploading blocks", "succeeded", succeeded, "already_exists", alreadyExists, "failed", failed)

	if failed > 0 {
		return fmt.Errorf("blocks failed to upload %d block(s)", failed)
	}

	return nil
}

// BackfillBlock uploads a single TSDB block from a bucket to a Mimir instance
// via the block upload API.
func (c *MimirClient) BackfillBlock(ctx context.Context, bkt objstore.BucketReader, blockID ulid.ULID, sleepTime time.Duration) error {
	return c.backfillBlock(ctx, bkt, blockID, c.logger, sleepTime, false)
}

var ErrBlockInvalid = errors.New("block is invalid")

// ErrNoCompactUnsupported is returned when the server does not acknowledge the no-compact hint.
var ErrNoCompactUnsupported = errors.New("server does not support --no-compact")

func (c *MimirClient) doBackfillRequest(ctx context.Context, path, method string, payload io.Reader, contentLength int64) (*http.Response, error) {
	req, resp, err := c.executeRequest(ctx, path, method, payload, contentLength)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode == http.StatusRequestEntityTooLarge || resp.StatusCode == http.StatusUnprocessableEntity {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
		return nil, fmt.Errorf("%w: %s %s: %s", ErrBlockInvalid, req.Method, req.URL.String(), body)
	}

	if err := c.checkResponse(resp); err != nil {
		_ = resp.Body.Close()
		return nil, errors.Wrapf(err, "%s request to %s failed", req.Method, req.URL.String())
	}

	return resp, nil
}

// drainAndCloseBody drains and closes the body to let the transport reuse the connection.
func drainAndCloseBody(resp *http.Response) {
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
}

func (c *MimirClient) backfillBlock(ctx context.Context, bkt objstore.BucketReader, blockID ulid.ULID, logctx log.Logger, sleepTime time.Duration, noCompact bool) error {
	blockMeta, err := GetBlockMeta(ctx, bkt, blockID)
	if err != nil {
		return err
	}

	const (
		endpointPrefix     = "/api/v1/upload/block"
		startBlockUpload   = "start"
		uploadFile         = "files"
		finishBlockUpload  = "finish"
		checkBlockUpload   = "check"
		noCompactQuery     = "no-compact=true"
		noCompactAckHeader = "X-Mimir-No-Compact"
	)

	blockIDStr := blockMeta.ULID.String()
	blockPath := path.Join(endpointPrefix, url.PathEscape(blockIDStr))
	logctx = log.With(logctx, "block", blockIDStr)

	level.Info(logctx).Log("msg", "making request to start block upload", "file", block.MetaFilename)

	buf := bytes.NewBuffer(nil)
	if err := json.NewEncoder(buf).Encode(blockMeta); err != nil {
		return errors.Wrap(err, "failed to JSON encode payload")
	}
	startPath := path.Join(blockPath, startBlockUpload)
	if noCompact {
		startPath += "?" + noCompactQuery
	}
	resp, err := c.doBackfillRequest(ctx, startPath, http.MethodPost, buf, int64(buf.Len()))
	if err != nil {
		return errors.Wrap(err, "request to start block upload failed")
	}
	acked := noCompact && resp.Header.Get(noCompactAckHeader) == "true"
	drainAndCloseBody(resp)
	if noCompact && !acked {
		return ErrNoCompactUnsupported
	}

	// Upload each block file
	for _, tf := range blockMeta.Thanos.Files {
		if tf.RelPath == block.MetaFilename {
			// Don't upload meta file in this step
			continue
		}

		if err := c.uploadBlockFile(ctx, bkt, blockID, tf, path.Join(blockPath, uploadFile), logctx); err != nil {
			return err
		}
	}

	for {
		resp, err = c.doBackfillRequest(ctx, path.Join(blockPath, finishBlockUpload), http.MethodPost, nil, -1)
		if err == nil {
			drainAndCloseBody(resp)
			break
		}
		if !errors.Is(err, errTooManyRequests) {
			return errors.Wrap(err, "request to finish block upload failed")
		}
		level.Warn(logctx).Log("msg", "will sleep and try again", "err", err)
		select {
		case <-time.After(sleepTime):
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	for {
		uploadResult, err := c.getBlockUpload(ctx, path.Join(blockPath, checkBlockUpload))
		if err != nil {
			return errors.Wrap(err, "failed to check state of block upload")
		}
		level.Debug(logctx).Log("msg", "checked block upload state", "state", uploadResult.State)

		if uploadResult.State == "complete" {
			if noCompact {
				level.Info(logctx).Log("msg", "block uploaded successfully", "no_compact", true)
			} else {
				level.Info(logctx).Log("msg", "block uploaded successfully")
			}
			return nil
		}

		if uploadResult.State == "failed" {
			return fmt.Errorf("%w: block validation failed: %s", ErrBlockInvalid, uploadResult.Error)
		}

		// Sleep and then try to get the state again.
		select {
		case <-time.After(sleepTime):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type result struct {
	State string `json:"result"`
	Error string `json:"error,omitempty"`
}

func (c *MimirClient) getBlockUpload(ctx context.Context, url string) (result, error) {
	resp, err := c.doBackfillRequest(ctx, url, http.MethodGet, nil, -1)
	if err != nil {
		return result{}, err
	}
	defer drainAndCloseBody(resp)

	var r result
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return result{}, err
	}
	return r, nil
}

func (c *MimirClient) uploadBlockFile(ctx context.Context, bkt objstore.BucketReader, blockID ulid.ULID, tf block.File, fileUploadEndpoint string, logctx log.Logger) error {
	objectName := path.Join(blockID.String(), tf.RelPath)
	r, err := bkt.Get(ctx, objectName)
	if err != nil {
		return errors.Wrapf(err, "failed to read %q from bucket", objectName)
	}
	defer func() {
		_ = r.Close()
	}()

	level.Info(logctx).Log("msg", "uploading block file", "file", tf.RelPath, "size", tf.SizeBytes)

	resp, err := c.doBackfillRequest(ctx, fmt.Sprintf("%s?path=%s", fileUploadEndpoint, url.QueryEscape(tf.RelPath)), http.MethodPost, r, tf.SizeBytes)
	if err != nil {
		return errors.Wrapf(err, "request to upload file %q failed", objectName)
	}
	drainAndCloseBody(resp)

	return nil
}

// GetBlockMeta reads meta.json from the bucket and adds (or replaces)
// the thanos.files section with the list of files from the block in the bucket.
func GetBlockMeta(ctx context.Context, bkt objstore.BucketReader, blockID ulid.ULID) (block.Meta, error) {
	var blockMeta block.Meta

	blockPrefix := blockID.String()
	metaPath := path.Join(blockPrefix, block.MetaFilename)
	r, err := bkt.Get(ctx, metaPath)
	if err != nil {
		return blockMeta, errors.Wrapf(err, "failed to read %q", metaPath)
	}

	decErr := json.NewDecoder(r).Decode(&blockMeta)
	closeErr := r.Close()
	if decErr != nil {
		return blockMeta, errors.Wrapf(decErr, "failed to decode %q", metaPath)
	}
	if closeErr != nil {
		return blockMeta, errors.Wrapf(closeErr, "failed to close %q", metaPath)
	}

	if blockMeta.Version != 1 {
		return blockMeta, errors.Errorf("only version 1 of %s is supported, found: %d",
			block.MetaFilename, blockMeta.Version)
	}

	blockMeta.Thanos.Files = []block.File{{RelPath: block.MetaFilename}}

	appendFile := func(relPath string) error {
		objPath := path.Join(blockPrefix, relPath)
		attrs, err := bkt.Attributes(ctx, objPath)
		if err != nil {
			return errors.Wrapf(err, "failed to get attributes for %q", objPath)
		}
		blockMeta.Thanos.Files = append(blockMeta.Thanos.Files, block.File{RelPath: relPath, SizeBytes: attrs.Size})
		return nil
	}

	if err := appendFile(block.IndexFilename); err != nil {
		return blockMeta, err
	}

	chunksPrefix := path.Join(blockPrefix, block.ChunksDirname)
	err = bkt.Iter(ctx, chunksPrefix, func(name string) error {
		return appendFile(strings.TrimPrefix(name, blockPrefix+"/"))
	})
	if err != nil {
		return blockMeta, errors.Wrapf(err, "failed to list chunks in %q", chunksPrefix)
	}

	return blockMeta, nil
}
