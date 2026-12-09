// SPDX-License-Identifier: AGPL-3.0-only

// Package blockvalidation provides reusable validation routines for TSDB
// blocks destined for ingestion into a Mimir tenant.
package blockvalidation

import (
	"errors"
	"fmt"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/grafana/regexp"
	"github.com/oklog/ulid/v2"

	"github.com/grafana/mimir/pkg/storage/sharding"
	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

// MaxBlockSizeBytesFormat is the error message format used when a block
// exceeds the configured maximum size.
const MaxBlockSizeBytesFormat = "block exceeds the maximum block size limit of %d bytes"

// MaxBlockInvalidSizeError reports that the sum of declared file sizes in a
// block exceeded the configured maximum or overflowed int64.
//
// SizeBytes may be negative if the sum overflows int64.
type MaxBlockInvalidSizeError struct {
	LimitBytes int64
	SizeBytes  int64
}

func (e *MaxBlockInvalidSizeError) Error() string {
	return fmt.Sprintf(MaxBlockSizeBytesFormat, e.LimitBytes)
}

// uploadSource is the value written to meta.Thanos.Source by
// SanitizeForUpload to mark a block as having entered the cluster via the
// block-upload API.
const uploadSource = "upload"

// AllowedRelPath matches the relative paths that may appear in
// meta.Thanos.Files alongside the meta.json file itself: the index, chunk
// segments, and the optional no-compact marker. Any other path is rejected by
// CheckMeta.
var AllowedRelPath = regexp.MustCompile(`^(index|chunks/\d{6}|` + regexp.QuoteMeta(block.NoCompactMarkFilename) + `)$`)

// CheckMetaOptions configures CheckMeta.
type CheckMetaOptions struct {
	// MaxBlockSizeBytes is an upper bound on the sum of file sizes declared
	// in meta.Thanos.Files. A value <=0 disables the check.
	MaxBlockSizeBytes int64
}

// CheckMeta runs read-only validation against meta.
func CheckMeta(meta *block.Meta, opts CheckMetaOptions) error {
	if meta == nil {
		return errors.New("missing block metadata")
	}

	if meta.Thanos.Downsample.Resolution > 0 {
		return errors.New("block contains downsampled data")
	}

	for l, v := range meta.Thanos.Labels {
		switch l {
		case block.CompactorShardIDExternalLabel:
			if v == "" {
				// Empty shard labels are stripped by SanitizeForUpload; accept here.
				continue
			}
			if _, _, err := sharding.ParseShardIDLabelValue(v); err != nil {
				return fmt.Errorf("invalid %s external label: %q", block.CompactorShardIDExternalLabel, v)
			}
		case block.DeprecatedTenantIDExternalLabel, block.DeprecatedIngesterIDExternalLabel, block.DeprecatedShardIDExternalLabel:
			// Deprecated labels are removed by SanitizeForUpload; accept here.
			continue
		default:
			return fmt.Errorf("unsupported external label: %s", l)
		}
	}

	for _, f := range meta.Thanos.Files {
		if f.RelPath == block.MetaFilename {
			continue
		}
		if !AllowedRelPath.MatchString(f.RelPath) {
			return fmt.Errorf("file with invalid path: %s", f.RelPath)
		}
		if f.SizeBytes <= 0 {
			return fmt.Errorf("file with invalid size: %s", f.RelPath)
		}
	}

	if err := CheckMaxBlockSize(meta.Thanos.Files, opts.MaxBlockSizeBytes); err != nil {
		return err
	}

	if meta.Version != block.TSDBVersion1 {
		return fmt.Errorf("version must be %d", block.TSDBVersion1)
	}

	if meta.MinTime < 0 || meta.MaxTime < 0 || meta.MaxTime < meta.MinTime {
		return fmt.Errorf("invalid minTime/maxTime: minTime=%d, maxTime=%d", meta.MinTime, meta.MaxTime)
	}

	now := time.Now()
	if meta.MinTime > now.UnixMilli() || meta.MaxTime > now.UnixMilli() {
		return fmt.Errorf("block time(s) greater than the present: minTime=%d (%s), maxTime=%d (%s)",
			meta.MinTime, formatTime(time.UnixMilli(meta.MinTime)),
			meta.MaxTime, formatTime(time.UnixMilli(meta.MaxTime)))
	}

	return nil
}

// SanitizeForUpload mutates meta to bring it in line with the conventions
// the compactor enforces when a block enters the cluster via the
// block-upload API:
//
//   - meta.ULID is overwritten with blockID (the upload's URL parameter)
//   - empty CompactorShardIDExternalLabel and deprecated external labels are removed
//   - meta.Compaction.Parents is cleared and Sources is reset to {blockID}
//   - meta.Thanos.Source is set to "upload"
//
// SanitizeForUpload performs no validation; callers should run CheckMeta
// afterwards (or before, to surface issues unaffected by the mutations).
// Returns immediately when meta is nil.
func SanitizeForUpload(logger log.Logger, meta *block.Meta, blockID ulid.ULID) {
	if meta == nil {
		return
	}

	meta.ULID = blockID

	for l, v := range meta.Thanos.Labels {
		switch l {
		case block.CompactorShardIDExternalLabel:
			if v == "" {
				level.Debug(logger).Log("msg", "removing empty external label", "label", l)
				delete(meta.Thanos.Labels, l)
			}
		case block.DeprecatedTenantIDExternalLabel, block.DeprecatedIngesterIDExternalLabel, block.DeprecatedShardIDExternalLabel:
			level.Debug(logger).Log("msg", "removing unused external label", "label", l, "value", v)
			delete(meta.Thanos.Labels, l)
		}
	}

	meta.Compaction.Parents = nil
	meta.Compaction.Sources = []ulid.ULID{blockID}
	meta.Thanos.Source = uploadSource
}

// CheckMaxBlockSize returns a non-nil error if the sum of file sizes exceeds
// maxBlockSizeBytes. maxBlockSizeBytes <= 0 disables the check.
func CheckMaxBlockSize(files []block.File, maxBlockSizeBytes int64) error {
	if maxBlockSizeBytes <= 0 {
		return nil
	}

	blockSizeBytes := int64(0)
	for _, f := range files {
		if f.SizeBytes < 0 {
			return errors.New("invalid negative file size in block metadata")
		}
		blockSizeBytes += f.SizeBytes
		if blockSizeBytes < 0 {
			// overflow
			break
		}
	}

	if blockSizeBytes > maxBlockSizeBytes || blockSizeBytes < 0 {
		return &MaxBlockInvalidSizeError{
			LimitBytes: maxBlockSizeBytes,
			SizeBytes:  blockSizeBytes,
		}
	}
	return nil
}

func formatTime(t time.Time) string {
	return t.UTC().Format(time.RFC3339)
}
