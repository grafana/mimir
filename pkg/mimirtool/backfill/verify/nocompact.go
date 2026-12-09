// SPDX-License-Identifier: AGPL-3.0-only

package verify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/go-kit/log"

	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

// NoCompactVerifier enforces that a block carries a valid no-compact marker, so
// that blocks built to a specific shape are not rewritten by the compactor.
type NoCompactVerifier struct {
	logger log.Logger
}

// NewNoCompactVerifier constructs a NoCompactVerifier.
func NewNoCompactVerifier(logger log.Logger) *NoCompactVerifier {
	return &NoCompactVerifier{logger: logger}
}

// Name returns the stable check name used in log lines and Report entries.
func (v *NoCompactVerifier) Name() string { return "no-compact-marker" }

// Verify returns nil if blockDir contains a parseable no-compact marker whose
// ID matches the block's ULID.
func (v *NoCompactVerifier) Verify(_ context.Context, blockDir string, meta block.Meta) error {
	data, err := os.ReadFile(filepath.Join(blockDir, block.NoCompactMarkFilename))
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("block has no %s marker; mark it no-compact before backfilling", block.NoCompactMarkFilename)
		}
		return fmt.Errorf("failed to read %s: %w", block.NoCompactMarkFilename, err)
	}

	var mark block.NoCompactMark
	if err := json.Unmarshal(data, &mark); err != nil {
		return fmt.Errorf("failed to parse %s: %w", block.NoCompactMarkFilename, err)
	}
	if mark.ID != meta.ULID {
		return fmt.Errorf("%s is for block %s, not %s", block.NoCompactMarkFilename, mark.ID, meta.ULID)
	}
	return nil
}
