// SPDX-License-Identifier: AGPL-3.0-only

package verify

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-kit/log"
	"github.com/oklog/ulid/v2"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/tsdb/block"
)

func TestNoCompactVerifier(t *testing.T) {
	meta := newMetaForMetaCheck()
	otherID := ulid.MustNew(ulid.Now()+1, nil)

	writeMark := func(t *testing.T, dir string, content []byte) {
		require.NoError(t, os.WriteFile(filepath.Join(dir, block.NoCompactMarkFilename), content, 0o600))
	}
	marshalMark := func(t *testing.T, id ulid.ULID) []byte {
		b, err := json.Marshal(block.NoCompactMark{ID: id, Version: block.NoCompactMarkVersion1, Reason: block.ManualNoCompactReason})
		require.NoError(t, err)
		return b
	}

	tests := map[string]struct {
		setup   func(t *testing.T, dir string)
		wantErr string
	}{
		"valid marker": {
			setup: func(t *testing.T, dir string) { writeMark(t, dir, marshalMark(t, meta.ULID)) },
		},
		"missing marker": {
			setup:   func(*testing.T, string) {},
			wantErr: "block has no no-compact-mark.json marker; mark it no-compact before backfilling",
		},
		"unparseable marker": {
			setup:   func(t *testing.T, dir string) { writeMark(t, dir, []byte("not json")) },
			wantErr: "failed to parse no-compact-mark.json",
		},
		"marker for another block": {
			setup:   func(t *testing.T, dir string) { writeMark(t, dir, marshalMark(t, otherID)) },
			wantErr: "no-compact-mark.json is for block " + otherID.String() + ", not " + meta.ULID.String(),
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			tc.setup(t, dir)

			err := NewNoCompactVerifier(log.NewNopLogger()).Verify(t.Context(), dir, meta)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, tc.wantErr)
		})
	}
}

func TestNoCompactVerifier_Name(t *testing.T) {
	require.Equal(t, "no-compact-marker", NewNoCompactVerifier(log.NewNopLogger()).Name())
}
