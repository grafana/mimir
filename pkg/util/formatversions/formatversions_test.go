// SPDX-License-Identifier: AGPL-3.0-only

package formatversions

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompare(t *testing.T) {
	recordFrom := func(minRead, maxRead, defaultWrite int) []Format {
		return []Format{{Name: "record", MinReadVersion: minRead, MaxReadVersion: maxRead, DefaultWriteVersion: defaultWrite}}
	}
	record := func(maxRead, defaultWrite int) []Format {
		return recordFrom(0, maxRead, defaultWrite)
	}

	for name, tc := range map[string]struct {
		head, previous     []Format
		expectedViolations []string
		expectedNotes      []string
	}{
		"same versions": {
			head:     record(2, 2),
			previous: record(2, 2),
		},
		"reader ships first, writer default unchanged": {
			head:     record(3, 2),
			previous: record(2, 2),
		},
		"writer default switches one release after the reader": {
			head:     record(3, 3),
			previous: record(3, 2),
		},
		"reader and writer default switch in the same release": {
			head:     record(3, 3),
			previous: record(2, 2),
			expectedViolations: []string{
				"record: rollback: this build writes version 3 by default but the previous build reads up to version 2; ship the reader in one release and switch the default writer in a later one",
			},
		},
		"newest reader dropped while the previous build still writes it": {
			head:     record(1, 1),
			previous: record(2, 2),
			expectedViolations: []string{
				"record: upgrade: the previous build writes version 2 by default but this build reads up to version 1",
			},
		},
		"oldest reader dropped while the previous build still writes it": {
			head:     recordFrom(2, 2, 2),
			previous: recordFrom(1, 2, 1),
			expectedViolations: []string{
				"record: upgrade: the previous build writes version 1 by default but this build reads version 2 or newer; keep the reader until no supported release writes that version by default",
			},
		},
		"oldest reader dropped after the previous build stopped writing it": {
			head:     recordFrom(2, 2, 2),
			previous: recordFrom(1, 2, 2),
		},
		"writer default below the oldest version the previous build reads": {
			head:     recordFrom(1, 2, 1),
			previous: recordFrom(2, 2, 2),
			expectedViolations: []string{
				"record: rollback: this build writes version 1 by default but the previous build reads version 2 or newer",
			},
		},
		"previous build doesn't declare an oldest readable version": {
			head:     recordFrom(1, 2, 2),
			previous: record(2, 2),
		},
		"format added": {
			head:          record(1, 1),
			previous:      nil,
			expectedNotes: []string{"record: not declared by the previous build, which ignores or does not know this format"},
		},
		"format removed": {
			head:          nil,
			previous:      record(1, 1),
			expectedNotes: []string{"record: declared by the previous build but not by this one"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			violations, notes := Compare(tc.head, tc.previous)

			var got []string
			for _, v := range violations {
				got = append(got, v.String())
			}
			require.Equal(t, tc.expectedViolations, got)
			require.Equal(t, tc.expectedNotes, notes)
		})
	}
}
