// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.yaml.in/yaml/v3"
)

func TestEpochs_UnmarshalYAML(t *testing.T) {
	const input = `
- read_compartments: 1
  type: static
- start: 2026-12-01T04:00:00Z
  type: migration
  from_read_compartments: 1
  to_read_compartments: 10
  migrated_percent: 25
- start: 2026-12-01T10:00:00Z
  type: static
  read_compartments: 10
`

	var epochs Epochs
	require.NoError(t, yaml.Unmarshal([]byte(input), &epochs))

	expected := Epochs{
		{Type: EpochTypeStatic, ReadCompartments: 1},
		{
			Start:                time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC),
			Type:                 EpochTypeMigration,
			FromReadCompartments: 1,
			ToReadCompartments:   10,
			MigratedPercent:      25,
		},
		{
			Start:            time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
			Type:             EpochTypeStatic,
			ReadCompartments: 10,
		},
	}
	require.Len(t, epochs, len(expected))
	for i := range expected {
		assert.True(t, expected[i].Start.Equal(epochs[i].Start), "compartment epoch %d start: expected %s, got %s", i, expected[i].Start, epochs[i].Start)
		expectedEpoch, actualEpoch := expected[i], epochs[i]
		expectedEpoch.Start, actualEpoch.Start = time.Time{}, time.Time{}
		assert.Equal(t, expectedEpoch, actualEpoch)
	}
	require.NoError(t, epochs.Validate(10))
}

func TestEpochs_Validate(t *testing.T) {
	start := time.Date(2026, 12, 1, 4, 0, 0, 0, time.UTC)
	end := start.Add(6 * time.Hour)
	static := func(readCompartments int) Epoch {
		return Epoch{Type: EpochTypeStatic, ReadCompartments: readCompartments}
	}
	migration := func(start time.Time, from, to, migratedPercent int) Epoch {
		return Epoch{Start: start, Type: EpochTypeMigration, FromReadCompartments: from, ToReadCompartments: to, MigratedPercent: migratedPercent}
	}
	staticFrom := func(start time.Time, readCompartments int) Epoch {
		return Epoch{Start: start, Type: EpochTypeStatic, ReadCompartments: readCompartments}
	}

	tests := map[string]struct {
		epochs              Epochs
		numReadCompartments int
		expectedErr         error
	}{
		"no epochs pass": {
			epochs:              nil,
			numReadCompartments: 1,
		},
		"single static epoch passes": {
			epochs:              Epochs{static(1)},
			numReadCompartments: 1,
		},
		"open migration epoch passes": {
			epochs:              Epochs{static(1), migration(start, 1, 10, 0)},
			numReadCompartments: 10,
		},
		"migration epoch with migrated percent of 100 passes": {
			epochs:              Epochs{static(1), migration(start, 1, 10, 100)},
			numReadCompartments: 10,
		},
		"closed migration epoch passes": {
			epochs:              Epochs{static(1), migration(start, 1, 10, 25), staticFrom(end, 10)},
			numReadCompartments: 10,
		},
		"migration epoch after a migration epoch passes": {
			epochs:              Epochs{static(1), migration(start, 1, 2, 50), migration(end, 2, 4, 0)},
			numReadCompartments: 4,
		},
		"start in a time zone that is offset by full hours passes": {
			epochs:              Epochs{static(1), migration(start.In(time.FixedZone("UTC+2", 2*60*60)), 1, 2, 0)},
			numReadCompartments: 2,
		},
		"empty type is rejected": {
			epochs:              Epochs{{ReadCompartments: 1}},
			numReadCompartments: 1,
			expectedErr:         ErrEpochInvalidType,
		},
		"unknown type is rejected": {
			epochs:              Epochs{{Type: "dynamic", ReadCompartments: 1}},
			numReadCompartments: 1,
			expectedErr:         ErrEpochInvalidType,
		},
		"static epoch with zero read compartments is rejected": {
			epochs:              Epochs{static(0)},
			numReadCompartments: 1,
			expectedErr:         ErrEpochInvalidReadCompartments,
		},
		"static epoch with more read compartments than configured is rejected": {
			epochs:              Epochs{static(2)},
			numReadCompartments: 1,
			expectedErr:         ErrEpochTooManyReadCompartments,
		},
		"static epoch with migration fields is rejected": {
			epochs:              Epochs{{Type: EpochTypeStatic, ReadCompartments: 1, MigratedPercent: 10}},
			numReadCompartments: 1,
			expectedErr:         ErrEpochStaticHasMigrationFields,
		},
		"first epoch with a start time is rejected": {
			epochs:              Epochs{staticFrom(start, 1)},
			numReadCompartments: 1,
			expectedErr:         ErrEpochFirstHasStart,
		},
		"first epoch of type migration is rejected": {
			epochs:              Epochs{migration(time.Time{}, 1, 2, 0)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochFirstNotStatic,
		},
		"migration epoch with read compartments is rejected": {
			epochs:              Epochs{static(1), {Start: start, Type: EpochTypeMigration, ReadCompartments: 2, FromReadCompartments: 1, ToReadCompartments: 2}},
			numReadCompartments: 2,
			expectedErr:         ErrEpochMigrationHasReadCompartments,
		},
		"migration epoch with zero from read compartments is rejected": {
			epochs:              Epochs{static(1), migration(start, 0, 2, 0)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochInvalidReadCompartments,
		},
		"migration epoch that does not increase the read compartments is rejected": {
			epochs:              Epochs{static(2), migration(start, 2, 1, 0)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochMigrationNotIncreasing,
		},
		"migration epoch with more read compartments than configured is rejected": {
			epochs:              Epochs{static(1), migration(start, 1, 11, 0)},
			numReadCompartments: 10,
			expectedErr:         ErrEpochTooManyReadCompartments,
		},
		"migrated percent above 100 is rejected": {
			epochs:              Epochs{static(1), migration(start, 1, 2, 101)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochInvalidMigratedPercent,
		},
		"negative migrated percent is rejected": {
			epochs:              Epochs{static(1), migration(start, 1, 2, -1)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochInvalidMigratedPercent,
		},
		"epoch after the first without a start time is rejected": {
			epochs:              Epochs{static(1), migration(time.Time{}, 1, 2, 0)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochMissingStart,
		},
		"start time that is not a full hour is rejected": {
			epochs:              Epochs{static(1), migration(start.Add(30*time.Minute), 1, 2, 0)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochStartNotFullHour,
		},
		"start in a time zone that is not offset by full hours is rejected": {
			epochs:              Epochs{static(1), migration(time.Date(2026, 12, 1, 4, 0, 0, 0, time.FixedZone("UTC+5:30", 5*60*60+30*60)), 1, 2, 0)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochStartNotFullHour,
		},
		"epoch with the same start as the previous epoch is rejected": {
			epochs:              Epochs{static(1), migration(start, 1, 2, 0), staticFrom(start, 2)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochStartNotAfterPreviousStart,
		},
		"epochs out of order are rejected": {
			epochs:              Epochs{static(1), migration(start, 1, 2, 0), staticFrom(start.Add(-time.Hour), 2)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochStartNotAfterPreviousStart,
		},
		"static epoch after a static epoch is rejected": {
			epochs:              Epochs{static(1), staticFrom(start, 2)},
			numReadCompartments: 2,
			expectedErr:         ErrEpochStaticNotAfterMigration,
		},
		"static epoch that does not match the previous to read compartments is rejected": {
			epochs:              Epochs{static(1), migration(start, 1, 10, 0), staticFrom(end, 5)},
			numReadCompartments: 10,
			expectedErr:         ErrEpochStaticReadCompartmentsMismatch,
		},
		"migration epoch that does not match the previous static epoch is rejected": {
			epochs:              Epochs{static(1), migration(start, 2, 4, 0)},
			numReadCompartments: 4,
			expectedErr:         ErrEpochMigrationFromMismatch,
		},
		"migration epoch that does not match the previous migration epoch is rejected": {
			epochs:              Epochs{static(1), migration(start, 1, 2, 0), migration(end, 1, 4, 0)},
			numReadCompartments: 4,
			expectedErr:         ErrEpochMigrationFromMismatch,
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			err := tc.epochs.Validate(tc.numReadCompartments)
			if tc.expectedErr != nil {
				assert.ErrorIs(t, err, tc.expectedErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
