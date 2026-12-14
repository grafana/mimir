// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import (
	"errors"
	"fmt"
	"time"
)

var (
	ErrEpochInvalidType                    = errors.New("the compartment epoch type must be static or migration")
	ErrEpochFirstHasStart                  = errors.New("the first compartment epoch must not have a start time")
	ErrEpochFirstNotStatic                 = errors.New("the first compartment epoch must be of type static")
	ErrEpochMissingStart                   = errors.New("each compartment epoch after the first must have a start time")
	ErrEpochStartNotFullHour               = errors.New("the compartment epoch start time must be a full hour")
	ErrEpochStartNotAfterPreviousStart     = errors.New("the compartment epoch must start after the previous compartment epoch starts")
	ErrEpochInvalidReadCompartments        = errors.New("the compartment epoch read compartments must be greater than 0")
	ErrEpochTooManyReadCompartments        = errors.New("the compartment epoch read compartments must not be greater than compartments read.num-compartments")
	ErrEpochStaticHasMigrationFields       = errors.New("a compartment epoch of type static must not set from_read_compartments, to_read_compartments or migrated_percent")
	ErrEpochStaticNotAfterMigration        = errors.New("a compartment epoch of type static that is not the first compartment epoch must come after a compartment epoch of type migration")
	ErrEpochStaticReadCompartmentsMismatch = errors.New("the read_compartments of a compartment epoch of type static must match the to_read_compartments of the previous compartment epoch")
	ErrEpochMigrationHasReadCompartments   = errors.New("a compartment epoch of type migration must not set read_compartments")
	ErrEpochMigrationNotIncreasing         = errors.New("the to_read_compartments of a compartment epoch of type migration must be greater than its from_read_compartments")
	ErrEpochMigrationFromMismatch          = errors.New("the from_read_compartments of a compartment epoch of type migration must match the read compartments of the previous compartment epoch")
	ErrEpochInvalidMigratedPercent         = errors.New("the migrated_percent of a compartment epoch of type migration must be between 0 and 100")
)

type EpochType string

const (
	// EpochTypeStatic is an epoch with a fixed read compartment count.
	EpochTypeStatic EpochType = "static"

	// EpochTypeMigration is an epoch during which the series change from one read compartment count
	// to another. The queriers query the read compartments of both counts.
	EpochTypeMigration EpochType = "migration"
)

// Epoch is a period of time during which the same read compartment counts apply. An epoch ends
// when the next epoch starts.
type Epoch struct {
	// Start is zero for the first epoch.
	Start time.Time `yaml:"start,omitempty"`
	Type  EpochType `yaml:"type"`

	// ReadCompartments is set only for an epoch of type static.
	ReadCompartments int `yaml:"read_compartments,omitempty"`

	// FromReadCompartments, ToReadCompartments and MigratedPercent are set only for an epoch of
	// type migration.
	FromReadCompartments int `yaml:"from_read_compartments,omitempty"`
	ToReadCompartments   int `yaml:"to_read_compartments,omitempty"`

	// MigratedPercent is the percentage of the series that change read compartment in this epoch
	// which the distributor routes with ToReadCompartments. The distributor routes the other series
	// with FromReadCompartments.
	MigratedPercent int `yaml:"migrated_percent,omitempty"`
}

// Epochs holds the compartment epochs, ordered by start time.
type Epochs []Epoch

// Validate returns an error if the epochs are invalid. numReadCompartments is the maximum read
// compartment count of an epoch.
func (epochs Epochs) Validate(numReadCompartments int) error {
	for i := range epochs {
		if err := epochs.validateEpoch(i, numReadCompartments); err != nil {
			return fmt.Errorf("compartment epoch %d: %w", i, err)
		}
	}
	return nil
}

func (epochs Epochs) validateEpoch(i, numReadCompartments int) error {
	epoch := epochs[i]

	switch epoch.Type {
	case EpochTypeStatic:
		if epoch.FromReadCompartments != 0 || epoch.ToReadCompartments != 0 || epoch.MigratedPercent != 0 {
			return ErrEpochStaticHasMigrationFields
		}
		if epoch.ReadCompartments <= 0 {
			return ErrEpochInvalidReadCompartments
		}
		if epoch.ReadCompartments > numReadCompartments {
			return ErrEpochTooManyReadCompartments
		}
	case EpochTypeMigration:
		if epoch.ReadCompartments != 0 {
			return ErrEpochMigrationHasReadCompartments
		}
		if epoch.FromReadCompartments <= 0 || epoch.ToReadCompartments <= 0 {
			return ErrEpochInvalidReadCompartments
		}
		if epoch.ToReadCompartments <= epoch.FromReadCompartments {
			return ErrEpochMigrationNotIncreasing
		}
		if epoch.ToReadCompartments > numReadCompartments {
			return ErrEpochTooManyReadCompartments
		}
		if epoch.MigratedPercent < 0 || epoch.MigratedPercent > 100 {
			return ErrEpochInvalidMigratedPercent
		}
	default:
		return ErrEpochInvalidType
	}

	// The first epoch applies to all time before the second epoch starts, so it has no start time.
	// It has no previous epoch, so it cannot be a migration.
	if i == 0 {
		if !epoch.Start.IsZero() {
			return ErrEpochFirstHasStart
		}
		if epoch.Type != EpochTypeStatic {
			return ErrEpochFirstNotStatic
		}
		return nil
	}

	if epoch.Start.IsZero() {
		return ErrEpochMissingStart
	}
	if !epoch.Start.Truncate(time.Hour).Equal(epoch.Start) {
		return ErrEpochStartNotFullHour
	}

	previous := epochs[i-1]
	if !epoch.Start.After(previous.Start) {
		return ErrEpochStartNotAfterPreviousStart
	}

	switch epoch.Type {
	case EpochTypeStatic:
		if previous.Type != EpochTypeMigration {
			return ErrEpochStaticNotAfterMigration
		}
		if epoch.ReadCompartments != previous.ToReadCompartments {
			return ErrEpochStaticReadCompartmentsMismatch
		}
	case EpochTypeMigration:
		previousReadCompartments := previous.ReadCompartments
		if previous.Type == EpochTypeMigration {
			previousReadCompartments = previous.ToReadCompartments
		}
		if epoch.FromReadCompartments != previousReadCompartments {
			return ErrEpochMigrationFromMismatch
		}
	}
	return nil
}
