// SPDX-License-Identifier: AGPL-3.0-only

// Package compartment provides a shared --compartment flag for mimirtool commands that access the
// blocks storage bucket, which is per read compartment when compartments are enabled.
package compartment

import (
	"flag"
	"fmt"
	"strconv"
	"strings"

	"github.com/alecthomas/kingpin/v2"
	"github.com/grafana/dskit/flagext"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/storage/bucket"
	"github.com/grafana/mimir/pkg/storage/tsdb"
)

// FlagName is the name of the read compartment flag.
const FlagName = "compartment"

// BucketNameMappingsFlagName is the name of the bucket name mappings flag.
const BucketNameMappingsFlagName = "bucket-name-mappings"

// BucketNameMappingsFlagUsage is the usage text of the bucket name mappings flag.
const BucketNameMappingsFlagUsage = "Comma-separated list of bucket name mappings in the format <generated-name>:<name>, the same as the -" + tsdb.BucketNameMappingsFlag + " setting of the cluster. If the bucket name of the read compartment, after the placeholder is replaced, is <generated-name>, then <name> is used instead. Requires --compartment."

// FlagUsage is the usage text of the read compartment flag.
const FlagUsage = "The read compartment ID whose blocks bucket to access. Replaces the " + compartments.ReadCompartmentIDPlaceholder + " placeholder in the bucket name, so the bucket name must contain it. If unset, the bucket name is used as is."

// Flag holds the value of the --compartment flag. The zero value means the flag is unset, which is
// distinct from compartment 0.
type Flag struct {
	value    string
	mappings flagext.StringSliceCSV
}

// Set implements flag.Value. The value is validated when it is used, see ID.
func (c *Flag) Set(value string) error {
	c.value = value
	return nil
}

// String implements flag.Value.
func (c *Flag) String() string {
	if c == nil {
		return ""
	}
	return c.value
}

// RegisterFlags registers the --compartment and --bucket-name-mappings flags on a standard library flag set.
func (c *Flag) RegisterFlags(f *flag.FlagSet) {
	f.Var(c, FlagName, FlagUsage)
	f.Var(&c.mappings, BucketNameMappingsFlagName, BucketNameMappingsFlagUsage)
}

// RegisterKingpin registers the --compartment flag on a kingpin command, with a command-specific usage text.
func (c *Flag) RegisterKingpin(cmd *kingpin.CmdClause, usage string) {
	cmd.Flag(FlagName, usage).Default("").SetValue(c)
}

// RegisterBucketKingpin registers the --compartment and --bucket-name-mappings flags on a kingpin
// command that accesses the blocks bucket.
func (c *Flag) RegisterBucketKingpin(cmd *kingpin.CmdClause) {
	c.RegisterKingpin(cmd, FlagUsage)
	cmd.Flag(BucketNameMappingsFlagName, BucketNameMappingsFlagUsage).SetValue(&c.mappings)
}

// ID returns the read compartment ID and whether the flag is set. An error is returned if the flag is
// set to something other than a non-negative integer.
func (c *Flag) ID() (id int, set bool, err error) {
	if c.value == "" {
		return 0, false, nil
	}
	id, err = strconv.Atoi(c.value)
	if err != nil || id < 0 {
		return 0, false, fmt.Errorf("invalid --%s %q: must be a non-negative integer", FlagName, c.value)
	}
	return id, true, nil
}

// ResolveBucket returns cfg with the read compartment ID placeholder in the bucket name replaced by
// the compartment ID, and then the bucket name mappings applied, the same way the cluster does it.
// If the flag is unset, cfg is returned unchanged.
func (c *Flag) ResolveBucket(cfg bucket.Config) (bucket.Config, error) {
	id, set, err := c.ID()
	if err != nil {
		return cfg, err
	}
	if !set {
		if len(c.mappings) > 0 {
			return cfg, fmt.Errorf("--%s requires --%s", BucketNameMappingsFlagName, FlagName)
		}
		return cfg, nil
	}
	if !strings.Contains(cfg.BucketName(), compartments.ReadCompartmentIDPlaceholder) {
		return cfg, fmt.Errorf("--%s requires the bucket name %q to contain the %s placeholder", FlagName, cfg.BucketName(), compartments.ReadCompartmentIDPlaceholder)
	}
	seen := make(map[string]struct{}, len(c.mappings))
	for _, mapping := range c.mappings {
		generatedName, name, ok := strings.Cut(mapping, ":")
		if _, dup := seen[generatedName]; !ok || generatedName == "" || name == "" || dup {
			return cfg, fmt.Errorf("invalid --%s entry %q: each entry must have the format <generated-name>:<name>, and each generated name must appear only once", BucketNameMappingsFlagName, mapping)
		}
		seen[generatedName] = struct{}{}
	}
	// Use the cluster's own logic, so the tool can't drift from it.
	storageCfg := tsdb.BlocksStorageConfig{Bucket: cfg, BucketNameMappings: c.mappings}
	return storageCfg.ReadCompartmentBucketConfig(id), nil
}
