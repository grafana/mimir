// SPDX-License-Identifier: AGPL-3.0-only

package integration

import "github.com/grafana/mimir/integration/e2emimir"

// DefaultPreviousVersionImages is used by `tools/pre-pull-images` so it needs
// to be in a non `_test.go` file.
var DefaultPreviousVersionImages = map[string]e2emimir.FlagMapper{
	"grafana/mimir:3.2.3": e2emimir.ChainFlagMappers(
		removePartitionRingFlags,
	),
}

// DefaultDowngradeVersionImages are the releases the image under test must be able to roll back to:
// the latest stable minor release. It's kept separate from DefaultPreviousVersionImages, which spans
// several minor releases for upgrades. If a change deliberately breaks rolling back to a release listed
// here, replace that release with the first one that can read the new state, and add a CHANGELOG entry
// stating that rolling back to the older release isn't supported.
// Used by `tools/pre-pull-images`, so it needs to be in a non `_test.go` file.
var DefaultDowngradeVersionImages = map[string]e2emimir.FlagMapper{
	"grafana/mimir:3.2.3": e2emimir.ChainFlagMappers(
		removePartitionRingFlags,
	),
}

// Always remove this flag so that it's not a pain to run GEM integration tests.
// This temporarily flag will be removed soon from Mimir.
var defaultPreviousVersionGlobalOverrides = e2emimir.NoopFlagMapper

var removePartitionRingFlags = e2emimir.RemoveFlagMapper([]string{
	"-ingester.partition-ring.store",
	"-ingester.partition-ring.consul.hostname",
})
