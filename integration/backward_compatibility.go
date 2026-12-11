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
// The two most recent weekly releases are tested too: they change every week, so Mimir's CI resolves
// their images and passes them in MIMIR_EXTRA_DOWNGRADE_IMAGES instead of listing them here.
// Used by `tools/pre-pull-images`, so it needs to be in a non `_test.go` file.
var DefaultDowngradeVersionImages = map[string]e2emimir.FlagMapper{
	"grafana/mimir:3.2.3": e2emimir.ChainFlagMappers(
		removePartitionRingFlags,
	),
}

// defaultPreviousVersionGlobalOverrides is applied to every image listed in an environment variable,
// including the weekly release images in MIMIR_EXTRA_DOWNGRADE_IMAGES, whose names aren't known here.
// When the integration tests start setting a flag that those images don't know yet, remove or rename
// the flag here until all of them know it. A flag mapper for one image only goes in the JSON form of
// the environment variable instead, see TestParsePreviousImageVersionOverrides.
var defaultPreviousVersionGlobalOverrides = e2emimir.NoopFlagMapper

var removePartitionRingFlags = e2emimir.RemoveFlagMapper([]string{
	"-ingester.partition-ring.store",
	"-ingester.partition-ring.consul.hostname",
})
