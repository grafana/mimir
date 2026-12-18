// SPDX-License-Identifier: AGPL-3.0-only

package integration

import "github.com/grafana/mimir/integration/e2emimir"

// Downgrades target one release of the latest stable minor. Upgrades may cover older minors too.
const stableReleaseImage = "grafana/mimir:3.2.3"

// DefaultPreviousVersionImages is used by `tools/pre-pull-images` so it needs
// to be in a non `_test.go` file.
var DefaultPreviousVersionImages = map[string]e2emimir.FlagMapper{
	stableReleaseImage: e2emimir.ChainFlagMappers(
		removePartitionRingFlags,
	),
}

// Apply to all images supplied via environment variables. For per-image overrides,
// see TestParsePreviousImageVersionOverrides.
var defaultPreviousVersionGlobalOverrides = e2emimir.NoopFlagMapper

var removePartitionRingFlags = e2emimir.RemoveFlagMapper([]string{
	"-ingester.partition-ring.store",
	"-ingester.partition-ring.consul.hostname",
})
