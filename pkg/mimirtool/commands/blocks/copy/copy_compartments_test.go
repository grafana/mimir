// SPDX-License-Identifier: AGPL-3.0-only

package copy

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/require"
)

func parseConfig(t *testing.T, args ...string) config {
	t.Helper()
	var cfg config
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	cfg.registerFlags(fs)
	require.NoError(t, fs.Parse(args))
	return cfg
}

func TestConfig_resolveCompartments(t *testing.T) {
	const (
		sourceBucket = "-s3.source.bucket-name=blocks-<read-compartment-id>"
		destBucket   = "-s3.destination.bucket-name=blocks-<read-compartment-id>"
	)

	t.Run("resolves the source and destination buckets independently", func(t *testing.T) {
		cfg := parseConfig(t, "-source.backend=s3", sourceBucket, "-destination.backend=s3", destBucket,
			"-source.compartment=0", "-source.bucket-name-mappings=blocks-0:blocks", "-destination.compartment=1")
		require.NoError(t, cfg.resolveCompartments())

		var source, destination string
		require.NoError(t, cfg.copyConfig.MapSourceBucketName(func(n string) (string, error) { source = n; return n, nil }))
		require.NoError(t, cfg.copyConfig.MapDestinationBucketName(func(n string) (string, error) { destination = n; return n, nil }))
		require.Equal(t, "blocks", source)
		require.Equal(t, "blocks-1", destination)
	})

	t.Run("rejects a destination compartment if there is no destination bucket", func(t *testing.T) {
		for name, args := range map[string][]string{
			"backfill":           {"-destination.backend=backfill"},
			"clear copy markers": {"-clear-copy-markers"},
		} {
			cfg := parseConfig(t, append(args, "-source.backend=s3", sourceBucket, "-source.compartment=1", "-destination.compartment=1")...)
			require.ErrorContains(t, cfg.resolveCompartments(), "--destination.compartment can only be used", name)
		}
	})
}
