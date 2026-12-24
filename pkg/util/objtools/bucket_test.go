// SPDX-License-Identifier: AGPL-3.0-only

package objtools

import (
	"errors"
	"flag"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBucketConfig_MapBucketName(t *testing.T) {
	upper := func(name string) (string, error) { return strings.ToUpper(name), nil }

	tests := map[string]struct {
		args     []string
		expected func(c *BucketConfig) string
	}{
		"s3":    {args: []string{"-backend=s3", "-s3.bucket-name=blocks"}, expected: func(c *BucketConfig) string { return c.s3.BucketName }},
		"gcs":   {args: []string{"-backend=gcs", "-gcs.bucket-name=blocks"}, expected: func(c *BucketConfig) string { return c.gcs.BucketName }},
		"azure": {args: []string{"-backend=azure", "-azure.container-name=blocks"}, expected: func(c *BucketConfig) string { return c.azure.ContainerName }},
	}
	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			var c BucketConfig
			fs := flag.NewFlagSet("test", flag.ContinueOnError)
			c.RegisterFlags(fs)
			require.NoError(t, fs.Parse(tc.args))

			require.NoError(t, c.MapBucketName(upper))
			require.Equal(t, "BLOCKS", tc.expected(&c))
		})
	}

	t.Run("returns the error of the mapping function and keeps the name", func(t *testing.T) {
		var c BucketConfig
		fs := flag.NewFlagSet("test", flag.ContinueOnError)
		c.RegisterFlags(fs)
		require.NoError(t, fs.Parse([]string{"-backend=s3", "-s3.bucket-name=blocks"}))

		require.ErrorContains(t, c.MapBucketName(func(string) (string, error) { return "", errors.New("boom") }), "boom")
		require.Equal(t, "blocks", c.s3.BucketName)
	})

	t.Run("fails for an unknown backend", func(t *testing.T) {
		var c BucketConfig
		require.ErrorContains(t, c.MapBucketName(upper), "unknown backend")
	})
}
