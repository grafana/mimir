// SPDX-License-Identifier: AGPL-3.0-only

package compartment

import (
	"flag"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/bucket"
)

func parse(t *testing.T, args ...string) (*Flag, bucket.Config) {
	t.Helper()
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	var cfg bucket.Config
	cfg.RegisterFlags(fs)
	var c Flag
	c.RegisterFlags(fs)
	require.NoError(t, fs.Parse(args))
	return &c, cfg
}

func TestFlag_ResolveBucket(t *testing.T) {
	t.Run("unset leaves the bucket name as is", func(t *testing.T) {
		c, cfg := parse(t, "-backend=s3", "-s3.bucket-name=blocks-<read-compartment-id>")
		got, err := c.ResolveBucket(cfg)
		require.NoError(t, err)
		require.Equal(t, "blocks-<read-compartment-id>", got.BucketName())
	})

	t.Run("replaces the placeholder", func(t *testing.T) {
		c, cfg := parse(t, "-backend=s3", "-s3.bucket-name=blocks-<read-compartment-id>", "-compartment=3")
		got, err := c.ResolveBucket(cfg)
		require.NoError(t, err)
		require.Equal(t, "blocks-3", got.BucketName())
	})

	t.Run("compartment 0 is distinct from unset", func(t *testing.T) {
		c, cfg := parse(t, "-backend=s3", "-s3.bucket-name=blocks-<read-compartment-id>", "-compartment=0")
		got, err := c.ResolveBucket(cfg)
		require.NoError(t, err)
		require.Equal(t, "blocks-0", got.BucketName())
	})

	t.Run("fails without the placeholder", func(t *testing.T) {
		c, cfg := parse(t, "-backend=s3", "-s3.bucket-name=blocks", "-compartment=1")
		_, err := c.ResolveBucket(cfg)
		require.ErrorContains(t, err, "placeholder")
	})

	t.Run("fails on invalid ID", func(t *testing.T) {
		for _, v := range []string{"abc", "-1"} {
			c, cfg := parse(t, "-backend=s3", "-s3.bucket-name=blocks-<read-compartment-id>", "-compartment="+v)
			_, err := c.ResolveBucket(cfg)
			require.ErrorContains(t, err, "non-negative integer", v)
		}
	})
}

func TestFlag_ResolveBucket_Mappings(t *testing.T) {
	const bucketArgs = "-s3.bucket-name=blocks-<read-compartment-id>"

	t.Run("maps the generated name", func(t *testing.T) {
		c, cfg := parse(t, "-backend=s3", bucketArgs, "-compartment=0", "-bucket-name-mappings=blocks-0:blocks,blocks-9:other")
		got, err := c.ResolveBucket(cfg)
		require.NoError(t, err)
		require.Equal(t, "blocks", got.BucketName())
	})

	t.Run("compartments without a mapping keep the generated name", func(t *testing.T) {
		c, cfg := parse(t, "-backend=s3", bucketArgs, "-compartment=1", "-bucket-name-mappings=blocks-0:blocks")
		got, err := c.ResolveBucket(cfg)
		require.NoError(t, err)
		require.Equal(t, "blocks-1", got.BucketName())
	})

	t.Run("requires compartment", func(t *testing.T) {
		c, cfg := parse(t, "-backend=s3", bucketArgs, "-bucket-name-mappings=blocks-0:blocks")
		_, err := c.ResolveBucket(cfg)
		require.ErrorContains(t, err, "requires --compartment")
	})

	t.Run("rejects invalid entries", func(t *testing.T) {
		for _, m := range []string{"blocks-0", "blocks-0:", ":blocks", "blocks-0:a,blocks-0:b"} {
			c, cfg := parse(t, "-backend=s3", bucketArgs, "-compartment=0", "-bucket-name-mappings="+m)
			_, err := c.ResolveBucket(cfg)
			require.ErrorContains(t, err, "invalid --bucket-name-mappings entry", m)
		}
	})
}

func TestFlag_ResolveBucketName(t *testing.T) {
	t.Run("unset leaves the name as is", func(t *testing.T) {
		c, _ := parse(t)
		got, err := c.ResolveBucketName("blocks-<read-compartment-id>")
		require.NoError(t, err)
		require.Equal(t, "blocks-<read-compartment-id>", got)
	})

	t.Run("replaces the placeholder and applies the mappings", func(t *testing.T) {
		c, _ := parse(t, "-compartment=0", "-bucket-name-mappings=blocks-0:blocks")
		got, err := c.ResolveBucketName("blocks-<read-compartment-id>")
		require.NoError(t, err)
		require.Equal(t, "blocks", got)

		c, _ = parse(t, "-compartment=2", "-bucket-name-mappings=blocks-0:blocks")
		got, err = c.ResolveBucketName("blocks-<read-compartment-id>")
		require.NoError(t, err)
		require.Equal(t, "blocks-2", got)
	})

	t.Run("fails without the placeholder", func(t *testing.T) {
		c, _ := parse(t, "-compartment=1")
		_, err := c.ResolveBucketName("blocks")
		require.ErrorContains(t, err, "placeholder")
	})
}

func TestFlag_RegisterFlagsWithPrefix(t *testing.T) {
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	var source, destination Flag
	source.RegisterFlagsWithPrefix("source.", fs)
	destination.RegisterFlagsWithPrefix("destination.", fs)
	require.NoError(t, fs.Parse([]string{"-source.compartment=1", "-destination.compartment=2"}))

	got, err := source.ResolveBucketName("blocks-<read-compartment-id>")
	require.NoError(t, err)
	require.Equal(t, "blocks-1", got)

	got, err = destination.ResolveBucketName("blocks-<read-compartment-id>")
	require.NoError(t, err)
	require.Equal(t, "blocks-2", got)

	t.Run("errors name the prefixed flags", func(t *testing.T) {
		fs := flag.NewFlagSet("test", flag.ContinueOnError)
		var c Flag
		c.RegisterFlagsWithPrefix("source.", fs)
		require.NoError(t, fs.Parse([]string{"-source.compartment=abc"}))
		_, err := c.ResolveBucketName("blocks-<read-compartment-id>")
		require.ErrorContains(t, err, "--source.compartment")

		fs = flag.NewFlagSet("test", flag.ContinueOnError)
		c = Flag{}
		c.RegisterFlagsWithPrefix("source.", fs)
		require.NoError(t, fs.Parse([]string{"-source.bucket-name-mappings=blocks-0:blocks"}))
		_, err = c.ResolveBucketName("blocks-<read-compartment-id>")
		require.ErrorContains(t, err, "--source.bucket-name-mappings requires --source.compartment")
	})
}
