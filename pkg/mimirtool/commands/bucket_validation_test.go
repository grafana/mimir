// SPDX-License-Identifier: AGPL-3.0-only

package commands

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"
	"github.com/thanos-io/objstore"
)

// noOverwriteBucket keeps the first content of an object and ignores later uploads.
type noOverwriteBucket struct{ objstore.Bucket }

func (b noOverwriteBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	exists, err := b.Exists(ctx, name)
	if err != nil || exists {
		return err
	}
	return b.Bucket.Upload(ctx, name, r, opts...)
}

// failOnceBucket reads the content and fails on the first upload.
type failOnceBucket struct {
	objstore.Bucket
	failed bool
}

func (b *failOnceBucket) Upload(ctx context.Context, name string, r io.Reader, opts ...objstore.ObjectUploadOption) error {
	if !b.failed {
		b.failed = true
		if _, err := io.ReadAll(r); err != nil {
			return err
		}
		return errors.New("upload failed")
	}
	return b.Bucket.Upload(ctx, name, r, opts...)
}

func TestBucketValidationCommand_ValidateTestObjects(t *testing.T) {
	for name, tc := range map[string]struct {
		bucket      objstore.Bucket
		expectedErr string
	}{
		"bucket overwrites objects": {
			bucket: objstore.NewInMemBucket(),
		},
		"bucket ignores overwrites": {
			bucket:      noOverwriteBucket{objstore.NewInMemBucket()},
			expectedErr: `expected "testData", got ""`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			cmd := &BucketValidationCommand{
				objectCount:   3,
				reportEvery:   100,
				prefix:        "tenant",
				objectContent: "testData",
				bucketClient:  tc.bucket,
				logger:        log.NewNopLogger(),
			}
			cmd.setObjectNames()
			require.NoError(t, cmd.uploadTestObjects(ctx, "", "creating test objects"))
			require.NoError(t, cmd.uploadTestObjects(ctx, cmd.objectContent, "overwriting test objects"))

			err := cmd.validateTestObjects(ctx)
			if tc.expectedErr == "" {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "got invalid object content (tenant/")
			require.ErrorContains(t, err, tc.expectedErr)
		})
	}
}

func TestBucketValidationCommand_RetriedUploadSendsWholeContent(t *testing.T) {
	ctx := context.Background()
	bucket := &failOnceBucket{Bucket: objstore.NewInMemBucket()}
	client := &retryingBucketClient{Bucket: bucket, retries: 3}

	require.NoError(t, client.Upload(ctx, "object", strings.NewReader("testData")))

	reader, err := bucket.Get(ctx, "object")
	require.NoError(t, err)
	content, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.Equal(t, "testData", string(content))
}
