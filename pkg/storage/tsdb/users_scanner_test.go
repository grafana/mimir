// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/storage/tsdb/users_scanner_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package tsdb

import (
	"errors"
	"path"
	"testing"
	"time"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/storage/bucket"
)

func TestUsersScanner_ScanUsers_ShouldReturnedOwnedUsersOnly(t *testing.T) {
	bucketClient := &bucket.ClientMock{}
	bucketClient.MockIter("", []string{"user-1", "user-2", "user-3", "user-4"}, nil)
	bucketClient.MockExists(path.Join("user-1", TenantDeletionMarkPath), false, nil)
	bucketClient.MockExists(path.Join("user-3", TenantDeletionMarkPath), true, nil)

	isOwned := func(userID string) (bool, error) {
		return userID == "user-1" || userID == "user-3", nil
	}

	s := NewUsersScanner(bucketClient, isOwned, time.Minute, log.NewNopLogger(), nil)
	for range 2 {
		actual, deleted, err := s.ScanUsers(t.Context())
		require.NoError(t, err)
		assert.Equal(t, []string{"user-1"}, actual)
		assert.Equal(t, []string{"user-3"}, deleted)
	}
	s.Stop()
}

func TestUsersScanner_ScanUsers_ShouldReturnUsersForWhichOwnerCheckOrTenantDeletionCheckFailed(t *testing.T) {
	expected := []string{"user-1", "user-2"}

	bucketClient := &bucket.ClientMock{}
	bucketClient.MockIter("", expected, nil)
	bucketClient.MockExists(path.Join("user-1", TenantDeletionMarkPath), false, nil)
	bucketClient.MockExists(path.Join("user-2", TenantDeletionMarkPath), false, errors.New("fail"))

	isOwned := func(string) (bool, error) {
		return false, errors.New("failed to check if user is owned")
	}

	s := NewUsersScanner(bucketClient, isOwned, time.Minute, log.NewNopLogger(), nil)
	actual, deleted, err := s.ScanUsers(t.Context())
	require.NoError(t, err)
	assert.Equal(t, expected, actual)
	assert.Empty(t, deleted)
}

func TestUsersScanner_LastListedOwnedUsers(t *testing.T) {
	bucketClient := &bucket.ClientMock{}
	bucketClient.MockIter("", []string{"user-1", "user-2", "user-3"}, nil)
	bucketClient.MockExists(path.Join("user-1", TenantDeletionMarkPath), false, nil)
	bucketClient.MockExists(path.Join("user-2", TenantDeletionMarkPath), true, nil)
	bucketClient.MockExists(path.Join("user-3", TenantDeletionMarkPath), false, nil)

	isOwned := func(userID string) (bool, error) {
		if userID == "user-3" {
			return false, errors.New("failed to check if user is owned")
		}
		return true, nil
	}

	s := NewUsersScanner(bucketClient, isOwned, time.Minute, log.NewNopLogger(), nil)
	defer s.Stop()
	assert.Nil(t, s.LastListedOwnedUsers())

	_, _, err := s.ScanUsers(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{"user-1", "user-2"}, s.LastListedOwnedUsers())
	bucketClient.AssertNumberOfCalls(t, "Iter", 1)
}

func TestUsersScanner_ScanUsers_ShouldNotReturnPrefixedUsedByMimirInternals(t *testing.T) {
	bucketClient := &bucket.ClientMock{}
	bucketClient.MockIter("", []string{"user-1", "user-2", bucket.MimirInternalsPrefix}, nil)
	bucketClient.MockExists(path.Join("user-1", TenantDeletionMarkPath), false, nil)
	bucketClient.MockExists(path.Join("user-2", TenantDeletionMarkPath), false, nil)

	s := NewUsersScanner(bucketClient, AllUsers, time.Minute, log.NewNopLogger(), nil)
	actual, _, err := s.ScanUsers(t.Context())
	require.NoError(t, err)
	assert.Equal(t, []string{"user-1", "user-2"}, actual)
}
