// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/util/testkafka"
)

// TestCreateKafkaClient_APIVersionsMaxVersion checks that every ApiVersions request
// the tool's client sends is at the default ApiVersions cap.
func TestCreateKafkaClient_APIVersionsMaxVersion(t *testing.T) {
	cluster, clusterAddr := testkafka.CreateCluster(t, 1, "test")

	var (
		mu       sync.Mutex
		versions []int16
	)
	cluster.ControlKey(kmsg.ApiVersions.Int16(), func(req kmsg.Request) (kmsg.Response, error, bool) {
		cluster.KeepControl()
		mu.Lock()
		versions = append(versions, req.GetVersion())
		mu.Unlock()
		return nil, nil, false
	})

	client, err := CreateKafkaClient(clusterAddr, "", nil)
	require.NoError(t, err)
	t.Cleanup(client.Close)

	require.NoError(t, client.Ping(t.Context()))

	mu.Lock()
	defer mu.Unlock()
	require.NotEmpty(t, versions)
	for _, v := range versions {
		assert.Equal(t, int16(ingest.DefaultAPIVersionsMaxVersion), v)
	}
}
