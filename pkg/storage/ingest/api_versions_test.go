// SPDX-License-Identifier: AGPL-3.0-only

package ingest

import (
	"slices"
	"sync"
	"testing"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"

	"github.com/grafana/mimir/pkg/util/testkafka"
)

// TestKafkaMaxVersions checks that only ApiVersions differs from the Kafka 3.9 versions,
// so the Kafka 3.9 cap for every other request stays in place.
func TestKafkaMaxVersions(t *testing.T) {
	tests := map[string]struct {
		apiVersionsMaxVersion int
		expected              int16
	}{
		"default":                       {apiVersionsMaxVersion: DefaultAPIVersionsMaxVersion, expected: DefaultAPIVersionsMaxVersion},
		"lower":                         {apiVersionsMaxVersion: 3, expected: 3},
		"0 removes the cap":             {apiVersionsMaxVersion: 0, expected: int16(supportedAPIVersionsMaxVersion())},
		"higher than franz-go supports": {apiVersionsMaxVersion: supportedAPIVersionsMaxVersion() + 1, expected: int16(supportedAPIVersionsMaxVersion())},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			actual := kafkaMaxVersions(tc.apiVersionsMaxVersion)

			apiVersions, ok := actual.LookupMaxKeyVersion(kmsg.ApiVersions.Int16())
			require.True(t, ok)
			assert.Equal(t, tc.expected, apiVersions)

			expected := kversion.V3_9_0()
			expected.SetMaxKeyVersion(kmsg.ApiVersions.Int16(), tc.expected)
			assert.True(t, expected.Equal(actual))
		})
	}
}

// TestKafkaClients_APIVersionsMaxVersion checks that the reader and writer clients send
// every ApiVersions request at the configured version.
func TestKafkaClients_APIVersionsMaxVersion(t *testing.T) {
	const topic = "test"

	newClients := map[string]func(cfg KafkaConfig) (*kgo.Client, error){
		"reader": func(cfg KafkaConfig) (*kgo.Client, error) {
			return NewKafkaReaderClient(cfg, nil, log.NewNopLogger())
		},
		"writer": func(cfg KafkaConfig) (*kgo.Client, error) {
			return NewKafkaWriterClient(cfg, 1, log.NewNopLogger(), prometheus.NewPedanticRegistry())
		},
	}

	tests := map[string]struct {
		apiVersionsMaxVersion int
		expected              int16
	}{
		// A lower version proves the setting reaches the client, because franz-go v1.21 sends v4 anyway.
		"default":           {apiVersionsMaxVersion: DefaultAPIVersionsMaxVersion, expected: DefaultAPIVersionsMaxVersion},
		"lower":             {apiVersionsMaxVersion: 3, expected: 3},
		"0 removes the cap": {apiVersionsMaxVersion: 0, expected: int16(supportedAPIVersionsMaxVersion())},
	}

	for name, tc := range tests {
		for clientName, newClient := range newClients {
			t.Run(name+"/"+clientName, func(t *testing.T) {
				cluster, clusterAddr := testkafka.CreateCluster(t, 1, topic)
				seen := recordAPIVersionsRequests(cluster)

				cfg := createTestKafkaConfig(clusterAddr, topic)
				cfg.APIVersionsMaxVersion = tc.apiVersionsMaxVersion

				client, err := newClient(cfg)
				require.NoError(t, err)
				t.Cleanup(client.Close)

				require.NoError(t, client.Ping(t.Context()))

				versions := seen()
				require.NotEmpty(t, versions)
				for _, v := range versions {
					assert.Equal(t, tc.expected, v)
				}
			})
		}
	}
}

// recordAPIVersionsRequests returns a function that lists the version of every ApiVersions
// request the cluster has received.
func recordAPIVersionsRequests(cluster *kfake.Cluster) func() []int16 {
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
	return func() []int16 {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(versions)
	}
}
