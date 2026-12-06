// SPDX-License-Identifier: AGPL-3.0-only

package ingest

import (
	"context"
	"testing"

	"github.com/go-kit/log"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/grafana/mimir/pkg/util/testkafka"
)

func TestNewKafkaReaderClient(t *testing.T) {
	t.Run("should support SASL plain authentication", func(t *testing.T) {
		const (
			topicName     = "test"
			numPartitions = 1
			username      = "mimir"
			password      = "supersecret"
		)

		_, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName, testkafka.WithSASLPlain(username, password))

		t.Run("should fail if the provided auth is wrong", func(t *testing.T) {
			t.Parallel()

			cfg := createTestKafkaConfig(clusterAddr, topicName)
			cfg.SASL.Username = username
			require.NoError(t, cfg.SASL.Password.Set("wrong"))

			client, err := NewKafkaReaderClient(cfg, nil, log.NewNopLogger())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			require.Error(t, client.Ping(context.Background()))
		})

		t.Run("should succeed if the provided auth is good", func(t *testing.T) {
			t.Parallel()

			cfg := createTestKafkaConfig(clusterAddr, topicName)
			cfg.SASL.Username = username
			require.NoError(t, cfg.SASL.Password.Set(password))

			client, err := NewKafkaReaderClient(cfg, nil, log.NewNopLogger())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			require.NoError(t, client.Ping(context.Background()))
		})
	})

	t.Run("should support SASL SCRAM-SHA-256 authentication", func(t *testing.T) {
		const (
			topicName     = "test"
			numPartitions = 1
			username      = "mimir"
			password      = "supersecret"
		)

		_, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName, testkafka.WithSASLScramSHA256(username, password))

		t.Run("should fail if the provided auth is wrong", func(t *testing.T) {
			t.Parallel()

			cfg := createTestKafkaConfig(clusterAddr, topicName)
			cfg.SASL.Username = username
			cfg.SASL.Mechanism = SASLMechanismScramSHA256
			require.NoError(t, cfg.SASL.Password.Set("wrong"))

			client, err := NewKafkaReaderClient(cfg, nil, log.NewNopLogger())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			require.Error(t, client.Ping(context.Background()))
		})

		t.Run("should succeed if the provided auth is good", func(t *testing.T) {
			t.Parallel()

			cfg := createTestKafkaConfig(clusterAddr, topicName)
			cfg.SASL.Username = username
			cfg.SASL.Mechanism = SASLMechanismScramSHA256
			require.NoError(t, cfg.SASL.Password.Set(password))

			client, err := NewKafkaReaderClient(cfg, nil, log.NewNopLogger())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			require.NoError(t, client.Ping(context.Background()))
		})
	})

	t.Run("should support SASL SCRAM-SHA-512 authentication", func(t *testing.T) {
		const (
			topicName     = "test"
			numPartitions = 1
			username      = "mimir"
			password      = "supersecret"
		)

		_, clusterAddr := testkafka.CreateCluster(t, numPartitions, topicName, testkafka.WithSASLScramSHA512(username, password))

		t.Run("should fail if the provided auth is wrong", func(t *testing.T) {
			t.Parallel()

			cfg := createTestKafkaConfig(clusterAddr, topicName)
			cfg.SASL.Username = username
			cfg.SASL.Mechanism = SASLMechanismScramSHA512
			require.NoError(t, cfg.SASL.Password.Set("wrong"))

			client, err := NewKafkaReaderClient(cfg, nil, log.NewNopLogger())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			require.Error(t, client.Ping(context.Background()))
		})

		t.Run("should succeed if the provided auth is good", func(t *testing.T) {
			t.Parallel()

			cfg := createTestKafkaConfig(clusterAddr, topicName)
			cfg.SASL.Username = username
			cfg.SASL.Mechanism = SASLMechanismScramSHA512
			require.NoError(t, cfg.SASL.Password.Set(password))

			client, err := NewKafkaReaderClient(cfg, nil, log.NewNopLogger())
			require.NoError(t, err)
			t.Cleanup(client.Close)

			require.NoError(t, client.Ping(context.Background()))
		})
	})
}

func TestNewKafkaReaderClient_Defaults(t *testing.T) {
	const franzGoDefaultMaxDecompressBatchBytes = 1 << 30

	newClient := func(t *testing.T, maxDecompressBatchBytes int, opts ...kgo.Opt) *kgo.Client {
		cfg := createTestKafkaConfig("localhost:9092", "test")
		cfg.MaxDecompressBatchBytes = maxDecompressBatchBytes
		client, err := NewKafkaReaderClient(cfg, nil, log.NewNopLogger(), opts...)
		require.NoError(t, err)
		t.Cleanup(client.Close)
		return client
	}

	t.Run("max decompress batch bytes", func(t *testing.T) {
		tests := map[string]struct {
			value, want int
		}{
			"default":                           {value: DefaultMaxDecompressBatchBytes, want: DefaultMaxDecompressBatchBytes},
			"lower limit":                       {value: 1 << 20, want: 1 << 20},
			"zero uses the franz-go default":    {value: 0, want: franzGoDefaultMaxDecompressBatchBytes},
			"too high is capped at the default": {value: DefaultMaxDecompressBatchBytes + 1, want: DefaultMaxDecompressBatchBytes},
		}
		for name, tc := range tests {
			t.Run(name, func(t *testing.T) {
				require.Equal(t, tc.want, newClient(t, tc.value).OptValue(kgo.MaxDecompressBatchBytes))
			})
		}
	})

	t.Run("reset offset defaults to RewindOffset(0)", func(t *testing.T) {
		require.Equal(t, kgo.RewindOffset(0), newClient(t, DefaultMaxDecompressBatchBytes).OptValue(kgo.ConsumeResetOffset))
	})

	t.Run("callers can replace the defaults", func(t *testing.T) {
		client := newClient(t, DefaultMaxDecompressBatchBytes,
			kgo.ConsumeResetOffset(kgo.NewOffset().AtEnd()),
			kgo.MaxDecompressBatchBytes(1<<20),
		)
		require.Equal(t, kgo.NewOffset().AtEnd(), client.OptValue(kgo.ConsumeResetOffset))
		require.Equal(t, 1<<20, client.OptValue(kgo.MaxDecompressBatchBytes))
	})
}
