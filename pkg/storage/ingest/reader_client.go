// SPDX-License-Identifier: AGPL-3.0-only

package ingest

import (
	"math"

	"github.com/go-kit/log"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kprom"
)

const kafkaBrokerMaxReadBytes = 1_000_000_000

// DefaultMaxDecompressBatchBytes keeps the franz-go < 1.22 decompress limit, which
// is also the highest value franz-go accepts. franz-go >= 1.22 defaults to 1 GiB.
const DefaultMaxDecompressBatchBytes = math.MaxInt32

// NewKafkaReaderClient returns the kgo.Client that should be used by the Reader.
// Passing kgo.ConsumeResetOffset or kgo.MaxDecompressBatchBytes in opts replaces the default.
func NewKafkaReaderClient(cfg KafkaConfig, metrics *kprom.Metrics, logger log.Logger, opts ...kgo.Opt) (*kgo.Client, error) {
	const fetchMaxBytes = 100_000_000

	// Set before opts, so callers can replace them.
	defaults := []kgo.Opt{
		// After data loss, resume at the first record stamped at or after the last one
		// consumed, as on franz-go < 1.22, instead of rewinding one minute.
		kgo.ConsumeResetOffset(kgo.RewindOffset(0)),
	}
	if cfg.MaxDecompressBatchBytes > 0 {
		defaults = append(defaults, kgo.MaxDecompressBatchBytes(min(cfg.MaxDecompressBatchBytes, DefaultMaxDecompressBatchBytes)))
	}
	opts = append(defaults, opts...)

	opts = append(opts, commonKafkaClientOptions(cfg, metrics, logger)...)
	opts = append(opts,
		// Fetch configuration is unused when using concurrent fetchers.
		kgo.FetchMinBytes(1),
		kgo.FetchMaxBytes(fetchMaxBytes),
		kgo.FetchMaxWait(cfg.FetchMaxWait),
		kgo.FetchMaxPartitionBytes(50_000_000),

		// BrokerMaxReadBytes sets the maximum response size that can be read from
		// Kafka. This is a safety measure to avoid OOMing on invalid responses.
		// franz-go recommendation is to set it 2x FetchMaxBytes.
		// With concurrent fetchers we set FetchMaxBytes and FetchMaxPartitionBytes on a per-request basis, so here we put a high enough limit that should work for those requests.
		kgo.BrokerMaxReadBytes(kafkaBrokerMaxReadBytes),
	)
	client, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, errors.Wrap(err, "creating kafka client")
	}

	return client, nil
}

func NewKafkaReaderClientMetrics(prefix, component string, reg prometheus.Registerer) *kprom.Metrics {
	return kprom.NewMetrics(prefix,
		kprom.Registerer(prometheus.WrapRegistererWith(prometheus.Labels{"component": component}, reg)),
		// Do not export the client ID, because we use it to specify options to the backend.
		kprom.FetchAndProduceDetail(kprom.Batches, kprom.Records, kprom.CompressedBytes, kprom.UncompressedBytes),
		// Drop the "node_id" label from broker-level metrics to reduce cardinality. The node ID
		// can change frequently (e.g. when brokers are restarted) and isn't useful for our alerting.
		kprom.BrokerLabels())
}
