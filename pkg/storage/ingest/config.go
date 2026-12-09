// SPDX-License-Identifier: AGPL-3.0-only

package ingest

import (
	"context"
	"crypto/tls"
	"errors"
	"flag"
	"fmt"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/grafana/dskit/backoff"
	dskittls "github.com/grafana/dskit/crypto/tls"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/warpstream-go/pkg/wgo"

	"github.com/grafana/mimir/pkg/compartments"
	"github.com/grafana/mimir/pkg/util"
)

const (
	consumeFromLastOffset = "last-offset"
	consumeFromStart      = "start"
	consumeFromEnd        = "end"
	consumeFromTimestamp  = "timestamp"

	kafkaCompressionDefault = ""
	kafkaCompressionNone    = "none"
	kafkaCompressionGzip    = "gzip"
	kafkaCompressionSnappy  = "snappy"
	kafkaCompressionLz4     = "lz4"
	kafkaCompressionZstd    = "zstd"
)

// KafkaBackend identifies the producer implementation used by the ingest writer.
const (
	KafkaBackendKafka      = "kafka"
	KafkaBackendWarpstream = "warpstream"
)

const (
	// DefaultKafkaRequestTimeoutOverhead is the default overhead applied by the writer on top of
	// every Kafka write timeout. It accounts for the extra time a request sits in the client's
	// buffer before being sent on the wire, plus the time to send it over the network and have
	// Kafka start processing it.
	DefaultKafkaRequestTimeoutOverhead = 2 * time.Second

	// MinKafkaRequestTimeoutOverhead is the minimum allowed request timeout overhead. It matches
	// the lower bound the franz-go client enforces on its request timeout overhead.
	MinKafkaRequestTimeoutOverhead = 100 * time.Millisecond
)

var kafkaBackendOptions = []string{KafkaBackendKafka, KafkaBackendWarpstream}

var (
	ErrInvalidKafkaBackend = fmt.Errorf("the configured kafka backend is invalid, must be one of: %s", util.JoinStrings(kafkaBackendOptions, ", "))

	ErrMissingKafkaAddress               = errors.New("the Kafka address has not been configured")
	ErrMissingKafkaTopic                 = errors.New("the Kafka topic has not been configured")
	ErrInvalidConsumePosition            = errors.New("the configured consume position is invalid")
	ErrInvalidProducerMaxRecordSizeBytes = fmt.Errorf("the configured producer max record size bytes must be a value between %d and %d", minProducerRecordDataBytesLimit, maxProducerRecordDataBytesLimit)
	ErrInvalidProducerSizeLimits         = fmt.Errorf("the Kafka producer size limits must reserve at least 16384 bytes between record data, record batch and produce request limits; the batch limit must not exceed %d bytes to leave room for fetch response framing; the request limit must not exceed 1073741824 bytes", kafkaBrokerMaxReadBytes-producerSizeOverheadBytes)
	ErrUnsupportedWarpstreamRequestSize  = errors.New("producer-max-request-size-bytes cannot be customized with the warpstream backend")
	ErrInconsistentConsumerLagAtStartup  = fmt.Errorf("the target and max consumer lag at startup must be either both set to 0 or to a value greater than 0")
	ErrInvalidMaxConsumerLagAtStartup    = fmt.Errorf("the configured max consumer lag at startup must greater or equal than the configured target consumer lag")
	ErrInconsistentSASLCredentials       = fmt.Errorf("the SASL username and password must be both configured to enable SASL authentication")
	ErrSASLOauthbearerBadConfig          = fmt.Errorf("exactly one of OAuth token, file path, or HTTP socket path must be configured to enable SASL OAUTHBEARER authentication")
	ErrSASLMSKIAMBadConfig               = fmt.Errorf("exactly one of static credentials, file path, or HTTP socket path must be configured to enable SASL AWS_MSK_IAM authentication")
	ErrInvalidSASLMechanism              = fmt.Errorf("the configured SASL mechanism is invalid, must be one of: %s", util.JoinStrings(saslMechanismOptions, ", "))

	ErrInvalidIngestionConcurrencyMax    = errors.New("ingest-storage.kafka.ingestion-concurrency-max must either be set to 0 or to a value greater than 0")
	ErrInvalidIngestionConcurrencyParams = errors.New("ingest-storage.kafka.ingestion-concurrency-queue-capacity, ingest-storage.kafka.ingestion-concurrency-estimated-bytes-per-sample, ingest-storage.kafka.ingestion-concurrency-batch-size and ingest-storage.kafka.ingestion-concurrency-target-flushes-per-shard must be greater than 0")
	ErrInvalidAutoCreateTopicParams      = errors.New("ingest-storage.kafka.auto-create-topic-default-partitions must be -1 or greater than 0 when ingest-storage.kafka.auto-create-topic-default-partitions=true")
	ErrInvalidFetchMaxWait               = errors.New("the Kafka fetch max wait must be between 5s and 30s")
	ErrInvalidRecordVersion              = errors.New("invalid record format version")
	ErrInvalidWriteLogsFsyncConcurrency  = errors.New("the configured number of tenants to fsync concurrently before Kafka offsets are committed must be at least 1")
	ErrInvalidWriteTimeoutOverhead       = fmt.Errorf("ingest-storage.kafka.write-timeout-overhead must be at least %s", MinKafkaRequestTimeoutOverhead)
	ErrInvalidWarpstreamWriteTimeout     = fmt.Errorf("ingest-storage.kafka.write-timeout must be greater than or equal to twice ingest-storage.kafka.write-timeout-overhead when ingest-storage.kafka.backend=%s", KafkaBackendWarpstream)

	ErrInvalidAPIVersionsMaxVersion   = fmt.Errorf("ingest-storage.kafka.api-versions-max-version must be between 0 and %d (0 removes the cap)", supportedAPIVersionsMaxVersion())
	ErrInvalidMaxDecompressBatchBytes = fmt.Errorf("ingest-storage.kafka.max-decompress-batch-bytes must be between 0 and %d (0 uses the Kafka client default of 1 GiB)", DefaultMaxDecompressBatchBytes)

	ErrInvalidProducerCompression = fmt.Errorf("the configured Kafka producer compression codec is invalid, must be one of: %s", strings.Join(kafkaProducerCompressionConfigurableOptions, ", "))

	consumeFromPositionOptions = []string{consumeFromLastOffset, consumeFromStart, consumeFromEnd, consumeFromTimestamp}

	kafkaProducerCompressionConfigurableOptions = []string{
		kafkaCompressionNone,
		kafkaCompressionGzip,
		kafkaCompressionSnappy,
		kafkaCompressionLz4,
		kafkaCompressionZstd,
	}

	kafkaProducerCompressionAllOptions = append(
		[]string{kafkaCompressionDefault},
		kafkaProducerCompressionConfigurableOptions...,
	)

	defaultFetchBackoffConfig = backoff.Config{
		MinBackoff: 250 * time.Millisecond,
		MaxBackoff: 2 * time.Second,
		MaxRetries: 0, // Retry forever. Do NOT change!
	}
)

type Config struct {
	Enabled            bool                     `yaml:"enabled"`
	KafkaConfig        KafkaConfig              `yaml:"kafka"`
	Migration          MigrationConfig          `yaml:"migration"`
	OrderedConsumption OrderedConsumptionConfig `yaml:"ordered_consumption"`

	WriteLogsFsyncBeforeKafkaCommitConcurrency int `yaml:"write_logs_fsync_before_kafka_commit_concurrency" category:"advanced"`
}

func (cfg *Config) RegisterFlags(f *flag.FlagSet) {
	f.BoolVar(&cfg.Enabled, "ingest-storage.enabled", false, "True to enable the ingestion via object storage.")
	f.IntVar(&cfg.WriteLogsFsyncBeforeKafkaCommitConcurrency, "ingest-storage.write-logs-fsync-before-kafka-commit-concurrency", 4, "Number of tenants to concurrently fsync WAL and WBL before Kafka offsets are committed, must be at least 1.")

	cfg.KafkaConfig.RegisterFlagsWithPrefix("ingest-storage.kafka.", f)
	cfg.KafkaConfig.Overrides.RegisterFlagsWithPrefix("ingest-storage.kafka.overrides.", f)
	cfg.Migration.RegisterFlagsWithPrefix("ingest-storage.migration.", f)
	cfg.OrderedConsumption.RegisterFlagsWithPrefix("ingest-storage.ordered-consumption.", f)
}

// Validate the config.
func (cfg *Config) Validate() error {
	// Skip validation if disabled.
	if !cfg.Enabled {
		return nil
	}

	if cfg.WriteLogsFsyncBeforeKafkaCommitConcurrency < 1 {
		return fmt.Errorf("%w, is %d", ErrInvalidWriteLogsFsyncConcurrency, cfg.WriteLogsFsyncBeforeKafkaCommitConcurrency)
	}

	if err := cfg.KafkaConfig.Validate(); err != nil {
		return err
	}

	if err := cfg.OrderedConsumption.Validate(); err != nil {
		return err
	}

	return nil
}

// KafkaConfig holds the generic config for the Kafka backend.
type KafkaConfig struct {
	// Backend selects the producer implementation. See KafkaBackend* constants.
	Backend string `yaml:"backend" category:"experimental"`

	// Address is a list of seed brokers. The config name is singular for backward compatibility.
	Address              flagext.StringSliceCSV `yaml:"address"`
	Topic                string                 `yaml:"topic"`
	ClientID             string                 `yaml:"client_id"`
	ClientRack           string                 `yaml:"client_rack"`
	DialTimeout          time.Duration          `yaml:"dial_timeout"`
	WriteTimeout         time.Duration          `yaml:"write_timeout"`
	WriteTimeoutOverhead time.Duration          `yaml:"write_timeout_overhead" category:"experimental"`

	APIVersionsMaxVersion   int `yaml:"api_versions_max_version" category:"experimental"`
	MaxDecompressBatchBytes int `yaml:"max_decompress_batch_bytes" category:"experimental"`

	// Warpstream-only settings, ignored when Backend != KafkaBackendWarpstream.
	WarpstreamHealthCheckSlowMultiplier    float64 `yaml:"warpstream_health_check_slow_multiplier" category:"experimental"`
	WarpstreamHealthCheckMaxSlowFraction   float64 `yaml:"warpstream_health_check_max_slow_fraction" category:"experimental"`
	WarpstreamHealthCheckFaultyThreshold   float64 `yaml:"warpstream_health_check_faulty_threshold" category:"experimental"`
	WarpstreamHealthCheckMaxFaultyFraction float64 `yaml:"warpstream_health_check_max_faulty_fraction" category:"experimental"`

	WarpstreamHedgeMinDelay  time.Duration `yaml:"warpstream_hedge_min_delay" category:"experimental"`
	WarpstreamHedgeMaxAgents int           `yaml:"warpstream_hedge_max_agents" category:"experimental"`

	WarpstreamDemoterProbeInterval time.Duration `yaml:"warpstream_demoter_probe_interval" category:"experimental"`

	SASL       KafkaAuthConfig `yaml:",inline"`
	TLSEnabled bool            `yaml:"tls_enabled"`
	TLS        TLSClientConfig `yaml:",inline"`

	Overrides KafkaCompartmentOverridesConfig `yaml:"overrides" category:"experimental" doc:"hidden"`

	ConsumerGroup                         string        `yaml:"consumer_group"`
	ConsumerGroupOffsetCommitInterval     time.Duration `yaml:"consumer_group_offset_commit_interval"`
	ConsumerGroupOffsetCommitFileEnforced bool          `yaml:"consumer_group_offset_commit_file_enforced" category:"experimental"`

	LastProducedOffsetPollInterval time.Duration `yaml:"last_produced_offset_poll_interval"`
	LastProducedOffsetRetryTimeout time.Duration `yaml:"last_produced_offset_retry_timeout"`

	ConsumeFromPositionAtStartup  string        `yaml:"consume_from_position_at_startup"`
	ConsumeFromTimestampAtStartup int64         `yaml:"consume_from_timestamp_at_startup"`
	TargetConsumerLagAtStartup    time.Duration `yaml:"target_consumer_lag_at_startup"`
	MaxConsumerLagAtStartup       time.Duration `yaml:"max_consumer_lag_at_startup"`

	// MaxReplayPeriod is used when file-based offset enforcement is enabled but no offset file exists. It specifies
	//how far back to replay data; typically set to the TSDB retention period.
	MaxReplayPeriod time.Duration `yaml:"-"`

	AutoCreateTopicEnabled           bool `yaml:"auto_create_topic_enabled"`
	AutoCreateTopicDefaultPartitions int  `yaml:"auto_create_topic_default_partitions"`

	ProducerMaxRecordSizeBytes  int    `yaml:"producer_max_record_size_bytes"`
	ProducerMaxBatchSizeBytes   int    `yaml:"producer_max_batch_size_bytes" category:"advanced"`
	ProducerMaxRequestSizeBytes int    `yaml:"producer_max_request_size_bytes" category:"advanced"`
	ProducerMaxBufferedBytes    int64  `yaml:"producer_max_buffered_bytes"`
	ProducerCompression         string `yaml:"producer_compression"`

	WaitStrongReadConsistencyTimeout time.Duration `yaml:"wait_strong_read_consistency_timeout"`

	ProducerRecordVersion int `yaml:"producer_record_version"`

	// Used when logging unsampled client errors. Set from ingester's ErrorSampleRate.
	FallbackClientErrorSampleRate int64 `yaml:"-"`

	FetchMaxWait                      time.Duration `yaml:"fetch_max_wait"`
	FetchConcurrencyMax               int           `yaml:"fetch_concurrency_max"`
	UseCompressedBytesAsFetchMaxBytes bool          `yaml:"use_compressed_bytes_as_fetch_max_bytes"`
	MaxBufferedBytes                  int           `yaml:"max_buffered_bytes"`

	IngestionConcurrencyMax       int `yaml:"ingestion_concurrency_max"`
	IngestionConcurrencyBatchSize int `yaml:"ingestion_concurrency_batch_size"`

	// IngestionConcurrencyQueueCapacity controls how many batches can be enqueued for flushing series to the TSDB HEAD.
	// We don't want to push any batches in parallel and instead want to prepare the next ones while the current one finishes, hence a small buffer.
	// For example, if we flush 1 batch/sec, then batching 2 batches/sec doesn't make us faster.
	// If there's high variability in the time to flush or in the time to batch, then this buffer might need to be increased.
	IngestionConcurrencyQueueCapacity int `yaml:"ingestion_concurrency_queue_capacity"`

	// IngestionConcurrencyTargetFlushesPerShard is the number of flushes we want to target per shard.
	// There is some overhead in the parallelization. With fewer flushes, the overhead of splitting up the work is higher than the benefit of parallelization.
	// The default was devised experimentally to keep the memory and CPU usage low during ongoing consumption, while keeping replay speed high during cold replay.
	IngestionConcurrencyTargetFlushesPerShard int `yaml:"ingestion_concurrency_target_flushes_per_shard"`

	// IngestionConcurrencyEstimatedBytesPerSample is the estimated number of bytes per sample.
	// Our data indicates that the average sample size is somewhere between ~100 and ~200 bytes. We'll use 200 bytes as a conservative estimate.
	IngestionConcurrencyEstimatedBytesPerSample int `yaml:"ingestion_concurrency_estimated_bytes_per_sample"`

	// The fetch backoff config to use in the concurrent fetchers (when enabled). This setting
	// is just used to change the default backoff in tests.
	concurrentFetchersFetchBackoffConfig backoff.Config `yaml:"-"`

	// DisableLinger disables producer linger. This setting is just used in tests.
	DisableLinger bool `yaml:"-"`

	// MaxInflightProduceRequests is the max number of in-flight Produce requests per broker.
	// This setting is just used in tests. 0 uses the default.
	MaxInflightProduceRequests int `yaml:"-"`

	// Dialer replaces the default TCP dialer with a custom dialer function.
	// Used in tests with kfake.VirtualNetwork for testing/synctest support.
	Dialer func(ctx context.Context, network, address string) (net.Conn, error) `yaml:"-"`
}

func (cfg *KafkaConfig) RegisterFlags(f *flag.FlagSet) {
	cfg.RegisterFlagsWithPrefix("", f)
}

func (cfg *KafkaConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	cfg.concurrentFetchersFetchBackoffConfig = defaultFetchBackoffConfig

	f.StringVar(&cfg.Backend, prefix+"backend", KafkaBackendKafka, fmt.Sprintf("The Kafka backend implementation. Supported values: %s.", util.JoinStrings(kafkaBackendOptions, ", ")))
	f.Var(&cfg.Address, prefix+"address", "The Kafka seed broker address, or a comma-separated list of seed broker addresses.")

	f.Float64Var(&cfg.WarpstreamHealthCheckSlowMultiplier, prefix+"warpstream-health-check-slow-multiplier", wgo.DefaultHealthCheckSlowMultiplier, "Mark an agent as slow when its window-average latency exceeds this multiple of the cluster baseline. Only applies when -"+prefix+"backend=warpstream.")
	f.Float64Var(&cfg.WarpstreamHealthCheckMaxSlowFraction, prefix+"warpstream-health-check-max-slow-fraction", wgo.DefaultHealthCheckMaxSlowFraction, "Suppress slow-based hedging when more than this fraction of agents are slow (cluster-wide issue). Only applies when -"+prefix+"backend=warpstream.")
	f.Float64Var(&cfg.WarpstreamHealthCheckFaultyThreshold, prefix+"warpstream-health-check-faulty-threshold", wgo.DefaultHealthCheckFaultyThreshold, "Mark an agent as faulty when its observed error rate exceeds this fraction. Only applies when -"+prefix+"backend=warpstream.")
	f.Float64Var(&cfg.WarpstreamHealthCheckMaxFaultyFraction, prefix+"warpstream-health-check-max-faulty-fraction", wgo.DefaultHealthCheckMaxFaultyFraction, "Suppress faulty-based hedging and demotion when more than this fraction of agents are faulty (cluster-wide issue). Only applies when -"+prefix+"backend=warpstream.")
	f.DurationVar(&cfg.WarpstreamHedgeMinDelay, prefix+"warpstream-hedge-min-delay", wgo.DefaultHedgerMinHedgeDelay, "Floor on the dynamically-computed hedge delay. Only applies when -"+prefix+"backend=warpstream.")
	f.IntVar(&cfg.WarpstreamHedgeMaxAgents, prefix+"warpstream-hedge-max-agents", wgo.DefaultHedgerMaxHedgeAgents, "Cap on how many per-partition candidates the hedge fanout considers when picking a fallback (excluding the primary and any agent already tried). Only applies when -"+prefix+"backend=warpstream.")
	f.DurationVar(&cfg.WarpstreamDemoterProbeInterval, prefix+"warpstream-demoter-probe-interval", wgo.DefaultDemoterProbeInterval, "Minimum wall-clock gap between probes to a demoted agent. Only applies when -"+prefix+"backend=warpstream.")

	f.StringVar(&cfg.Topic, prefix+"topic", "", "The Kafka topic name.")
	f.StringVar(&cfg.ClientID, prefix+"client-id", "", "The Kafka client ID.")
	// The client rack is only supported with the kafka backend because WarpStream does not support rack-aware clients.
	// The rack is also ignored by the consumers that fetch concurrently, because the concurrent fetchers build their own
	// Fetch requests and always read from the partition leader. See SingleClusterPartitionReader. This config is reused by
	// components that never build ConcurrentFetchers and read through the client directly, and for those the rack applies
	// regardless of the concurrency setting, so the flag description is scoped to the consumers that fetch concurrently.
	f.StringVar(&cfg.ClientRack, prefix+"client-rack", "", "The rack identifier for this Kafka client. Corresponds to the Kafka client.rack setting. Only supported when "+prefix+"backend=kafka. Consumers that fetch concurrently ignore it while "+prefix+"fetch-concurrency-max is greater than 0, because concurrent fetching always reads from the partition leader.")
	f.IntVar(&cfg.APIVersionsMaxVersion, prefix+"api-versions-max-version", DefaultAPIVersionsMaxVersion, "The highest ApiVersions request version the Kafka client sends, up to the highest version the client supports. The default of 4 keeps the client compatible with Kafka-compatible backends that close the connection on ApiVersions v5, such as WarpStream. 0 removes the cap, so the client sends the highest version it supports. All other requests stay capped at Kafka 3.9.")
	f.IntVar(&cfg.MaxDecompressBatchBytes, prefix+"max-decompress-batch-bytes", DefaultMaxDecompressBatchBytes, "The largest size, in bytes, that one fetched Kafka record batch may decompress to. A bigger batch stops the client from reading its partition. The default of 2147483647 (2 GiB minus 1 byte) is the highest value allowed. 0 uses the Kafka client default of 1073741824 (1 GiB). Consumers that fetch concurrently use their own limit while "+prefix+"fetch-concurrency-max is greater than 0.")
	f.DurationVar(&cfg.DialTimeout, prefix+"dial-timeout", 2*time.Second, "The maximum time allowed to establish the TCP connection to a Kafka broker, including the TLS handshake when TLS is enabled. It does not include the subsequent SASL authentication handshake.")
	f.DurationVar(&cfg.WriteTimeout, prefix+"write-timeout", 10*time.Second, "How long to wait for an incoming write request to be successfully committed to the Kafka backend.")
	f.DurationVar(&cfg.WriteTimeoutOverhead, prefix+"write-timeout-overhead", DefaultKafkaRequestTimeoutOverhead, "Additional time added on top of the write timeout, accounting for a write request sitting in the client buffer and travelling over the network before the Kafka backend starts processing it. Lower values fail slow writes faster, at the cost of less tolerance to network and buffer latency.")

	f.StringVar(&cfg.ConsumerGroup, prefix+"consumer-group", "", "The consumer group used by the consumer to track the last consumed offset. The consumer group must be different for each ingester. If the configured consumer group contains the '<partition>' placeholder, it is replaced with the actual partition ID owned by the ingester. When empty (recommended), Mimir uses the ingester instance ID to guarantee uniqueness.")
	f.DurationVar(&cfg.ConsumerGroupOffsetCommitInterval, prefix+"consumer-group-offset-commit-interval", time.Second, "How frequently a consumer should commit the consumed offset to Kafka. The last committed offset is used at startup to continue the consumption from where it was left.")
	f.BoolVar(&cfg.ConsumerGroupOffsetCommitFileEnforced, prefix+"consumer-group-offset-commit-file-enforced", false, "When true, the file-based offset stored in the TSDB directory is enforced at startup, taking precedence over Kafka consumer group offset. When false, offsets are still written to the file (in the TSDB directory) but the Kafka consumer group offset is used at startup.")

	f.DurationVar(&cfg.LastProducedOffsetPollInterval, prefix+"last-produced-offset-poll-interval", time.Second, "How frequently to poll the last produced offset, used to enforce strong read consistency.")
	f.DurationVar(&cfg.LastProducedOffsetRetryTimeout, prefix+"last-produced-offset-retry-timeout", 10*time.Second, "How long to retry a failed request to get the last produced offset.")

	f.StringVar(&cfg.ConsumeFromPositionAtStartup, prefix+"consume-from-position-at-startup", consumeFromLastOffset, fmt.Sprintf("From which position to start consuming the partition at startup. Supported options: %s.", strings.Join(consumeFromPositionOptions, ", ")))
	f.Int64Var(&cfg.ConsumeFromTimestampAtStartup, prefix+"consume-from-timestamp-at-startup", 0, fmt.Sprintf("Milliseconds timestamp after which the consumption of the partition starts at startup. Only applies when consume-from-position-at-startup is %s", consumeFromTimestamp))

	targetConsumerLagAtStartupFlag := prefix + "target-consumer-lag-at-startup"
	maxConsumerLagAtStartupFlag := prefix + "max-consumer-lag-at-startup"
	howToDisableConsumerLagAtStartup := fmt.Sprintf("Set both -%s and -%s to 0 to disable waiting for maximum consumer lag being honored at startup.", targetConsumerLagAtStartupFlag, maxConsumerLagAtStartupFlag)
	f.DurationVar(&cfg.TargetConsumerLagAtStartup, targetConsumerLagAtStartupFlag, 2*time.Second, "The best-effort maximum lag a consumer tries to achieve at startup. "+howToDisableConsumerLagAtStartup)
	f.DurationVar(&cfg.MaxConsumerLagAtStartup, maxConsumerLagAtStartupFlag, 15*time.Second, "The guaranteed maximum lag before a consumer is considered to have caught up reading from a partition at startup, becomes ACTIVE in the hash ring and passes the readiness check. "+howToDisableConsumerLagAtStartup)

	f.BoolVar(&cfg.AutoCreateTopicEnabled, prefix+"auto-create-topic-enabled", true, "Enable auto-creation of Kafka topic on startup if it doesn't exist. If creating the topic fails and the topic doesn't already exist, Mimir fails to start.")
	f.IntVar(&cfg.AutoCreateTopicDefaultPartitions, prefix+"auto-create-topic-default-partitions", -1, "When auto-creation of Kafka topic is enabled and this value is positive, Mimir creates the topic with this number of partitions. When the value is -1 the Kafka broker uses the default number of partitions (num.partitions configuration).")

	f.IntVar(&cfg.ProducerMaxRecordSizeBytes, prefix+"producer-max-record-size-bytes", maxProducerRecordDataBytesLimit, "The target maximum size of Kafka record data generated by the producer. Larger write requests are split between timeseries and metadata items. An individual item cannot be split and may exceed this target. Reserve at least 16384 bytes below producer-max-batch-size-bytes for Kafka framing.")
	f.IntVar(&cfg.ProducerMaxBatchSizeBytes, prefix+"producer-max-batch-size-bytes", producerBatchMaxBytes, "The maximum uncompressed size of a Kafka record batch for one topic-partition. Reserve at least 16384 bytes below producer-max-request-size-bytes for Kafka request framing.")
	f.IntVar(&cfg.ProducerMaxRequestSizeBytes, prefix+"producer-max-request-size-bytes", defaultProducerMaxRequestSizeBytes, "The maximum size of a Kafka Produce request, including batches for multiple partitions. Configure this below the broker's request size limit. Only supported with the kafka backend; leave the default with warpstream.")
	f.Int64Var(&cfg.ProducerMaxBufferedBytes, prefix+"producer-max-buffered-bytes", 1024*1024*1024, "The maximum size of (uncompressed) buffered and unacknowledged produced records sent to Kafka. The produce request fails once this limit is reached. This limit is per Kafka client. 0 to disable the limit.")
	f.StringVar(&cfg.ProducerCompression, prefix+"producer-compression", kafkaCompressionDefault, fmt.Sprintf("The compression codec used by the Kafka producer when writing records to the Kafka backend. Supported values: %s. When unset, the franz-go default (snappy with no-compression fallback) is used. Set to %q to disable compression entirely; this is required when targeting Azure Event Hub via its Kafka-compatible endpoint, which does not support compressed produce requests.", strings.Join(kafkaProducerCompressionConfigurableOptions, ", "), kafkaCompressionNone))

	f.DurationVar(&cfg.WaitStrongReadConsistencyTimeout, prefix+"wait-strong-read-consistency-timeout", 20*time.Second, "The maximum allowed for a read requests processed by an ingester to wait until strong read consistency is enforced. 0 to disable the timeout.")

	f.IntVar(&cfg.ProducerRecordVersion, prefix+"producer-record-version", 2, "The record version that this producer sends.")

	f.DurationVar(&cfg.FetchMaxWait, prefix+"fetch-max-wait", 5*time.Second, "The maximum amount of time a Kafka broker waits for some records before a Fetch response is returned.")
	f.IntVar(&cfg.FetchConcurrencyMax, prefix+"fetch-concurrency-max", 12, "The maximum number of concurrent fetch requests that the ingester makes when reading data from Kafka during startup. Concurrent fetch requests are issued only when there is sufficient backlog of records to consume. Set to 0 to disable.")
	f.BoolVar(&cfg.UseCompressedBytesAsFetchMaxBytes, prefix+"use-compressed-bytes-as-fetch-max-bytes", true, "When enabled, the fetch request MaxBytes field is computed using the compressed size of previous records. When disabled, MaxBytes is computed using uncompressed bytes. Different Kafka implementations interpret MaxBytes differently.")
	f.IntVar(&cfg.MaxBufferedBytes, prefix+"max-buffered-bytes", 1_000_000_000, "The maximum number of buffered records ready to be processed. This limit applies to the sum of all inflight requests. Set to 0 to disable the limit.")

	f.IntVar(&cfg.IngestionConcurrencyMax, prefix+"ingestion-concurrency-max", 8, "The maximum number of concurrent ingestion streams to the TSDB head. Every tenant has their own set of streams. 0 to disable.")
	f.IntVar(&cfg.IngestionConcurrencyBatchSize, prefix+"ingestion-concurrency-batch-size", 150, "The number of timeseries to batch together before ingesting to the TSDB head. Only use this setting when -ingest-storage.kafka.ingestion-concurrency-max is greater than 0.")
	f.IntVar(&cfg.IngestionConcurrencyQueueCapacity, prefix+"ingestion-concurrency-queue-capacity", 3, "The number of batches to prepare and queue to ingest to the TSDB head. Only use this setting when -ingest-storage.kafka.ingestion-concurrency-max is greater than 0.")
	f.IntVar(&cfg.IngestionConcurrencyTargetFlushesPerShard, prefix+"ingestion-concurrency-target-flushes-per-shard", 40, "The expected number of times to ingest timeseries to the TSDB head after batching. With fewer flushes, the overhead of splitting up the work is higher than the benefit of parallelization. Only use this setting when -ingest-storage.kafka.ingestion-concurrency-max is greater than 0.")
	f.IntVar(&cfg.IngestionConcurrencyEstimatedBytesPerSample, prefix+"ingestion-concurrency-estimated-bytes-per-sample", 200, "The estimated number of bytes a sample has at time of ingestion. This value is used to estimate the timeseries without decompressing them. Only use this setting when -ingest-storage.kafka.ingestion-concurrency-max is greater than 0.")

	cfg.SASL.RegisterFlagsWithPrefix(prefix+"sasl-", f)
	f.BoolVar(&cfg.TLSEnabled, prefix+"tls-enabled", false, "Enable TLS for the Kafka client connection.")
	cfg.TLS.RegisterFlagsWithPrefix(prefix, f)
}

func (cfg *KafkaConfig) Validate() error {
	if !slices.Contains(kafkaBackendOptions, cfg.Backend) {
		return ErrInvalidKafkaBackend
	}
	if cfg.Address.String() == "" {
		return ErrMissingKafkaAddress
	}
	if cfg.Topic == "" {
		return ErrMissingKafkaTopic
	}
	if cfg.APIVersionsMaxVersion < 0 || cfg.APIVersionsMaxVersion > supportedAPIVersionsMaxVersion() {
		return ErrInvalidAPIVersionsMaxVersion
	}
	if cfg.MaxDecompressBatchBytes < 0 || cfg.MaxDecompressBatchBytes > DefaultMaxDecompressBatchBytes {
		return ErrInvalidMaxDecompressBatchBytes
	}
	if !slices.Contains(consumeFromPositionOptions, cfg.ConsumeFromPositionAtStartup) {
		return ErrInvalidConsumePosition
	}
	if cfg.ConsumeFromPositionAtStartup == consumeFromTimestamp {
		// We only do a simple soundness check for the value be a millisecond precision timestamp.
		// This allows any timestamps after 2000-01-01, which is the initial time in a goroutine bubble (ref https://pkg.go.dev/testing/synctest#hdr-Time).
		if cfg.ConsumeFromTimestampAtStartup < 9e11 {
			return fmt.Errorf("%w: configured timestamp must be a millisecond timestamp", ErrInvalidConsumePosition)
		}
	} else {
		if cfg.ConsumeFromTimestampAtStartup > 0 {
			return fmt.Errorf("%w: configured consume position must be set to %q", ErrInvalidConsumePosition, consumeFromTimestamp)
		}
	}
	if cfg.ProducerMaxRecordSizeBytes < minProducerRecordDataBytesLimit || cfg.ProducerMaxRecordSizeBytes > maxProducerRecordDataBytesLimit {
		return ErrInvalidProducerMaxRecordSizeBytes
	}
	// Leave room for fetch response framing so a batch accepted by the producer can be read back.
	if cfg.ProducerMaxBatchSizeBytes > kafkaBrokerMaxReadBytes-producerSizeOverheadBytes ||
		cfg.ProducerMaxBatchSizeBytes < cfg.ProducerMaxRecordSizeBytes+producerSizeOverheadBytes ||
		cfg.ProducerMaxRequestSizeBytes < cfg.ProducerMaxBatchSizeBytes+producerSizeOverheadBytes ||
		cfg.ProducerMaxRequestSizeBytes > 1<<30 {
		return ErrInvalidProducerSizeLimits
	}
	if cfg.Backend == KafkaBackendWarpstream && cfg.ProducerMaxRequestSizeBytes != defaultProducerMaxRequestSizeBytes {
		return ErrUnsupportedWarpstreamRequestSize
	}
	if !slices.Contains(kafkaProducerCompressionAllOptions, cfg.ProducerCompression) {
		return ErrInvalidProducerCompression
	}
	if (cfg.TargetConsumerLagAtStartup != 0) != (cfg.MaxConsumerLagAtStartup != 0) {
		return ErrInconsistentConsumerLagAtStartup
	}
	if cfg.MaxConsumerLagAtStartup < cfg.TargetConsumerLagAtStartup {
		return ErrInvalidMaxConsumerLagAtStartup
	}

	if err := ValidateRecordVersion(cfg.ProducerRecordVersion); err != nil {
		return fmt.Errorf("%w: %w", ErrInvalidRecordVersion, err)
	}

	if cfg.FetchMaxWait < 5*time.Second || cfg.FetchMaxWait > 30*time.Second {
		return ErrInvalidFetchMaxWait
	}

	if cfg.FetchConcurrencyMax < 0 {
		return fmt.Errorf("ingest-storage.kafka.fetch-concurrency-max must be greater than or equal to 0")
	}

	if cfg.MaxBufferedBytes >= math.MaxInt32 {
		return fmt.Errorf("ingest-storage.kafka.max-buffered-bytes must be less than %d", math.MaxInt32)
	}

	if cfg.IngestionConcurrencyMax < 0 {
		return ErrInvalidIngestionConcurrencyMax
	}

	if cfg.IngestionConcurrencyMax >= 1 {
		if cfg.IngestionConcurrencyBatchSize <= 0 || cfg.IngestionConcurrencyQueueCapacity <= 0 || cfg.IngestionConcurrencyEstimatedBytesPerSample <= 0 || cfg.IngestionConcurrencyTargetFlushesPerShard <= 0 {
			return ErrInvalidIngestionConcurrencyParams
		}
	}

	if partitions := cfg.AutoCreateTopicDefaultPartitions; cfg.AutoCreateTopicEnabled && (partitions != -1 && partitions < 1) {
		return ErrInvalidAutoCreateTopicParams
	}

	if err := cfg.SASL.Validate(); err != nil {
		return err
	}
	if cfg.Overrides.WriteCompartment0SASLUsername != "" || cfg.Overrides.WriteCompartment0SASLPassword.String() != "" {
		writeCompartment0SASL := cfg.WriteCompartmentConfig(0).SASL
		if err := writeCompartment0SASL.Validate(); err != nil {
			return fmt.Errorf("invalid SASL config of write compartment 0: %w", err)
		}
	}

	if cfg.TLSEnabled {
		if _, err := cfg.TLS.GetTLSConfig(); err != nil {
			return fmt.Errorf("invalid Kafka TLS config: %w", err)
		}
	}

	// The franz-go client rejects a request timeout overhead below 100ms, and the Warpstream
	// backend requires a positive overhead. Enforce the franz-go floor for both backends so a
	// misconfiguration surfaces here instead of as a cryptic client construction error.
	if cfg.WriteTimeoutOverhead < MinKafkaRequestTimeoutOverhead {
		return fmt.Errorf("%w, is %s", ErrInvalidWriteTimeoutOverhead, cfg.WriteTimeoutOverhead)
	}

	// The Warpstream backend derives the per-attempt produce timeout as write-timeout minus the
	// request overhead, then adds the overhead back as client-side slack. That split only holds
	// when write-timeout is at least twice the overhead, so the per-attempt timeout stays positive.
	if cfg.Backend == KafkaBackendWarpstream && cfg.WriteTimeout < cfg.WriteTimeoutOverhead*2 {
		return fmt.Errorf("%w (write-timeout=%s, write-timeout-overhead=%s)", ErrInvalidWarpstreamWriteTimeout, cfg.WriteTimeout, cfg.WriteTimeoutOverhead)
	}

	// The dialer is only expected to be used in tests.
	if cfg.Dialer != nil {
		if cfg.TLSEnabled {
			return fmt.Errorf("kafka config: can't enable TSL with custom dialer")
		}
	}

	return nil
}

// ToWarpstreamClientOptions maps the Warpstream-relevant subset of KafkaConfig
// to wgo client options. The returned options start from wgo.DefaultConfig and
// override only the fields Mimir controls.
func (cfg *KafkaConfig) ToWarpstreamClientOptions() ([]wgo.Opt, error) {
	opts := []wgo.Opt{
		wgo.WithAddress(cfg.Address...),
		wgo.WithTopic(cfg.Topic),
		wgo.WithClientID(cfg.ClientID),
		wgo.WithDialTimeout(cfg.DialTimeout),
		wgo.WithWriteTimeout(cfg.WriteTimeout),
		wgo.WithSASL(kafkaAuthOptions(cfg.SASL)...),
		wgo.WithLinger(defaultProducerLinger),
		wgo.WithBatchMaxBytes(int32(cfg.ProducerMaxBatchSizeBytes)),
		wgo.WithHealthCheckSlowMultiplier(cfg.WarpstreamHealthCheckSlowMultiplier),
		wgo.WithHealthCheckMaxSlowFraction(cfg.WarpstreamHealthCheckMaxSlowFraction),
		wgo.WithHealthCheckFaultyThreshold(cfg.WarpstreamHealthCheckFaultyThreshold),
		wgo.WithHealthCheckMaxFaultyFraction(cfg.WarpstreamHealthCheckMaxFaultyFraction),
		wgo.WithHedgerMinHedgeDelay(cfg.WarpstreamHedgeMinDelay),
		wgo.WithHedgerMaxHedgeAgents(cfg.WarpstreamHedgeMaxAgents),
		wgo.WithDemoterProbeInterval(cfg.WarpstreamDemoterProbeInterval),
		wgo.WithClusterStatsTTL(time.Second),
		wgo.WithMetadataRefreshInterval(DefaultMetadataRefreshInterval),
		// WriteTimeout bounds the whole hedge cascade, so the per-attempt produce
		// timeout plus its overhead must fit within it (wgo rejects a config where
		// they don't). Validate guarantees WriteTimeout is at least twice the overhead,
		// so the per-attempt timeout stays positive.
		wgo.WithProduceRequestTimeout(cfg.WriteTimeout - cfg.WriteTimeoutOverhead),
		wgo.WithProduceRequestTimeoutOverhead(cfg.WriteTimeoutOverhead),
	}

	// The dialer is only expected to be used in tests (e.g. kfake's virtual network).
	if cfg.Dialer != nil {
		opts = append(opts, wgo.WithDialer(cfg.Dialer))
	}

	if cfg.TLSEnabled {
		tlsConfig, err := cfg.TLS.GetTLSConfig()
		if err != nil {
			return nil, fmt.Errorf("invalid Kafka TLS config: %w", err)
		}
		opts = append(opts, wgo.WithTLSConfig(tlsConfig))
	}

	return opts, nil
}

// GetConsumerGroup returns the consumer group to use for the given instanceID and partitionID.
func (cfg *KafkaConfig) GetConsumerGroup(instanceID string, partitionID int32) string {
	if cfg.ConsumerGroup == "" {
		return instanceID
	}

	return strings.ReplaceAll(cfg.ConsumerGroup, "<partition>", strconv.Itoa(int(partitionID)))
}

// WriteCompartmentConfig returns a copy of cfg targeting the given write compartment's Kafka cluster:
// the compartments.WriteCompartmentIDPlaceholder in the Kafka address and SASL username/password is
// replaced with the write compartment ID. For write compartment 0, the overrides that are set are used
// instead. The topic is left unchanged (it is templated by read compartment, not by write compartment).
func (cfg *KafkaConfig) WriteCompartmentConfig(writeCompartmentID int) KafkaConfig {
	c := *cfg

	addresses := make(flagext.StringSliceCSV, len(cfg.Address))
	for i, addr := range cfg.Address {
		addresses[i] = compartments.ReplaceWriteCompartment(addr, writeCompartmentID)
	}
	c.Address = addresses

	c.SASL.Username = compartments.ReplaceWriteCompartment(cfg.SASL.Username, writeCompartmentID)
	c.SASL.Password = flagext.SecretWithValue(compartments.ReplaceWriteCompartment(cfg.SASL.Password.String(), writeCompartmentID))

	if writeCompartmentID == 0 {
		if len(cfg.Overrides.WriteCompartment0Address) > 0 {
			c.Address = slices.Clone(cfg.Overrides.WriteCompartment0Address)
		}
		if cfg.Overrides.WriteCompartment0SASLUsername != "" {
			c.SASL.Username = cfg.Overrides.WriteCompartment0SASLUsername
		}
		if cfg.Overrides.WriteCompartment0SASLPassword.String() != "" {
			c.SASL.Password = cfg.Overrides.WriteCompartment0SASLPassword
		}
	}

	return c
}

// ReadCompartmentTopic returns the Kafka topic of the given read compartment.
func (cfg *KafkaConfig) ReadCompartmentTopic(readCompartmentID int) string {
	if readCompartmentID == 0 && cfg.Overrides.ReadCompartment0Topic != "" {
		return cfg.Overrides.ReadCompartment0Topic
	}
	return compartments.ReplaceReadCompartment(cfg.Topic, readCompartmentID)
}

// KafkaCompartmentOverridesConfig holds Kafka settings of compartment 0 that are used instead of the
// settings that are generated from the compartment ID placeholders.
type KafkaCompartmentOverridesConfig struct {
	WriteCompartment0Address      flagext.StringSliceCSV `yaml:"wc_0_address"`
	WriteCompartment0SASLUsername string                 `yaml:"wc_0_sasl_username"`
	WriteCompartment0SASLPassword flagext.Secret         `yaml:"wc_0_sasl_password"`
	ReadCompartment0Topic         string                 `yaml:"rc_0_topic"`
}

func (cfg *KafkaCompartmentOverridesConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	f.Var(&cfg.WriteCompartment0Address, prefix+"wc-0.address", "Comma-separated list of Kafka seed brokers of write compartment 0. If set, it is used instead of the address that is generated from the write compartment ID placeholder. Requires compartments to be enabled.")
	f.StringVar(&cfg.WriteCompartment0SASLUsername, prefix+"wc-0.sasl-username", "", "The SASL username of write compartment 0. If set, it is used instead of the username that is generated from the write compartment ID placeholder. Requires compartments to be enabled.")
	f.Var(&cfg.WriteCompartment0SASLPassword, prefix+"wc-0.sasl-password", "The SASL password of write compartment 0. If set, it is used instead of the password that is generated from the write compartment ID placeholder. Requires compartments to be enabled.")
	f.StringVar(&cfg.ReadCompartment0Topic, prefix+"rc-0.topic", "", "The Kafka topic of read compartment 0. If set, it is used instead of the topic that is generated from the read compartment ID placeholder. Requires compartments to be enabled.")
}

// Configured returns whether any override is set.
func (cfg *KafkaCompartmentOverridesConfig) Configured() bool {
	return len(cfg.WriteCompartment0Address) > 0 || cfg.WriteCompartment0SASLUsername != "" || cfg.WriteCompartment0SASLPassword.String() != "" || cfg.ReadCompartment0Topic != ""
}

// WriteCompartmentConfigs returns one KafkaConfig per write compartment, each targeting
// that compartment's Kafka cluster and the given read compartment's topic. Because a
// separate Kafka client is created per compartment, the per-client resource budgets are divided across the compartments so
// that fanning out keeps peak resource usage independent of the compartment count.
func WriteCompartmentConfigs(base KafkaConfig, numCompartments int, topic string) []KafkaConfig {
	fetchConcurrencyMax := divideBudget(base.FetchConcurrencyMax, numCompartments)
	maxBufferedBytes := divideBudget(base.MaxBufferedBytes, numCompartments)
	ingestionConcurrencyMax := divideBudget(base.IngestionConcurrencyMax, numCompartments)
	out := make([]KafkaConfig, numCompartments)
	for i := range out {
		c := base.WriteCompartmentConfig(i)
		c.Topic = topic
		c.FetchConcurrencyMax = fetchConcurrencyMax
		c.MaxBufferedBytes = maxBufferedBytes
		c.IngestionConcurrencyMax = ingestionConcurrencyMax
		out[i] = c
	}
	return out
}

// divideBudget splits a per-client resource budget across numCompartments clients.
// A non-positive budget (commonly 0, meaning disabled or unlimited) is left untouched. A
// positive budget is floored at 1 so it never collapses to 0.
func divideBudget(budget, numCompartments int) int {
	if budget <= 0 || numCompartments <= 1 {
		return budget
	}
	return max(1, budget/numCompartments)
}

// MigrationConfig holds the configuration used to migrate Mimir to ingest storage. This config shouldn't be
// set for any other reason.
type MigrationConfig struct {
	DistributorSendToIngestersEnabled bool          `yaml:"distributor_send_to_ingesters_enabled"`
	IgnoreIngestStorageErrors         bool          `yaml:"ignore_ingest_storage_errors"`
	IngestStorageMaxWaitTime          time.Duration `yaml:"ingest_storage_max_wait_time"`
}

func (cfg *MigrationConfig) RegisterFlags(f *flag.FlagSet) {
	cfg.RegisterFlagsWithPrefix("", f)
}

func (cfg *MigrationConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	f.BoolVar(&cfg.DistributorSendToIngestersEnabled, prefix+"distributor-send-to-ingesters-enabled", false, "When both this option and ingest storage are enabled, distributors write to both Kafka and ingesters. A write request is considered successful only when written to both backends.")
	f.BoolVar(&cfg.IgnoreIngestStorageErrors, prefix+"ignore-ingest-storage-errors", false, "When enabled, errors writing to ingest storage are logged but do not affect write success or quorum. When disabled, write requests fail if ingest storage write fails.")
	f.DurationVar(&cfg.IngestStorageMaxWaitTime, prefix+"ingest-storage-max-wait-time", 0, "The maximum time a write request that goes through the ingest storage waits before it times out. Set to `0` to disable the timeout.")
}

type SASLMechanism string

// Set implements flag.Value.
func (s *SASLMechanism) Set(v string) error {
	if !slices.Contains(saslMechanismOptions, SASLMechanism(v)) {
		return ErrInvalidSASLMechanism
	}
	*s = SASLMechanism(v)
	return nil
}

// String implements flag.Value.
func (s *SASLMechanism) String() string {
	return string(*s)
}

// FlagType implements usage.FlagTyper.
func (SASLMechanism) FlagType() string {
	return "string"
}

const (
	SASLMechanismPlain       SASLMechanism = "PLAIN"
	SASLMechanismScramSHA256 SASLMechanism = "SCRAM-SHA-256"
	SASLMechanismScramSHA512 SASLMechanism = "SCRAM-SHA-512"
	SASLMechanismOauthbearer SASLMechanism = "OAUTHBEARER"
	SASLMechanismMSKIAM      SASLMechanism = "AWS_MSK_IAM"
)

var saslMechanismOptions = []SASLMechanism{SASLMechanismPlain, SASLMechanismScramSHA256, SASLMechanismScramSHA512, SASLMechanismOauthbearer, SASLMechanismMSKIAM}

type KafkaAuthConfig struct {
	Mechanism SASLMechanism `yaml:"sasl_mechanism"`

	// For PLAIN and SCRAM-SHA-* mechanisms

	Username string         `yaml:"sasl_username"`
	Password flagext.Secret `yaml:"sasl_password"`

	Oauthbearer KafkaAuthOauthbearerConfig `yaml:",inline"`

	MSKIAM KafkaAuthMSKIAMConfig `yaml:",inline"`
}

func (cfg *KafkaAuthConfig) RegisterFlags(f *flag.FlagSet) {
	cfg.RegisterFlagsWithPrefix("", f)
}

func (cfg *KafkaAuthConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	cfg.Mechanism = "PLAIN"
	f.Var(&cfg.Mechanism, prefix+"mechanism", fmt.Sprintf("The SASL mechanism used to authenticate to Kafka. Supported values: %s. For backwards-compatibility, PLAIN with no username nor password disables SASL.", util.JoinStrings(saslMechanismOptions, ", ")))
	f.StringVar(&cfg.Username, prefix+"username", "", "The username used to authenticate to Kafka using SASL. To enable SASL, configure both the username and password.")
	f.Var(&cfg.Password, prefix+"password", "The password used to authenticate to Kafka using SASL. To enable SASL, configure both the username and password.")
	cfg.Oauthbearer.RegisterFlagsWithPrefix(prefix+"oauthbearer-", f)
	cfg.MSKIAM.RegisterFlagsWithPrefix(prefix+"msk-iam-", f)
}

func (cfg *KafkaAuthConfig) Validate() error {
	switch cfg.Mechanism {
	case SASLMechanismPlain:
		if (cfg.Username == "") != (cfg.Password.String() == "") {
			return ErrInconsistentSASLCredentials
		}

	case SASLMechanismScramSHA256, SASLMechanismScramSHA512:
		if cfg.Username == "" || cfg.Password.String() == "" {
			return ErrInconsistentSASLCredentials
		}

	case SASLMechanismOauthbearer:
		return cfg.Oauthbearer.Validate()

	case SASLMechanismMSKIAM:
		return cfg.MSKIAM.Validate()

	default:
		return ErrInvalidSASLMechanism
	}

	return nil
}

// kafkaSASLConfig defines how to get a SASL secret: either from a static secret
// provided in config, from a file, or with HTTP through a domain socket.
//
// Exactly one source must be configured; call Validate to enforce this.
//
// Because this struct is generic, it cannot have distinct YAML struct tags
// for each kind of staticSecretConfig. Concrete structs with the same shape (so
// they can be converted to kafkaSASLConfig) are used instead.
type kafkaSASLConfig[T saslSecretConfig] struct {
	Secret            T
	FilePath          string
	HTTPSocketPath    string
	HTTPSocketTimeout time.Duration
}

var errNoSecret = errors.New("no static credentials provided")

var errIncompleteMSKIAMSecret = errors.New("both access key and secret key must be configured for static AWS_MSK_IAM credentials")

// Validate returns errMultipleSources unless exactly one of the static secret,
// file path, or HTTP socket path is configured.
func (cfg kafkaSASLConfig[T]) Validate(errNoSingleSource error) error {
	err := cfg.Secret.Validate()
	if err != nil && !errors.Is(err, errNoSecret) {
		return err
	}
	hasStaticSecret := err == nil
	sourceFound := false
	for _, source := range []bool{
		hasStaticSecret,
		cfg.FilePath != "",
		cfg.HTTPSocketPath != "",
	} {
		if source {
			if sourceFound {
				return errNoSingleSource
			}
			sourceFound = true
		}
	}
	if !sourceFound {
		return errNoSingleSource
	}
	return nil
}

// KafkaAuthOauthbearerConfig holds OAUTHBEARER-specific SASL configuration.
type KafkaAuthOauthbearerConfig struct {
	Secret            KafkaOauthbearerStaticConfig `yaml:",inline"`
	FilePath          string                       `yaml:"sasl_oauthbearer_file_path"`
	HTTPSocketPath    string                       `yaml:"sasl_oauthbearer_http_socket_path"`
	HTTPSocketTimeout time.Duration                `yaml:"sasl_oauthbearer_http_socket_timeout"`
}

func (cfg *KafkaAuthOauthbearerConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	cfg.Secret.RegisterFlagsWithPrefix(prefix, f)
	f.StringVar(&cfg.FilePath, prefix+"file-path", "", `Path to a file containing an OAuth token to authenticate to Kafka. Mutually exclusive with `+prefix+`http-socket-path. The file is read anew on every reauthentication, so it can be updated with fresh tokens. The file must be in JSON format, adhering to this JSON schema: {"type": "object", "required": ["token"], "properties": {"token": {"type": "string"}, "zid": {"type": "string"}, "extensions": {"type": "object", "additionalProperties": {"type": "string"}}}`)
	f.StringVar(&cfg.HTTPSocketPath, prefix+"http-socket-path", "", `Path to a Unix domain socket to fetch an OAuth token from via HTTP. Mutually exclusive with `+prefix+`file-path. On every authentication or reauthentication, an HTTP GET / request is made to the socket and the response body is read as JSON. The JSON schema is the same as for `+prefix+`file-path.`)
	f.DurationVar(&cfg.HTTPSocketTimeout, prefix+"http-socket-timeout", 10*time.Second, "Timeout for requesting the token from the HTTP socket. Effective when "+prefix+"http-socket-path is set.")
}

func (cfg KafkaAuthOauthbearerConfig) Validate() error {
	return (kafkaSASLConfig[KafkaOauthbearerStaticConfig])(cfg).Validate(ErrSASLOauthbearerBadConfig)
}

// KafkaOauthbearerStaticConfig holds static OAUTHBEARER credentials.
type KafkaOauthbearerStaticConfig struct {
	Token      flagext.Secret            `yaml:"sasl_oauthbearer_token"`
	Zid        string                    `yaml:"sasl_oauthbearer_zid"`
	Extensions flagext.LimitsMap[string] `yaml:"sasl_oauthbearer_extensions"`
}

// Validate returns ErrSecretNotProvided when no token has been set.
func (s KafkaOauthbearerStaticConfig) Validate() error {
	if s.Token.String() == "" {
		return errNoSecret
	}
	return nil
}

func (s *KafkaOauthbearerStaticConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	f.Var(&s.Token, prefix+"token", "The OAuth token to use to authenticate to Kafka. Consider "+prefix+"file-path instead.")
	f.StringVar(&s.Zid, prefix+"zid", "", "Optional authorization ID to use when authenticating to Kafka using SASL OAUTHBEARER.")
	if !s.Extensions.IsInitialized() {
		s.Extensions = flagext.NewLimitsMap[string](nil)
	}
	f.Var(&s.Extensions, prefix+"extensions", "Optional additional OAuth extensions to include when authenticating to Kafka using SASL OAUTHBEARER as a JSON object.")
}

// KafkaAuthMSKIAMConfig holds AWS_MSK_IAM-specific SASL configuration.
type KafkaAuthMSKIAMConfig struct {
	Secret            KafkaMSKIAMStaticConfig `yaml:",inline"`
	FilePath          string                  `yaml:"sasl_msk_iam_file_path"`
	HTTPSocketPath    string                  `yaml:"sasl_msk_iam_http_socket_path"`
	HTTPSocketTimeout time.Duration           `yaml:"sasl_msk_iam_http_socket_timeout"`
	Region            string                  `yaml:"sasl_msk_iam_region"`
}

func (cfg *KafkaAuthMSKIAMConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	cfg.Secret.RegisterFlagsWithPrefix(prefix, f)
	f.StringVar(&cfg.FilePath, prefix+"file-path", "", `Path to a file containing AWS credentials to authenticate to Kafka using SASL AWS_MSK_IAM. Mutually exclusive with `+prefix+`http-socket-path. The file is read anew on every reauthentication, so it can be updated with fresh credentials. The file must be in JSON format, adhering to this JSON schema: {"type": "object", "required": ["AccessKey", "SecretKey"], "properties": {"AccessKey": {"type": "string"}, "SecretKey": {"type": "string"}, "SessionToken": {"type": "string"}, "UserAgent": {"type": "string"}}}`)
	f.StringVar(&cfg.HTTPSocketPath, prefix+"http-socket-path", "", `Path to a Unix domain socket to fetch AWS credentials from via HTTP. Mutually exclusive with `+prefix+`file-path. On every authentication or reauthentication, an HTTP GET / request is made to the socket and the response body is read as JSON. The JSON schema is the same as for `+prefix+`file-path.`)
	f.DurationVar(&cfg.HTTPSocketTimeout, prefix+"http-socket-timeout", 10*time.Second, "Timeout for requesting AWS credentials from the HTTP socket. Effective when "+prefix+"http-socket-path is set.")
	f.StringVar(&cfg.Region, prefix+"region", "", "The AWS region of the MSK cluster. Used when authenticating via the AWS SDK default credential chain (no static credentials, file, or HTTP socket configured), e.g. for IRSA on EKS. If empty, the SDK falls back to AWS_REGION / AWS_DEFAULT_REGION environment variables.")
}

func (cfg KafkaAuthMSKIAMConfig) Validate() error {
	if cfg.isEmpty() {
		return nil
	}
	return cfg.toSubConfig().Validate(ErrSASLMSKIAMBadConfig)
}

// isEmpty reports whether no explicit credential source has been configured.
func (cfg KafkaAuthMSKIAMConfig) isEmpty() bool {
	return cfg.Secret.AccessKey.String() == "" &&
		cfg.Secret.SecretKey.String() == "" &&
		cfg.Secret.SessionToken.String() == "" &&
		cfg.FilePath == "" &&
		cfg.HTTPSocketPath == ""
}

// toSubConfig projects to the generic kafkaSASLConfig used for source validation
// and dispatch. Region is intentionally excluded. It is only consumed by the
// IRSA fallback path in mechanism().
func (cfg KafkaAuthMSKIAMConfig) toSubConfig() kafkaSASLConfig[KafkaMSKIAMStaticConfig] {
	return kafkaSASLConfig[KafkaMSKIAMStaticConfig]{
		Secret:            cfg.Secret,
		FilePath:          cfg.FilePath,
		HTTPSocketPath:    cfg.HTTPSocketPath,
		HTTPSocketTimeout: cfg.HTTPSocketTimeout,
	}
}

// KafkaMSKIAMStaticConfig holds static AWS_MSK_IAM credentials.
type KafkaMSKIAMStaticConfig struct {
	AccessKey    flagext.Secret `yaml:"sasl_msk_iam_access_key"`
	SecretKey    flagext.Secret `yaml:"sasl_msk_iam_secret_key"`
	SessionToken flagext.Secret `yaml:"sasl_msk_iam_session_token"`
	UserAgent    string         `yaml:"sasl_msk_iam_user_agent"`
}

// Validate returns errNoSecret when no access key and secret key have been set.
func (s KafkaMSKIAMStaticConfig) Validate() error {
	hasAccessKey := s.AccessKey.String() != ""
	hasSecretKey := s.SecretKey.String() != ""

	if !hasAccessKey && !hasSecretKey {
		return errNoSecret
	}
	if !hasAccessKey || !hasSecretKey {
		return errIncompleteMSKIAMSecret
	}

	return nil
}

func (s *KafkaMSKIAMStaticConfig) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	f.Var(&s.AccessKey, prefix+"access-key", "The AWS access key ID to authenticate to Kafka using SASL AWS_MSK_IAM. Consider "+prefix+"file-path instead.")
	f.Var(&s.SecretKey, prefix+"secret-key", "The AWS secret access key to authenticate to Kafka using SASL AWS_MSK_IAM. Consider "+prefix+"file-path instead.")
	f.Var(&s.SessionToken, prefix+"session-token", "Optional AWS session token to authenticate to Kafka using SASL AWS_MSK_IAM.")
	f.StringVar(&s.UserAgent, prefix+"user-agent", "", "Optional user agent to use when authenticating to Kafka using SASL AWS_MSK_IAM.")
}

type TLSClientConfig struct {
	dskittls.ClientConfig `yaml:",inline"`
	resolved              *tls.Config `yaml:"-"`
}

func (c *TLSClientConfig) GetTLSConfig() (*tls.Config, error) {
	if c.resolved != nil {
		return c.resolved, nil
	}
	var err error
	c.resolved, err = c.ClientConfig.GetTLSConfig()
	return c.resolved, err
}
