// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/ingester/instance_limits.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package ingester

import (
	"flag"

	"github.com/grafana/dskit/runtimeconfig/mapstructure"
	"go.yaml.in/yaml/v3"

	"github.com/grafana/mimir/pkg/util/globalerror"
)

const (
	maxIngestionRateFlag             = "ingester.instance-limits.max-ingestion-rate"
	maxInMemoryTenantsFlag           = "ingester.instance-limits.max-tenants"
	maxInMemorySeriesFlag            = "ingester.instance-limits.max-series"
	maxInflightPushRequestsFlag      = "ingester.instance-limits.max-inflight-push-requests"
	maxInflightPushRequestsBytesFlag = "ingester.instance-limits.max-inflight-push-requests-bytes"
)

// We don't include values in the messages for per-instance limits to avoid leaking Mimir cluster configuration to users.
var (
	errMaxIngestionRateReached         = newInstanceLimitReachedError(globalerror.IngesterMaxIngestionRate.MessageWithPerInstanceLimitConfig("the write request has been rejected because the ingester exceeded the samples ingestion rate limit", maxIngestionRateFlag))
	errMaxTenantsReached               = newInstanceLimitReachedError(globalerror.IngesterMaxTenants.MessageWithPerInstanceLimitConfig("the write request has been rejected because the ingester exceeded the allowed number of tenants", maxInMemoryTenantsFlag))
	errMaxInMemorySeriesReached        = newInstanceLimitReachedError(globalerror.IngesterMaxInMemorySeries.MessageWithPerInstanceLimitConfig("the write request has been rejected because the ingester exceeded the allowed number of in-memory series", maxInMemorySeriesFlag))
	errMaxInflightRequestsReached      = newInstanceLimitReachedError(globalerror.IngesterMaxInflightPushRequests.MessageWithPerInstanceLimitConfig("the write request has been rejected because the ingester exceeded the allowed number of inflight push requests", maxInflightPushRequestsFlag))
	errMaxInflightRequestsBytesReached = newInstanceLimitReachedError(globalerror.IngesterMaxInflightPushRequestsBytes.MessageWithPerInstanceLimitConfig("the write request has been rejected because the ingester exceeded the allowed total size in bytes of inflight push requests", maxInflightPushRequestsBytesFlag))
)

// InstanceLimits describes limits used by ingester.
type InstanceLimits struct {
	MaxIngestionRate             float64 `yaml:"max_ingestion_rate" category:"advanced"`
	MaxInMemoryTenants           int64   `yaml:"max_tenants" category:"advanced"`
	MaxInMemorySeries            int64   `yaml:"max_series" category:"advanced"`
	MaxInflightPushRequests      int64   `yaml:"max_inflight_push_requests" category:"advanced"`
	MaxInflightPushRequestsBytes int64   `yaml:"max_inflight_push_requests_bytes" category:"advanced"`

	EarlyHeadCompactionMinInMemorySeries int64 `yaml:"early_head_compaction_min_in_memory_series" category:"experimental" doc:"description=When greater than 0, overrides -blocks-storage.tsdb.early-head-compaction-min-in-memory-series. Set it in the runtime configuration to change the early compaction threshold without restarting the ingester. 0 = use the value of -blocks-storage.tsdb.early-head-compaction-min-in-memory-series.|default=0"`
}

func (l *InstanceLimits) RegisterFlags(f *flag.FlagSet) {
	f.Float64Var(&l.MaxIngestionRate, maxIngestionRateFlag, 0, "Max ingestion rate (samples/sec) that ingester will accept. This limit is per-ingester, not per-tenant. Additional push requests will be rejected. Current ingestion rate is computed as exponentially weighted moving average, updated every second. 0 = unlimited.")
	f.Int64Var(&l.MaxInMemoryTenants, maxInMemoryTenantsFlag, 0, "Max tenants that this ingester can hold. Requests from additional tenants will be rejected. 0 = unlimited.")
	f.Int64Var(&l.MaxInMemorySeries, maxInMemorySeriesFlag, 0, "Max series that this ingester can hold (across all tenants). Requests to create additional series will be rejected. 0 = unlimited.")
	f.Int64Var(&l.MaxInflightPushRequests, maxInflightPushRequestsFlag, 30000, "Max inflight push requests that this ingester can handle (across all tenants). Additional requests will be rejected. 0 = unlimited.")
	f.Int64Var(&l.MaxInflightPushRequestsBytes, maxInflightPushRequestsBytesFlag, 0, "The sum of the request sizes in bytes of inflight push requests that this ingester can handle. This limit is per-ingester, not per-tenant. Additional requests will be rejected. 0 = unlimited.")
}

// Sets default limit values for unmarshalling.
var defaultInstanceLimits *InstanceLimits

func SetDefaultInstanceLimitsForYAMLUnmarshalling(l InstanceLimits) {
	defaultInstanceLimits = &l
}

// UnmarshalYAML implements the yaml.Unmarshaler interface.
func (l *InstanceLimits) UnmarshalYAML(value *yaml.Node) error {
	if defaultInstanceLimits != nil {
		*l = *defaultInstanceLimits
	}
	type plain InstanceLimits // type indirection to make sure we don't go into recursive loop
	return value.DecodeWithOptions((*plain)(l), yaml.DecodeOptions{KnownFields: true})
}

// UnmarshalMapstructure implements [mapstructure.Unmarshaler].
func (l *InstanceLimits) UnmarshalMapstructure(input any) error {
	_, err := l.unmarshalMapstructure(input, true)
	return err
}

// UnmarshalMapstructureAllowUnknownFields decodes input like UnmarshalMapstructure,
// ignoring unknown fields and returning their names.
func (l *InstanceLimits) UnmarshalMapstructureAllowUnknownFields(input any) ([]string, error) {
	return l.unmarshalMapstructure(input, false)
}

func (l *InstanceLimits) unmarshalMapstructure(input any, errorUnused bool) ([]string, error) {
	if defaultInstanceLimits != nil {
		*l = *defaultInstanceLimits
	}

	var md mapstructure.Metadata
	type plain InstanceLimits // type indirection to avoid a recursive loop
	dec, err := mapstructure.NewDecoder(&mapstructure.DecoderConfig{
		Result:      (*plain)(l),
		TagName:     "yaml",
		ErrorUnused: errorUnused,
		Metadata:    &md,
		ZeroFields:  false,
		MatchName:   func(mapKey, fieldName string) bool { return mapKey == fieldName },
	})
	if err != nil {
		return nil, err
	}
	if err := dec.Decode(input); err != nil {
		return nil, err
	}
	return md.Unused, nil
}
