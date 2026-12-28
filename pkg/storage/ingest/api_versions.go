// SPDX-License-Identifier: AGPL-3.0-only

package ingest

import (
	"github.com/twmb/franz-go/pkg/kmsg"
	"github.com/twmb/franz-go/pkg/kversion"
)

// DefaultAPIVersionsMaxVersion is the highest ApiVersions request version the Kafka clients send by default.
// franz-go v1.22 and later send ApiVersions v5 first, and some Kafka-compatible backends, such as WarpStream,
// close the connection on v5 instead of replying UNSUPPORTED_VERSION, so the client can't fall back on its own.
const DefaultAPIVersionsMaxVersion = 4

// supportedAPIVersionsMaxVersion returns the highest ApiVersions version this franz-go supports,
// so the allowed values move up with franz-go upgrades.
func supportedAPIVersionsMaxVersion() int {
	if v, ok := kversion.Stable().LookupMaxKeyVersion(kmsg.ApiVersions.Int16()); ok {
		return int(v)
	}
	return DefaultAPIVersionsMaxVersion
}

// kafkaMaxVersions returns the maximum request versions the Kafka clients negotiate with the broker.
// ApiVersions is set to apiVersionsMaxVersion, lowered to what franz-go supports. If it is 0 or less,
// ApiVersions is not capped and uses the highest version franz-go supports.
func kafkaMaxVersions(apiVersionsMaxVersion int) *kversion.Versions {
	// Mimir 3.1 and earlier doesn't fully support the newest Kafka protocols, resulting in failures to commit the offsets.
	// As a workaround, we cap the maximum Kafka protocol version to negotiate with the broker to the older one.
	// Ref to https://github.com/grafana/mimir/issues/15319
	// ApiVersions is set separately below.
	versions := kversion.V3_9_0()

	apiVersions := supportedAPIVersionsMaxVersion()
	if apiVersionsMaxVersion > 0 {
		apiVersions = min(apiVersionsMaxVersion, apiVersions)
	}
	versions.SetMaxKeyVersion(kmsg.ApiVersions.Int16(), int16(apiVersions))
	return versions
}
