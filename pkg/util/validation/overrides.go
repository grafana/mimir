// SPDX-License-Identifier: AGPL-3.0-only

package validation

import (
	"github.com/grafana/dskit/tenant"
)

// Overrides gives the limits of type T for a tenant or limits key.
//
// A limits key is a tenant ID that can carry metadata, such as
// "tenant:product=k6". The limits for a key with metadata start from the
// limits of the tenant. Then the overrides configured for each metadata pair,
// and for the full key, are applied with mergeMetadataOverrides.
type Overrides[T any, PT limitsStruct[T]] struct {
	defaults *T

	// tenantLimits is nil if no overrides are configured.
	tenantLimits tenantLimitsOf[T]
}

// tenantLimitsOf gives the per-tenant overrides of type T.
type tenantLimitsOf[T any] interface {
	// ByUserID returns the overrides configured for exactly this key, or nil
	// if there are none.
	ByUserID(key string) *T
}

func newOverrides[T any, PT limitsStruct[T]](defaults *T, tenantLimits tenantLimitsOf[T]) *Overrides[T, PT] {
	return &Overrides[T, PT]{
		defaults:     defaults,
		tenantLimits: tenantLimits,
	}
}

// limitsStruct is the constraint for the limits types that Overrides resolves:
// a pointer to a limits struct T that knows how to apply the overrides of a
// metadata pair.
type limitsStruct[T any] interface {
	*T

	// mergeMetadataOverrides applies, in place, the fields of overlay that can
	// be overridden per metadata pair. overlay is never nil.
	mergeMetadataOverrides(overlay *T)
}

// ForLimitsKey resolves the limits for a limits key, including the overrides
// for its metadata. The caller must not modify the result.
func (o *Overrides[T, PT]) ForLimitsKey(limitsKey string) *T {
	limits := o.ForUser(limitsKey)
	if o.tenantLimits == nil {
		return limits
	}
	userID, tenantMd, err := tenant.ParseWithMetadata(limitsKey)
	if err != nil || userID == limitsKey {
		return limits
	}

	// The limitsKey includes metadata. Iterate the metadata pairs and merge limits.
	cp := *o.ForUser(userID)
	dst := PT(&cp)
	for kv := range tenantMd.Divide() {
		o.mergeKey(dst, kv.Encode())
		o.mergeKey(dst, kv.WithTenant(userID))
	}
	o.mergeKey(dst, limitsKey)
	return &cp
}

// ForUser returns the limits of the tenant in userID, ignoring any metadata
// in it. The caller must not modify the result.
func (o *Overrides[T, PT]) ForUser(userID string) *T {
	userID = tenant.TrimMetadata(userID)
	if o.tenantLimits != nil {
		if l := o.tenantLimits.ByUserID(userID); l != nil {
			return l
		}
	}
	return o.defaults
}

// Defaults returns the default limits, which apply to tenants without
// overrides. The caller must not modify the result.
func (o *Overrides[T, PT]) Defaults() *T {
	return o.defaults
}

func (o *Overrides[T, PT]) mergeKey(dst PT, key string) {
	if overlay := o.tenantLimits.ByUserID(key); overlay != nil {
		dst.mergeMetadataOverrides(overlay)
	}
}
