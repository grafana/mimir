// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import "context"

type contextKey int

const readCompartmentContextKey contextKey = 0

// ContextWithReadCompartment returns a new context that restricts the queries run with it to the
// given read compartment. The read compartment can be retrieved with ReadCompartmentFromContext.
func ContextWithReadCompartment(ctx context.Context, readCompartmentID int) context.Context {
	return context.WithValue(ctx, readCompartmentContextKey, readCompartmentID)
}

// ReadCompartmentFromContext returns the read compartment set via ContextWithReadCompartment. The
// second return value is false if no read compartment was set.
func ReadCompartmentFromContext(ctx context.Context) (int, bool) {
	readCompartmentID, ok := ctx.Value(readCompartmentContextKey).(int)
	return readCompartmentID, ok
}
