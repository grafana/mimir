// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"testing"

	"github.com/stretchr/testify/require"
)

type closeCountingReservation struct {
	closes  int
	aborted bool
}

func (r *closeCountingReservation) Close(aborted bool) {
	r.closes++
	r.aborted = aborted
}

func TestRemoteExecutionEvaluationScope_SealAndReserveCountsRegisteredGroups(t *testing.T) {
	for name, aborted := range map[string]bool{"completed": false, "aborted": true} {
		t.Run(name, func(t *testing.T) {
			testRemoteExecutionEvaluationScopeSealAndReserve(t, aborted)
		})
	}
}

func testRemoteExecutionEvaluationScopeSealAndReserve(t *testing.T, aborted bool) {
	scope := NewRemoteExecutionEvaluationScope()
	first, err := scope.Register()
	require.NoError(t, err)
	second, err := scope.Register()
	require.NoError(t, err)

	reservation := &closeCountingReservation{}
	calls := 0
	newReservation := func(groups int) RemoteExecutionReservation {
		calls++
		require.Equal(t, 2, groups)
		return reservation
	}

	require.Same(t, reservation, first.SealAndReserve(newReservation))
	require.Same(t, reservation, second.SealAndReserve(newReservation), "a later SealAndReserve returns the same reservation")
	require.Equal(t, 1, calls)
	_, err = scope.Register()
	require.ErrorIs(t, err, errRemoteExecutionEvaluationScopeSealed)

	scope.Close(aborted)
	require.Equal(t, 1, reservation.closes)
	require.Equal(t, aborted, reservation.aborted)
}

func TestRemoteExecutionEvaluationScope_SealAndReserveAfterSeal(t *testing.T) {
	scope := NewRemoteExecutionEvaluationScope()
	first, err := scope.Register()
	require.NoError(t, err)
	second, err := scope.Register()
	require.NoError(t, err)

	first.Seal()
	_, err = scope.Register()
	require.ErrorIs(t, err, errRemoteExecutionEvaluationScopeSealed)

	reservation := &closeCountingReservation{}
	require.Same(t, reservation, second.SealAndReserve(func(groups int) RemoteExecutionReservation {
		require.Equal(t, 2, groups)
		return reservation
	}), "Seal must not prevent the first SealAndReserve from creating the reservation")
}

func TestRemoteExecutionEvaluationScope_SealAndReserveAfterClose(t *testing.T) {
	scope := NewRemoteExecutionEvaluationScope()
	group, err := scope.Register()
	require.NoError(t, err)
	scope.Close(false)

	_, err = scope.Register()
	require.ErrorIs(t, err, errRemoteExecutionEvaluationScopeClosed)
	require.Nil(t, group.SealAndReserve(func(int) RemoteExecutionReservation {
		require.FailNow(t, "a closed scope must not create a reservation")
		return nil
	}))
}

func requireAllStarted(t *testing.T, member *RemoteExecutionEvaluationMember, expected bool) {
	t.Helper()

	select {
	case <-member.AllStarted():
		require.True(t, expected, "every group has started, but expected a group to be pending")
	default:
		require.False(t, expected, "a group is pending, but expected every group to have started")
	}
}

func TestRemoteExecutionEvaluationScope_AllStartedWhenEveryGroupHasStarted(t *testing.T) {
	scope := NewRemoteExecutionEvaluationScope()
	first, err := scope.Register()
	require.NoError(t, err)
	second, err := scope.Register()
	require.NoError(t, err)

	first.Seal()
	second.Seal()
	requireAllStarted(t, first, false)

	first.Started()
	requireAllStarted(t, first, false)

	first.Started()
	requireAllStarted(t, first, false)

	second.Started()
	requireAllStarted(t, first, true)
	requireAllStarted(t, second, true)

	second.Started()
	second.Seal()
	requireAllStarted(t, second, true)
}

func TestRemoteExecutionEvaluationScope_AllStartedNotBeforeSeal(t *testing.T) {
	scope := NewRemoteExecutionEvaluationScope()
	first, err := scope.Register()
	require.NoError(t, err)

	first.Started()
	requireAllStarted(t, first, false)

	second, err := scope.Register()
	require.NoError(t, err)
	second.Seal()
	requireAllStarted(t, first, false)

	second.Started()
	requireAllStarted(t, first, true)
}

func TestRemoteExecutionEvaluationScope_SealWhenEveryGroupHasAlreadyStarted(t *testing.T) {
	for name, seal := range map[string]func(*RemoteExecutionEvaluationMember){
		"Seal": (*RemoteExecutionEvaluationMember).Seal,
		"SealAndReserve": func(m *RemoteExecutionEvaluationMember) {
			m.SealAndReserve(func(int) RemoteExecutionReservation { return nil })
		},
	} {
		t.Run(name, func(t *testing.T) {
			scope := NewRemoteExecutionEvaluationScope()
			member, err := scope.Register()
			require.NoError(t, err)

			member.Started()
			seal(member)
			requireAllStarted(t, member, true)
		})
	}
}

func TestRemoteExecutionEvaluationScope_Context(t *testing.T) {
	require.Nil(t, RemoteExecutionEvaluationScopeFromContext(t.Context()))
	require.Nil(t, RemoteExecutionEvaluationMemberFromContext(t.Context()))

	scope := NewRemoteExecutionEvaluationScope()
	ctx := ContextWithRemoteExecutionEvaluationScope(t.Context(), scope)
	require.Same(t, scope, RemoteExecutionEvaluationScopeFromContext(ctx))

	member, err := scope.Register()
	require.NoError(t, err)
	ctx = ContextWithRemoteExecutionEvaluationMember(ctx, member)
	require.Same(t, member, RemoteExecutionEvaluationMemberFromContext(ctx))
}
