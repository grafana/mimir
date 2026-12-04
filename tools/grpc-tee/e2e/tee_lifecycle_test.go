// SPDX-License-Identifier: AGPL-3.0-only

package grpctee

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc/metadata"

	grpctee "github.com/grafana/mimir/tools/grpc-tee"
)

func TestPrimaryUnaffectedBy_SlowSecondary(t *testing.T) {
	clientCtx := context.Background()

	secondaryDelay := 500 * time.Millisecond
	primary, secondary := startEchoBackends(
		t, 0, secondaryDelay.Milliseconds(), false, false,
	)
	_, client := initTestTee(t, context.Background(), primary, secondary)

	sendHeaders := metadata.Pairs(
		"X-Scope-OrgID", "tenant-1",
		"X-Multi-Value", "a", "X-Multi-Value", "b",
	)
	requestFrames := []grpctee.Frame{
		{0x01, 0x02, 0x03}, []byte("hello"),
		{}, nil,
	}

	primaryResultCh := make(chan recordedCallsResult, 1)
	secondaryResultCh := make(chan recordedCallsResult, 1)

	var wg sync.WaitGroup
	wg.Go(func() {
		secondary.server.Crash()
		runClient(t, clientCtx, client, sendHeaders, requestFrames)
	})
	wg.Go(func() {
		primaryResultCh <- awaitRecordedCalls(primary, 1, secondaryDelay, 10*time.Millisecond)
	})
	wg.Go(func() {
		secondaryResultCh <- awaitRecordedCalls(secondary, 1, secondaryDelay+200*time.Millisecond, 10*time.Millisecond)
	})

	primaryFinishedFirst := true
	select {
	case result := <-primaryResultCh:
		assert.True(t, result.done)
	case result := <-secondaryResultCh:
		primaryFinishedFirst = !result.done
	}
	assert.True(t, primaryFinishedFirst)
	wg.Wait()
}

func TestPrimaryUnaffectedBy_CrashSecondary(t *testing.T) {
	clientCtx := context.Background()

	primary, secondary := startEchoBackends( // TODO move these flags to a test config
		t, 0, 0, false, false,
	)
	_, client := initTestTee(t, context.Background(), primary, secondary)

	sendHeaders := metadata.Pairs(
		"X-Scope-OrgID", "tenant-1",
		"X-Multi-Value", "a", "X-Multi-Value", "b",
	)
	requestFrames := []grpctee.Frame{
		{0x01, 0x02, 0x03}, []byte("hello"),
		{}, nil,
	}

	primaryResultCh := make(chan recordedCallsResult, 1)
	secondaryResultCh := make(chan recordedCallsResult, 1)

	var wg sync.WaitGroup
	wg.Go(func() {
		secondary.server.Crash()
		runClient(t, clientCtx, client, sendHeaders, requestFrames)
	})
	wg.Go(func() {
		primaryResultCh <- awaitRecordedCalls(primary, 1, 1*time.Second, 10*time.Millisecond)
	})
	wg.Go(func() {
		secondaryResultCh <- awaitRecordedCalls(secondary, 1, 1*time.Second, 10*time.Millisecond)
	})

	wg.Wait()
	primaryResult := <-primaryResultCh
	secondaryResult := <-secondaryResultCh
	assert.True(t, primaryResult.done)
	assert.False(t, secondaryResult.done)
}
