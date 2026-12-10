// SPDX-License-Identifier: AGPL-3.0-only

package e2e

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

	secondaryDelay := 200 * time.Millisecond
	preferred, secondary := startEchoBackends(
		t, nil, &testEchoServerCfg{delayMs: secondaryDelay.Milliseconds()},
	)
	comparisons := make(chan *grpctee.CallComparison, 1)
	onCompare := func(c *grpctee.CallComparison) { comparisons <- c }
	_, client := initTestTee(t, context.Background(), preferred, secondary, onCompare)

	sendHeaders := metadata.Pairs(
		"X-Scope-OrgID", "tenant-1",
		"X-Multi-Value", "a", "X-Multi-Value", "b",
	)
	requestFrames := []grpctee.Frame{
		{0x01, 0x02, 0x03}, []byte("hello"),
		{}, nil,
	}

	preferredRecordedCalls := make(chan recordedCallsResult, 1)
	secondaryRecordedCalls := make(chan recordedCallsResult, 1)

	var wg sync.WaitGroup
	wg.Go(func() {
		runClient(t, clientCtx, client, sendHeaders, requestFrames)
	})
	wg.Go(func() {
		preferredRecordedCalls <- awaitRecordedCalls(preferred, 1, secondaryDelay, 10*time.Millisecond)
	})
	wg.Go(func() {
		secondaryRecordedCalls <- awaitRecordedCalls(secondary, 1, secondaryDelay+200*time.Millisecond, 10*time.Millisecond)
	})

	var result recordedCallsResult
	preferredFinishedFirst := true
	select {
	case result = <-preferredRecordedCalls:
		assert.True(t, result.done)
	case result = <-secondaryRecordedCalls:
		preferredFinishedFirst = !result.done
	}
	assert.True(t, preferredFinishedFirst)
	wg.Wait()

	// Check recorded calls by preferred backend.
	call := result.calls[0]
	assert.Equal(t, testMethod, call.Method, preferred.name)
	assert.Equal(t, sendHeaders.Get("X-Scope-OrgID"), call.Metadata.Get("X-Scope-OrgID"), preferred.name)
	assert.Equal(t, sendHeaders.Get("X-Multi-Value"), call.Metadata.Get("X-Multi-Value"), preferred.name)
	assert.Len(t, call.Frames, len(requestFrames), preferred.name)
	for i, req := range requestFrames {
		assertEqualFrames(t, req, call.Frames[i], preferred.name, i)
	}

	// Check call comparison.
	select {
	case comparison := <-comparisons:
		assert.NoError(t, comparison.PreferredErr)
		assert.NoError(t, comparison.SecondaryErr)
	case <-time.After(2 * time.Second):
		t.Fatal("no comparison result")
	}
}

func TestPrimaryUnaffectedBy_CrashSecondary(t *testing.T) {
	clientCtx := context.Background()

	crashCfg := &testEchoServerCfg{crashAfterFrames: 1}
	preferred, secondary := startEchoBackends(t, nil, crashCfg)

	comparisons := make(chan *grpctee.CallComparison, 1)
	onCompare := func(c *grpctee.CallComparison) { comparisons <- c }
	_, client := initTestTee(t, context.Background(), preferred, secondary, onCompare)

	sendHeaders := metadata.Pairs(
		"X-Scope-OrgID", "tenant-1",
		"X-Multi-Value", "a", "X-Multi-Value", "b",
	)
	requestFrames := []grpctee.Frame{
		{0x01, 0x02, 0x03}, []byte("hello"),
		{}, nil,
	}

	preferredRecordedCalls := make(chan recordedCallsResult, 1)
	secondaryRecordedCalls := make(chan recordedCallsResult, 1)

	var wg sync.WaitGroup
	wg.Go(func() {
		runClient(t, clientCtx, client, sendHeaders, requestFrames)
	})
	wg.Go(func() {
		preferredRecordedCalls <- awaitRecordedCalls(preferred, 1, 1*time.Second, 10*time.Millisecond)
	})
	wg.Go(func() {
		secondaryRecordedCalls <- awaitRecordedCalls(secondary, 1, 1*time.Second, 10*time.Millisecond)
	})

	wg.Wait()
	preferredResult := <-preferredRecordedCalls
	<-secondaryRecordedCalls
	assert.True(t, preferredResult.done)
	// TODO assert call content

	select {
	case comparison := <-comparisons:
		assert.NoError(t, comparison.PreferredErr)
		// TODO this is a joined error so not directly a gRPC error;
		//   this is fine for the secondary backend because it doesn't get sent to a client
		//   but we need to test that the gRPC error for the preferred backend is passed through unaffected.
		assert.Error(t, comparison.SecondaryErr)
	case <-time.After(2 * time.Second):
		t.Fatal("no comparison result")
	}
}
