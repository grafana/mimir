// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"os/exec"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/grafana/mimir/pkg/ingester/client"
)

// userStatsIngester answers every UserStats read with its series count.
type userStatsIngester struct {
	client.IngesterClient
	series uint64
}

func (c userStatsIngester) UserStats(context.Context, *client.UserStatsRequest, ...grpc.CallOption) (*client.UserStatsResponse, error) {
	return &client.UserStatsResponse{NumSeries: c.series}, nil
}

func TestDriverRetriesTheDifferencesFoundBeforeReadsStop(t *testing.T) {
	w := newWorld(defaultProfile().Series, 1_000, 1)
	now := func() int64 { return time.Now().UnixMilli() }
	gen := newQueryGen(w, defaultProfile().Queries, time.Hour.Milliseconds(), now, now)
	ingesters := []*ingesterProcess{
		{name: "A", client: userStatsIngester{series: 1}},
		{name: "B", client: userStatsIngester{series: 2}},
	}
	// Retries a while after reads stop, as the window's last differences are.
	d := newDriver(gen, &feed{}, ingesters, 16, 200*time.Millisecond)

	reads, stopReads := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stopReads()
	d.run(reads, t.Context(), map[string]float64{"UserStats": 200}, 1)
	d.pending.Wait()

	s := d.stats["UserStats"]
	require.NotNil(t, s)
	require.Positive(t, s.compared)
	require.Equal(t, s.compared, s.mismatch, "every read differs and keeps differing: each is a mismatch once retried")
}

func TestWaitReadyReturnsWhenTheIngesterExits(t *testing.T) {
	cmd := exec.Command("false")
	require.NoError(t, cmd.Start())
	p := &ingesterProcess{name: "A", cmd: cmd, exited: make(chan struct{}), httpPort: 1}
	go func() { _ = cmd.Wait(); close(p.exited) }()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	require.ErrorContains(t, p.waitReady(ctx, nil), "A exited: exit status 1")
}

func TestDriverComparesEveryIngesterWithA(t *testing.T) {
	w := newWorld(defaultProfile().Series, 1_000, 1)
	now := func() int64 { return time.Now().UnixMilli() }
	gen := newQueryGen(w, defaultProfile().Queries, time.Hour.Milliseconds(), now, now)
	ingesters := []*ingesterProcess{
		{name: "A", client: userStatsIngester{series: 1}},
		{name: "B", client: userStatsIngester{series: 1}},
		{name: "C", client: userStatsIngester{series: 2}},
	}
	d := newDriver(gen, &feed{}, ingesters, 16, time.Millisecond)

	reads, stopReads := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer stopReads()
	d.run(reads, t.Context(), map[string]float64{"UserStats": 200}, 1)
	d.pending.Wait()

	r := d.apiReports()["UserStats"]
	require.Positive(t, r.Compared)
	require.Equal(t, r.Compared, r.Mismatch)
	require.Equal(t, []int{0, 0, r.Compared}, r.MismatchOf, "only C differs from A")
	require.Len(t, r.LatencyMs, 3)
	require.Contains(t, d.examples[0], "only in C (1)")
	require.NotContains(t, d.examples[0], "not B")
}

type labelNamesIngester struct {
	client.IngesterClient
	answers [][]string
}

func (c *labelNamesIngester) LabelNames(context.Context, *client.LabelNamesRequest, ...grpc.CallOption) (*client.LabelNamesResponse, error) {
	names := c.answers[0]
	if len(c.answers) > 1 {
		c.answers = c.answers[1:]
	}
	return &client.LabelNamesResponse{LabelNames: names}, nil
}

func TestDriverOversizedResponses(t *testing.T) {
	small := []string{"a"}
	large := []string{"a", "b"}
	for _, tc := range []struct {
		name                        string
		answers                     [][][]string
		mismatchOf                  []int
		example                     string
		compared, matchedAfterRetry int
	}{
		{"A only", [][][]string{{large}, {small}}, []int{0, 1}, "only A exceeded", 1, 0},
		{"B only", [][][]string{{small}, {large}}, []int{0, 1}, "only B exceeded", 1, 0},
		{"all oversized", [][][]string{{large}, {large}}, []int{0, 0}, "", 0, 0},
		{"some pairs oversized", [][][]string{{large}, {small}, {large}, {small}}, []int{0, 1, 0, 1}, "A vs D: only A exceeded", 1, 0},
		{"other differences", [][][]string{{small}, {{"c"}}, {large}}, []int{0, 1, 1}, "only C exceeded", 1, 0},
		{"settles on retry", [][][]string{{small}, {large, small}}, []int{0, 0}, "", 1, 1},
		{"one pair remains incomparable", [][][]string{{large, large, small}, {large, large, small}, {small}}, []int{0, 0, 0}, "", 1, 0},
		{"incomparable on retry", [][][]string{{small, large}, {large}}, []int{0, 0}, "", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var ingesters []*ingesterProcess
			for _, answers := range tc.answers {
				ingesters = append(ingesters, &ingesterProcess{client: &labelNamesIngester{answers: answers}})
			}
			d := newDriver(nil, &feed{}, ingesters, 1, 0)
			d.itemLimit = 1
			d.measuring.Store(true)
			d.compare(t.Context(), &request{api: "LabelNames", tenant: "tenant", labelNames: &client.LabelNamesRequest{}}, nil, 0)
			d.pending.Wait()
			r := d.apiReports()["LabelNames"]
			require.Equal(t, 1, r.TooLarge)
			require.Equal(t, tc.compared, r.Compared)
			require.Zero(t, r.Match)
			require.Equal(t, tc.matchedAfterRetry, r.MatchAfterRetry)
			require.Equal(t, tc.mismatchOf, r.MismatchOf)
			for i := range ingesters {
				require.Zero(t, r.Errors[i])
				require.Equal(t, 1, r.LatencyMs[i].Count)
			}
			if tc.example == "" {
				require.Zero(t, r.Mismatch)
				require.Empty(t, d.examples)
			} else {
				require.Equal(t, 1, r.Mismatch)
				require.Len(t, d.examples, 1)
				require.Contains(t, d.examples[0], tc.example)
			}
		})
	}
}

type limitedValuesClient struct {
	client.IngesterClient
	full, limited  []string
	unlimitedReads int
}

func (c *limitedValuesClient) LabelValues(_ context.Context, req *client.LabelValuesRequest, _ ...grpc.CallOption) (*client.LabelValuesResponse, error) {
	if req.Limit == 0 {
		c.unlimitedReads++
		return &client.LabelValuesResponse{LabelValues: c.full}, nil
	}
	return &client.LabelValuesResponse{LabelValues: c.limited}, nil
}

func TestLimitedLabelValues(t *testing.T) {
	for _, tc := range []struct {
		name string
		a, b []string
		bad  int
	}{
		{"different valid subsets", []string{"a", "b"}, []string{"b", "c"}, -1},
		{"short", []string{"a", "b"}, []string{"b"}, 1},
		{"invalid", []string{"a", "b"}, []string{"b", "x"}, 1},
		{"duplicate", []string{"a", "b"}, []string{"a", "a", "b"}, 1},
		{"over limit", []string{"a", "b"}, []string{"a", "b", "c"}, 1},
		{"invalid baseline", []string{"a", "x"}, []string{"a", "c"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &limitedValuesClient{full: []string{"a", "b", "c"}, limited: tc.a}
			b := &limitedValuesClient{limited: tc.b}
			d := newDriver(nil, &feed{}, []*ingesterProcess{{client: a}, {client: b}}, 1, 0)
			req := &request{api: "LabelValues", tenant: "tenant", labelValues: &client.LabelValuesRequest{LabelName: "id", Limit: 2}}
			d.compare(t.Context(), req, nil, 0)
			d.pending.Wait()
			r := d.apiReports()[req.api]
			require.Equal(t, 1, r.Compared)
			require.Equal(t, int64(2), req.labelValues.Limit)
			if tc.bad < 0 {
				require.Equal(t, 1, r.Match)
			} else {
				require.Equal(t, 1, r.Mismatch)
				require.Equal(t, 1, r.MismatchOf[tc.bad])
				require.Len(t, d.examples, 1)
			}
		})
	}
}

func TestLimitedReadsDuringIngestion(t *testing.T) {
	for _, tc := range []struct {
		name        string
		a, b, final []string
		mismatch    int
	}{
		{"late value", []string{"a", "b"}, []string{"a", "c"}, []string{"a", "b", "c"}, 0},
		{"invalid value", []string{"a", "b"}, []string{"a", "x"}, []string{"a", "b", "c"}, 1},
		{"short on B", []string{"a", "b"}, []string{"a"}, []string{"a", "b"}, 1},
		{"below cap", []string{"a"}, []string{"a"}, []string{"a"}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := &limitedValuesClient{full: []string{"a"}, limited: tc.a}
			b := &limitedValuesClient{limited: tc.b}
			d := newDriver(nil, &feed{}, []*ingesterProcess{{client: a}, {client: b}}, 1, 0)
			d.retries = 0
			req := &request{api: "LabelValues", tenant: "tenant", labelValues: &client.LabelValuesRequest{LabelName: "id", Limit: 2}}
			ref, err := d.limitReference(t.Context(), req)
			require.NoError(t, err)
			req.reference = ref
			for range 3 {
				d.compare(t.Context(), req, nil, 0)
			}
			require.Equal(t, 1, a.unlimitedReads)
			a.full = tc.final
			require.NoError(t, d.finishSubsets(t.Context(), req))
			require.LessOrEqual(t, a.unlimitedReads, 2)
			r := d.apiReports()[req.api]
			require.Equal(t, 3, r.Compared)
			require.Equal(t, 3*tc.mismatch, r.Mismatch)
			require.Equal(t, 3-r.Mismatch, r.Match)
		})
	}
}
