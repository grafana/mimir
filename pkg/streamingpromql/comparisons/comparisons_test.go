// SPDX-License-Identifier: AGPL-3.0-only

package comparisons

import (
	"context"
	"io"
	"io/fs"
	"os"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/promql"
	"github.com/prometheus/prometheus/promql/promqltest"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/querier/stats"
	"github.com/grafana/mimir/pkg/streamingpromql"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
)

const (
	prometheusEngineName = "Prometheus' engine"
	mimirEngineName      = "Mimir's engine"
)

// useStartTimestampsEngine makes every query use sample start timestamps, like the X-Prometheus-Use-Start-Timestamps
// header does, as neither engine uses them by default.
type useStartTimestampsEngine struct {
	promql.QueryEngine
}

func (e useStartTimestampsEngine) NewInstantQuery(ctx context.Context, q storage.Queryable, _ promql.QueryOpts, qs string, ts time.Time) (promql.Query, error) {
	return e.QueryEngine.NewInstantQuery(ctx, q, startTimestampsQueryOpts(), qs, ts)
}

func (e useStartTimestampsEngine) NewRangeQuery(ctx context.Context, q storage.Queryable, _ promql.QueryOpts, qs string, start, end time.Time, interval time.Duration) (promql.Query, error) {
	return e.QueryEngine.NewRangeQuery(ctx, q, startTimestampsQueryOpts(), qs, start, end, interval)
}

func startTimestampsQueryOpts() promql.QueryOpts {
	useStartTimestamps := true
	return types.NewMimirQueryOpts(false, 0, &useStartTimestamps, nil)
}

// This test runs the test cases defined upstream in https://github.com/prometheus/prometheus/tree/main/promql/testdata and copied to testdata/upstream.
// Test cases that are not supported by the streaming engine are commented out (or, if the entire file is not supported, .disabled is appended to the file name).
// Once the streaming engine supports all PromQL features exercised by Prometheus' test cases, we can remove these files and instead call promql.RunBuiltinTests here instead.
func TestUpstreamTestCases(t *testing.T) {
	opts := streamingpromql.NewTestEngineOpts()
	limits := streamingpromql.NewStaticQueryLimitsProvider()
	limits.EnableDelayedNameRemoval = true
	opts.Limits = limits
	planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
	require.NoError(t, err)
	engine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
	require.NoError(t, err)

	testdataFS := os.DirFS("../testdata")
	testFiles, err := fs.Glob(testdataFS, "upstream/*.test")
	require.NoError(t, err)
	require.NotEmpty(t, testFiles)

	for _, testFile := range testFiles {
		t.Run(testFile, func(t *testing.T) {
			f, err := testdataFS.Open(testFile)
			require.NoError(t, err)
			defer f.Close()

			b, err := io.ReadAll(f)
			require.NoError(t, err)

			testScript := string(b)

			if testFile == startTimestampsTestFile {
				// Prometheus runs its test cases against storage that keeps sample start timestamps, with an engine
				// that uses them (see promqltest.RunBuiltinTests). Do the same for the test cases that rely on them.
				promqltest.RunTestWithStorage(t, testScript, startTimestampsEngine{engine}, newStorageWithStartTimestamps)
				return
			}

			promqltest.RunTest(t, testScript, engine)
		})
	}
}

const startTimestampsTestFile = "upstream/start_timestamps.test"

func newStorageWithStartTimestamps(t testing.TB) storage.Storage {
	return promqltest.NewBuiltinTestStorage(t)
}

type startTimestampsEngine struct {
	promql.QueryEngine
}

func (e startTimestampsEngine) NewInstantQuery(ctx context.Context, q storage.Queryable, opts promql.QueryOpts, qs string, ts time.Time) (promql.Query, error) {
	return e.QueryEngine.NewInstantQuery(ctx, q, withStartTimestamps(opts), qs, ts)
}

func (e startTimestampsEngine) NewRangeQuery(ctx context.Context, q storage.Queryable, opts promql.QueryOpts, qs string, start, end time.Time, interval time.Duration) (promql.Query, error) {
	return e.QueryEngine.NewRangeQuery(ctx, q, withStartTimestamps(opts), qs, start, end, interval)
}

func withStartTimestamps(opts promql.QueryOpts) promql.QueryOpts {
	useStartTimestamps := true

	if opts == nil {
		return types.NewMimirQueryOpts(false, 0, &useStartTimestamps, nil)
	}

	var explain []types.ExplainValue
	if mimirOpts, ok := opts.(*types.MimirQueryOpts); ok {
		explain = mimirOpts.Explain()
	}

	return types.NewMimirQueryOpts(opts.EnablePerStepStats(), opts.LookbackDelta(), &useStartTimestamps, explain)
}

func TestOurTestCases(t *testing.T) {
	makeEngines := func(t *testing.T, opts streamingpromql.EngineOpts, enableDelayedNameRemoval bool) (promql.QueryEngine, promql.QueryEngine) {
		limits := streamingpromql.NewStaticQueryLimitsProvider()
		limits.EnableDelayedNameRemoval = enableDelayedNameRemoval
		opts.Limits = limits
		opts.EnableDelayedNameRemovalPrometheusEngine = enableDelayedNameRemoval
		planner, err := streamingpromql.NewQueryPlanner(opts, streamingpromql.NewMaximumSupportedVersionQueryPlanVersionProvider())
		require.NoError(t, err)
		mimirEngine, err := streamingpromql.NewEngine(opts, stats.NewQueryMetrics(nil), planner)
		require.NoError(t, err)

		prometheusEngine := promql.NewEngine(opts.PrometheusEngineOpts())

		return mimirEngine, prometheusEngine
	}
	opts := streamingpromql.NewTestEngineOpts()
	mimirEngine, prometheusEngine := makeEngines(t, opts, false)

	optsWithDelayedNameRemoval := streamingpromql.NewTestEngineOpts()
	mimirEngineWithDelayedNameRemoval, prometheusEngineWithDelayedNameRemoval := makeEngines(t, optsWithDelayedNameRemoval, true)

	testdataFS := os.DirFS("../testdata")
	testFiles, err := fs.Glob(testdataFS, "ours*/*.test")
	require.NoError(t, err)
	require.NotEmpty(t, testFiles)

	for _, testFile := range testFiles {
		t.Run(testFile, func(t *testing.T) {
			f, err := testdataFS.Open(testFile)
			require.NoError(t, err)
			defer f.Close()

			b, err := io.ReadAll(f)
			require.NoError(t, err)

			testScript := string(b)

			mimirEngineToTest := mimirEngine
			prometheusEngineToTest := prometheusEngine

			// switch to the alternate engines if we need delayed name removal
			if strings.Contains(testFile, "name_label_dropping") || strings.Contains(testFile, "delayed_name_removal_enabled") {
				mimirEngineToTest = mimirEngineWithDelayedNameRemoval
				prometheusEngineToTest = prometheusEngineWithDelayedNameRemoval
			}

			runTest := promqltest.RunTest
			if strings.HasPrefix(path.Base(testFile), "start_timestamp") {
				mimirEngineToTest = useStartTimestampsEngine{mimirEngineToTest}
				prometheusEngineToTest = useStartTimestampsEngine{prometheusEngineToTest}

				// The default test storage doesn't store start timestamps.
				runTest = func(t testing.TB, input string, engine promql.QueryEngine) {
					promqltest.RunTestWithStorage(t, input, engine, func(t testing.TB) storage.Storage {
						return promqltest.NewBuiltinTestStorage(t)
					})
				}
			}

			t.Run(mimirEngineName, func(t *testing.T) {
				runTest(t, testScript, mimirEngineToTest)
			})

			// Run the tests against Prometheus' engine to ensure our test cases are valid.
			t.Run(prometheusEngineName, func(t *testing.T) {
				if strings.HasPrefix(testFile, "ours-only") {
					t.Skip("disabled for Prometheus' engine due to bug in Prometheus' engine")
				}

				runTest(t, testScript, prometheusEngineToTest)
			})
		})
	}
}
