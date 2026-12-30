// SPDX-License-Identifier: AGPL-3.0-only

package compartments

import (
	"fmt"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/mimirpb"
)

func newTestRouter(numCompartments int) *TopicRouter {
	return NewTopicRouter(numCompartments, func(readCompartmentID int) string {
		return ReplaceReadCompartment("mimir-rc-<read-compartment-id>", readCompartmentID)
	})
}

func TestTopicRouter_TopicForCompartment(t *testing.T) {
	r := newTestRouter(3)
	require.Equal(t, 3, r.NumCompartments())
	assert.Equal(t, "mimir-rc-0", r.TopicForCompartment(0))
	assert.Equal(t, "mimir-rc-1", r.TopicForCompartment(1))
	assert.Equal(t, "mimir-rc-2", r.TopicForCompartment(2))
}

func TestTopicRouter_Topics(t *testing.T) {
	r := newTestRouter(3)
	assert.Equal(t, []string{"mimir-rc-0", "mimir-rc-1", "mimir-rc-2"}, r.Topics())

	// The returned slice is a copy: mutating it must not affect the router.
	r.Topics()[0] = "mutated"
	assert.Equal(t, "mimir-rc-0", r.TopicForCompartment(0))
}

func TestRouter_CompartmentForMetric(t *testing.T) {
	r := newTestRouter(4)

	t.Run("deterministic", func(t *testing.T) {
		first := r.CompartmentForMetric("user-1", "metric_name")
		for i := 0; i < 100; i++ {
			assert.Equal(t, first, r.CompartmentForMetric("user-1", "metric_name"))
		}
	})

	t.Run("always within bounds", func(t *testing.T) {
		for i := 0; i < 1000; i++ {
			id := r.CompartmentForMetric("user-1", "metric_"+strconv.Itoa(i))
			assert.GreaterOrEqual(t, id, 0)
			assert.Less(t, id, r.NumCompartments())
		}
	})

	t.Run("consistent with TopicForMetric", func(t *testing.T) {
		for i := 0; i < 100; i++ {
			name := "metric_" + strconv.Itoa(i)
			assert.Equal(t, r.TopicForCompartment(r.CompartmentForMetric("user-1", name)), r.TopicForMetric("user-1", name))
		}
	})
}

func TestRouter_ClassicHistogramSuffixes(t *testing.T) {
	const userID = "user-1"
	r := NewRouter(16)

	t.Run("classic histogram suffixes route to the same compartment as the base name", func(t *testing.T) {
		for i := 0; i < 1000; i++ {
			base := "http_request_duration_seconds_" + strconv.Itoa(i)
			want := r.CompartmentForMetric(userID, base)
			for _, suffix := range []string{"_bucket", "_sum", "_count"} {
				name := base + suffix
				require.Equal(t, want, r.CompartmentForMetric(userID, name), "metric %s", name)
				series := mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, name, "le", "0.5"))
				require.Equal(t, want, r.CompartmentForSeries(userID, name, series), "series %s", name)
				exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, name)}
				require.Equal(t, []int{want}, r.CompartmentsForMatchers(userID, exact), "matcher %s", name)
			}
			re := []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, model.MetricNameLabel, base+"_(bucket|sum|count)")}
			require.Equal(t, []int{want}, r.CompartmentsForMatchers(userID, re), "regexp for %s", base)
		}
	})

	t.Run("routingMetricName edge cases", func(t *testing.T) {
		cases := map[string]string{
			"foo_bucket":     "foo",
			"foo_sum":        "foo",
			"foo_count":      "foo",
			"foo_sum_bucket": "foo_sum",
			"_bucket":        "_bucket",
			"_sum":           "_sum",
			"_count":         "_count",
			"foo_total":      "foo_total",
			"foo_buckets":    "foo_buckets",
			"foo_summary":    "foo_summary",
			"foo_counter":    "foo_counter",
			"bucket":         "bucket",
			"":               "",
		}
		for in, want := range cases {
			assert.Equal(t, want, routingMetricName(in), "input %q", in)
		}
	})
}

func TestRoutingMetricName_Inlined(t *testing.T) {
	out, err := exec.Command("go", "build", "-gcflags=-m", ".").CombinedOutput()
	require.NoError(t, err, string(out))
	assert.Contains(t, string(out), "inlining call to routingMetricName", "routingMetricName is on the hot write path and must stay within Go's inline budget")
}

func TestRouter_CompartmentsForMatchers(t *testing.T) {
	const (
		numCompartments = 4
		userID          = "user-1"
	)
	r := newTestRouter(numCompartments)

	eq := func(name, value string) *labels.Matcher { return labels.MustNewMatcher(labels.MatchEqual, name, value) }
	re := func(name, value string) *labels.Matcher {
		return labels.MustNewMatcher(labels.MatchRegexp, name, value)
	}
	neq := func(name, value string) *labels.Matcher {
		return labels.MustNewMatcher(labels.MatchNotEqual, name, value)
	}

	t.Run("exact __name__ matcher pins to the routing compartment", func(t *testing.T) {
		want := r.CompartmentForMetric(userID, "my_metric")
		got := r.CompartmentsForMatchers(userID, []*labels.Matcher{eq(model.MetricNameLabel, "my_metric"), eq("job", "x")})
		assert.Equal(t, []int{want}, got)
	})

	t.Run("enumerable regexp __name__ targets the union of the matched names' compartments", func(t *testing.T) {
		names := []string{"metric_a", "metric_b", "metric_c", "metric_d", "metric_e"}
		want := map[int]struct{}{}
		for _, n := range names {
			want[r.CompartmentForMetric(userID, n)] = struct{}{}
		}

		got := r.CompartmentsForMatchers(userID, []*labels.Matcher{re(model.MetricNameLabel, strings.Join(names, "|"))})
		assert.Len(t, got, len(want), "should return one entry per distinct compartment")
		gotSet := map[int]struct{}{}
		for _, c := range got {
			gotSet[c] = struct{}{}
		}
		assert.Equal(t, want, gotSet)
	})

	t.Run("exact matcher wins over a regexp set", func(t *testing.T) {
		want := r.CompartmentForMetric(userID, "metric_a")
		got := r.CompartmentsForMatchers(userID, []*labels.Matcher{eq(model.MetricNameLabel, "metric_a"), re(model.MetricNameLabel, "metric_a|metric_b|metric_c")})
		assert.Equal(t, []int{want}, got)
	})

	t.Run("conflicting exact names pin to the first one (the query matches no series anyway)", func(t *testing.T) {
		want := r.CompartmentForMetric(userID, "metric_a")
		got := r.CompartmentsForMatchers(userID, []*labels.Matcher{eq(model.MetricNameLabel, "metric_a"), eq(model.MetricNameLabel, "metric_b")})
		assert.Equal(t, []int{want}, got)
	})

	t.Run("queries that cannot be restricted return all compartments", func(t *testing.T) {
		allCompartments := []int{0, 1, 2, 3}
		cases := map[string][]*labels.Matcher{
			"no matchers":         nil,
			"no __name__ matcher": {eq("job", "x")},
			"unbounded regex":     {re(model.MetricNameLabel, "foo.*")},
			"negative __name__":   {neq(model.MetricNameLabel, "x")},
		}
		for name, matchers := range cases {
			t.Run(name, func(t *testing.T) {
				assert.Equal(t, allCompartments, r.CompartmentsForMatchers(userID, matchers))
			})
		}
	})
}

func TestRouter_TopicForMetric(t *testing.T) {
	t.Run("the same metric may map to different compartments for different tenants", func(t *testing.T) {
		r := newTestRouter(16)
		differ := false
		for i := 0; i < 100; i++ {
			a := r.CompartmentForMetric("user-a-"+strconv.Itoa(i), "the_metric")
			b := r.CompartmentForMetric("user-b-"+strconv.Itoa(i), "the_metric")
			if a != b {
				differ = true
				break
			}
		}
		assert.True(t, differ, "expected the tenant to affect the compartment assignment")
	})

	t.Run("all compartments are used given enough distinct metrics", func(t *testing.T) {
		const numCompartments = 8
		r := newTestRouter(numCompartments)
		seen := make(map[int]struct{})
		for i := 0; i < 10000 && len(seen) < numCompartments; i++ {
			seen[r.CompartmentForMetric("user-1", fmt.Sprintf("metric_%d", i))] = struct{}{}
		}
		assert.Len(t, seen, numCompartments)
	})
}

func TestNewRouter(t *testing.T) {
	const numCompartments = 4
	r := NewRouter(numCompartments)
	withTopics := newTestRouter(numCompartments)

	assert.Equal(t, numCompartments, r.NumCompartments())

	t.Run("routes identically to a topic-aware router", func(t *testing.T) {
		for i := 0; i < 1000; i++ {
			name := "metric_" + strconv.Itoa(i)
			assert.Equal(t, withTopics.CompartmentForMetric("user-1", name), r.CompartmentForMetric("user-1", name))
		}
	})

	t.Run("CompartmentsForMatchers narrows and fans out", func(t *testing.T) {
		exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, "the_metric")}
		assert.Equal(t, []int{r.CompartmentForMetric("user-1", "the_metric")}, r.CompartmentsForMatchers("user-1", exact))

		none := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "job", "test")}
		assert.ElementsMatch(t, []int{0, 1, 2, 3}, r.CompartmentsForMatchers("user-1", none))
	})
}

func BenchmarkRoutingMetricName(b *testing.B) {
	workloads := map[string][]string{
		"non_histogram": {
			"http_requests_total",
			"node_cpu_seconds_total",
			"process_resident_memory_bytes",
			"up",
			"go_goroutines",
			"kube_pod_status_phase",
			"container_memory_limit",
			"grpc_server_started_total",
		},
		"bucket": {
			"http_request_duration_seconds_bucket",
			"grpc_server_handling_seconds_bucket",
			"db_query_duration_seconds_bucket",
			"request_size_bytes_bucket",
		},
		"sum_and_count": {
			"http_request_duration_seconds_sum",
			"http_request_duration_seconds_count",
			"grpc_server_handling_seconds_sum",
			"grpc_server_handling_seconds_count",
		},
		"mixed": {
			"http_requests_total",
			"http_request_duration_seconds_bucket",
			"http_request_duration_seconds_bucket",
			"http_request_duration_seconds_bucket",
			"http_request_duration_seconds_sum",
			"http_request_duration_seconds_count",
			"node_cpu_seconds_total",
			"process_resident_memory_bytes",
			"up",
			"container_memory_limit",
		},
	}
	var sink string
	for name, inputs := range workloads {
		b.Run(name, func(b *testing.B) {
			for i := 0; b.Loop(); i++ {
				sink = routingMetricName(inputs[i%len(inputs)])
			}
		})
	}
	_ = sink
}

func BenchmarkRouter_CompartmentForMetric(b *testing.B) {
	names := make([]string, 1024)
	for i := range names {
		names[i] = "metric_" + strconv.Itoa(i)
	}
	for _, n := range []int{16, 256} {
		r := NewRouter(n)
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			for i := 0; b.Loop(); i++ {
				r.CompartmentForMetric("user-1", names[i%len(names)])
			}
		})
	}
}

func TestBuildSlotTable(t *testing.T) {
	for _, n := range []int{1, 2, 3, 5, 16, 255, 256} {
		t.Run(fmt.Sprintf("N=%d", n), func(t *testing.T) {
			table := buildSlotTable(n)

			count := make([]int, n)
			for _, c := range table {
				require.Less(t, int(c), n)
				count[c]++
			}
			for id, got := range count {
				want := numSlots / n
				if id < numSlots%n {
					want++
				}
				require.Equal(t, want, got, "compartment %d", id)
			}

			if n == MaxReadCompartments {
				return
			}
			next := buildSlotTable(n + 1)
			moved := 0
			for s := range table {
				if next[s] != table[s] {
					require.Equal(t, uint8(n), next[s], "slot %d moved to an old compartment", s)
					moved++
				}
			}
			require.Equal(t, numSlots/(n+1), moved, "only the fair share of the new compartment moves")
		})
	}
}

func TestNewEpochRouter_Migration(t *testing.T) {
	const userID = "user-1"
	from, to := NewRouter(4), NewRouter(6)
	migration := func(percent int) *Router {
		return NewEpochRouter(Epoch{Type: EpochTypeMigration, FromReadCompartments: 4, ToReadCompartments: 6, MigratedPercent: percent})
	}
	m0, m25, m50, m100 := migration(0), migration(25), migration(50), migration(100)

	assert.Equal(t, 6, m0.NumCompartments())
	assert.Equal(t, []int{0, 1, 2, 3, 4, 5}, m0.CompartmentsForMatchers(userID, nil))

	movingSeries, moved25, moved50 := 0, 0, 0
	for i := 0; i < 1000; i++ {
		name := "metric_" + strconv.Itoa(i)
		oldC, newC := from.CompartmentForMetric(userID, name), to.CompartmentForMetric(userID, name)

		exact := []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, model.MetricNameLabel, name)}
		want := []int{oldC}
		if newC != oldC {
			want = append(want, newC)
		}
		require.Equal(t, want, m50.CompartmentsForMatchers(userID, exact), "queries read the compartments of both counts")

		// Metadata has no series labels, so it moves only at 100%.
		require.Equal(t, oldC, m50.CompartmentForMetric(userID, name))
		require.Equal(t, newC, m100.CompartmentForMetric(userID, name))

		for j := 0; j < 20; j++ {
			series := mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, name, "instance", strconv.Itoa(j)))
			require.Equal(t, oldC, m0.CompartmentForSeries(userID, name, series))
			require.Equal(t, newC, m100.CompartmentForSeries(userID, name, series))
			if oldC == newC {
				require.Equal(t, oldC, m50.CompartmentForSeries(userID, name, series))
				continue
			}

			movingSeries++
			c25, c50 := m25.CompartmentForSeries(userID, name, series), m50.CompartmentForSeries(userID, name, series)
			require.Contains(t, []int{oldC, newC}, c50)
			if c25 == newC {
				moved25++
				require.Equal(t, newC, c50, "series %v moved at 25%% but not at 50%%", series)
			}
			if c50 == newC {
				moved50++
			}
		}
	}
	require.Positive(t, movingSeries)
	assert.InDelta(t, 0.25, float64(moved25)/float64(movingSeries), 0.03)
	assert.InDelta(t, 0.5, float64(moved50)/float64(movingSeries), 0.03)
}

func TestRouter_CompartmentForSeries_Static(t *testing.T) {
	r := NewRouter(16)
	for i := 0; i < 1000; i++ {
		name := "metric_" + strconv.Itoa(i)
		series := mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, name, "instance", strconv.Itoa(i)))
		require.Equal(t, r.CompartmentForMetric("user-1", name), r.CompartmentForSeries("user-1", name, series))
	}
}

// TestRouter_Golden fails when the hash, the mixer or the slot table build changes, which would move
// series between compartments.
func TestRouter_Golden(t *testing.T) {
	var got []string
	for _, n := range []int{2, 3, 16, 256} {
		r := NewRouter(n)
		for _, name := range []string{"up", "metric_1", "metric_2", "http_requests_total"} {
			got = append(got, fmt.Sprintf("%d/%s=%d", n, name, r.CompartmentForMetric("user-1", name)))
		}
	}
	assert.Equal(t, []string{
		"2/up=0", "2/metric_1=1", "2/metric_2=1", "2/http_requests_total=0",
		"3/up=2", "3/metric_1=1", "3/metric_2=1", "3/http_requests_total=0",
		"16/up=2", "16/metric_1=10", "16/metric_2=15", "16/http_requests_total=0",
		"256/up=160", "256/metric_1=163", "256/metric_2=76", "256/http_requests_total=32",
	}, got)
}

func BenchmarkBuildSlotTable(b *testing.B) {
	for _, n := range []int{16, 256} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			for b.Loop() {
				buildSlotTable(n)
			}
		})
	}
	b.Run("migration 255 to 256", func(b *testing.B) {
		for b.Loop() {
			NewEpochRouter(Epoch{Type: EpochTypeMigration, FromReadCompartments: 255, ToReadCompartments: 256, MigratedPercent: 50})
		}
	})
}

func BenchmarkRouter_CompartmentForSeries(b *testing.B) {
	series := make([][]mimirpb.LabelAdapter, 1024)
	for i := range series {
		series[i] = mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(model.MetricNameLabel, "metric_"+strconv.Itoa(i%64), "instance", strconv.Itoa(i), "job", "benchmark"))
	}
	routers := map[string]*Router{
		"static N=16":      NewRouter(16),
		"migration 16->17": NewEpochRouter(Epoch{Type: EpochTypeMigration, FromReadCompartments: 16, ToReadCompartments: 17, MigratedPercent: 50}),
		"migration 8->16":  NewEpochRouter(Epoch{Type: EpochTypeMigration, FromReadCompartments: 8, ToReadCompartments: 16, MigratedPercent: 50}),
	}
	for name, r := range routers {
		b.Run(name, func(b *testing.B) {
			for i := 0; b.Loop(); i++ {
				s := series[i%len(series)]
				r.CompartmentForSeries("user-1", s[0].Value, s)
			}
		})
	}
}
