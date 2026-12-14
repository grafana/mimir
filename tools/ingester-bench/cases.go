// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"fmt"
	"log"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/grafana/mimir/pkg/ingester/client"
)

var readCases = []string{
	"LabelNames/unfiltered-recent", "LabelNames/unfiltered-history", "LabelNames/oldest", "LabelNames/metric", "LabelNames/cross-metric",
	"LabelValues/metric-names", "LabelValues/unfiltered", "LabelValues/oldest", "LabelValues/metric", "LabelValues/filtered", "LabelValues/cross-metric",
	"QueryStream/small", "QueryStream/large", "QueryStream/history", "QueryStream/oldest", "QueryStream/cross-metric", "QueryStream/sharded",
	"ActiveSeries/metric", "ActiveSeries/cross-metric",
	"LabelNamesAndValues/in-memory", "LabelNamesAndValues/active",
	"LabelValuesCardinality/in-memory", "LabelValuesCardinality/active",
	"MetricsForLabelMatchers/metric", "MetricsForLabelMatchers/regex",
	"QueryExemplars/metric", "UserStats",
}

func selectCases(cfg config) ([]string, error) {
	if cfg.readCases == "" {
		return nil, nil
	}
	if cfg.caseDuration <= 0 {
		return nil, fmt.Errorf("-case-duration must be positive")
	}
	if cfg.readScales != "" || cfg.queryScale != 1 {
		return nil, fmt.Errorf("-read-cases cannot be combined with -read-scales or -query-scale")
	}
	var selected []string
	for _, filter := range strings.Split(cfg.readCases, ",") {
		found := false
		for _, name := range readCases {
			if filter == "all" || filter == name || strings.HasPrefix(name, filter+"/") {
				found = true
				if !slices.Contains(selected, name) {
					selected = append(selected, name)
				}
			}
		}
		if !found {
			return nil, fmt.Errorf("unknown read case %q (see -list-read-cases)", filter)
		}
	}
	return selected, nil
}

// Keep the tenant fixed so that its size doesn't explain differences between cases.
func (g *queryGen) caseRequest(name string, n int) *request {
	rpc, shape, _ := strings.Cut(name, "/")
	t := g.world.tenants[0]
	metrics := g.bySize[t]
	m := metrics[len(metrics)-1]
	switch shape {
	case "small":
		m = metrics[n%max(1, len(metrics)/2)]
	case "metric", "filtered":
		m = metrics[n%len(metrics)]
	}
	metric := m.name
	if m.kind == kindClassicHistogram {
		metric += "_bucket"
	}
	end := g.now()
	start := max(g.dataStart(), end-g.retention)
	switch {
	case shape == "oldest":
		end = min(end, start+5*minute)
	case rpc == "LabelValues", shape == "history", shape == "unfiltered-history", name == "LabelNames/cross-metric":
		// These lookups span the available history, including closed blocks.
	default:
		start = max(start, end-5*minute)
	}
	label := m.churnLabel
	method := client.IN_MEMORY
	matchers := []*client.LabelMatcher{{Name: "__name__", Type: client.EQUAL, Value: metric}}
	switch shape {
	case "oldest":
		if rpc != "QueryStream" {
			matchers = nil
		}
	case "metric-names":
		label = "__name__"
		matchers = nil
	case "unfiltered", "unfiltered-recent", "unfiltered-history":
		matchers = nil
	case "filtered", "cross-metric":
		// Slot zero carries the first value of every label, including on sparsely populated metrics.
		selector := &client.LabelMatcher{Type: client.EQUAL, Name: m.churnLabel, Value: churnValue(0, g.world.generation(m, 0, end))}
		if len(m.labels) > 0 {
			l := m.labels[0]
			selector.Name, selector.Value = l.name, l.values[0]
		}
		if shape == "cross-metric" {
			matchers = nil
		}
		matchers = append(matchers, selector)
	case "sharded":
		matchers = append(matchers, &client.LabelMatcher{Name: "__query_shard__", Type: client.EQUAL, Value: fmt.Sprintf("%d_of_8", n%8+1)})
	case "regex":
		matchers = []*client.LabelMatcher{{Name: "__name__", Type: client.REGEX_MATCH, Value: "metric_0.*"}}
	case "active":
		method = client.ACTIVE
	}
	req := newRead(rpc, t.id, start, end, matchers, label, method)
	req.api = name
	return req
}

// CaseReport measures the whole process including ingestion. The ingest-only case
// gives a baseline without assuming that background work is constant.
type CaseReport struct {
	Name           string    `json:"name"`
	CPUProfiles    []string  `json:"cpu_profiles,omitempty"`
	Seconds        float64   `json:"seconds"`
	CPUCores       []float64 `json:"cpu_cores"`
	AllocBytesPerS []float64 `json:"alloc_bytes_per_second"`
}

// Synchronous reads let even a slow case finish without queuing or dropping the next request.
func (d *driver) runCases(ctx context.Context, cfg config, cases []string) ([]CaseReport, error) {
	var reports []CaseReport
	for _, name := range append([]string{"ingest-only"}, cases...) {
		log.Printf("measuring %s for %s", name, cfg.caseDuration)
		s := newSampler(d.ingesters, d.feed)
		s.snapshot(&s.start)
		s.startAt = time.Now()
		report := CaseReport{Name: name}
		var profiles sync.WaitGroup
		seconds := min(cfg.cpuProfileSeconds, int(cfg.caseDuration/time.Second)/2)
		if seconds > 0 {
			report.CPUProfiles = make([]string, len(d.ingesters))
			for i, ing := range d.ingesters {
				profiles.Go(func() {
					path := filepath.Join(cfg.out, fmt.Sprintf("cpu-%s-%c.pb.gz", safeName(name), 'a'+i))
					if err := ing.profile("profile", path, seconds); err != nil {
						log.Printf("%s %s CPU profile: %v", name, ing.name, err)
					} else {
						report.CPUProfiles[i] = filepath.Base(path)
					}
				})
			}
		}
		if name == "ingest-only" {
			sleep(ctx, cfg.caseDuration)
		} else {
			for n := 0; ctx.Err() == nil && (n == 0 || time.Since(s.startAt) < cfg.caseDuration); n++ {
				d.compare(ctx, d.gen.caseRequest(name, n), nil, 0)
			}
		}
		profiles.Wait()
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		s.snapshot(&s.end)
		s.endAt = time.Now()
		d.recorder.phase(name, s.startAt, s.endAt)
		report.Seconds = s.endAt.Sub(s.startAt).Seconds()
		for i, ing := range d.ingesters {
			for _, key := range []string{"process_cpu_seconds_total", "go_memstats_alloc_bytes_total"} {
				if _, ok := s.start[i][key]; !ok {
					return nil, fmt.Errorf("%s: missing initial %s for %s", name, key, ing.name)
				}
				if _, ok := s.end[i][key]; !ok {
					return nil, fmt.Errorf("%s: missing final %s for %s", name, key, ing.name)
				}
			}
			r := s.resources(i)
			report.CPUCores = append(report.CPUCores, r.CPUCores)
			report.AllocBytesPerS = append(report.AllocBytesPerS, r.AllocBytesPerS)
		}
		reports = append(reports, report)
		log.Printf("%s CPU cores %.3f, allocated bytes/s %.0f", name, report.CPUCores, report.AllocBytesPerS)
		if stats := d.stats[name]; stats != nil {
			log.Printf("%s compared=%d awaiting retry=%d", name, stats.compared, stats.compared-stats.match)
			for i, l := range stats.latencies {
				q := latency(l)
				log.Printf("%s %s n=%d p50=%.3fms p99=%.3fms max=%.3fms errors=%d", name, d.ingesters[i].name, q.Count, q.P50, q.P99, q.Max, stats.errors[i])
			}
		}
	}
	return reports, nil
}
