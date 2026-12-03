// SPDX-License-Identifier: AGPL-3.0-only

// cardinalityfixture-push pushes a generated tenant (see pkg/util/test/cardinalityfixture) to Mimir by remote write,
// and compares a label values cardinality answer for __name__ with the generator's counts.
package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/test/cardinalityfixture"
)

func main() {
	var (
		mode        = flag.String("mode", "push", "push or compare")
		url         = flag.String("url", "http://localhost:42100/api/v1/push", "Remote write URL.")
		tenant      = flag.String("tenant", "topn", "Tenant ID.")
		batch       = flag.Int("batch", 5000, "Series per remote write request.")
		concurrency = flag.Int("concurrency", 8, "Concurrent remote write requests.")
		answer      = flag.String("answer", "", "compare: a label values cardinality JSON answer for __name__.")
	)
	flag.Parse()

	cfg, err := cardinalityfixture.ConfigFromEnv("CARDINALITY_FIXTURE")
	if err != nil {
		log.Fatal(err)
	}
	// The ring places the series; one generator partition holds the whole tenant.
	cfg.Partitions = 1
	t, err := cardinalityfixture.Generate(cfg)
	if err != nil {
		log.Fatal(err)
	}

	switch *mode {
	case "push":
		push(t, *url, *tenant, *batch, *concurrency)
	case "compare":
		if err := compare(t, *answer); err != nil {
			log.Fatal(err)
		}
	default:
		log.Fatalf("unknown mode %q", *mode)
	}
}

func push(t *cardinalityfixture.Tenant, url, tenant string, batch, concurrency int) {
	start := time.Now()
	now := time.Now().UnixMilli()
	reqs := make(chan []mimirpb.PreallocTimeseries, concurrency)
	var wg sync.WaitGroup
	for range concurrency {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ts := range reqs {
				send(url, tenant, ts)
			}
		}()
	}
	var ts []mimirpb.PreallocTimeseries
	total := 0
	for i, s := range t.Series {
		name := t.Name(uint32(i))
		for n := range s {
			ts = append(ts, mimirpb.PreallocTimeseries{TimeSeries: &mimirpb.TimeSeries{
				Labels: mimirpb.FromLabelsToLabelAdapters(labels.FromStrings(
					model.MetricNameLabel, name,
					"job", "job-"+strconv.Itoa(i%16),
					"instance", strconv.Itoa(int(n)),
				)),
				Samples: []mimirpb.Sample{{TimestampMs: now, Value: 1}},
			}})
			total++
			if len(ts) >= batch {
				reqs <- ts
				ts = nil
			}
		}
	}
	if len(ts) > 0 {
		reqs <- ts
	}
	close(reqs)
	wg.Wait()
	log.Printf("pushed %d series under %d names in %s", total, len(t.Series), time.Since(start))
}

func send(url, tenant string, ts []mimirpb.PreallocTimeseries) {
	req := mimirpb.WriteRequest{Timeseries: ts, Source: mimirpb.API}
	data, err := req.Marshal()
	if err != nil {
		log.Fatal(err)
	}
	for attempt := 0; ; attempt++ {
		r, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url, bytes.NewReader(snappy.Encode(nil, data)))
		if err != nil {
			log.Fatal(err)
		}
		r.Header.Set("Content-Encoding", "snappy")
		r.Header.Set("Content-Type", "application/x-protobuf")
		r.Header.Set("X-Prometheus-Remote-Write-Version", "0.1.0")
		r.Header.Set("X-Scope-OrgID", tenant)
		resp, err := http.DefaultClient.Do(r)
		if err == nil {
			body, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode/100 == 2 {
				return
			}
			err = fmt.Errorf("status %d: %s", resp.StatusCode, body)
		}
		if attempt == 5 {
			log.Fatalf("push failed: %v", err)
		}
		log.Printf("push attempt %d failed, retrying: %v", attempt, err)
		time.Sleep(time.Second << attempt)
	}
}

type labelValuesAnswer struct {
	SeriesCountTotal uint64 `json:"series_count_total"`
	Labels           []struct {
		LabelName        string `json:"label_name"`
		LabelValuesCount uint64 `json:"label_values_count"`
		SeriesCount      uint64 `json:"series_count"`
		Cardinality      []struct {
			LabelValue  string `json:"label_value"`
			SeriesCount uint64 `json:"series_count"`
		} `json:"cardinality"`
	} `json:"labels"`
}

// compare checks the answer's rows against the generator's top rows: same names in the same order, same counts.
func compare(t *cardinalityfixture.Tenant, path string) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var a labelValuesAnswer
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	if len(a.Labels) != 1 {
		return fmt.Errorf("expected one label, got %d", len(a.Labels))
	}
	type row struct {
		name  string
		count uint64
	}
	truth := make([]row, len(t.Series))
	for i, s := range t.Series {
		truth[i] = row{t.Name(uint32(i)), uint64(s)}
	}
	slices.SortFunc(truth, func(x, y row) int {
		if c := cmp.Compare(y.count, x.count); c != 0 {
			return c
		}
		return cmp.Compare(x.name, y.name)
	})
	l := a.Labels[0]
	fmt.Printf("answer: series_count_total=%d label_values_count=%d series_count=%d rows=%d; truth: series=%d names=%d\n",
		a.SeriesCountTotal, l.LabelValuesCount, l.SeriesCount, len(l.Cardinality), t.TotalSeries(), len(t.Series))
	mismatches := 0
	for i, c := range l.Cardinality {
		if i >= len(truth) || c.LabelValue != truth[i].name || c.SeriesCount != truth[i].count {
			if mismatches < 5 {
				fmt.Printf("row %d: answer %s=%d, truth %s=%d\n", i, c.LabelValue, c.SeriesCount, truth[i].name, truth[i].count)
			}
			mismatches++
		}
	}
	fmt.Printf("rows compared=%d mismatches=%d\n", len(l.Cardinality), mismatches)
	return nil
}
