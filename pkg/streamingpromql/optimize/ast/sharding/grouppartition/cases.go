// SPDX-License-Identifier: AGPL-3.0-only

package grouppartition

import (
	"slices"
	"time"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"

	"github.com/grafana/mimir/pkg/frontend/querymiddleware/testdatagen"
)

// ScrapeInterval is the sample interval of every synthetic series.
const ScrapeInterval = 30 * time.Second

// Case is one synthetic query shape. All data and names are synthetic.
type Case struct {
	ID, Title, Query string
	Known            []storage.Series // Series present in the label metadata snapshot.
	Late             []storage.Series // Series created after the snapshot: only the catch-all leg sees their values.
}

// All returns every series of the case.
func (c Case) All() []storage.Series {
	return append(slices.Clone(c.Known), c.Late...)
}

// window generates synthetic series with one sample per ScrapeInterval in [from, to].
type window struct{ from, to time.Time }

func (w window) counter(l labels.Labels, perStep float64) storage.Series {
	return testdatagen.NewSeries(l, w.from, w.to, ScrapeInterval, testdatagen.Factor(perStep))
}

func (w window) gauge(l labels.Labels, v float64) storage.Series {
	return testdatagen.NewSeries(l, w.from, w.to, ScrapeInterval, func(int64) float64 { return v })
}

// wave cycles through 0..period-1, one step per sample, starting at seed.
func (w window) wave(l labels.Labels, seed int64, period int64) storage.Series {
	start := w.from.UnixMilli()
	return testdatagen.NewSeries(l, w.from, w.to, ScrapeInterval, func(ts int64) float64 {
		return float64(((ts-start)/ScrapeInterval.Milliseconds() + seed) % period)
	})
}

func (w window) nativeHistogram(l labels.Labels, perStep float64) storage.Series {
	return testdatagen.NewNativeHistogramSeries(l, w.from, w.to, ScrapeInterval, testdatagen.Factor(perStep))
}

func lbls(kv ...string) labels.Labels { return labels.FromStrings(kv...) }

type builder struct {
	id    string
	build func(window) Case
}

func builders() []builder {
	return []builder{
		{"1a", case01a}, {"1b", case01b}, {"2a", case02a}, {"3a", case03a}, {"4a", case04a},
		{"5a", case05a}, {"6a", case06a}, {"7a", case07a}, {"8a", case08a}, {"8b", case08b},
		{"9a", case09a}, {"10a", case10a}, {"11a", case11a}, {"12a", case12a},
	}
}

// Cases returns every case with data in [from, to]; queries are meant to be evaluated at to.
func Cases(from, to time.Time) []Case {
	var out []Case
	for _, b := range builders() {
		out = append(out, b.build(window{from: from, to: to}))
	}
	return out
}

// CaseByID returns one case with data in [from, to].
func CaseByID(id string, from, to time.Time) (Case, bool) {
	for _, b := range builders() {
		if b.id == id {
			return b.build(window{from: from, to: to}), true
		}
	}
	return Case{}, false
}
