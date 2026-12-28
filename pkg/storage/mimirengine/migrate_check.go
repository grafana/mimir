// SPDX-License-Identifier: AGPL-3.0-only

package mimirengine

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// Block indexes can include series entirely outside the lookback. Use only series with imported samples.
type migrationCheck struct {
	names, metrics   map[string]struct{}
	series           labels.Labels
	timestamp        int64
	minTime, maxTime int64
	typ              chunkenc.ValueType
	f                float64
	h                *histogram.Histogram
	fh               *histogram.FloatHistogram
}

func (c *migrationCheck) observe(ls labels.Labels, typ chunkenc.ValueType, it chunkenc.Iterator) {
	ls.Range(func(l labels.Label) {
		if _, ok := c.names[l.Name]; !ok {
			c.names[strings.Clone(l.Name)] = struct{}{}
		}
		if l.Name == metricNameLabel {
			if _, ok := c.metrics[l.Value]; !ok {
				c.metrics[strings.Clone(l.Value)] = struct{}{}
			}
		}
	})
	if c.typ != chunkenc.ValNone {
		return
	}
	c.series = ls.Copy()
	c.typ = typ
	switch typ {
	case chunkenc.ValFloat:
		c.timestamp, c.f = it.At()
	case chunkenc.ValHistogram:
		c.timestamp, c.h = it.AtHistogram(nil)
	case chunkenc.ValFloatHistogram:
		c.timestamp, c.fh = it.AtFloatHistogram(nil)
	}
}

func (c *migrationCheck) verify(e *Engine) (err error) {
	if !e.Restored() || e.RestoredCheckpoint() == nil {
		return errors.New("migration checkpoint did not restore")
	}
	ctx := context.Background()
	// Label lookups visit each closed block interval, so bound them to actual sample times.
	q, err := e.ChunkQuerier(c.minTime, c.maxTime)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, q.Close()) }()
	names, _, err := q.LabelNames(ctx, nil)
	if err != nil {
		return err
	}
	if !slices.Equal(names, slices.Sorted(maps.Keys(c.names))) {
		return errors.New("label names differ from migrated series")
	}
	values, _, err := q.LabelValues(ctx, metricNameLabel, nil)
	if err != nil {
		return err
	}
	if !slices.Equal(values, slices.Sorted(maps.Keys(c.metrics))) {
		return errors.New("metric names differ from migrated series")
	}
	if c.typ == chunkenc.ValNone {
		return nil
	}
	// Constrain the probe to one series even when a metric has millions of series.
	var matchers []*labels.Matcher
	c.series.Range(func(l labels.Label) {
		matchers = append(matchers, labels.MustNewMatcher(labels.MatchEqual, l.Name, l.Value))
	})
	set := storage.NewSeriesSetFromChunkSeriesSet(q.Select(ctx, true, &storage.SelectHints{Start: c.timestamp, End: c.timestamp}, matchers...))
	for set.Next() {
		s := set.At()
		if !labels.Equal(s.Labels(), c.series) {
			continue
		}
		it := s.Iterator(nil)
		if it.Seek(c.timestamp) == c.typ && it.AtT() == c.timestamp {
			switch c.typ {
			case chunkenc.ValFloat:
				_, v := it.At()
				if math.Float64bits(v) == math.Float64bits(c.f) {
					return nil
				}
			case chunkenc.ValHistogram:
				_, v := it.AtHistogram(nil)
				if v.Equals(c.h) {
					return nil
				}
			case chunkenc.ValFloatHistogram:
				_, v := it.AtFloatHistogram(nil)
				if v.Equals(c.fh) {
					return nil
				}
			}
		}
		return errors.Join(errors.New("migration probe sample mismatch"), it.Err())
	}
	return errors.Join(errors.New("migration probe series missing"), set.Err())
}
