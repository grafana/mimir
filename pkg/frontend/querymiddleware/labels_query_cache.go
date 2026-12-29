// SPDX-License-Identifier: AGPL-3.0-only

package querymiddleware

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/grafana/dskit/cache"
	"github.com/grafana/dskit/tenant"
	"github.com/pkg/errors"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/prometheus/model/labels"
	v1 "github.com/prometheus/prometheus/web/api/v1"

	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/splitandcache"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/promqlext"
	"github.com/grafana/mimir/pkg/util/validation"
)

const (
	labelNamesQueryCachePrefix  = "ln:"
	labelValuesQueryCachePrefix = "lv:"

	stringParamSeparator = rune(0)
)

func newLabelsQueryCacheRoundTripper(
	cache cache.Cache,
	generator CacheKeyGenerator,
	limits Limits,
	next http.RoundTripper,
	logger log.Logger,
	reg prometheus.Registerer,
) http.RoundTripper {
	ttl := &labelsQueryTTL{
		limits: limits,
	}

	cacheKey := func(r *http.Request) (*GenericQueryCacheKey, error) {
		tenantIDs, err := tenant.TenantIDs(r.Context())
		if err != nil {
			return nil, err
		}
		// The cache key uses MinTime for a missing start and MaxTime for a missing end. The querier replaces them
		// with the default range instead, and adds a warning with that range to the response. Thus the response
		// must not be cached.
		if validation.SmallestPositiveNonZeroDurationPerTenant(tenantIDs, func(userID string) time.Duration { return limits.ForUser(userID).MetadataDefaultTimeRange() }) > 0 {
			params, err := util.ParseRequestFormWithoutConsumingBody(r)
			if err != nil {
				return nil, err
			}
			if params.Get("start") == "" || params.Get("end") == "" {
				return nil, ErrUnsupportedRequest
			}
		}
		return generator.LabelValues(r)
	}

	return newGenericQueryCacheRoundTripper(cache, cacheKey, ttl, next, logger, splitandcache.NewResultsCacheMetrics(queryTypeLabels, reg))
}

type labelsQueryTTL struct {
	limits Limits
}

func (c *labelsQueryTTL) ttl(userID string) time.Duration {
	return c.limits.ForUser(userID).ResultsCacheTTLForLabelsQuery()
}

func (g DefaultCacheKeyGenerator) LabelValues(r *http.Request) (*GenericQueryCacheKey, error) {
	labelValuesReq, err := g.codec.DecodeLabelsSeriesQueryRequest(r.Context(), r)
	if err != nil {
		return nil, err
	}

	// The codec decodes an explicit start or end of 0 to the same value as a missing start or end, but the querier
	// queries a different range for each. The cache key cannot hold the difference, so the response must not be cached.
	if labelValuesReq.GetStart() == 0 || labelValuesReq.GetEnd() == 0 {
		params, err := util.ParseRequestFormWithoutConsumingBody(r)
		if err != nil {
			return nil, err
		}
		if (labelValuesReq.GetStart() == 0 && params.Get("start") != "") || (labelValuesReq.GetEnd() == 0 && params.Get("end") != "") {
			return nil, ErrUnsupportedRequest
		}
	}

	var cacheKeyPrefix string
	switch labelValuesReq.(type) {
	case *PrometheusLabelNamesQueryRequest:
		cacheKeyPrefix = labelNamesQueryCachePrefix
	case *PrometheusLabelValuesQueryRequest:
		cacheKeyPrefix = labelValuesQueryCachePrefix
	}

	labelMatcherSets, err := parseRequestMatchersParam(
		map[string][]string{"match[]": labelValuesReq.GetLabelMatcherSets()},
		"match[]",
	)
	if err != nil {
		return nil, err
	}

	cacheKey := generateLabelsQueryRequestCacheKey(
		labelValuesReq.GetStartOrDefault(),
		labelValuesReq.GetEndOrDefault(),
		labelValuesReq.GetLabelName(),
		labelMatcherSets,
		labelValuesReq.GetLimit(),
	)

	return &GenericQueryCacheKey{
		CacheKey:       cacheKey,
		CacheKeyPrefix: cacheKeyPrefix,
	}, nil
}

func generateLabelsQueryRequestCacheKey(startTime, endTime int64, labelName string, matcherSets [][]*labels.Matcher, limit uint64) string {
	var (
		twoHoursMillis = (2 * time.Hour).Milliseconds()
		b              = strings.Builder{}
	)

	// Align start and end times to default block boundaries. The reason is that both TSDB (so the Mimir ingester)
	// and Mimir store-gateway query the label names and values out of blocks overlapping within the start and end
	// time. This means that for maximum granularity is the block.
	if startTime != v1.MinTime.UnixMilli() {
		if reminder := startTime % twoHoursMillis; reminder != 0 {
			startTime -= reminder
		}
	}
	if endTime != v1.MaxTime.UnixMilli() {
		if reminder := endTime % twoHoursMillis; reminder != 0 {
			endTime += twoHoursMillis - reminder
		}
	}

	// Add start and end time.
	fmt.Fprintf(&b, "%d", startTime)
	b.WriteRune(stringParamSeparator)
	fmt.Fprintf(&b, "%d", endTime)

	// Add label name (if any).
	if labelName != "" {
		b.WriteRune(stringParamSeparator)
		b.WriteString(labelName)
	}

	// Add matcher sets.
	b.WriteRune(stringParamSeparator)
	b.WriteString(util.MultiMatchersStringer(matcherSets).String())

	// if limit is set, then it will be a positive number
	if limit > 0 {
		b.WriteRune(stringParamSeparator)
		b.WriteString(strconv.Itoa(int(limit)))
	}

	return b.String()
}

func parseRequestMatchersParam(values url.Values, paramName string) ([][]*labels.Matcher, error) {
	matcherSets := make([][]*labels.Matcher, 0, len(values[paramName]))
	parser := promqlext.NewPromQLParser()

	for _, value := range values[paramName] {
		matchers, err := parser.ParseMetricSelector(value)
		if err != nil {
			return nil, errors.Wrapf(err, "invalid '%s' parameter", paramName)
		}
		matcherSets = append(matcherSets, matchers)
	}

	// Ensure stable sorting (improves query results cache hit ratio).
	for _, set := range matcherSets {
		slices.SortFunc(set, func(a, b *labels.Matcher) int {
			return compareLabelMatchers(a, b)
		})
	}

	slices.SortFunc(matcherSets, func(a, b []*labels.Matcher) int {
		idx := 0

		for ; idx < len(a) && idx < len(b); idx++ {
			if c := compareLabelMatchers(a[idx], b[idx]); c != 0 {
				return c
			}
		}

		// All label matchers are equal so far. Check which one has fewer matchers.
		if idx < len(b) {
			return -1
		}
		if idx < len(a) {
			return 1
		}
		return 0
	})

	return matcherSets, nil
}

func compareLabelMatchers(a, b *labels.Matcher) int {
	if a.Name != b.Name {
		return strings.Compare(a.Name, b.Name)
	}
	if a.Type != b.Type {
		return int(b.Type) - int(a.Type)
	}
	return strings.Compare(a.Value, b.Value)
}
