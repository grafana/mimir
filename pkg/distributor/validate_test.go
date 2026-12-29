// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/util/validation/validate_test.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package distributor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/go-kit/log"
	"github.com/gogo/protobuf/proto"
	"github.com/grafana/dskit/flagext"
	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/tracing"
	"github.com/grafana/dskit/user"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
	"golang.org/x/crypto/blake2b"
	grpcstatus "google.golang.org/grpc/status"
	golangproto "google.golang.org/protobuf/proto"

	"github.com/grafana/mimir/pkg/costattribution"
	"github.com/grafana/mimir/pkg/costattribution/costattributionmodel"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/retryafter"
	"github.com/grafana/mimir/pkg/util/rw2util"
	"github.com/grafana/mimir/pkg/util/validation"
)

// costAttributionOverridesForTest canonicalizes and hashes the given per-tenant cost-attribution
// limits and wraps them in Overrides with the provided defaults.
func costAttributionOverridesForTest(defaults validation.Limits, tenantLimits map[string]*validation.Limits) *validation.LimitsOverrides {
	for _, l := range tenantLimits {
		l.CostAttributionBaseTrackers.Canonicalize()
		l.AdditionalCostAttributionTrackers.Canonicalize()
		l.ComputeCostAttributionConfigHash()
	}
	return validation.NewLimitsOverrides(defaults, validation.NewMockTenantLimits(tenantLimits))
}

func TestValidateLabels(t *testing.T) {
	t.Parallel()

	const repeatsPerCase = 100

	const defaultUserID = "testUserDefault"
	const utf8UserID = "testUserUTF8"
	const truncatingUserID = "truncatingUserID"
	const droppingUserID = "droppingUserID"

	limits := prepareDefaultLimits()
	limits.MaxLabelValueLength = 25
	limits.MaxLabelNameLength = 25
	limits.MaxLabelNamesPerSeries = 4
	limits.MaxLabelNamesPerInfoSeries = 5
	limits.SeparateMetricsGroupLabel = "group"

	perTenant := map[string]*validation.Limits{}
	for _, userID := range []string{defaultUserID, utf8UserID, truncatingUserID, droppingUserID} {
		limits := *limits
		perTenant[userID] = &limits
	}
	perTenant[defaultUserID].NameValidationScheme = model.LegacyValidation
	perTenant[utf8UserID].NameValidationScheme = model.UTF8Validation

	require.NoError(t, perTenant[truncatingUserID].LabelValueLengthOverLimitStrategy.Set("truncate"))
	perTenant[truncatingUserID].MaxLabelValueLength = 75 // must be higher than validation.LabelValueHashLen
	require.NoError(t, perTenant[droppingUserID].LabelValueLengthOverLimitStrategy.Set("drop"))
	perTenant[droppingUserID].MaxLabelValueLength = 75 // must be higher than validation.LabelValueHashLen

	// defaultUserID and utf8UserID attribute cost by the "team" label.
	for _, userID := range []string{defaultUserID, utf8UserID} {
		perTenant[userID].MaxCostAttributionCardinality = 10
		perTenant[userID].CostAttributionBaseTrackers = costattributionmodel.TrackerConfigs{
			costattributionmodel.DefaultTrackerName: {Labels: costattributionmodel.Labels{{Input: "team"}}},
		}
	}
	overrides := func(limits *validation.Limits) *validation.LimitsOverrides {
		return costAttributionOverridesForTest(*limits, perTenant)
	}

	reg := prometheus.NewPedanticRegistry()
	careg := prometheus.NewRegistry()
	manager, err := costattribution.NewManager(5*time.Second, 10*time.Second, log.NewNopLogger(), overrides(limits), reg, careg)
	require.NoError(t, err)

	var logged logRecorder
	ds, ingesters, _, _ := prepare(t, prepConfig{
		numIngesters:       2,
		happyIngesters:     2,
		numDistributors:    1,
		limits:             limits,
		overrides:          overrides,
		reg:                reg,
		costAttributionMgr: manager,
		logger:             log.NewLogfmtLogger(&logged),
	})
	d := ds[0]

	newRequestBuffers := func() *util.RequestBuffers {
		return util.NewRequestBuffers(d.RequestBufferPool, util.TaintBuffersOnCleanUp([]byte("The beef is dead.")))
	}

	validationSchemes := []model.ValidationScheme{
		model.LegacyValidation,
		model.UTF8Validation,
	}

	// alwaysErr ensures this error is returned for legacy and utf8 validation.
	alwaysErr := func(err error) func(model.ValidationScheme) error {
		return func(model.ValidationScheme) error {
			return err
		}
	}

	// legacyErr ensures err is only returned when legacy validation scheme is used.
	legacyErr := func(err error) func(model.ValidationScheme) error {
		return func(scheme model.ValidationScheme) error {
			if scheme == model.LegacyValidation {
				return err
			}
			return nil
		}
	}

	testCases := []struct {
		name                     string
		metric                   model.Metric
		skipLabelNameValidation  bool
		skipLabelCountValidation bool
		customUserID             string
		wantErr                  func(model.ValidationScheme) error
		wantLabels               map[model.LabelName]model.LabelValue
		wantLog                  []string
	}{
		{
			name:                     "missing metric name",
			metric:                   map[model.LabelName]model.LabelValue{"team": "a"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr:                  alwaysErr(errors.New(noMetricNameMsgFormat)),
		},
		{
			name:                     "blank metric name",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: " ", "team": "a"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr:                  legacyErr(fmt.Errorf(invalidMetricNameMsgFormat, " ")),
		},
		{
			name:                     "metric name with invalid utf8",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "metric_name_with_\xb0_invalid_utf8_\xb0", "team": "a"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: alwaysErr(
				fmt.Errorf(invalidMetricNameMsgFormat, "metric_name_with__invalid_utf8_ (non-ascii characters removed)"),
			),
		},
		{
			name:                     "invalid label name with space",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "valid", "foo ": "bar", "team": "a"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: legacyErr(fmt.Errorf(
				invalidLabelMsgFormat,
				"foo ",
				mimirpb.FromLabelAdaptersToString(
					[]mimirpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "valid"},
						{Name: "foo ", Value: "bar"},
						{Name: "group", Value: "custom label"},
						{Name: "team", Value: "a"},
					},
				),
			)),
		},
		{
			name:                     "valid metric",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "valid", "team": "c"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
		},
		{
			name:                     "label name too long",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "badLabelName", "this_is_a_really_really_long_name_that_should_cause_an_error": "test_value_please_ignore", "team": "biz"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: alwaysErr(fmt.Errorf(
				labelNameTooLongMsgFormat,
				"this_is_a_really_really_long_name_that_should_cause_an_error",
				mimirpb.FromLabelAdaptersToString(
					[]mimirpb.LabelAdapter{
						{Name: "group", Value: "custom label"},
						{Name: "team", Value: "biz"},
						{Name: model.MetricNameLabel, Value: "badLabelName"},
						{Name: "this_is_a_really_really_long_name_that_should_cause_an_error", Value: "test_value_please_ignore"},
					},
				),
			)),
		},
		{
			name:                     "label value too long",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "badLabelValue", "much_shorter_name": "test_value_please_ignore_no_really_nothing_to_see_here", "team": "biz"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: alwaysErr(labelValueTooLongError{
				Label: labels.Label{Name: "much_shorter_name", Value: "test_value_please_ignore_no_really_nothing_to_see_here"},
				Limit: 25,
				Series: mimirpb.FromLabelAdaptersToString([]mimirpb.LabelAdapter{
					{Name: model.MetricNameLabel, Value: "badLabelValue"},
					{Name: "group", Value: "custom label"},
					{Name: "much_shorter_name", Value: "test_value_please_ignore_no_really_nothing_to_see_here"},
					{Name: "team", Value: "biz"},
				}),
			}),
		},
		{
			name:                     "label value too long gets truncated",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "badLabelValueToTruncate", "much_shorter_name": model.LabelValue(strings.Repeat("x", 80)), "team": "biz"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			customUserID:             truncatingUserID,
			wantLabels: map[model.LabelName]model.LabelValue{
				model.MetricNameLabel: "badLabelValueToTruncate",
				"team":                "biz",
				"group":               "custom label",
				"much_shorter_name":   "xxxx(hash:bd28a84572ce022f806b2cdc3942ce1aaf094d36062b83dc0f7557e0f995b359)",
			},
			wantLog: []string{
				"badLabelValueToTruncate",
				"label values were truncated and appended their hash value",
				"insight=true",
			},
		},
		{
			name:                     "label value too long gets dropped",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "badLabelValueToDrop", "much_shorter_name": model.LabelValue(strings.Repeat("x", 80)), "team": "biz"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			customUserID:             droppingUserID,
			wantLabels: map[model.LabelName]model.LabelValue{
				model.MetricNameLabel: "badLabelValueToDrop",
				"team":                "biz",
				"group":               "custom label",
				"much_shorter_name":   "(hash:bd28a84572ce022f806b2cdc3942ce1aaf094d36062b83dc0f7557e0f995b359)",
			},
			wantLog: []string{
				"badLabelValueToDrop",
				"label values were replaced by their hash value",
				"insight=true",
			},
		},
		{
			name:                     "too many labels",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo", "bar": "baz", "blip": "blop", "team": "plof"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: alwaysErr(fmt.Errorf(
				tooManyLabelsMsgFormat,
				tooManyLabelsArgs(
					[]mimirpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "foo"},
						{Name: "group", Value: "custom label"},
						{Name: "bar", Value: "baz"},
						{Name: "blip", Value: "blop"},
						{Name: "team", Value: "plof"},
					},
					limits.MaxLabelNamesPerSeries,
				)...,
			)),
		},
		{
			name: "valid info metric within limits",
			// *_info metrics have higher label limits.
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo_info", "bar": "baz", "blip": "blop", "team": "a"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
		},
		{
			name: "info metric too many labels",
			// *_info metrics have higher label limits.
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo_info", "bar": "baz", "blip": "blop", "blap": "blup", "team": "a"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: alwaysErr(fmt.Errorf(
				tooManyInfoLabelsMsgFormat,
				tooManyLabelsArgs(
					[]mimirpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "foo_info"},
						{Name: "group", Value: "custom label"},
						{Name: "bar", Value: "baz"},
						{Name: "blip", Value: "blop"},
						{Name: "blap", Value: "blup"},
						{Name: "team", Value: "a"},
					},
					limits.MaxLabelNamesPerInfoSeries,
				)...,
			)),
		},
		{
			name:                     "skip label count validation",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo", "bar": "baz", "blip": "blop", "team": "a"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: true,
		},
		{
			name:                     "skip label name validation",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo", "invalid%label&name": "bar", "team": "biz"},
			skipLabelNameValidation:  true,
			skipLabelCountValidation: false,
		},
		{
			name:                     "valid unicode label value",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo", "label1": "你好", "team": "plof"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
		},
		{
			name:                     "invalid utf8 label value",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo", "label1": "abc\xfe\xfddef", "team": "plof"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: alwaysErr(fmt.Errorf(
				invalidLabelValueMsgFormat,
				"label1", "abc\ufffddef", "foo",
			)),
		},
		{
			name:                     "invalid utf8 label value with name validation skipped",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo", "label1": "abc\xfe\xfddef"},
			skipLabelNameValidation:  true,
			skipLabelCountValidation: false,
		},
		{
			name:                     "emoji in label name",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "foo", "name😀": "value", "team": "b"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: legacyErr(fmt.Errorf(
				invalidLabelMsgFormat,
				"name😀",
				mimirpb.FromLabelAdaptersToString(
					[]mimirpb.LabelAdapter{
						{Name: model.MetricNameLabel, Value: "foo"},
						{Name: "group", Value: "custom label"},
						{Name: "name😀", Value: "value"},
						{Name: "team", Value: "b"},
					},
				),
			)),
		},
		{
			name:                     "emoji in metric name",
			metric:                   map[model.LabelName]model.LabelValue{model.MetricNameLabel: "name😀", "team": "b"},
			skipLabelNameValidation:  false,
			skipLabelCountValidation: false,
			wantErr: legacyErr(fmt.Errorf(
				invalidMetricNameMsgFormat, "name (non-ascii characters removed)"),
			),
		},
	}

	// We want to check those after all subtests are done, but parent tests
	// cannot wait for subtests. So we're going to run this in the last subtest
	// that finishes instead.
	t.Cleanup(func() {
		// [labelValue][userID][team] -> expected discarded samples
		discardedSamplesValues := map[string]map[string]map[string]int{}
		for _, c := range testCases {
			if c.wantErr == nil {
				continue
			}
			caseSchemes := validationSchemes
			if c.customUserID != "" {
				caseSchemes = []model.ValidationScheme{overrides(limits).ForLimitsKey(c.customUserID).NameValidationScheme()}
			}
			for _, scheme := range caseSchemes {
				if err := c.wantErr(scheme); err != nil {
					for _, id := range []globalerror.ID{
						globalerror.SeriesInvalidLabel,
						globalerror.SeriesInvalidLabelValue,
						globalerror.SeriesLabelNameTooLong,
						globalerror.SeriesLabelValueTooLong,
						globalerror.MaxLabelNamesPerSeries,
						globalerror.MaxLabelNamesPerInfoSeries,
						globalerror.InvalidMetricName,
						globalerror.MissingMetricName,
					} {
						if strings.Contains(err.Error(), string(id)) {
							if discardedSamplesValues[id.LabelValue()] == nil {
								discardedSamplesValues[id.LabelValue()] = map[string]map[string]int{}
							}
							userID := c.customUserID
							if userID == "" {
								switch scheme {
								case model.LegacyValidation:
									userID = defaultUserID
								case model.UTF8Validation:
									userID = utf8UserID
								default:
									panic(fmt.Errorf("unhandled name validation scheme: %s", scheme))
								}
							}
							if discardedSamplesValues[id.LabelValue()][userID] == nil {
								discardedSamplesValues[id.LabelValue()][userID] = map[string]int{}
							}
							team := string(c.metric["team"])
							discardedSamplesValues[id.LabelValue()][userID][team] += repeatsPerCase
						}
					}
				}
			}
		}

		// Get metrics from the distributor's registry
		randomReason := validation.DiscardedSamplesCounter(reg, "random reason")
		randomReason.WithLabelValues("different user", "custom label").Inc()

		wantDiscardedSamples := `
			# HELP cortex_discarded_samples_total The total number of samples that were discarded.
			# TYPE cortex_discarded_samples_total counter
			cortex_discarded_samples_total{group="custom label",reason="random reason",user="different user"} 1
		`
		wantDiscardedAttrSamples := `
			# HELP cortex_discarded_attributed_samples_total The total number of samples that were discarded per attribution.
			# TYPE cortex_discarded_attributed_samples_total counter
		`

		sumSamples := func(m map[string]int) (sum int) {
			for _, v := range m {
				sum += v
			}
			return
		}

		for reason, byUser := range discardedSamplesValues {
			for userID, countByTeam := range byUser {
				wantDiscardedSamples += fmt.Sprintf(
					`cortex_discarded_samples_total{group="custom label",reason="%s",user="%s"} %d`+"\n",
					reason,
					userID,
					sumSamples(countByTeam),
				)
				for team, count := range countByTeam {
					wantDiscardedAttrSamples += fmt.Sprintf(
						`cortex_discarded_attributed_samples_total{reason="%s",team="%s",tenant="%s",tracker="cost-attribution"} %d`+"\n",
						reason,
						team,
						userID,
						count,
					)
				}
			}
		}

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(wantDiscardedSamples), "cortex_discarded_samples_total"))
		require.NoError(t, testutil.GatherAndCompare(careg, strings.NewReader(wantDiscardedAttrSamples), "cortex_discarded_attributed_samples_total"))

		d.sampleValidationMetrics.deleteUserMetrics(defaultUserID)
		d.sampleValidationMetrics.deleteUserMetrics(utf8UserID)
	})

	for _, c := range testCases {
		caseSchemes := validationSchemes
		if c.customUserID != "" {
			caseSchemes = []model.ValidationScheme{overrides(limits).ForLimitsKey(c.customUserID).NameValidationScheme()}
		}

		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			for _, scheme := range caseSchemes {
				t.Run(scheme.String(), func(t *testing.T) {
					t.Parallel()

					userID := c.customUserID
					if userID == "" {
						switch scheme {
						case model.LegacyValidation:
							userID = defaultUserID
						case model.UTF8Validation:
							userID = utf8UserID
						default:
							panic(fmt.Errorf("unhandled name validation scheme: %s", scheme))
						}
					}

					handler := Handler(100000, newRequestBuffers, nil, true, true, d.limits, retryafter.Config{},
						d.PushWithMiddlewares,
						nil, log.NewNopLogger(),
					)

					var wantErr error
					if c.wantErr != nil {
						wantErr = c.wantErr(scheme)
					}

					ts := mimirpb.PreallocTimeseries{
						TimeSeries: &mimirpb.TimeSeries{
							Labels: []mimirpb.LabelAdapter{{Name: "group", Value: "custom label"}},
							Samples: []mimirpb.Sample{
								{Value: 1, TimestampMs: time.Now().UnixMilli()},
							},
						},
					}
					for name, value := range c.metric {
						ts.Labels = append(ts.Labels, mimirpb.LabelAdapter{Name: string(name), Value: strings.Clone(string(value))})
					}

					var wg sync.WaitGroup
					wg.Add(repeatsPerCase)

					for range repeatsPerCase {
						go func() {
							defer wg.Done()

							expectedTraceID := trace.TraceID{}
							_, err := rand.Read(expectedTraceID[:])
							require.NoError(t, err)
							tracer := noop.NewTracerProvider().Tracer("test")
							spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
								TraceID:    expectedTraceID,
								SpanID:     trace.SpanID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08},
								TraceFlags: trace.FlagsSampled,
							})
							ctx := trace.ContextWithSpanContext(context.Background(), spanCtx)
							ctx, span := tracer.Start(ctx, "test")
							defer span.End()

							ctx = user.InjectOrgID(ctx, userID)

							req := createRequest(t, createMimirWriteRequestProtobuf(t, c.skipLabelNameValidation, c.skipLabelCountValidation, ts))
							if c.skipLabelNameValidation {
								req.Header.Set(SkipLabelNameValidationHeader, "true")
							}
							if c.skipLabelCountValidation {
								req.Header.Set(SkipLabelCountValidationHeader, "true")
							}
							req.Header.Set("X-Scope-OrgID", userID)
							req = req.WithContext(ctx)

							resp := httptest.NewRecorder()
							handler.ServeHTTP(resp, req)

							if wantErr != nil {
								assert.Equal(t, 400, resp.Code, resp.Body.String())
								assert.Contains(t, resp.Body.String(), wantErr.Error())
							} else {
								assert.Equal(t, 200, resp.Code, resp.Body.String())
							}

							if c.wantLabels != nil {
								var gotReq *mimirpb.WriteRequest
								ingesters[0].assertCalledFunc("Push", func(args ...any) {
									ctx, req := args[0].(context.Context), args[1].(*mimirpb.WriteRequest)
									traceID, ok := tracing.ExtractTraceID(ctx)
									require.True(t, ok)
									if traceID == expectedTraceID.String() {
										gotReq = req
									}
								})
								require.NotNil(t, gotReq, "Expected request to be forwarded to ingesters")
								gotLabels := map[model.LabelName]model.LabelValue{}
								for _, l := range gotReq.Timeseries[0].Labels {
									gotLabels[model.LabelName(l.Name)] = model.LabelValue(l.Value)
								}
								require.Equal(t, c.wantLabels, gotLabels)
							}

							if len(c.wantLog) > 0 {
								found := false
								for _, line := range logged.Writes() {
									if stringContainsAll(line, c.wantLog) {
										found = true
										break
									}
								}
								if !found {
									t.Log(logged.Writes())
									require.Fail(t, "Expected logs to contain line with parts", "parts: %q", c.wantLog)
								}
							}
						}()
					}

					wg.Wait()
				})
			}
		})
	}
}

func TestLabelValueTooLongSummaries(t *testing.T) {
	t.Parallel()

	const truncatingUserID = "truncatingUserID"
	const droppingUserID = "droppingUserID"

	limits := prepareDefaultLimits()
	limits.MaxLabelValueLength = 75 // must be higher than validation.LabelValueHashLen
	perTenant := map[string]*validation.Limits{}
	for _, userID := range []string{truncatingUserID, droppingUserID} {
		limits := *limits
		perTenant[userID] = &limits
	}
	require.NoError(t, perTenant[truncatingUserID].LabelValueLengthOverLimitStrategy.Set("truncate"))
	require.NoError(t, perTenant[droppingUserID].LabelValueLengthOverLimitStrategy.Set("drop"))

	overrides := func(limits *validation.Limits) *validation.LimitsOverrides {
		return validation.NewLimitsOverrides(*limits, validation.NewMockTenantLimits(perTenant))
	}
	reg := prometheus.NewPedanticRegistry()
	careg := prometheus.NewRegistry()
	manager, err := costattribution.NewManager(5*time.Second, 10*time.Second, log.NewNopLogger(), overrides(limits), reg, careg)
	require.NoError(t, err)

	var logged logRecorder
	ds, _, _, _ := prepare(t, prepConfig{
		numIngesters:       2,
		happyIngesters:     2,
		numDistributors:    1,
		limits:             limits,
		overrides:          overrides,
		reg:                reg,
		costAttributionMgr: manager,
		logger:             log.NewLogfmtLogger(&logged),
	})
	d := ds[0]

	newRequestBuffers := func() *util.RequestBuffers {
		return util.NewRequestBuffers(d.RequestBufferPool, util.TaintBuffersOnCleanUp([]byte("The beef is dead.")))
	}

	testCases := []struct {
		name       string
		userID     string
		timeseries []mimirpb.PreallocTimeseries
		wantLog    []string
	}{
		{
			name:   "multiple series with truncated label values",
			userID: truncatingUserID,
			timeseries: []mimirpb.PreallocTimeseries{
				{
					TimeSeries: &mimirpb.TimeSeries{
						Labels: []mimirpb.LabelAdapter{
							{Name: model.MetricNameLabel, Value: "truncate1"},
							{Name: "longvalue1", Value: strings.Repeat("x", 100)},
							{Name: "oklabel", Value: "okvalue1"},
						},
						Samples: []mimirpb.Sample{{Value: 1, TimestampMs: time.Now().UnixMilli()}},
					},
				},
				{
					TimeSeries: &mimirpb.TimeSeries{
						Labels: []mimirpb.LabelAdapter{
							{Name: model.MetricNameLabel, Value: "truncate1"},
							{Name: "longvalue1", Value: strings.Repeat("y", 100)},
							{Name: "oklabel", Value: "okvalue2"},
						},
						Samples: []mimirpb.Sample{{Value: 1, TimestampMs: time.Now().UnixMilli()}},
					},
				},
				{
					TimeSeries: &mimirpb.TimeSeries{
						Labels: []mimirpb.LabelAdapter{
							{Name: model.MetricNameLabel, Value: "truncate1"},
							{Name: "longvalue2", Value: strings.Repeat("z", 120)},
							{Name: "oklabel", Value: "okvalue2"},
						},
						Samples: []mimirpb.Sample{{Value: 2, TimestampMs: time.Now().UnixMilli()}},
					},
				},
				{
					TimeSeries: &mimirpb.TimeSeries{
						Labels: []mimirpb.LabelAdapter{
							{Name: model.MetricNameLabel, Value: "truncate2"},
							{Name: "longvalue2", Value: strings.Repeat("w", 90)},
						},
						Samples: []mimirpb.Sample{{Value: 3, TimestampMs: time.Now().UnixMilli()}},
					},
				},
			},
			wantLog: []string{
				"label values were truncated and appended their hash value", "insight=true",
				"limit=75", "total_values_exceeding_limit=4",
				"sample_1_metric_name=truncate1",
				"sample_1_label_name=longvalue1",
				"sample_1_values_exceeding_limit=2",
				"sample_1_value=\"xxx",
				"sample_1_value_length=100",
				"sample_2_metric_name=truncate1",
				"sample_2_label_name=longvalue2",
				"sample_2_values_exceeding_limit=1",
				"sample_2_value=\"zzz",
				"sample_2_value_length=120",
				"sample_3_metric_name=truncate2",
				"sample_3_label_name=longvalue2",
				"sample_3_values_exceeding_limit=1",
				"sample_3_value=\"www",
				"sample_3_value_length=90",
			},
		},
		{
			name:   "multiple series with dropped label values",
			userID: droppingUserID,
			timeseries: []mimirpb.PreallocTimeseries{
				{
					TimeSeries: &mimirpb.TimeSeries{
						Labels: []mimirpb.LabelAdapter{
							{Name: model.MetricNameLabel, Value: "drop1"},
							{Name: "longvalue1", Value: strings.Repeat("x", 100)},
							{Name: "oklabel", Value: "okvalue1"},
						},
						Samples: []mimirpb.Sample{{Value: 1, TimestampMs: time.Now().UnixMilli()}},
					},
				},
				{
					TimeSeries: &mimirpb.TimeSeries{
						Labels: []mimirpb.LabelAdapter{
							{Name: model.MetricNameLabel, Value: "drop1"},
							{Name: "longvalue1", Value: strings.Repeat("y", 100)},
							{Name: "oklabel", Value: "okvalue2"},
						},
						Samples: []mimirpb.Sample{{Value: 1, TimestampMs: time.Now().UnixMilli()}},
					},
				},
				{
					TimeSeries: &mimirpb.TimeSeries{
						Labels: []mimirpb.LabelAdapter{
							{Name: model.MetricNameLabel, Value: "drop1"},
							{Name: "longvalue2", Value: strings.Repeat("z", 120)},
							{Name: "oklabel", Value: "okvalue2"},
						},
						Samples: []mimirpb.Sample{{Value: 2, TimestampMs: time.Now().UnixMilli()}},
					},
				},
				{
					TimeSeries: &mimirpb.TimeSeries{
						Labels: []mimirpb.LabelAdapter{
							{Name: model.MetricNameLabel, Value: "drop2"},
							{Name: "longvalue2", Value: strings.Repeat("w", 90)},
						},
						Samples: []mimirpb.Sample{{Value: 3, TimestampMs: time.Now().UnixMilli()}},
					},
				},
			},
			wantLog: []string{
				"label values were replaced by their hash value", "insight=true",
				"limit=75", "total_values_exceeding_limit=4",
				"sample_1_metric_name=drop1",
				"sample_1_label_name=longvalue1",
				"sample_1_values_exceeding_limit=2",
				"sample_1_value=\"xxx",
				"sample_1_value_length=100",
				"sample_2_metric_name=drop1",
				"sample_2_label_name=longvalue2",
				"sample_2_values_exceeding_limit=1",
				"sample_2_value=\"zzz",
				"sample_2_value_length=120",
				"sample_3_metric_name=drop2",
				"sample_3_label_name=longvalue2",
				"sample_3_values_exceeding_limit=1",
				"sample_3_value=\"www",
				"sample_3_value_length=90",
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			logged.Clear()

			handler := Handler(100000, newRequestBuffers, nil, true, true, d.limits, retryafter.Config{},
				d.PushWithMiddlewares,
				nil, log.NewLogfmtLogger(&logged),
			)

			req := createRequest(t, createMimirWriteRequestProtobuf(t, false, false, tc.timeseries...))
			req.Header.Set("X-Scope-OrgID", tc.userID)
			req = req.WithContext(user.InjectOrgID(context.Background(), tc.userID))

			resp := httptest.NewRecorder()
			handler.ServeHTTP(resp, req)

			assert.Equal(t, 200, resp.Code, resp.Body.String())

			if len(tc.wantLog) > 0 {
				found := false
				for _, line := range logged.Writes() {
					if stringContainsAll(line, tc.wantLog) {
						found = true
						break
					}
				}
				if !found {
					t.Log(logged.Writes())
					require.Fail(t, "Expected logs to contain line with parts", "parts: %q", tc.wantLog)
				}
			}
		})
	}
}

func TestValidateExemplars(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	m := newExemplarValidationMetrics(reg)

	userID := "testUser"

	invalidExemplars := []mimirpb.Exemplar{
		{
			// Missing labels
			Labels: nil,
		},
		{
			// Labels all blank
			Labels:      []mimirpb.LabelAdapter{{Name: "", Value: ""}},
			TimestampMs: 1000,
		},
		{
			// Labels value blank
			Labels:      []mimirpb.LabelAdapter{{Name: "foo", Value: ""}},
			TimestampMs: 1000,
		},
		{
			// Invalid timestamp
			Labels: []mimirpb.LabelAdapter{{Name: "foo", Value: "bar"}},
		},
		{
			// Combined labelset too long
			Labels:      []mimirpb.LabelAdapter{{Name: "foo", Value: strings.Repeat("0", 126)}},
			TimestampMs: 1000,
		},
	}

	for _, ie := range invalidExemplars {
		assert.Error(t, validateExemplar(m, userID, []mimirpb.LabelAdapter{}, ie))
	}

	validExemplars := []mimirpb.Exemplar{
		{
			// Valid labels
			Labels:      []mimirpb.LabelAdapter{{Name: "foo", Value: "bar"}},
			TimestampMs: 1000,
		},
		{
			// Single label blank value with one valid value
			Labels:      []mimirpb.LabelAdapter{{Name: "foo", Value: ""}, {Name: "traceID", Value: "123abc"}},
			TimestampMs: 1000,
		},
	}

	for _, ve := range validExemplars {
		assert.NoError(t, validateExemplar(m, userID, []mimirpb.LabelAdapter{}, ve))
	}

	validation.DiscardedExemplarsCounter(reg, "random reason").WithLabelValues("different user").Inc()

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_discarded_exemplars_total The total number of exemplars that were discarded.
			# TYPE cortex_discarded_exemplars_total counter
			cortex_discarded_exemplars_total{reason="exemplar_labels_blank",user="testUser"} 2
			cortex_discarded_exemplars_total{reason="exemplar_labels_missing",user="testUser"} 1
			cortex_discarded_exemplars_total{reason="exemplar_labels_too_long",user="testUser"} 1
			cortex_discarded_exemplars_total{reason="exemplar_timestamp_invalid",user="testUser"} 1

			cortex_discarded_exemplars_total{reason="random reason",user="different user"} 1
		`), "cortex_discarded_exemplars_total"))

	// Delete test user and verify only different remaining
	m.deleteUserMetrics(userID)
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_discarded_exemplars_total The total number of exemplars that were discarded.
			# TYPE cortex_discarded_exemplars_total counter
			cortex_discarded_exemplars_total{reason="random reason",user="different user"} 1
	`), "cortex_discarded_exemplars_total"))
}

func TestValidateMetadata(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	m := newMetadataValidationMetrics(reg)

	userID := "testUser"
	var cfg metadataValidationConfig
	cfg.enforceMetadataMetricName = true
	cfg.maxMetadataLength = 22

	for _, c := range []struct {
		desc        string
		metadata    *mimirpb.MetricMetadata
		err         error
		metadataOut *mimirpb.MetricMetadata
	}{
		{
			"with a valid config",
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "Number of goroutines.", Unit: ""},
			nil,
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "Number of goroutines.", Unit: ""},
		},
		{
			"with no metric name",
			&mimirpb.MetricMetadata{MetricFamilyName: "", Type: mimirpb.COUNTER, Help: "Number of goroutines.", Unit: ""},
			errors.New(metadataMetricNameMissingMsgFormat),
			nil,
		},
		{
			"with a long metric name",
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines_and_routines_and_routines", Type: mimirpb.COUNTER, Help: "Number of goroutines.", Unit: ""},
			fmt.Errorf(metadataMetricNameTooLongMsgFormat, "", "go_goroutines_and_routines_and_routines"),
			nil,
		},
		{
			"with a long help",
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "Number of goroutines that currently exist.", Unit: ""},
			nil,
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "Number of goroutines t", Unit: ""},
		},
		{
			"with a long UTF-8 help",
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "This help has wchar:日日日", Unit: ""},
			nil,
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "This help has wchar:", Unit: ""},
		},
		{
			"with invalid long UTF-8 help",
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "This help has \xe6char:日日日", Unit: ""},
			nil,
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "This help has \xe6char:", Unit: ""},
		},
		{
			"with a long unit",
			&mimirpb.MetricMetadata{MetricFamilyName: "go_goroutines", Type: mimirpb.COUNTER, Help: "Number of goroutines.", Unit: "a_made_up_unit_that_is_really_long"},
			fmt.Errorf(metadataUnitTooLongMsgFormat, "a_made_up_unit_that_is_really_long", "go_goroutines"),
			nil,
		},
	} {
		t.Run(c.desc, func(t *testing.T) {
			err := cleanAndValidateMetadata(m, cfg, userID, c.metadata)
			assert.Equal(t, c.err, err, "wrong error")
			if err == nil {
				assert.Equal(t, c.metadataOut, c.metadata)
			}
		})
	}

	validation.DiscardedMetadataCounter(reg, "random reason").WithLabelValues("different user").Inc()

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_discarded_metadata_total The total number of metadata that were discarded.
			# TYPE cortex_discarded_metadata_total counter
			cortex_discarded_metadata_total{reason="metric_name_too_long",user="testUser"} 1
			cortex_discarded_metadata_total{reason="missing_metric_name",user="testUser"} 1
			cortex_discarded_metadata_total{reason="unit_too_long",user="testUser"} 1

			cortex_discarded_metadata_total{reason="random reason",user="different user"} 1
	`), "cortex_discarded_metadata_total"))

	m.deleteUserMetrics(userID)

	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_discarded_metadata_total The total number of metadata that were discarded.
			# TYPE cortex_discarded_metadata_total counter
			cortex_discarded_metadata_total{reason="random reason",user="different user"} 1
	`), "cortex_discarded_metadata_total"))
}

// validateLabelsErr runs validateLabels and returns the error it recorded.
func validateLabelsErr(cfg labelValidationConfig, ls []mimirpb.UnsafeMutableLabel, skipLabelValidation, skipLabelCountValidation bool) error {
	validator := writeRequestValidator{
		cfg:                      validationConfig{labels: cfg},
		skipLabelValidation:      skipLabelValidation,
		skipLabelCountValidation: skipLabelCountValidation,
	}
	var res validationResult
	validator.validateLabels(&res, ls, 1)
	return res.Error()
}

func TestValidateLabelDuplication(t *testing.T) {
	var cfg labelValidationConfig
	cfg.maxLabelNameLength = 10
	cfg.maxLabelNamesPerSeries = 10
	cfg.maxLabelValueLength = 10
	cfg.nameValidationScheme = model.LegacyValidation

	actual := validateLabelsErr(cfg, []mimirpb.LabelAdapter{
		{Name: model.MetricNameLabel, Value: "a"},
		{Name: model.MetricNameLabel, Value: "b"},
	}, false, false)
	expected := fmt.Errorf(
		duplicateLabelMsgFormat,
		model.MetricNameLabel,
		mimirpb.FromLabelAdaptersToString(
			[]mimirpb.LabelAdapter{
				{Name: model.MetricNameLabel, Value: "a"},
				{Name: model.MetricNameLabel, Value: "b"},
			},
		),
	)
	assert.Equal(t, expected, actual)

	actual = validateLabelsErr(cfg, []mimirpb.LabelAdapter{
		{Name: model.MetricNameLabel, Value: "a"},
		{Name: "a", Value: "a"},
		{Name: "a", Value: "a"},
	}, false, false)
	expected = fmt.Errorf(
		duplicateLabelMsgFormat,
		"a",
		mimirpb.FromLabelAdaptersToString(
			[]mimirpb.LabelAdapter{
				{Name: model.MetricNameLabel, Value: "a"},
				{Name: "a", Value: "a"},
				{Name: "a", Value: "a"},
			},
		),
	)
	assert.Equal(t, expected, actual)

	// Test that duplicate labels are still detected even when the second duplicate
	// has a value that exceeds maxLabelValueLength and is handled by Truncate/Drop strategy.
	// The over-length value must be on the second occurrence to trigger the bug where
	// entering the value-too-long branch would skip the duplicate check.
	for _, tc := range []struct {
		name     string
		strategy validation.LabelValueLengthOverLimitStrategy
	}{
		{"Truncate", validation.LabelValueLengthOverLimitStrategyTruncate},
		{"Drop", validation.LabelValueLengthOverLimitStrategyDrop},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := labelValidationConfig{
				maxLabelNameLength:                100,
				maxLabelNamesPerSeries:            10,
				maxLabelValueLength:               75, // Must be >= validation.LabelValueHashLen (71)
				nameValidationScheme:              model.LegacyValidation,
				labelValueLengthOverLimitStrategy: tc.strategy,
			}
			actual := validateLabelsErr(cfg, []mimirpb.LabelAdapter{
				{Name: model.MetricNameLabel, Value: "a"},
				{Name: "foo", Value: "bar"},                    // First occurrence
				{Name: "foo", Value: strings.Repeat("x", 100)}, // Duplicate with over-length value
			}, false, false)
			require.NotNil(t, actual, "expected duplicate label error")
			assert.Contains(t, actual.Error(), "duplicate label name")
			assert.Contains(t, actual.Error(), "foo")
		})
	}
}

func TestValidateLabels_BlockedLabelNamesForLabelValueBytes(t *testing.T) {
	userID := "testUser"

	baseCfg := func(blocked []string) labelValidationConfig {
		return labelValidationConfig{
			maxLabelNameLength:                  100,
			maxLabelNamesPerSeries:              10,
			maxLabelValueLength:                 100,
			nameValidationScheme:                model.LegacyValidation,
			blockedLabelNamesForLabelValueBytes: newBlockedLabelNames(blocked),
		}
	}

	t.Run("series with a blocked label name is rejected", func(t *testing.T) {
		reg := prometheus.NewPedanticRegistry()
		m := newSampleValidationMetrics(reg)
		cfg := baseCfg([]string{"logs"})
		ls := []mimirpb.LabelAdapter{
			{Name: model.MetricNameLabel, Value: "foo"},
			{Name: "logs", Value: "some log line"},
		}

		validator := writeRequestValidator{cfg: validationConfig{labels: cfg}}
		var res validationResult
		validator.validateLabels(&res, ls, 1)
		m.update(res.discardedSamplesByReason, userID, "")
		require.Equal(t, blockedLabelValueBytesError{
			LabelName: "logs",
			Series:    mimirpb.FromLabelAdaptersToString(ls),
		}, res.Error())

		require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(`
			# HELP cortex_discarded_samples_total The total number of samples that were discarded.
			# TYPE cortex_discarded_samples_total counter
			cortex_discarded_samples_total{group="",reason="label_value_bytes_blocked_label",user="testUser"} 1
		`), "cortex_discarded_samples_total"))
	})

	t.Run("series without a blocked label name is unaffected", func(t *testing.T) {
		cfg := baseCfg([]string{"logs"})
		ls := []mimirpb.LabelAdapter{
			{Name: model.MetricNameLabel, Value: "foo"},
			{Name: "team", Value: "a"},
		}

		err := validateLabelsErr(cfg, ls, false, false)
		require.NoError(t, err)
	})

	t.Run("no blocked label names configured disables the check", func(t *testing.T) {
		cfg := baseCfg(nil)
		ls := []mimirpb.LabelAdapter{
			{Name: model.MetricNameLabel, Value: "foo"},
			{Name: "logs", Value: "some log line"},
		}

		err := validateLabelsErr(cfg, ls, false, false)
		require.NoError(t, err)
	})

	t.Run("blocked label check takes priority over value-too-long for the same label", func(t *testing.T) {
		cfg := baseCfg([]string{"logs"})
		cfg.maxLabelValueLength = 5
		ls := []mimirpb.LabelAdapter{
			{Name: model.MetricNameLabel, Value: "foo"},
			{Name: "logs", Value: "a value that is definitely too long"},
		}

		err := validateLabelsErr(cfg, ls, false, false)
		require.Equal(t, blockedLabelValueBytesError{
			LabelName: "logs",
			Series:    mimirpb.FromLabelAdaptersToString(ls),
		}, err)
	})
}

func TestNewBlockedLabelNames(t *testing.T) {
	assert.Nil(t, newBlockedLabelNames(nil))
	assert.Nil(t, newBlockedLabelNames([]string{}))

	set := newBlockedLabelNames([]string{"logs", "message"})
	assert.True(t, set.contains("logs"))
	assert.True(t, set.contains("message"))
	assert.False(t, set.contains("other"))
}

func TestValidateLabel_UseAfterRelease(t *testing.T) {
	buf, err := (&mimirpb.PreallocTimeseries{
		TimeSeries: &mimirpb.TimeSeries{
			Labels: []mimirpb.LabelAdapter{
				{Name: "__name__", Value: "value_longer_than_maxLabelValueLength"},
			},
		},
	}).Marshal()
	require.NoError(t, err)

	// Unmarshal into a reusable PreallocTimeseries.
	var ts mimirpb.PreallocTimeseries
	err = ts.Unmarshal(buf, nil, nil, false)
	require.NoError(t, err)

	// Call validateLabels to get a LabelValueTooLongError.
	cfg := labelValidationConfig{
		maxLabelNameLength:   25,
		maxLabelValueLength:  5,
		nameValidationScheme: model.UTF8Validation,
	}
	const userID = "testUser"
	limits := costAttributionOverridesForTest(validation.Limits{}, map[string]*validation.Limits{
		userID: {
			MaxCostAttributionCardinality: 10,
			CostAttributionBaseTrackers: costattributionmodel.TrackerConfigs{
				costattributionmodel.DefaultTrackerName: {Labels: costattributionmodel.Labels{{Input: "team"}}},
			},
		},
	})
	reg := prometheus.NewPedanticRegistry()
	s := newSampleValidationMetrics(reg)
	careg := prometheus.NewRegistry()
	manager, err := costattribution.NewManager(5*time.Second, 10*time.Second, log.NewNopLogger(), limits, reg, careg)
	require.NoError(t, err)
	validator := writeRequestValidator{cfg: validationConfig{labels: cfg}, skipLabelValidation: true, skipLabelCountValidation: true}
	var res validationResult
	validator.validateLabels(&res, ts.Labels, 1)
	s.update(res.discardedSamplesByReason, userID, "custom label")
	for reason, count := range res.discardedSamplesByReason {
		manager.SampleTracker(userID).IncrementDiscardedSamples(ts.Labels, float64(count), reason, time.Now())
	}
	var lengthErr labelValueTooLongError
	require.ErrorAs(t, res.Error(), &lengthErr)

	// Reuse PreallocTimeseries by unmarshaling a different TimeSeries into
	// the same buffer. This replaces the previous value in-place, and thus at
	// this point no references to the buffer should be lingering.
	_, err = (&mimirpb.PreallocTimeseries{
		TimeSeries: &mimirpb.TimeSeries{
			Labels: []mimirpb.LabelAdapter{
				{Name: "forbidden_name", Value: "forbidden_value"},
			},
		},
	}).MarshalTo(buf)
	require.NoError(t, err)

	// Ensure the labelValueTooLongError isn't corrupted.
	require.EqualError(t, lengthErr, "received a series whose label value length of 37 exceeds the limit of 5, label: '__name__', value: 'value_longer_than_maxLabelValueLength' (truncated) series: 'value_longer_than_maxLabelValueLength' (err-mimir-label-value-too-long). To adjust the related per-tenant limit, configure -validation.max-length-label-value, or contact your service administrator.")
}

func TestMaxNativeHistorgramBuckets(t *testing.T) {
	// All will have 2 buckets, one negative and one positive
	testCases := map[string]mimirpb.Histogram{
		"integer counter": {
			Count:          &mimirpb.Histogram_CountInt{CountInt: 2},
			Sum:            10,
			Schema:         1,
			ZeroThreshold:  0.001,
			ZeroCount:      &mimirpb.Histogram_ZeroCountInt{ZeroCountInt: 0},
			NegativeSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			NegativeDeltas: []int64{1},
			PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			PositiveDeltas: []int64{1},
			ResetHint:      mimirpb.Histogram_UNKNOWN,
			Timestamp:      0,
		},
		"integer gauge": {
			Count:          &mimirpb.Histogram_CountInt{CountInt: 2},
			Sum:            10,
			Schema:         1,
			ZeroThreshold:  0.001,
			ZeroCount:      &mimirpb.Histogram_ZeroCountInt{ZeroCountInt: 0},
			NegativeSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			NegativeDeltas: []int64{1},
			PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			PositiveDeltas: []int64{1},
			ResetHint:      mimirpb.Histogram_GAUGE,
			Timestamp:      0,
		},
		"float counter": {
			Count:          &mimirpb.Histogram_CountFloat{CountFloat: 2},
			Sum:            10,
			Schema:         1,
			ZeroThreshold:  0.001,
			ZeroCount:      &mimirpb.Histogram_ZeroCountFloat{ZeroCountFloat: 0},
			NegativeSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			NegativeCounts: []float64{1},
			PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			PositiveCounts: []float64{1},
			ResetHint:      mimirpb.Histogram_UNKNOWN,
			Timestamp:      0,
		},
		"float gauge": {
			Count:          &mimirpb.Histogram_CountFloat{CountFloat: 2},
			Sum:            10,
			Schema:         1,
			ZeroThreshold:  0.001,
			ZeroCount:      &mimirpb.Histogram_ZeroCountFloat{ZeroCountFloat: 0},
			NegativeSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			NegativeCounts: []float64{1},
			PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			PositiveCounts: []float64{1},
			ResetHint:      mimirpb.Histogram_GAUGE,
			Timestamp:      0,
		},
		"integer counter positive buckets": {
			Count:          &mimirpb.Histogram_CountInt{CountInt: 2},
			Sum:            10,
			Schema:         1,
			ZeroThreshold:  0.001,
			ZeroCount:      &mimirpb.Histogram_ZeroCountInt{ZeroCountInt: 0},
			NegativeSpans:  []mimirpb.BucketSpan{},
			NegativeDeltas: []int64{},
			PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}, {Offset: 2, Length: 1}},
			PositiveDeltas: []int64{1, 0},
			ResetHint:      mimirpb.Histogram_UNKNOWN,
			Timestamp:      0,
		},
		"integer counter negative buckets": {
			Count:          &mimirpb.Histogram_CountInt{CountInt: 2},
			Sum:            10,
			Schema:         1,
			ZeroThreshold:  0.001,
			ZeroCount:      &mimirpb.Histogram_ZeroCountInt{ZeroCountInt: 0},
			NegativeSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 2}},
			NegativeDeltas: []int64{1, 0},
			PositiveSpans:  []mimirpb.BucketSpan{},
			PositiveDeltas: []int64{},
			ResetHint:      mimirpb.Histogram_UNKNOWN,
			Timestamp:      0,
		},
		"float counter positive buckets": {
			Count:          &mimirpb.Histogram_CountFloat{CountFloat: 2},
			Sum:            10,
			Schema:         1,
			ZeroThreshold:  0.001,
			ZeroCount:      &mimirpb.Histogram_ZeroCountFloat{ZeroCountFloat: 0},
			NegativeSpans:  []mimirpb.BucketSpan{},
			NegativeCounts: []float64{},
			PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 2}},
			PositiveCounts: []float64{1, 1},
			ResetHint:      mimirpb.Histogram_UNKNOWN,
			Timestamp:      0,
		},
		"float counter negative buckets": {
			Count:          &mimirpb.Histogram_CountFloat{CountFloat: 2},
			Sum:            10,
			Schema:         1,
			ZeroThreshold:  0.001,
			ZeroCount:      &mimirpb.Histogram_ZeroCountFloat{ZeroCountFloat: 0},
			NegativeSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 2}},
			NegativeCounts: []float64{1, 1},
			PositiveSpans:  []mimirpb.BucketSpan{},
			PositiveCounts: []float64{},
			ResetHint:      mimirpb.Histogram_UNKNOWN,
			Timestamp:      0,
		},
	}

	registry := prometheus.NewRegistry()
	metrics := newSampleValidationMetrics(registry)
	for _, limit := range []int{0, 1, 2} {
		for name, h := range testCases {
			t.Run(fmt.Sprintf("limit-%d-%s", limit, name), func(t *testing.T) {
				cfg := sampleValidationConfig{
					maxNativeHistogramBuckets: limit,
				}
				ls := []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "a"}, {Name: "a", Value: "a"}}

				var res validationResult
				_, valid := validateSampleHistogram(&res, model.Now(), cfg, ls, &h)
				metrics.update(res.discardedSamplesByReason, "user-1", "group-1")
				err := res.Error()
				require.Equal(t, err == nil, valid)

				if limit == 1 {
					require.Error(t, err)
					expectedErr := fmt.Errorf("received a native histogram sample with too many buckets, timestamp: %d series: a{a=\"a\"}, buckets: 2, limit: %d (err-mimir-max-native-histogram-buckets)", h.Timestamp, limit)
					require.Equal(t, expectedErr, err)
				} else {
					require.NoError(t, err)
				}
			})
		}
	}

	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
			# HELP cortex_discarded_samples_total The total number of samples that were discarded.
			# TYPE cortex_discarded_samples_total counter
			cortex_discarded_samples_total{group="group-1",reason="max_native_histogram_buckets",user="user-1"} 8
	`), "cortex_discarded_samples_total"))
}

func TestInvalidNativeHistogramSchema(t *testing.T) {
	testCases := map[string]struct {
		schema        int32
		expectedError error
	}{
		"a valid schema causes no error": {
			schema:        3,
			expectedError: nil,
		},
		"custom bucket schema causes no error": {
			schema:        -53,
			expectedError: nil,
		},
		"a schema lower than the minimum causes an error": {
			schema:        -5,
			expectedError: fmt.Errorf("received a native histogram sample with an invalid schema: -5 (err-mimir-invalid-native-histogram-schema)"),
		},
		"a schema higher than the maximum causes an error": {
			schema:        10,
			expectedError: fmt.Errorf("received a native histogram sample with an invalid schema: 10 (err-mimir-invalid-native-histogram-schema)"),
		},
	}

	registry := prometheus.NewRegistry()
	metrics := newSampleValidationMetrics(registry)
	cfg := sampleValidationConfig{}
	hist := &mimirpb.Histogram{}
	labels := []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "a"}, {Name: "a", Value: "a"}}
	for testName, testCase := range testCases {
		t.Run(testName, func(t *testing.T) {
			hist.Schema = testCase.schema
			var res validationResult
			_, valid := validateSampleHistogram(&res, model.Now(), cfg, labels, hist)
			metrics.update(res.discardedSamplesByReason, "user-1", "group-1")
			require.Equal(t, testCase.expectedError == nil, valid)
			require.Equal(t, testCase.expectedError, res.Error())
		})
	}

	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(`
			# HELP cortex_discarded_samples_total The total number of samples that were discarded.
			# TYPE cortex_discarded_samples_total counter
			cortex_discarded_samples_total{group="group-1",reason="invalid_native_histogram_schema",user="user-1"} 2
	`), "cortex_discarded_samples_total"))
}

func TestNativeHistogramDownScaling(t *testing.T) {
	testCases := map[string]struct {
		cfg            sampleValidationConfig
		schema         int32
		offset         int32
		deltas         []int64 // We're just using consecutive positive deltas.
		expectedError  error
		expectedDeltas []int64
		expectedUpdate bool
	}{
		"valid exponential schema": {
			schema:         3,
			deltas:         []int64{1, 2, 3},
			expectedError:  nil,
			expectedDeltas: []int64{1, 2, 3},
		},
		"downscaling not allowed": {
			cfg:           sampleValidationConfig{maxNativeHistogramBuckets: 2},
			schema:        3,
			deltas:        []int64{1, 2, 3},
			expectedError: fmt.Errorf("received a native histogram sample with too many buckets"),
		},
		"downscaling allowed": {
			cfg:            sampleValidationConfig{maxNativeHistogramBuckets: 2, reduceNativeHistogramOverMaxBuckets: true},
			schema:         3,
			offset:         1,
			deltas:         []int64{1, 2, 10},
			expectedError:  nil,
			expectedDeltas: []int64{17},
			expectedUpdate: true,
		},
		"downscaling allowed but impossible": {
			cfg:           sampleValidationConfig{maxNativeHistogramBuckets: 2, reduceNativeHistogramOverMaxBuckets: true},
			schema:        3,
			offset:        0, // This means we would have to join bucket around the boundary of 1.0, but that will never happen.
			deltas:        []int64{1, 2, 10},
			expectedError: fmt.Errorf("received a native histogram sample with too many buckets and cannot reduce"),
		},
		"valid nhcb": {
			schema:         -53,
			deltas:         []int64{1, 2, 3},
			expectedError:  nil,
			expectedDeltas: []int64{1, 2, 3},
		},
		"valid nhcb and bucket limit is set": {
			cfg:            sampleValidationConfig{maxNativeHistogramBuckets: 100, reduceNativeHistogramOverMaxBuckets: true},
			schema:         -53,
			deltas:         []int64{1, 2, 3},
			expectedError:  nil,
			expectedDeltas: []int64{1, 2, 3},
		},
		"downscaling not possible for nhcb": {
			cfg:           sampleValidationConfig{maxNativeHistogramBuckets: 2, reduceNativeHistogramOverMaxBuckets: true},
			schema:        -53,
			offset:        1,
			deltas:        []int64{1, 2, 3},
			expectedError: fmt.Errorf("received a native histogram sample with more custom buckets than the limit"),
		},
	}
	for name, tc := range testCases {
		t.Run(name, func(t *testing.T) {
			registry := prometheus.NewRegistry()
			metrics := newSampleValidationMetrics(registry)
			labels := []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "h"}, {Name: "a", Value: "a"}}
			var count uint64
			var running int64
			for _, d := range tc.deltas {
				running += d
				count += uint64(running)
			}
			hist := &mimirpb.Histogram{
				Schema:         tc.schema,
				Count:          &mimirpb.Histogram_CountInt{CountInt: count},
				PositiveSpans:  []mimirpb.BucketSpan{{Offset: tc.offset, Length: uint32(len(tc.deltas))}},
				PositiveDeltas: tc.deltas,
			}
			if tc.schema == mimirpb.NativeHistogramsWithCustomBucketsSchema {
				numBounds := int(tc.offset) + len(tc.deltas)
				hist.CustomValues = make([]float64, numBounds)
				for i := range numBounds {
					hist.CustomValues[i] = float64(i + 1)
				}
			}
			var res validationResult
			updated, _ := validateSampleHistogram(&res, model.Now(), tc.cfg, labels, hist)
			metrics.update(res.discardedSamplesByReason, "user-1", "group-1")
			err := res.Error()
			if tc.expectedError != nil {
				require.Error(t, err)
				require.ErrorContains(t, err, tc.expectedError.Error())
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectedUpdate, updated)
			require.Equal(t, tc.expectedDeltas, hist.PositiveDeltas)
		})
	}
}

func TestValidateSampleHistogramStructure(t *testing.T) {
	now := model.Now()
	ts := int64(now)

	testCases := []struct {
		name      string
		histogram mimirpb.Histogram
		wantErrID globalerror.ID
	}{
		{
			name: "count mismatch",
			histogram: mimirpb.Histogram{
				Timestamp:      ts,
				Schema:         0,
				Count:          &mimirpb.Histogram_CountInt{CountInt: 1},
				PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
				PositiveDeltas: []int64{2},
			},
			wantErrID: globalerror.NativeHistogramCountMismatch,
		},
		{
			name: "count not big enough with NaN sum",
			histogram: mimirpb.Histogram{
				Timestamp:      ts,
				Schema:         0,
				Sum:            math.NaN(),
				Count:          &mimirpb.Histogram_CountInt{CountInt: 1},
				PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
				PositiveDeltas: []int64{2},
			},
			wantErrID: globalerror.NativeHistogramCountNotBigEnough,
		},
		{
			name: "negative float count",
			histogram: mimirpb.Histogram{
				Timestamp: ts,
				Schema:    0,
				Count:     &mimirpb.Histogram_CountFloat{CountFloat: -1},
			},
			wantErrID: globalerror.NativeHistogramNegativeCount,
		},
		{
			name: "negative bucket count",
			histogram: mimirpb.Histogram{
				Timestamp:      ts,
				Schema:         0,
				Count:          &mimirpb.Histogram_CountFloat{CountFloat: 1},
				PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
				PositiveCounts: []float64{-1},
			},
			wantErrID: globalerror.NativeHistogramNegativeBucketCount,
		},
		{
			name: "span negative offset",
			histogram: mimirpb.Histogram{
				Timestamp:      ts,
				Schema:         0,
				Count:          &mimirpb.Histogram_CountInt{CountInt: 2},
				PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 1}, {Offset: -1, Length: 1}},
				PositiveDeltas: []int64{1, 0},
			},
			wantErrID: globalerror.NativeHistogramSpanNegativeOffset,
		},
		{
			name: "spans buckets mismatch",
			histogram: mimirpb.Histogram{
				Timestamp:      ts,
				Schema:         0,
				Count:          &mimirpb.Histogram_CountInt{CountInt: 1},
				PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 2}},
				PositiveDeltas: []int64{1},
			},
			wantErrID: globalerror.NativeHistogramSpansBucketsMismatch,
		},
		{
			name: "span index out of int32 range",
			histogram: mimirpb.Histogram{
				Timestamp:      ts,
				Schema:         0,
				Count:          &mimirpb.Histogram_CountInt{CountInt: 1},
				PositiveSpans:  []mimirpb.BucketSpan{{Offset: math.MinInt32, Length: 1}},
				PositiveDeltas: []int64{1},
			},
			wantErrID: globalerror.NativeHistogramSpanIndexOutOfRange,
		},
		{
			name: "exponential schema with custom bounds",
			histogram: mimirpb.Histogram{
				Timestamp:    ts,
				Schema:       0,
				CustomValues: []float64{1.0},
			},
			wantErrID: globalerror.NativeHistogramExpSchemaCustomBounds,
		},
		{
			name: "NHCB custom bounds mismatch",
			histogram: mimirpb.Histogram{
				Timestamp:      ts,
				Schema:         histogram.CustomBucketsSchema,
				Count:          &mimirpb.Histogram_CountInt{CountInt: 2},
				PositiveSpans:  []mimirpb.BucketSpan{{Offset: 0, Length: 2}},
				PositiveDeltas: []int64{1, 0},
			},
			wantErrID: globalerror.NativeHistogramCustomBucketsMismatch,
		},
		{
			name: "NHCB non-increasing custom bounds",
			histogram: mimirpb.Histogram{
				Timestamp:    ts,
				Schema:       histogram.CustomBucketsSchema,
				CustomValues: []float64{2.0, 1.0},
			},
			wantErrID: globalerror.NativeHistogramCustomBucketsInvalid,
		},
		{
			name: "NHCB infinite custom bound",
			histogram: mimirpb.Histogram{
				Timestamp:    ts,
				Schema:       histogram.CustomBucketsSchema,
				CustomValues: []float64{1.0, math.Inf(1)},
			},
			wantErrID: globalerror.NativeHistogramCustomBucketsInfinite,
		},
		{
			name: "NHCB NaN custom bound",
			histogram: mimirpb.Histogram{
				Timestamp:    ts,
				Schema:       histogram.CustomBucketsSchema,
				CustomValues: []float64{math.NaN()},
			},
			wantErrID: globalerror.NativeHistogramCustomBucketsNaN,
		},
		{
			name: "NHCB non-zero zero count",
			histogram: mimirpb.Histogram{
				Timestamp: ts,
				Schema:    histogram.CustomBucketsSchema,
				Count:     &mimirpb.Histogram_CountInt{CountInt: 1},
				ZeroCount: &mimirpb.Histogram_ZeroCountInt{ZeroCountInt: 1},
			},
			wantErrID: globalerror.NativeHistogramCustomBucketsZeroCount,
		},
		{
			name: "NHCB non-zero zero threshold",
			histogram: mimirpb.Histogram{
				Timestamp:     ts,
				Schema:        histogram.CustomBucketsSchema,
				ZeroThreshold: 0.001,
			},
			wantErrID: globalerror.NativeHistogramCustomBucketsZeroThreshold,
		},
		{
			name: "NHCB negative spans",
			histogram: mimirpb.Histogram{
				Timestamp:     ts,
				Schema:        histogram.CustomBucketsSchema,
				NegativeSpans: []mimirpb.BucketSpan{{Offset: 0, Length: 1}},
			},
			wantErrID: globalerror.NativeHistogramCustomBucketsNegativeSpans,
		},
		{
			name: "NHCB negative buckets",
			histogram: mimirpb.Histogram{
				Timestamp:      ts,
				Schema:         histogram.CustomBucketsSchema,
				NegativeDeltas: []int64{1},
			},
			wantErrID: globalerror.NativeHistogramCustomBucketsNegativeBuckets,
		},
	}

	registry := prometheus.NewRegistry()
	metrics := newSampleValidationMetrics(registry)
	ls := []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "test_hist"}}
	cfg := sampleValidationConfig{}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			var res validationResult
			h := tc.histogram
			updated, valid := validateSampleHistogram(&res, now, cfg, ls, &h)
			metrics.update(res.discardedSamplesByReason, "user-1", "group-1")
			require.False(t, updated)
			require.False(t, valid)
			require.Error(t, res.Error())
			require.ErrorContains(t, res.Error(), fmt.Sprintf("(err-mimir-%s)", tc.wantErrID))
		})
	}

	require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(fmt.Sprintf(`
		# HELP cortex_discarded_samples_total The total number of samples that were discarded.
		# TYPE cortex_discarded_samples_total counter
		cortex_discarded_samples_total{group="group-1",reason="invalid_native_histogram",user="user-1"} %d
	`, len(testCases))), "cortex_discarded_samples_total"))
}

func tooManyLabelsArgs(series []mimirpb.LabelAdapter, limit int) []any {
	metric := mimirpb.FromLabelAdaptersToMetric(series).String()
	ellipsis := ""

	if utf8.RuneCountInString(metric) > 200 {
		ellipsis = "\u2026"
	}

	return []any{len(series), limit, metric, ellipsis}
}

func TestValidUTF8Message(t *testing.T) {
	testCases := map[string]struct {
		body                      []byte
		containsNonUTF8Characters bool
	}{
		"valid message returns no error": {
			body:                      []byte("valid message"),
			containsNonUTF8Characters: false,
		},
		"message containing only UTF8 characters returns no error": {
			body:                      []byte("\n\ufffd\u0016\n\ufffd\u0002\n\u001D\n\u0011container.runtime\u0012\b\n\u0006docker\n'\n\u0012container.h"),
			containsNonUTF8Characters: false,
		},
		"message containing non-UTF8 character returns an error": {
			// \xf6 and \xd3 are not valid UTF8 characters.
			body:                      []byte("\n\xf6\x1a\n\xd3\x02\n\x1d\n\x11container.runtime\x12\x08\n\x06docker\n'\n\x12container.h"),
			containsNonUTF8Characters: true,
		},
	}

	for name, tc := range testCases {
		for _, withValidation := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s withValidation: %v", name, withValidation), func(t *testing.T) {
				msg := string(tc.body)
				if withValidation {
					msg = validUTF8Message(msg)
				}
				httpgrpcErr := httpgrpc.Error(http.StatusBadRequest, msg)

				// gogo's proto.Marshal() correctly processes both httpgrpc errors with and without non-utf8 characters.
				st, ok := grpcutil.ErrorToStatus(httpgrpcErr)
				require.True(t, ok)
				stBytes, err := proto.Marshal(st.Proto())
				require.NoError(t, err)
				require.NotNil(t, stBytes)

				//lint:ignore faillint We want to explicitly use on grpcstatus.FromError()
				grpcSt, ok := grpcstatus.FromError(httpgrpcErr)
				require.True(t, ok)
				stBytes, err = golangproto.Marshal(grpcSt.Proto())
				if withValidation {
					// Ensure that errors with validated messages can always be correctly marshaled.
					require.NoError(t, err)
					require.NotNil(t, stBytes)
				} else {
					if tc.containsNonUTF8Characters {
						// Ensure that errors with non-validated non-utf8 messages cannot be correctly marshaled.
						require.Error(t, err)
					} else {
						require.NoError(t, err)
						require.NotNil(t, stBytes)
					}
				}
			})
		}
	}
}

func TestWriteRequestValidator_ReplaceTooLongValue(t *testing.T) {
	t.Parallel()

	const wantHash = "(hash:58f49f86224fc9467549c0954fb0b9dc706e6728023bb7bd88b7958cf2115ac8)"
	for _, tc := range []struct {
		name      string
		prefixLen int
		want      string
	}{
		{name: "drop", prefixLen: 0, want: wantHash},
		{name: "truncate", prefixLen: 9, want: "xxxxxxxxx" + wantHash},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var validator writeRequestValidator
			input := strings.Repeat("x", 100)

			result := validator.replaceTooLongValue(input, tc.prefixLen)
			require.Equal(t, tc.want, result)
			// The input must be left untouched, and the result must not reference its bytes.
			require.Equal(t, strings.Repeat("x", 100), input)
			require.NotSame(t, unsafe.StringData(input), unsafe.StringData(result))

			// Replacing the same value again returns the memoized replacement.
			require.Same(t, unsafe.StringData(result), unsafe.StringData(validator.replaceTooLongValue(input, tc.prefixLen)))
		})
	}
}

type logRecorder struct {
	mtx    sync.Mutex
	writes []string
}

func (b *logRecorder) Write(buf []byte) (int, error) {
	b.mtx.Lock()
	defer b.mtx.Unlock()
	b.writes = append(b.writes, string(buf))
	return len(buf), nil
}

func (b *logRecorder) Writes() []string {
	b.mtx.Lock()
	defer b.mtx.Unlock()
	return b.writes
}

func (b *logRecorder) Clear() {
	b.mtx.Lock()
	defer b.mtx.Unlock()
	b.writes = nil
}

func stringContainsAll(s string, parts []string) bool {
	for _, part := range parts {
		if !strings.Contains(s, part) {
			return false
		}
	}
	return true
}

// TestNewValidationConfigFieldCompleteness ensures that we don't forget to populate a new field we may add to validationConfig.
func TestNewValidationConfigFieldCompleteness(t *testing.T) {
	t.Parallel()

	// 1. Create limits with prepareDefaultLimits()
	limits := prepareDefaultLimits()

	// 2. Set fields that default to zero to non-zero values
	limits.PastGracePeriod = model.Duration(5 * time.Minute)
	limits.EnforceOOOWindowOnDistributor = true
	limits.MaxNativeHistogramBuckets = 100
	limits.OutOfOrderTimeWindow = model.Duration(30 * time.Minute)
	require.NoError(t, limits.LabelValueLengthOverLimitStrategy.Set("truncate"))
	limits.BlockedLabelNamesForLabelValueBytes = flagext.StringSliceCSV{"logs"}

	// 3. Create overrides
	overrides := validation.NewLimitsOverrides(*limits, nil)

	// 4. Call newValidationConfig
	cfg := newValidationConfig("test-user", "test-user", overrides)

	// 5. Use reflection to verify all fields are non-zero
	assertNoZeroFields(t, reflect.ValueOf(cfg), "validationConfig")
}

func assertNoZeroFields(t *testing.T, v reflect.Value, path string) {
	t.Helper()

	switch v.Kind() {
	case reflect.Struct:
		for i := 0; i < v.NumField(); i++ {
			field := v.Field(i)
			fieldName := v.Type().Field(i).Name
			fieldPath := path + "." + fieldName
			assertNoZeroFields(t, field, fieldPath)
		}
	default:
		require.False(t, v.IsZero(), "field %s is zero", path)
	}
}

func TestValidateSample_EnforceOOOWindowOnDistributor(t *testing.T) {
	t.Parallel()

	now := model.Now()
	const ooo = time.Hour

	ls := []mimirpb.LabelAdapter{{Name: model.MetricNameLabel, Value: "m"}, {Name: "a", Value: "a"}}

	cases := map[string]struct {
		cfg       sampleValidationConfig
		tsOffset  time.Duration
		wantErr   bool
		wantErrID globalerror.ID
	}{
		"flag off, old sample, accepted": {
			cfg:      sampleValidationConfig{outOfOrderTimeWindow: ooo},
			tsOffset: -2 * ooo,
			wantErr:  false,
		},
		"flag on, ooo=0, accepted (no-op)": {
			cfg:      sampleValidationConfig{enforceOOOWindowOnDistributor: true, outOfOrderTimeWindow: 0},
			tsOffset: -2 * ooo,
			wantErr:  false,
		},
		"flag on, within ooo window, accepted": {
			cfg:      sampleValidationConfig{enforceOOOWindowOnDistributor: true, outOfOrderTimeWindow: ooo},
			tsOffset: -ooo / 2,
			wantErr:  false,
		},
		"flag on, older than ooo window, rejected as sample_too_old": {
			cfg:       sampleValidationConfig{enforceOOOWindowOnDistributor: true, outOfOrderTimeWindow: ooo},
			tsOffset:  -2 * ooo,
			wantErr:   true,
			wantErrID: globalerror.SampleTimestampTooOld,
		},
		"past_grace_period > 0 takes precedence over flag": {
			cfg:       sampleValidationConfig{pastGracePeriod: 10 * time.Minute, enforceOOOWindowOnDistributor: true, outOfOrderTimeWindow: ooo},
			tsOffset:  -2 * (ooo + 10*time.Minute),
			wantErr:   true,
			wantErrID: globalerror.SampleTooFarInPast,
		},
	}

	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			reg := prometheus.NewRegistry()
			metrics := newSampleValidationMetrics(reg)
			ts := now.Add(tc.tsOffset)

			var res validationResult
			validateSample(&res, now, tc.cfg, ls, mimirpb.Sample{TimestampMs: int64(ts)})
			metrics.update(res.discardedSamplesByReason, "u", "g")
			err := res.Error()
			if !tc.wantErr {
				require.NoError(t, err)
				return
			}
			require.Error(t, err)
			require.Contains(t, err.Error(), string(tc.wantErrID))

			// Also verify histogram variant behaves the same.
			hreg := prometheus.NewRegistry()
			hmetrics := newSampleValidationMetrics(hreg)
			var hres validationResult
			validateSampleHistogram(&hres, now, tc.cfg, ls, &mimirpb.Histogram{Timestamp: int64(ts), Schema: 0})
			hmetrics.update(hres.discardedSamplesByReason, "u", "g")
			herr := hres.Error()
			require.Error(t, herr)
			require.Contains(t, herr.Error(), string(tc.wantErrID))
		})
	}
}

func TestValidateLabels_RW2SharedOverLengthLabelValues(t *testing.T) {
	t.Parallel()

	const maxLabelValueLength = 80 // Must be >= validation.LabelValueHashLen (71).
	shared := strings.Repeat("s", 120)
	unshared := strings.Repeat("u", 100)
	// Made of 2-byte characters, so that the truncation point (9) would split a character.
	sharedMultiByte := strings.Repeat("é", 60)
	sharedMetricName := strings.Repeat("m", 120)

	// In a Remote Write 2.0 request, all series that reference the same symbol
	// get label values that point to the same bytes of the request buffer.
	syms := rw2util.NewSymbolTableBuilder(nil)
	series := [][]string{
		{model.MetricNameLabel, "metric_a", "value", shared},
		{model.MetricNameLabel, "metric_b", "value", shared},
		{model.MetricNameLabel, "metric_c", "other", shared, "value", unshared},
		{model.MetricNameLabel, "metric_d", "other", shared, "value", shared},
		{model.MetricNameLabel, "metric_e", "value", shared},
		{model.MetricNameLabel, "metric_f", "value", sharedMultiByte},
		{model.MetricNameLabel, "metric_g", "value", sharedMultiByte},
		{model.MetricNameLabel, sharedMetricName, "value", "h"},
		{model.MetricNameLabel, sharedMetricName, "value", "i"},
	}
	rw2Req := &mimirpb.WriteRequest{}
	for _, ls := range series {
		refs := make([]uint32, 0, len(ls))
		for _, s := range ls {
			refs = append(refs, syms.GetSymbol(s))
		}
		rw2Req.TimeseriesRW2 = append(rw2Req.TimeseriesRW2, mimirpb.TimeSeriesRW2{
			LabelsRefs: refs,
			Samples:    []mimirpb.Sample{{Value: 1, TimestampMs: 1}},
		})
	}
	rw2Req.SymbolsRW2 = syms.GetSymbols()
	data, err := rw2Req.Marshal()
	require.NoError(t, err)

	hashOf := func(v string) string {
		h := blake2b.Sum256([]byte(v))
		return "(hash:" + hex.EncodeToString(h[:]) + ")"
	}

	for _, tc := range []struct {
		name     string
		strategy validation.LabelValueLengthOverLimitStrategy
		want     func(string) string
	}{
		{
			name:     "truncate",
			strategy: validation.LabelValueLengthOverLimitStrategyTruncate,
			want: func(v string) string {
				prefixLen := maxLabelValueLength - validation.LabelValueHashLen
				for !utf8.RuneStart(v[prefixLen]) {
					prefixLen--
				}
				return v[:prefixLen] + hashOf(v)
			},
		},
		{
			name:     "drop",
			strategy: validation.LabelValueLengthOverLimitStrategyDrop,
			want:     hashOf,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			// Unmarshaling makes label values point into the buffer, so each subtest needs its own copy.
			req := &mimirpb.PreallocWriteRequest{UnmarshalFromRW2: true}
			require.NoError(t, req.Unmarshal(slices.Clone(data)))
			t.Cleanup(func() { mimirpb.ReuseSlice(req.Timeseries) })
			require.Len(t, req.Timeseries, len(series))

			// Precondition: the shared value is the same symbol, so all series point to the same bytes.
			sharedValue := req.Timeseries[0].Labels[1].Value
			require.Equal(t, shared, sharedValue)
			require.Same(t, unsafe.StringData(sharedValue), unsafe.StringData(req.Timeseries[1].Labels[1].Value))

			cfg := labelValidationConfig{
				maxLabelNameLength:                100,
				maxLabelNamesPerSeries:            10,
				maxLabelValueLength:               maxLabelValueLength,
				nameValidationScheme:              model.LegacyValidation,
				labelValueLengthOverLimitStrategy: tc.strategy,
			}
			validator := writeRequestValidator{cfg: validationConfig{labels: cfg}}
			for i := range req.Timeseries {
				var res validationResult
				require.True(t, validator.validateLabels(&res, req.Timeseries[i].Labels, 1))
				require.NoError(t, res.Error())
			}
			// One replacement per distinct over-length value.
			require.Len(t, validator.valueTooLongReplacements, 4)
			require.Equal(t, 11, validator.valueTooLongSummaries.globalCount)

			for i, ls := range series {
				want := make([]mimirpb.LabelAdapter, 0, len(ls)/2)
				for j := 0; j < len(ls); j += 2 {
					v := ls[j+1]
					if len(v) > maxLabelValueLength {
						v = tc.want(v)
					}
					want = append(want, mimirpb.LabelAdapter{Name: ls[j], Value: v})
				}
				require.Equal(t, want, req.Timeseries[i].Labels, "series %d", i)
				for _, l := range req.Timeseries[i].Labels {
					require.True(t, utf8.ValidString(l.Value), "series %d label %s", i, l.Name)
				}
			}

			// The request buffer must not be modified, because other references to the
			// same symbol (for example, in metadata or exemplars) would change too.
			require.Equal(t, shared, sharedValue)
		})
	}
}
