// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/util/validation/validate.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package distributor

import (
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
	"unsafe"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"golang.org/x/crypto/blake2b"

	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util/extract"
	"github.com/grafana/mimir/pkg/util/globalerror"
	"github.com/grafana/mimir/pkg/util/validation"
)

const (
	// The combined length of the label names and values of an Exemplar's LabelSet MUST NOT exceed 128 UTF-8 characters
	// https://github.com/OpenObservability/OpenMetrics/blob/main/specification/OpenMetrics.md#exemplars
	ExemplarMaxLabelSetLength = 128
)

var (
	// Discarded series / samples reasons.
	reasonMissingMetricName            = globalerror.MissingMetricName.LabelValue()
	reasonInvalidMetricName            = globalerror.InvalidMetricName.LabelValue()
	reasonMaxLabelNamesPerSeries       = globalerror.MaxLabelNamesPerSeries.LabelValue()
	reasonMaxLabelNamesPerInfoSeries   = globalerror.MaxLabelNamesPerInfoSeries.LabelValue()
	reasonInvalidLabel                 = globalerror.SeriesInvalidLabel.LabelValue()
	reasonInvalidLabelValue            = globalerror.SeriesInvalidLabelValue.LabelValue()
	reasonLabelNameTooLong             = globalerror.SeriesLabelNameTooLong.LabelValue()
	reasonLabelValueTooLong            = globalerror.SeriesLabelValueTooLong.LabelValue()
	reasonLabelValueBytesBlocked       = globalerror.SeriesBlockedLabelValueBytes.LabelValue()
	reasonMaxNativeHistogramBuckets    = globalerror.MaxNativeHistogramBuckets.LabelValue()
	reasonInvalidNativeHistogramSchema = globalerror.InvalidSchemaNativeHistogram.LabelValue()
	reasonInvalidNativeHistogram       = globalerror.InvalidNativeHistogram.LabelValue()
	reasonDuplicateLabelNames          = globalerror.SeriesWithDuplicateLabelNames.LabelValue()
	reasonTooFarInFuture               = globalerror.SampleTooFarInFuture.LabelValue()
	reasonTooFarInPast                 = globalerror.SampleTooFarInPast.LabelValue()
	reasonSampleTimestampTooOld        = globalerror.SampleTimestampTooOld.LabelValue()
	reasonDuplicateTimestamp           = globalerror.SampleDuplicateTimestamp.LabelValue()

	// Discarded exemplars reasons.
	reasonExemplarLabelsMissing               = globalerror.ExemplarLabelsMissing.LabelValue()
	reasonExemplarLabelsTooLong               = globalerror.ExemplarLabelsTooLong.LabelValue()
	reasonExemplarTimestampInvalid            = globalerror.ExemplarTimestampInvalid.LabelValue()
	reasonExemplarLabelsBlank                 = "exemplar_labels_blank"
	reasonExemplarTooOld                      = "exemplar_too_old"
	reasonExemplarTooFarInFuture              = "exemplar_too_far_in_future"
	reasonTooManyExemplarsPerSeriesPerRequest = "too_many_exemplars_per_series_per_request"

	// Discarded metadata reasons.
	reasonMetadataMetricNameTooLong = globalerror.MetricMetadataMetricNameTooLong.LabelValue()
	reasonMetadataUnitTooLong       = globalerror.MetricMetadataUnitTooLong.LabelValue()

	// reasonRateLimited is one of the values for the reason to discard samples.
	// Declared here to avoid duplication in ingester and distributor.
	reasonRateLimited = "rate_limited" // same for request and ingestion which are separate errors, so not using metricReasonFromErrorID with global error

	// reasonTooManyHAClusters is one of the reasons for discarding samples.
	reasonTooManyHAClusters = "too_many_ha_clusters"

	// reasonPerUserActiveSeriesLimit differs from the "per_user_series_limit" that ingesters use.
	reasonPerUserActiveSeriesLimit = "per_user_active_series_limit"

	labelNameTooLongMsgFormat = globalerror.SeriesLabelNameTooLong.MessageWithPerTenantLimitConfig(
		"received a series whose label name length exceeds the limit, label: '%.200s' series: '%.200s'",
		validation.MaxLabelNameLengthFlag,
	)
	labelValueTooLongMsgFormat = globalerror.SeriesLabelValueTooLong.MessageWithPerTenantLimitConfig(
		"received a series whose label value length of %d exceeds the limit of %d, label: '%s', value: '%.200s' (truncated) series: '%.200s'",
		validation.MaxLabelValueLengthFlag,
	)
	truncatedLabelValueMsg = globalerror.SeriesLabelValueTooLong.MessageWithPerTenantLimitConfig(
		"received some series whose label value lengths exceed the limit; label values were truncated and appended their hash value",
		validation.MaxLabelValueLengthFlag,
	)
	blockedLabelValueBytesMsgFormat = globalerror.SeriesBlockedLabelValueBytes.MessageWithPerTenantLimitConfig(
		"received a series with a value for label '%s', which is blocked because the total size of its distinct label values reached the per-label-name label value bytes threshold, series: '%.200s'",
		validation.BlockedLabelNamesForLabelValueBytesFlag,
	)
	droppedLabelValueMsg = globalerror.SeriesLabelValueTooLong.MessageWithPerTenantLimitConfig(
		"received some series whose label value lengths exceed the limit; label values were replaced by their hash value",
		validation.MaxLabelValueLengthFlag,
	)
	invalidLabelMsgFormat      = globalerror.SeriesInvalidLabel.Message("received a series with an invalid label: '%.200s' series: '%.200s'")
	invalidLabelValueMsgFormat = globalerror.SeriesInvalidLabelValue.Message("received a series with invalid value in label '%.200s': '%.200s' metric: '%.200s'")
	duplicateLabelMsgFormat    = globalerror.SeriesWithDuplicateLabelNames.Message("received a series with duplicate label name, label: '%.200s' series: '%.200s'")

	tooManyLabelsMsgFormat = globalerror.MaxLabelNamesPerSeries.MessageWithPerTenantLimitConfig(
		"received a series whose number of labels exceeds the limit (actual: %d, limit: %d) series: '%.200s%s'",
		validation.MaxLabelNamesPerSeriesFlag,
	)
	tooManyInfoLabelsMsgFormat = globalerror.MaxLabelNamesPerInfoSeries.MessageWithPerTenantLimitConfig(
		"received an info series whose number of labels exceeds the limit (actual: %d, limit: %d) series: '%.200s%s'",
		validation.MaxLabelNamesPerInfoSeriesFlag,
	)

	noMetricNameMsgFormat                 = globalerror.MissingMetricName.Message("received series has no metric name")
	invalidMetricNameMsgFormat            = globalerror.InvalidMetricName.Message("received a series with invalid metric name: '%.200s'")
	maxNativeHistogramBucketsMsgFormat    = globalerror.MaxNativeHistogramBuckets.Message("received a native histogram sample with too many buckets, timestamp: %d series: %s, buckets: %d, limit: %d")
	notReducibleNativeHistogramMsgFormat  = globalerror.NotReducibleNativeHistogram.Message("received a native histogram sample with too many buckets and cannot reduce, timestamp: %d series: %s, buckets: %d, limit: %d")
	invalidSchemaNativeHistogramMsgFormat = globalerror.InvalidSchemaNativeHistogram.Message("received a native histogram sample with an invalid schema: %d")
	sampleTimestampTooNewMsgFormat        = globalerror.SampleTooFarInFuture.MessageWithPerTenantLimitConfig(
		"received a sample whose timestamp is too far in the future, timestamp: %d series: '%.200s'",
		validation.CreationGracePeriodFlag,
	)
	sampleTimestampTooOldMsgFormat = globalerror.SampleTooFarInPast.MessageWithPerTenantLimitConfig(
		"received a sample whose timestamp is too far in the past, timestamp: %d series: '%.200s'",
		validation.PastGracePeriodFlag,
	)
	sampleTimestampTooOldOOOMsgFormat = globalerror.SampleTimestampTooOld.MessageWithPerTenantLimitConfig(
		"received a sample whose timestamp is older than the out-of-order time window, timestamp: %d series: '%.200s'",
		validation.OutOfOrderTimeWindowFlag,
	)
	exemplarEmptyLabelsMsgFormat = globalerror.ExemplarLabelsMissing.Message(
		"received an exemplar with no valid labels, timestamp: %d series: %s labels: %s",
	)
	exemplarMissingTimestampMsgFormat = globalerror.ExemplarTimestampInvalid.Message(
		"received an exemplar with no timestamp, timestamp: %d series: %s labels: %s",
	)
	exemplarMaxLabelLengthMsgFormat = globalerror.ExemplarLabelsTooLong.Message(
		fmt.Sprintf("received an exemplar where the size of its combined labels exceeds the limit of %d characters, timestamp: %%d series: %%s labels: %%s", ExemplarMaxLabelSetLength),
	)
	metadataMetricNameMissingMsgFormat = globalerror.MetricMetadataMissingMetricName.Message("received a metric metadata with no metric name")
	metadataMetricNameTooLongMsgFormat = globalerror.MetricMetadataMetricNameTooLong.MessageWithPerTenantLimitConfig(
		// When formatting this error the "cause" will always be an empty string.
		"received a metric metadata whose metric name length exceeds the limit, metric name: '%.200[2]s'",
		validation.MaxMetadataLengthFlag,
	)
	metadataUnitTooLongMsgFormat = globalerror.MetricMetadataUnitTooLong.MessageWithPerTenantLimitConfig(
		"received a metric metadata whose unit name length exceeds the limit, unit: '%.200s' metric name: '%.200s'",
		validation.MaxMetadataLengthFlag,
	)
	nativeHistogramCustomBucketsNotReducibleMsgFormat = globalerror.NativeHistogramCustomBucketsNotReducible.Message("received a native histogram sample with more custom buckets than the limit, timestamp: %d series: %s, buckets: %d, limit: %d")
)

const labelValueTooLongSummariesLimit = 10

type labelValueTooLongError struct {
	Label  labels.Label
	Series string
	Limit  int
}

func (e labelValueTooLongError) Error() string {
	return fmt.Sprintf(labelValueTooLongMsgFormat, len(e.Label.Value), e.Limit, e.Label.Name, e.Label.Value, e.Series)
}

type blockedLabelValueBytesError struct {
	LabelName string
	Series    string
}

func (e blockedLabelValueBytesError) Error() string {
	return fmt.Sprintf(blockedLabelValueBytesMsgFormat, e.LabelName, e.Series)
}

// labelValueTooLongSummaries holds a summary for each metric and label processed
// in a write request that have values exceeding the limit.
type labelValueTooLongSummaries struct {
	globalCount int
	summaries   []labelValueTooLongSummary
}

// labelValueReplacementKey identifies an over-length label value by the bytes it references,
// rather than by its content, because series that share a RW v2 symbol reference the same bytes.
type labelValueReplacementKey struct {
	data *byte
	len  int
}

// replaceTooLongValue returns the value that should replace unsafeValue: up to its first prefixLen bytes,
// cut at a UTF-8 character boundary, followed by its hash.
// It writes the hash into the bytes of unsafeValue, right after the prefix, and returns a prefix of unsafeValue.
//
// In a RW v2 request, all series that reference the same symbol share its bytes, so after the first replacement
// they no longer hold the original value. The replacement is memoized by the address of those bytes, so the
// other series get the same replacement instead of the hash of the rewritten bytes.
func (v *writeRequestValidator) replaceTooLongValue(unsafeValue mimirpb.UnsafeMutableString, prefixLen int) mimirpb.UnsafeMutableString {
	// The pointer is only used to identify the bytes, it's never dereferenced.
	// #nosec G103 -- nosemgrep: use-of-unsafe-block
	key := labelValueReplacementKey{data: unsafe.StringData(unsafeValue), len: len(unsafeValue)}
	if r, ok := v.valueTooLongReplacements[key]; ok {
		return r
	}

	for i := 0; i < utf8.UTFMax-1 && prefixLen > 0 && !utf8.RuneStart(unsafeValue[prefixLen]); i++ {
		prefixLen--
	}
	end := prefixLen + validation.LabelValueHashLen

	b := unsafeMutableStringToBytes(unsafeValue)
	h := blake2b.Sum256(b)
	buf := b[prefixLen:end]
	buf = buf[copy(buf, "(hash:"):]
	buf = buf[hex.Encode(buf, h[:]):]
	buf[0] = ')'
	// The other series sharing these bytes still see them at their original length until they get the
	// memoized replacement, and their label value is validated before that. Pad up to the next character
	// boundary, so that the rewritten bytes remain valid UTF-8.
	for i := end; i < end+utf8.UTFMax-1 && i < len(b) && !utf8.RuneStart(b[i]); i++ {
		b[i] = ' '
	}
	r := unsafeValue[:end]

	if v.valueTooLongReplacements == nil {
		v.valueTooLongReplacements = map[labelValueReplacementKey]mimirpb.UnsafeMutableString{}
	}
	v.valueTooLongReplacements[key] = r
	return r
}

func (s *labelValueTooLongSummaries) measure(unsafeMetric, unsafeLabel, unsafeValue mimirpb.UnsafeMutableString) {
	s.globalCount++
	if s.summaries == nil {
		s.summaries = make([]labelValueTooLongSummary, 0, labelValueTooLongSummariesLimit)
	}

	i := slices.IndexFunc(s.summaries, func(summary labelValueTooLongSummary) bool {
		return summary.metric == unsafeMetric && summary.label == unsafeLabel
	})
	if i != -1 {
		s.summaries[i].count++
		return
	}

	if len(s.summaries) >= labelValueTooLongSummariesLimit {
		return
	}

	s.summaries = append(s.summaries, labelValueTooLongSummary{
		metric:            strings.Clone(unsafeMetric),
		label:             strings.Clone(unsafeLabel),
		sampleValue:       fmt.Sprintf("%.200s (truncated)", unsafeValue),
		sampleValueLength: len(unsafeValue),
		count:             1,
	})
}

type labelValueTooLongSummary struct {
	metric, label     string
	count             int
	sampleValueLength int
	sampleValue       string
}

type validationConfig struct {
	samples  sampleValidationConfig
	labels   labelValidationConfig
	metadata metadataValidationConfig
}

// newValidationConfig builds a validationConfig based on the passed overrides.
// TODO: This could still be more efficient, as each overrides call performs an atomic pointer retrieval and a lookup in a map,
// TODO: but it's already better than the previous implementation, which was doing this per-sample and per-series.
func newValidationConfig(userID, limitsKey string, overrides *validation.Overrides) validationConfig {
	return validationConfig{
		samples: sampleValidationConfig{
			creationGracePeriod:                 overrides.CreationGracePeriod(userID),
			pastGracePeriod:                     overrides.PastGracePeriod(userID),
			enforceOOOWindowOnDistributor:       overrides.EnforceOOOWindowOnDistributor(userID),
			maxNativeHistogramBuckets:           overrides.MaxNativeHistogramBuckets(userID),
			reduceNativeHistogramOverMaxBuckets: overrides.ReduceNativeHistogramOverMaxBuckets(userID),
			outOfOrderTimeWindow:                overrides.OutOfOrderTimeWindow(userID),
		},
		labels: labelValidationConfig{
			maxLabelNamesPerSeries:              overrides.MaxLabelNamesPerSeries(userID),
			maxLabelNamesPerInfoSeries:          overrides.MaxLabelNamesPerInfoSeries(userID),
			maxLabelNameLength:                  overrides.MaxLabelNameLength(userID),
			maxLabelValueLength:                 overrides.MaxLabelValueLength(userID),
			labelValueLengthOverLimitStrategy:   overrides.LabelValueLengthOverLimitStrategy(userID),
			nameValidationScheme:                overrides.NameValidationScheme(limitsKey),
			blockedLabelNamesForLabelValueBytes: newBlockedLabelNames(overrides.BlockedLabelNamesForLabelValueBytes(userID)),
		},
		metadata: metadataValidationConfig{
			enforceMetadataMetricName: overrides.EnforceMetadataMetricName(userID),
			maxMetadataLength:         overrides.MaxMetadataLength(userID),
		},
	}
}

// sampleValidationConfig helps with getting required config to validate sample.
type sampleValidationConfig struct {
	creationGracePeriod                 time.Duration
	pastGracePeriod                     time.Duration
	enforceOOOWindowOnDistributor       bool
	maxNativeHistogramBuckets           int
	reduceNativeHistogramOverMaxBuckets bool
	outOfOrderTimeWindow                time.Duration
}

// labelValidationConfig helps with getting required config to validate labels.
type labelValidationConfig struct {
	maxLabelNamesPerSeries              int
	maxLabelNamesPerInfoSeries          int
	maxLabelNameLength                  int
	maxLabelValueLength                 int
	labelValueLengthOverLimitStrategy   validation.LabelValueLengthOverLimitStrategy
	nameValidationScheme                model.ValidationScheme
	blockedLabelNamesForLabelValueBytes blockedLabelNames
}

// blockedLabelNames is the set of label names for which series should be rejected.
type blockedLabelNames map[string]struct{}

func newBlockedLabelNames(names []string) blockedLabelNames {
	if len(names) == 0 {
		return nil
	}
	set := make(blockedLabelNames, len(names))
	for _, name := range names {
		set[name] = struct{}{}
	}
	return set
}

func (b blockedLabelNames) contains(name string) bool {
	_, ok := b[name]
	return ok
}

// metadataValidationConfig helps with getting required config to validate metadata.
type metadataValidationConfig struct {
	enforceMetadataMetricName bool
	maxMetadataLength         int
}

// sampleValidationMetrics is a collection of metrics used during sample validation.
type sampleValidationMetrics struct {
	reasons map[string]*prometheus.CounterVec
}

func (m *sampleValidationMetrics) update(reasons map[string]int, userID, group string) {
	for reason, count := range reasons {
		if counter, ok := m.reasons[reason]; ok {
			counter.WithLabelValues(userID, group).Add(float64(count))
		}
	}
}

func (m *sampleValidationMetrics) deleteUserMetrics(userID string) {
	filter := prometheus.Labels{"user": userID}
	for _, counter := range m.reasons {
		counter.DeletePartialMatch(filter)
	}
}

func (m *sampleValidationMetrics) deleteUserMetricsForGroup(userID, group string) {
	for _, counter := range m.reasons {
		counter.DeleteLabelValues(userID, group)
	}
}

func newSampleValidationMetrics(r prometheus.Registerer) *sampleValidationMetrics {
	reasons := [...]string{
		reasonMissingMetricName,
		reasonInvalidMetricName,
		reasonMaxLabelNamesPerSeries,
		reasonMaxLabelNamesPerInfoSeries,
		reasonInvalidLabel,
		reasonInvalidLabelValue,
		reasonLabelNameTooLong,
		reasonLabelValueTooLong,
		reasonLabelValueBytesBlocked,
		reasonMaxNativeHistogramBuckets,
		reasonInvalidNativeHistogramSchema,
		reasonInvalidNativeHistogram,
		reasonDuplicateLabelNames,
		reasonTooFarInFuture,
		reasonTooFarInPast,
		reasonSampleTimestampTooOld,
		reasonDuplicateTimestamp,
	}
	s := &sampleValidationMetrics{
		reasons: make(map[string]*prometheus.CounterVec, len(reasons)),
	}
	for _, reason := range reasons {
		s.reasons[reason] = validation.DiscardedSamplesCounter(r, reason)
	}
	return s
}

// exemplarValidationMetrics is a collection of metrics used by exemplar validation.
type exemplarValidationMetrics struct {
	labelsMissing    *prometheus.CounterVec
	timestampInvalid *prometheus.CounterVec
	labelsTooLong    *prometheus.CounterVec
	labelsBlank      *prometheus.CounterVec
	tooOld           *prometheus.CounterVec
	tooFarInFuture   *prometheus.CounterVec
	tooManyExemplars *prometheus.CounterVec
}

func (m *exemplarValidationMetrics) deleteUserMetrics(userID string) {
	m.labelsMissing.DeleteLabelValues(userID)
	m.timestampInvalid.DeleteLabelValues(userID)
	m.labelsTooLong.DeleteLabelValues(userID)
	m.labelsBlank.DeleteLabelValues(userID)
	m.tooOld.DeleteLabelValues(userID)
	m.tooFarInFuture.DeleteLabelValues(userID)
	m.tooManyExemplars.DeleteLabelValues(userID)
}

func newExemplarValidationMetrics(r prometheus.Registerer) *exemplarValidationMetrics {
	return &exemplarValidationMetrics{
		labelsMissing:    validation.DiscardedExemplarsCounter(r, reasonExemplarLabelsMissing),
		timestampInvalid: validation.DiscardedExemplarsCounter(r, reasonExemplarTimestampInvalid),
		labelsTooLong:    validation.DiscardedExemplarsCounter(r, reasonExemplarLabelsTooLong),
		labelsBlank:      validation.DiscardedExemplarsCounter(r, reasonExemplarLabelsBlank),
		tooOld:           validation.DiscardedExemplarsCounter(r, reasonExemplarTooOld),
		tooFarInFuture:   validation.DiscardedExemplarsCounter(r, reasonExemplarTooFarInFuture),
		tooManyExemplars: validation.DiscardedExemplarsCounter(r, reasonTooManyExemplarsPerSeriesPerRequest),
	}
}

// validationResult tracks validation and deduplication results.
// Sample counts include both float samples and native histograms.
type validationResult struct {
	// discardedByReason counts samples removed from the current series, grouped by
	// reason.Includes validation failures and duplicate timestamps.
	discardedSamplesByReason map[string]int

	// rejectedSamples counts samples removed from the current series because of
	// validation failures, including invalid series labels. Samples removed solely
	// because of duplicate timestamps are excluded. The caller accumulates this
	// count for partial-success responses.
	rejectedSamples int

	// firstErr holds the first validation error encountered in the request. It is
	// retained when resetCounters clears the counts for the next series. Duplicate
	// timestamps do not produce an error. It MUST NOT retain label strings backed by
	// reusable gRPC buffers.
	firstErr error
}

// add counts n failures as dropped for the given reason and returns whether it
// is the first rejected one.
// The caller is responsible for setting err in that case.
func (v *validationResult) add(reason string, n int) (first bool) {
	if v.discardedSamplesByReason == nil {
		v.discardedSamplesByReason = make(map[string]int, 1)
	}
	v.discardedSamplesByReason[reason] += n
	// duplicates aren't treated as rejections and need no validation error.
	if reason == reasonDuplicateTimestamp {
		return false
	}
	v.rejectedSamples += n
	return v.firstErr == nil
}

// increment counts a sample as dropped for the given reason, and returns whether it is the first rejected one.
// The caller is responsible for setting err in that case.
func (v *validationResult) increment(reason string) (first bool) {
	return v.add(reason, 1)
}

// resetCounters clears the per-series counts while retaining firstErr
// for the current request.
func (v *validationResult) resetCounters() {
	clear(v.discardedSamplesByReason)
	v.rejectedSamples = 0
}

// Error returns the error of the first rejected sample, or nil if none was rejected.
func (v *validationResult) Error() error {
	return v.firstErr
}

// validateSample checks the sample's timestamp against the configured limits,
// using now as the current time. It returns true if the sample is valid. Invalid
// samples are counted in res, which also keeps the request's first error. Errors
// must not retain label strings backed by reusable gRPC buffers.
func validateSample(res *validationResult, now model.Time, cfg sampleValidationConfig, ls []mimirpb.UnsafeMutableLabel, s mimirpb.Sample) bool {
	if model.Time(s.TimestampMs) > now.Add(cfg.creationGracePeriod) {
		if res.increment(reasonTooFarInFuture) {
			unsafeMetricName, _ := extract.UnsafeMetricNameFromLabelAdapters(ls)
			res.firstErr = fmt.Errorf(sampleTimestampTooNewMsgFormat, s.TimestampMs, unsafeMetricName)
		}
		return false
	}

	if cfg.pastGracePeriod > 0 {
		if model.Time(s.TimestampMs) < now.Add(-cfg.pastGracePeriod).Add(-cfg.outOfOrderTimeWindow) {
			if res.increment(reasonTooFarInPast) {
				unsafeMetricName, _ := extract.UnsafeMetricNameFromLabelAdapters(ls)
				res.firstErr = fmt.Errorf(sampleTimestampTooOldMsgFormat, s.TimestampMs, unsafeMetricName)
			}
			return false
		}
	} else if cfg.enforceOOOWindowOnDistributor && cfg.outOfOrderTimeWindow > 0 && model.Time(s.TimestampMs) < now.Add(-cfg.outOfOrderTimeWindow) {
		if res.increment(reasonSampleTimestampTooOld) {
			unsafeMetricName, _ := extract.UnsafeMetricNameFromLabelAdapters(ls)
			res.firstErr = fmt.Errorf(sampleTimestampTooOldOOOMsgFormat, s.TimestampMs, unsafeMetricName)
		}
		return false
	}

	return true
}

// validateSampleHistogram validates a histogram against the configured limits,
// using now as the current time. It may modify the histogram to meet those limits.
// It returns whether the histogram was modified and whether it is valid.
// Invalid histograms are counted in res, which also keeps the request's first error.
// Errors must not retain label strings backed by reusable gRPC buffers.
func validateSampleHistogram(res *validationResult, now model.Time, cfg sampleValidationConfig, ls []mimirpb.UnsafeMutableLabel, s *mimirpb.Histogram) (updated, valid bool) {
	if model.Time(s.Timestamp) > now.Add(cfg.creationGracePeriod) {
		if res.increment(reasonTooFarInFuture) {
			unsafeMetricName, _ := extract.UnsafeMetricNameFromLabelAdapters(ls)
			res.firstErr = fmt.Errorf(sampleTimestampTooNewMsgFormat, s.Timestamp, unsafeMetricName)
		}
		return false, false
	}

	if cfg.pastGracePeriod > 0 {
		if model.Time(s.Timestamp) < now.Add(-cfg.pastGracePeriod).Add(-cfg.outOfOrderTimeWindow) {
			if res.increment(reasonTooFarInPast) {
				unsafeMetricName, _ := extract.UnsafeMetricNameFromLabelAdapters(ls)
				res.firstErr = fmt.Errorf(sampleTimestampTooOldMsgFormat, s.Timestamp, unsafeMetricName)
			}
			return false, false
		}
	} else if cfg.enforceOOOWindowOnDistributor && cfg.outOfOrderTimeWindow > 0 && model.Time(s.Timestamp) < now.Add(-cfg.outOfOrderTimeWindow) {
		if res.increment(reasonSampleTimestampTooOld) {
			unsafeMetricName, _ := extract.UnsafeMetricNameFromLabelAdapters(ls)
			res.firstErr = fmt.Errorf(sampleTimestampTooOldOOOMsgFormat, s.Timestamp, unsafeMetricName)
		}
		return false, false
	}

	// Check if schema is either a valid exponential schema or NHCB.
	if (s.Schema < mimirpb.MinimumHistogramSchema || s.Schema > mimirpb.MaximumHistogramSchema) && s.Schema != mimirpb.NativeHistogramsWithCustomBucketsSchema {
		if res.increment(reasonInvalidNativeHistogramSchema) {
			res.firstErr = fmt.Errorf(invalidSchemaNativeHistogramMsgFormat, s.Schema)
		}
		return false, false
	}

	if err := validateNativeHistogramStructure(s); err != nil {
		if res.increment(reasonInvalidNativeHistogram) {
			id, ok := globalerror.MapNativeHistogramErr(err)
			if !ok {
				id = globalerror.InvalidNativeHistogram
			}
			res.firstErr = errors.New(id.Message(fmt.Sprintf("received an invalid native histogram sample: %v, timestamp: %d series: %s", err, s.Timestamp, mimirpb.FromLabelAdaptersToString(ls))))
		}
		return false, false
	}

	if bucketLimit := cfg.maxNativeHistogramBuckets; bucketLimit > 0 {
		bucketCount := s.BucketCount()
		if bucketCount > bucketLimit {
			if s.Schema == mimirpb.NativeHistogramsWithCustomBucketsSchema {
				// Custom buckets cannot be scaled down.
				if res.increment(reasonMaxNativeHistogramBuckets) {
					res.firstErr = fmt.Errorf(nativeHistogramCustomBucketsNotReducibleMsgFormat, s.Timestamp, mimirpb.FromLabelAdaptersToString(ls), bucketCount, bucketLimit)
				}
				return false, false
			}
			if !cfg.reduceNativeHistogramOverMaxBuckets {
				if res.increment(reasonMaxNativeHistogramBuckets) {
					res.firstErr = fmt.Errorf(maxNativeHistogramBucketsMsgFormat, s.Timestamp, mimirpb.FromLabelAdaptersToString(ls), bucketCount, bucketLimit)
				}
				return false, false
			}

			for {
				bc, err := s.ReduceResolution()
				if err != nil {
					if res.increment(reasonMaxNativeHistogramBuckets) {
						res.firstErr = fmt.Errorf(notReducibleNativeHistogramMsgFormat, s.Timestamp, mimirpb.FromLabelAdaptersToString(ls), bucketCount, bucketLimit)
					}
					return false, false
				}
				if bc < bucketLimit {
					break
				}
			}

			return true, true
		}
	}

	return false, true
}

func validateNativeHistogramStructure(s *mimirpb.Histogram) error {
	if s.IsFloatHistogram() {
		var fh histogram.FloatHistogram
		mimirpb.FromFloatHistogramProtoToFloatHistogramInto(s, &fh)
		return fh.Validate()
	}
	var h histogram.Histogram
	mimirpb.FromHistogramProtoToHistogramInto(s, &h)
	return h.Validate()
}

// validateExemplar returns an error if the exemplar is invalid.
// The returned error MUST NOT retain label strings - they point into a gRPC buffer which is re-used.
func validateExemplar(m *exemplarValidationMetrics, userID string, ls []mimirpb.UnsafeMutableLabel, e mimirpb.Exemplar) error {
	if len(e.Labels) <= 0 {
		m.labelsMissing.WithLabelValues(userID).Inc()
		return fmt.Errorf(exemplarEmptyLabelsMsgFormat, e.TimestampMs, mimirpb.FromLabelAdaptersToString(ls), mimirpb.FromLabelAdaptersToString([]mimirpb.LabelAdapter{}))
	}

	if e.TimestampMs == 0 {
		m.timestampInvalid.WithLabelValues(userID).Inc()
		return fmt.Errorf(exemplarMissingTimestampMsgFormat, e.TimestampMs, mimirpb.FromLabelAdaptersToString(ls), mimirpb.FromLabelAdaptersToString(e.Labels))
	}

	// Exemplar label length does not include chars involved in text
	// rendering such as quotes, commas, etc.  See spec and const definition.
	labelSetLen := 0
	// We require at least one label to have a non-empty name and value. Otherwise,
	// return an error. Labels with no value are ignored by the Prometheus TSDB
	// exemplar code and will be dropped when stored. We explicitly return an error
	// when there are no valid labels to make bad data easier to spot.
	foundValidLabel := false
	for _, l := range e.Labels {
		if l.Name != "" && l.Value != "" {
			foundValidLabel = true
		}

		labelSetLen += utf8.RuneCountInString(l.Name)
		labelSetLen += utf8.RuneCountInString(l.Value)
	}

	if labelSetLen > ExemplarMaxLabelSetLength {
		m.labelsTooLong.WithLabelValues(userID).Inc()
		return fmt.Errorf(exemplarMaxLabelLengthMsgFormat, e.TimestampMs, mimirpb.FromLabelAdaptersToString(ls), mimirpb.FromLabelAdaptersToString(e.Labels))
	}

	if !foundValidLabel {
		m.labelsBlank.WithLabelValues(userID).Inc()
		return fmt.Errorf(exemplarEmptyLabelsMsgFormat, e.TimestampMs, mimirpb.FromLabelAdaptersToString(ls), mimirpb.FromLabelAdaptersToString(e.Labels))
	}

	return nil
}

// validateExemplarTimestamp returns true if the exemplar timestamp is between minTS and maxTS.
// This is separate from validateExemplar() so we can silently drop old ones, not log an error.
func validateExemplarTimestamp(m *exemplarValidationMetrics, userID string, minTS, maxTS int64, e mimirpb.Exemplar) bool {
	if e.TimestampMs < minTS {
		m.tooOld.WithLabelValues(userID).Inc()
		return false
	}
	if e.TimestampMs > maxTS {
		m.tooFarInFuture.WithLabelValues(userID).Inc()
		return false
	}
	return true
}

func removeNonASCIIChars(in string) (out string) {
	foundNonASCII := false

	out = strings.Map(func(r rune) rune {
		if r <= unicode.MaxASCII {
			return r
		}

		foundNonASCII = true
		return -1
	}, in)

	if foundNonASCII {
		out = out + " (non-ascii characters removed)"
	}

	return out
}

// validateLabels records the series in res as rejected if its labels are invalid
// and returns true if the labels are valid. All totalSamplesAndHistograms samples
// and histograms of a rejected series are counted for the reason of the first
// label failure found.
// It may mutate ls and the underlying UnsafeMutableLabel/Strings.
func (v *writeRequestValidator) validateLabels(res *validationResult, ls []mimirpb.UnsafeMutableLabel, totalSamplesAndHistograms int) bool {
	cfg := v.cfg.labels
	skipLabelValidation, skipLabelCountValidation := v.skipLabelValidation, v.skipLabelCountValidation

	unsafeMetricName, err := extract.UnsafeMetricNameFromLabelAdapters(ls)
	if err != nil {
		if res.add(reasonMissingMetricName, totalSamplesAndHistograms) {
			res.firstErr = errors.New(noMetricNameMsgFormat)
		}
		return false
	}

	validationScheme := cfg.nameValidationScheme

	if !validationScheme.IsValidMetricName(unsafeMetricName) {
		if res.add(reasonInvalidMetricName, totalSamplesAndHistograms) {
			res.firstErr = fmt.Errorf(invalidMetricNameMsgFormat, removeNonASCIIChars(unsafeMetricName))
		}
		return false
	}

	if !skipLabelCountValidation && len(ls) > cfg.maxLabelNamesPerSeries {
		if strings.HasSuffix(unsafeMetricName, "_info") {
			if len(ls) > cfg.maxLabelNamesPerInfoSeries {
				if res.add(reasonMaxLabelNamesPerInfoSeries, totalSamplesAndHistograms) {
					metric, ellipsis := getMetricAndEllipsis(ls)
					res.firstErr = fmt.Errorf(tooManyInfoLabelsMsgFormat, len(ls), cfg.maxLabelNamesPerInfoSeries, metric, ellipsis)
				}
				return false
			}
		} else {
			if res.add(reasonMaxLabelNamesPerSeries, totalSamplesAndHistograms) {
				metric, ellipsis := getMetricAndEllipsis(ls)
				res.firstErr = fmt.Errorf(tooManyLabelsMsgFormat, len(ls), cfg.maxLabelNamesPerSeries, metric, ellipsis)
			}
			return false
		}
	}

	maxLabelNameLength := cfg.maxLabelNameLength
	maxLabelValueLength := cfg.maxLabelValueLength
	labelValueLengthOverLimitStrategy := cfg.labelValueLengthOverLimitStrategy

	lastLabelName := ""
	for i, l := range ls {
		if !skipLabelValidation && !validationScheme.IsValidLabelName(l.Name) {
			if res.add(reasonInvalidLabel, totalSamplesAndHistograms) {
				res.firstErr = fmt.Errorf(invalidLabelMsgFormat, l.Name, mimirpb.FromLabelAdaptersToString(ls))
			}
			return false
		} else if len(l.Name) > maxLabelNameLength {
			if res.add(reasonLabelNameTooLong, totalSamplesAndHistograms) {
				res.firstErr = fmt.Errorf(labelNameTooLongMsgFormat, l.Name, mimirpb.FromLabelAdaptersToString(ls))
			}
			return false
		} else if !skipLabelValidation && !model.LabelValue(l.Value).IsValid() {
			if res.add(reasonInvalidLabelValue, totalSamplesAndHistograms) {
				res.firstErr = fmt.Errorf(invalidLabelValueMsgFormat, l.Name, validUTF8Message(l.Value), unsafeMetricName)
			}
			return false
		} else if cfg.blockedLabelNamesForLabelValueBytes.contains(l.Name) {
			if res.add(reasonLabelValueBytesBlocked, totalSamplesAndHistograms) {
				res.firstErr = blockedLabelValueBytesError{
					LabelName: strings.Clone(l.Name),
					Series:    mimirpb.FromLabelAdaptersToString(ls),
				}
			}
			return false
		} else if len(l.Value) > maxLabelValueLength {
			switch labelValueLengthOverLimitStrategy {
			case validation.LabelValueLengthOverLimitStrategyError:
				if res.add(reasonLabelValueTooLong, totalSamplesAndHistograms) {
					res.firstErr = labelValueTooLongError{
						Label:  labels.Label{Name: strings.Clone(l.Name), Value: strings.Clone(l.Value)},
						Series: mimirpb.FromLabelAdaptersToString(ls),
						Limit:  maxLabelValueLength,
					}
				}
				return false
			case validation.LabelValueLengthOverLimitStrategyTruncate:
				v.valueTooLongSummaries.measure(unsafeMetricName, l.Name, l.Value)
				ls[i].Value = v.replaceTooLongValue(l.Value, maxLabelValueLength-validation.LabelValueHashLen)
			case validation.LabelValueLengthOverLimitStrategyDrop:
				v.valueTooLongSummaries.measure(unsafeMetricName, l.Name, l.Value)
				ls[i].Value = v.replaceTooLongValue(l.Value, 0)
			default:
				panic(fmt.Errorf("unexpected value: %v", labelValueLengthOverLimitStrategy))
			}
		}

		// Duplicate check moved outside else-if chain so it always runs,
		// even when value-too-long handling (Truncate/Drop) modified the label.
		if lastLabelName == l.Name {
			if res.add(reasonDuplicateLabelNames, totalSamplesAndHistograms) {
				res.firstErr = fmt.Errorf(duplicateLabelMsgFormat, l.Name, mimirpb.FromLabelAdaptersToString(ls))
			}
			return false
		}
		lastLabelName = l.Name
	}

	return true
}

func unsafeMutableStringToBytes(s mimirpb.UnsafeMutableString) []byte {
	return unsafe.Slice(unsafe.StringData(s), len(s))
}

// metadataValidationMetrics is a collection of metrics used by metadata validation.
type metadataValidationMetrics struct {
	missingMetricName *prometheus.CounterVec
	metricNameTooLong *prometheus.CounterVec
	unitTooLong       *prometheus.CounterVec
}

func (m *metadataValidationMetrics) deleteUserMetrics(userID string) {
	m.missingMetricName.DeleteLabelValues(userID)
	m.metricNameTooLong.DeleteLabelValues(userID)
	m.unitTooLong.DeleteLabelValues(userID)
}

func newMetadataValidationMetrics(r prometheus.Registerer) *metadataValidationMetrics {
	return &metadataValidationMetrics{
		missingMetricName: validation.DiscardedMetadataCounter(r, reasonMissingMetricName),
		metricNameTooLong: validation.DiscardedMetadataCounter(r, reasonMetadataMetricNameTooLong),
		unitTooLong:       validation.DiscardedMetadataCounter(r, reasonMetadataUnitTooLong),
	}
}

// cleanAndValidateMetadata returns an err if a metric metadata is invalid.
func cleanAndValidateMetadata(m *metadataValidationMetrics, cfg metadataValidationConfig, userID string, metadata *mimirpb.MetricMetadata) error {
	if cfg.enforceMetadataMetricName && metadata.GetMetricFamilyName() == "" {
		m.missingMetricName.WithLabelValues(userID).Inc()
		return errors.New(metadataMetricNameMissingMsgFormat)
	}

	maxMetadataValueLength := cfg.maxMetadataLength

	if len(metadata.Help) > maxMetadataValueLength {
		newlen := 0
		for idx := range metadata.Help {
			if idx > maxMetadataValueLength {
				break
			}
			newlen = idx // idx is the index of the next character, making it the length of what comes before
		}
		metadata.Help = metadata.Help[:newlen]
	}

	var err error
	if len(metadata.GetMetricFamilyName()) > maxMetadataValueLength {
		m.metricNameTooLong.WithLabelValues(userID).Inc()
		err = fmt.Errorf(metadataMetricNameTooLongMsgFormat, "", metadata.GetMetricFamilyName())
	} else if len(metadata.Unit) > maxMetadataValueLength {
		m.unitTooLong.WithLabelValues(userID).Inc()
		err = fmt.Errorf(metadataUnitTooLongMsgFormat, metadata.GetUnit(), metadata.GetMetricFamilyName())
	}

	return err
}

func getMetricAndEllipsis(ls []mimirpb.LabelAdapter) (string, string) {
	metric := mimirpb.FromLabelAdaptersToString(ls)
	ellipsis := ""

	if utf8.RuneCountInString(metric) > 200 {
		ellipsis = "\u2026"
	}
	return metric, ellipsis
}

// validUTF8ErrMessage ensures that the given message contains only valid utf8 characters.
// The presence of non-utf8 characters in some errors might break some crucial parts of distributor's logic.
// For example, if httpgrpc.HTTPServer.Handle() returns a httpgprc.Error containing a non-utf8 character,
// this error will not be propagated to httpgrpc.HTTPClient as a htttpgrpc.Error, but as a generic error,
// which might break some of Mimir internal logic.
// This is because golang's proto.Marshal(), which is used by gRPC internally, fails when it marshals the
// httpgrpc.Error containing non-utf8 character produced by httpgrpc.HTTPServer.Handle(), making the resulting
// error lose some important properties.
func validUTF8Message(msg string) string {
	return strings.ToValidUTF8(msg, string(utf8.RuneError))
}
