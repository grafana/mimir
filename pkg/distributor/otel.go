// SPDX-License-Identifier: AGPL-3.0-only

package distributor

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/gogo/protobuf/proto"
	"github.com/gogo/status"
	"github.com/grafana/dskit/grpcutil"
	"github.com/grafana/dskit/httpgrpc"
	"github.com/grafana/dskit/httpgrpc/server"
	"github.com/grafana/dskit/middleware"
	"github.com/grafana/dskit/runutil"
	"github.com/grafana/dskit/tenant"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"github.com/pkg/errors"
	"github.com/prometheus/common/model"
	"github.com/prometheus/otlptranslator"
	"github.com/prometheus/prometheus/config"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage/remote/otlptranslator/prometheusremotewrite"
	"github.com/prometheus/prometheus/util/annotations"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/pmetric"
	"go.opentelemetry.io/collector/pdata/pmetric/pmetricotlp"
	colmetricpb "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"go.uber.org/multierr"
	"google.golang.org/grpc/codes"

	"github.com/grafana/mimir/pkg/distributor/otlpappender"
	"github.com/grafana/mimir/pkg/mimirpb"
	"github.com/grafana/mimir/pkg/util"
	utillog "github.com/grafana/mimir/pkg/util/log"
	"github.com/grafana/mimir/pkg/util/retryafter"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

const (
	pbContentType   = "application/x-protobuf"
	jsonContentType = "application/json"

	otelParseError = "otlp_parse_error"
	maxErrMsgLen   = 1024

	// OTLP translation headers allow per-request control of metric name translation.
	// When both headers are set, otlpTranslationStrategyHeader takes full precedence
	// and otlpAddSuffixesHeader is ignored.
	// When only otlpAddSuffixesHeader is set, it toggles the suffix behavior of the
	// tenant's configured translation strategy (e.g. UnderscoreEscapingWithSuffixes
	// becomes UnderscoreEscapingWithoutSuffixes when set to "false").
	otlpAddSuffixesHeader         = "X-Mimir-OTLP-AddSuffixes"
	otlpTranslationStrategyHeader = "X-Mimir-OTLP-TranslationStrategy"
)

type OTLPHandlerLimits interface {
	OTelMetricSuffixesEnabled(id string) bool
	OTelCreatedTimestampZeroIngestionEnabled(id string) bool
	PromoteOTelResourceAttributes(id string) []string
	OTelKeepIdentifyingResourceAttributes(id string) bool
	OTelConvertHistogramsToNHCB(id string) bool
	OTelPromoteScopeMetadata(id string) bool
	OTelNativeDeltaIngestion(id string) bool
	OTelTranslationStrategy(id string) otlptranslator.TranslationStrategyOption
	NameValidationScheme(id string) model.ValidationScheme
	OTelLabelNameUnderscoreSanitization(string) bool
	OTelLabelNamePreserveMultipleUnderscores(string) bool
}

type OTLPPushMiddleware func(ctx context.Context, req *pmetricotlp.ExportRequest) error

// OTLPHandler is an http.Handler accepting OTLP write requests.
func OTLPHandler(
	maxRecvMsgSize int,
	requestBufferPool util.Pool,
	sourceIPs *middleware.SourceIPExtractor,
	allowTranslationHeaders bool,
	limits OTLPHandlerLimits,
	resourceAttributePromotionConfig OTelResourceAttributePromotionConfig,
	keepIdentifyingOTelResourceAttributesConfig KeepIdentifyingOTelResourceAttributesConfig,
	retryCfg retryafter.Config,
	OTLPPushMiddlewares []OTLPPushMiddleware,
	push PushFunc,
	pushMetrics *PushMetrics,
	logger log.Logger,
) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx := r.Context()
		logger := utillog.WithContext(ctx, logger)
		if sourceIPs != nil {
			source := sourceIPs.Get(r)
			if source != "" {
				logger = utillog.WithSourceIPs(source, logger)
			}
		}

		otlpConverter := newOTLPMimirConverter(otlpappender.NewCombinedAppender())

		var schemeOverride *model.ValidationScheme
		parser := newOTLPParser(
			allowTranslationHeaders,
			limits, resourceAttributePromotionConfig, keepIdentifyingOTelResourceAttributesConfig,
			otlpConverter, pushMetrics,
			OTLPPushMiddlewares,
			&schemeOverride,
		)

		supplier := func() (*mimirpb.WriteRequest, func(), int, error) {
			rb := util.NewRequestBuffers(requestBufferPool)
			var req mimirpb.PreallocWriteRequest
			uncompressedSize, err := parser(ctx, r, maxRecvMsgSize, rb, &req, logger)
			if err != nil {
				// Check for httpgrpc error, default to client error if parsing failed
				if _, ok := httpgrpc.HTTPResponseFromError(err); !ok {
					err = httpgrpc.Error(http.StatusBadRequest, err.Error())
				}

				rb.CleanUp()
				return nil, nil, 0, err
			}

			cleanup := func() {
				mimirpb.ReuseSlice(req.Timeseries)
				rb.CleanUp()
				req.WriteRequest = mimirpb.WriteRequest{}
			}
			return &req.WriteRequest, cleanup, uncompressedSize, nil
		}
		req := newRequest(supplier)
		req.contentLength = r.ContentLength
		req.onInit = func() {
			req.nameValidationSchemeOverride = schemeOverride
		}

		pushErr := push(ctx, req)
		if pushErr == nil {
			if otlpErr := otlpConverter.Err(); otlpErr != nil {
				// Push was successful, but OTLP converter left out some samples. We let the client know about it by replying with 4xx (and an insight log).
				pushErr = httpgrpc.Error(http.StatusBadRequest, otlpErr.Error())
			} else {
				// Respond as per spec:
				// https://opentelemetry.io/docs/specs/otlp/#otlphttp-response.
				var expResp colmetricpb.ExportMetricsServiceResponse
				addSuccessHeaders(w, req.artificialDelay)
				writeOTLPResponse(r, w, http.StatusOK, &expResp, logger)
				return
			}
		}

		if errors.Is(pushErr, context.Canceled) {
			level.Warn(logger).Log("msg", "push request canceled", "err", pushErr)
			writeErrorToHTTPResponseBody(r, w, statusClientClosedRequest, codes.Canceled, "push request context canceled", logger)
			return
		}
		if labelValueTooLongErr := (labelValueTooLongError{}); errors.As(pushErr, &labelValueTooLongErr) {
			// Translate from Mimir to OTel domain terminology
			pushErr = newValidationError(otelAttributeValueTooLongError{labelValueTooLongErr})
		}
		pushError := classifyOTLPPushError(pushErr)
		if pushError.isSoft {
			handlePartialOTLPPush(pushErr, int64(otlpConverter.RejectedDataPoints())+otlpConverter.PushRejectedDataPoints(pushErr), w, r, req, logger)
			return
		}
		grpcCode, errorMsg := pushError.grpcCode, pushError.msg
		httpCode := httpRetryableToOTLPRetryable(pushError.httpCode)
		if httpCode != 202 {
			// This error message is consistent with error message in Prometheus remote-write handler, and ingester's ingest-storage pushToStorage method.
			msgs := []interface{}{"msg", "detected an error while ingesting OTLP metrics request (the request may have been partially ingested)", "httpCode", httpCode, "err", pushErr}
			logLevel := level.Error
			if httpCode/100 == 4 {
				msgs = append(msgs, "insight", true)
				logLevel = level.Warn
			}
			logLevel(logger).Log(msgs...)
		}
		addErrorHeaders(w, pushErr, r, httpCode, retryCfg)
		writeErrorToHTTPResponseBody(r, w, httpCode, grpcCode, errorMsg, logger)
	})
}

func handlePartialOTLPPush(pushErr error, rejectedDataPoints int64, w http.ResponseWriter, r *http.Request, req *Request, logger log.Logger) {
	expResp := colmetricpb.ExportMetricsServiceResponse{
		PartialSuccess: &colmetricpb.ExportMetricsPartialSuccess{
			RejectedDataPoints: rejectedDataPoints,
			ErrorMessage:       pushErr.Error(),
		},
	}
	addSuccessHeaders(w, req.artificialDelay)
	writeOTLPResponse(r, w, http.StatusOK, &expResp, logger)
}

// scaledDataPoints returns the number of source data points which are rejected when rejectedSamples out of the
// totalSamples samples and histograms of a group of series are. dataPoints is the number of source data points of
// that group. It is exact when every sample is a data point (dataPoints == totalSamples) or none is, and an
// estimate otherwise, which never exceeds dataPoints and which counts at least one data point for any rejection.
func scaledDataPoints(rejectedSamples, totalSamples, dataPoints int) int {
	switch {
	case rejectedSamples <= 0 || totalSamples <= 0 || dataPoints <= 0:
		return 0
	case rejectedSamples >= totalSamples:
		return dataPoints
	}
	return (rejectedSamples*dataPoints + totalSamples - 1) / totalSamples
}

// inspectOTLPResourceMetrics observes ResourceMetrics/ScopeMetrics/Metrics
// array lengths and reports whether any ResourceMetrics carries "job" or
// "instance" as a resource attribute key.
func inspectOTLPResourceMetrics(pushMetrics *PushMetrics, req pmetricotlp.ExportRequest) (hasJobOrInstanceResourceAttr bool) {
	resourceMetricsSlice := req.Metrics().ResourceMetrics()
	pushMetrics.ObserveOTLPArrayLengths("resource_metrics", resourceMetricsSlice.Len())
	for i := 0; i < resourceMetricsSlice.Len(); i++ {
		resourceMetrics := resourceMetricsSlice.At(i)
		if !hasJobOrInstanceResourceAttr {
			attrs := resourceMetrics.Resource().Attributes()
			if _, ok := attrs.Get("job"); ok {
				hasJobOrInstanceResourceAttr = true
			} else if _, ok := attrs.Get("instance"); ok {
				hasJobOrInstanceResourceAttr = true
			}
		}
		scopeMetricsSlice := resourceMetrics.ScopeMetrics()
		pushMetrics.ObserveOTLPArrayLengths("scope_metrics", scopeMetricsSlice.Len())
		for j := 0; j < scopeMetricsSlice.Len(); j++ {
			scopeMetrics := scopeMetricsSlice.At(j)
			metricSlice := scopeMetrics.Metrics()
			pushMetrics.ObserveOTLPArrayLengths("metrics", metricSlice.Len())
		}
	}
	return hasJobOrInstanceResourceAttr
}

func newOTLPParser(
	allowTranslationHeaders bool,
	limits OTLPHandlerLimits,
	resourceAttributePromotionConfig OTelResourceAttributePromotionConfig,
	keepIdentifyingOTelResourceAttributesConfig KeepIdentifyingOTelResourceAttributesConfig,
	otlpConverter *otlpMimirConverter,
	pushMetrics *PushMetrics,
	OTLPPushMiddlewares []OTLPPushMiddleware,
	schemeOverride **model.ValidationScheme,
) parserFunc {
	convert := newOTLPConvertFunc(
		allowTranslationHeaders, limits, resourceAttributePromotionConfig, keepIdentifyingOTelResourceAttributesConfig,
		otlpConverter, pushMetrics, OTLPPushMiddlewares, schemeOverride,
	)
	return func(ctx context.Context, r *http.Request, maxRecvMsgSize int, buffers *util.RequestBuffers, req *mimirpb.PreallocWriteRequest, logger log.Logger) (int, error) {
		contentType := r.Header.Get("Content-Type")
		contentEncoding := r.Header.Get("Content-Encoding")
		var compression util.CompressionType
		switch contentEncoding {
		case "gzip":
			compression = util.Gzip
		case "lz4":
			compression = util.Lz4
		case "zstd":
			compression = util.Zstd
		case "":
			compression = util.NoCompression
		default:
			return 0, httpgrpc.Errorf(http.StatusUnsupportedMediaType, "unsupported compression: %s. Only \"gzip\", \"lz4\", \"zstd\", or no compression supported", contentEncoding)
		}

		var decoderFunc func(io.Reader) (req pmetricotlp.ExportRequest, uncompressedBodySize int, err error)
		switch contentType {
		case pbContentType:
			decoderFunc = func(reader io.Reader) (req pmetricotlp.ExportRequest, uncompressedBodySize int, err error) {
				exportReq := pmetricotlp.NewExportRequest()
				unmarshaler := otlpProtoUnmarshaler{
					request: &exportReq,
				}
				protoBodySize, err := util.ParseProtoReader(ctx, reader, int(r.ContentLength), maxRecvMsgSize, buffers, unmarshaler, compression)
				var tooLargeErr util.MsgSizeTooLargeErr
				if errors.As(err, &tooLargeErr) {
					return exportReq, 0, httpgrpc.Error(http.StatusRequestEntityTooLarge, distributorMaxOTLPRequestSizeErr{
						compressed: tooLargeErr.Compressed,
						actual:     tooLargeErr.Actual,
						limit:      tooLargeErr.Limit,
					}.Error())
				}
				return exportReq, protoBodySize, err
			}

		case jsonContentType:
			decoderFunc = func(reader io.Reader) (req pmetricotlp.ExportRequest, uncompressedBodySize int, err error) {
				exportReq := pmetricotlp.NewExportRequest()
				sz := int(r.ContentLength)
				if sz > 0 {
					// Extra space guarantees no reallocation
					sz += bytes.MinRead
				}
				buf := buffers.Get(sz)
				switch compression {
				case util.Gzip:
					gzReader, err := gzip.NewReader(reader)
					if err != nil {
						return exportReq, 0, errors.Wrap(err, "create gzip reader")
					}
					defer runutil.CloseWithLogOnErr(logger, gzReader, "close gzip reader")
					reader = gzReader
				case util.Lz4:
					reader = io.NopCloser(lz4.NewReader(reader))
				case util.Zstd:
					zstdReader, err := zstd.NewReader(reader)
					if err != nil {
						return exportReq, 0, errors.Wrap(err, "create zstd reader")
					}
					defer zstdReader.Close()
					reader = zstdReader
				}

				reader = http.MaxBytesReader(nil, io.NopCloser(reader), int64(maxRecvMsgSize))
				if _, err := buf.ReadFrom(reader); err != nil {
					if util.IsRequestBodyTooLarge(err) {
						return exportReq, 0, httpgrpc.Error(http.StatusRequestEntityTooLarge, distributorMaxOTLPRequestSizeErr{
							actual: -1,
							limit:  maxRecvMsgSize,
						}.Error())
					}

					return exportReq, 0, errors.Wrap(err, "read write request")
				}

				return exportReq, buf.Len(), exportReq.UnmarshalJSON(buf.Bytes())
			}

		default:
			return 0, httpgrpc.Errorf(http.StatusUnsupportedMediaType, "unsupported content type: %s, supported: [%s, %s]", contentType, jsonContentType, pbContentType)
		}

		// Check the request size against the message size limit, regardless of whether the request is compressed.
		// If the request is compressed and its compressed length already exceeds the size limit, there's no need to decompress it.
		if r.ContentLength > int64(maxRecvMsgSize) {
			sizeErr := distributorMaxOTLPRequestSizeErr{limit: maxRecvMsgSize}
			if compression == util.NoCompression {
				sizeErr.actual = int(r.ContentLength)
			} else {
				sizeErr.compressed = int(r.ContentLength)
			}
			return 0, httpgrpc.Error(http.StatusRequestEntityTooLarge, sizeErr.Error())
		}

		spanLogger, ctx := spanlogger.New(ctx, logger, tracer, "Distributor.OTLPHandler.decodeAndConvert")
		defer spanLogger.Finish()

		spanLogger.SetTag("content_type", contentType)
		spanLogger.SetTag("content_encoding", contentEncoding)
		spanLogger.SetTag("content_length", r.ContentLength)

		otlpReq, uncompressedBodySize, err := decoderFunc(r.Body)
		if err != nil {
			return 0, err
		}

		level.Debug(spanLogger).Log("msg", "decoding complete, starting conversion")

		return convert(ctx, otlpReq, otlpConvertParams{
			contentType:          contentType,
			contentLength:        r.ContentLength,
			uncompressedBodySize: uncompressedBodySize,
			strategyHeader:       r.Header.Get(otlpTranslationStrategyHeader),
			suffixesHeader:       r.Header.Get(otlpAddSuffixesHeader),
		}, req, logger, spanLogger)
	}
}

// otlpConvertParams holds the transport-specific details of a decoded OTLP request.
type otlpConvertParams struct {
	contentType          string
	contentLength        int64
	uncompressedBodySize int
	// strategyHeader and suffixesHeader are the values of the translation headers, if any were sent.
	strategyHeader string
	suffixesHeader string
}

// otlpConvertFunc converts a decoded OTLP request into a Mimir write request. It is shared by the HTTP and gRPC receivers.
type otlpConvertFunc func(ctx context.Context, otlpReq pmetricotlp.ExportRequest, params otlpConvertParams, req *mimirpb.PreallocWriteRequest, logger log.Logger, spanLogger *spanlogger.SpanLogger) (int, error)

func newOTLPConvertFunc(
	allowTranslationHeaders bool,
	limits OTLPHandlerLimits,
	resourceAttributePromotionConfig OTelResourceAttributePromotionConfig,
	keepIdentifyingOTelResourceAttributesConfig KeepIdentifyingOTelResourceAttributesConfig,
	otlpConverter *otlpMimirConverter,
	pushMetrics *PushMetrics,
	OTLPPushMiddlewares []OTLPPushMiddleware,
	schemeOverride **model.ValidationScheme,
) otlpConvertFunc {
	if resourceAttributePromotionConfig == nil {
		resourceAttributePromotionConfig = limits
	}
	if keepIdentifyingOTelResourceAttributesConfig == nil {
		keepIdentifyingOTelResourceAttributesConfig = limits
	}
	return func(ctx context.Context, otlpReq pmetricotlp.ExportRequest, params otlpConvertParams, req *mimirpb.PreallocWriteRequest, logger log.Logger, spanLogger *spanlogger.SpanLogger) (int, error) {
		contentType, uncompressedBodySize := params.contentType, params.uncompressedBodySize

		for _, middleware := range OTLPPushMiddlewares {
			err := middleware(ctx, &otlpReq)
			if err != nil {
				return 0, err
			}
		}

		tenantID, tenantMd, err := tenant.ExtractWithMetadata(ctx)
		if err != nil {
			return 0, err
		}

		enableCTZeroIngestion := limits.OTelCreatedTimestampZeroIngestionEnabled(tenantID)
		promoteResourceAttributes := resourceAttributePromotionConfig.PromoteOTelResourceAttributes(tenantID)
		keepIdentifyingResourceAttributes := keepIdentifyingOTelResourceAttributesConfig.OTelKeepIdentifyingResourceAttributes(tenantID)
		convertHistogramsToNHCB := limits.OTelConvertHistogramsToNHCB(tenantID)
		promoteScopeMetadata := limits.OTelPromoteScopeMetadata(tenantID)
		allowDeltaTemporality := limits.OTelNativeDeltaIngestion(tenantID)

		limitsKey := tenantMd.WithTenant(tenantID)
		translationStrategy := limits.OTelTranslationStrategy(limitsKey)
		if allowTranslationHeaders {
			strategyHeader, suffixesHeader := params.strategyHeader, params.suffixesHeader
			if strategyHeader != "" || suffixesHeader != "" {
				var err error
				translationStrategy, err = applyTranslationHeaders(strategyHeader, suffixesHeader, limits, limitsKey)
				if err != nil {
					return 0, httpgrpc.Error(http.StatusBadRequest, err.Error())
				}

				// Auto-upgrade the name validation scheme if the effective
				// translation strategy determined by the headers entails utf8
				// and the tenant isn't already using UTF-8 validation.
				if !translationStrategy.ShouldEscape() && limits.NameValidationScheme(limitsKey) != model.UTF8Validation {
					s := model.UTF8Validation
					*schemeOverride = &s
				}
			}
		}

		pushMetrics.IncOTLPRequest(tenantID)
		pushMetrics.ObserveRequestBodySize(tenantID, "otlp", int64(uncompressedBodySize), params.contentLength)
		pushMetrics.IncOTLPContentType(contentType)
		if inspectOTLPResourceMetrics(pushMetrics, otlpReq) {
			pushMetrics.IncOTLPRequestWithJobOrInstanceResourceAttribute(tenantID)
		}

		convOpts := conversionOptions{
			addSuffixes:                       translationStrategy.ShouldAddSuffixes(),
			enableCTZeroIngestion:             enableCTZeroIngestion,
			keepIdentifyingResourceAttributes: keepIdentifyingResourceAttributes,
			convertHistogramsToNHCB:           convertHistogramsToNHCB,
			promoteScopeMetadata:              promoteScopeMetadata,
			promoteResourceAttributes:         promoteResourceAttributes,
			allowDeltaTemporality:             allowDeltaTemporality,
			allowUTF8:                         !translationStrategy.ShouldEscape(),
			underscoreSanitization:            limits.OTelLabelNameUnderscoreSanitization(tenantID),
			preserveMultipleUnderscores:       limits.OTelLabelNamePreserveMultipleUnderscores(tenantID),
		}
		convSpan, convCtx := spanlogger.New(ctx, logger, tracer, "Distributor.OTLPHandler.convert")
		defer convSpan.Finish()
		metrics, metadata, metricsDropped, err := otelMetricsToSeriesAndMetadata(
			convCtx,
			otlpConverter,
			otlpReq.Metrics(),
			convOpts,
			spanLogger,
		)
		if metricsDropped > 0 {
			pushMetrics.AddOTLPParseErrorDiscardedSamples(tenantID, int(metricsDropped))
		}
		if err != nil {
			convSpan.SetTag("metrics_dropped", metricsDropped)
			return 0, err
		}

		metricCount := len(metrics)
		sampleCount := 0
		histogramCount := 0
		exemplarCount := 0

		for _, m := range metrics {
			sampleCount += len(m.Samples)
			histogramCount += len(m.Histograms)
			exemplarCount += len(m.Exemplars)
		}

		convSpan.SetTag("metric_count", metricCount)
		convSpan.SetTag("sample_count", sampleCount)
		convSpan.SetTag("histogram_count", histogramCount)
		convSpan.SetTag("exemplar_count", exemplarCount)
		convSpan.SetTag("metrics_dropped", metricsDropped)

		level.Debug(spanLogger).Log(
			"msg", "OTLP to Prometheus conversion complete",
			"metric_count", metricCount,
			"metrics_dropped", metricsDropped,
			"sample_count", sampleCount,
			"histogram_count", histogramCount,
			"exemplar_count", exemplarCount,
			"promoted_resource_attributes", promoteResourceAttributes,
		)

		req.Source = mimirpb.OTLP
		req.Timeseries = metrics
		req.Metadata = metadata
		return uncompressedBodySize, nil
	}
}

// applyTranslationHeaders returns an updated translation strategy based on strategyHeader and suffixesHeader.
// When both headers are present, strategyHeader takes full precedence.
func applyTranslationHeaders(strategyHeader, suffixesHeader string, limits OTLPHandlerLimits, limitsKey string) (otlptranslator.TranslationStrategyOption, error) {
	if strategyHeader != "" {
		strategy := otlptranslator.TranslationStrategyOption(strategyHeader)
		switch strategy {
		case otlptranslator.UnderscoreEscapingWithSuffixes, otlptranslator.UnderscoreEscapingWithoutSuffixes, otlptranslator.NoUTF8EscapingWithSuffixes, otlptranslator.NoTranslation:
			return otlptranslator.TranslationStrategyOption(strategyHeader), nil
		default:
			return "", fmt.Errorf("invalid value for %s header: %q", otlpTranslationStrategyHeader, strategy)
		}
	}

	// Only the suffixes header is set. Start from the tenant's configured strategy
	// and toggle the suffix aspect: e.g. if the tenant uses UnderscoreEscapingWithSuffixes
	// and the header says "false", the effective strategy becomes
	// UnderscoreEscapingWithoutSuffixes. The escaping mode is preserved.
	addSuffixes, err := strconv.ParseBool(suffixesHeader)
	if err != nil {
		return "", fmt.Errorf(`invalid value for %s header: %q, expected "true" or "false"`, otlpAddSuffixesHeader, suffixesHeader)
	}

	strategy := limits.OTelTranslationStrategy(limitsKey)
	switch strategy {
	case otlptranslator.UnderscoreEscapingWithSuffixes:
		if !addSuffixes {
			strategy = otlptranslator.UnderscoreEscapingWithoutSuffixes
		}
	case otlptranslator.UnderscoreEscapingWithoutSuffixes:
		if addSuffixes {
			strategy = otlptranslator.UnderscoreEscapingWithSuffixes
		}
	case otlptranslator.NoUTF8EscapingWithSuffixes:
		if !addSuffixes {
			strategy = otlptranslator.NoTranslation
		}
	case otlptranslator.NoTranslation:
		if addSuffixes {
			strategy = otlptranslator.NoUTF8EscapingWithSuffixes
		}
	default:
		panic("limits.OTelTranslationStrategy should never return an empty string")
	}
	return strategy, nil
}

// otlpPushError is a failed push, classified for the OTLP HTTP and gRPC receivers.
type otlpPushError struct {
	// grpcCode is the gRPC code of the error.
	grpcCode codes.Code
	// httpCode is the HTTP status of the error, before httpRetryableToOTLPRetryable maps it.
	httpCode int
	// msg is the error message to report to the client.
	msg string
	// isSoft is true if only some of the data points were rejected.
	isSoft bool
}

// classifyOTLPPushError classifies a push error the same way for the OTLP HTTP and gRPC receivers. Callers that
// respond with HTTP map httpCode with httpRetryableToOTLPRetryable.
func classifyOTLPPushError(pushErr error) otlpPushError {
	// Errors returned by the supplier function are usually created with the httpgrpc package, and carry an HTTP status
	// code. However, distributor's write path is complex and has a lot of dependencies, so sometimes they don't.
	if st, ok := grpcutil.ErrorToStatus(pushErr); ok {
		httpCode := http.StatusServiceUnavailable
		if util.IsHTTPStatusCode(st.Code()) {
			httpCode = int(st.Code())
		}
		return otlpPushError{grpcCode: st.Code(), httpCode: httpCode, msg: st.Message()}
	}

	var distributorErr Error
	if errors.Is(pushErr, context.DeadlineExceeded) || !errors.As(pushErr, &distributorErr) {
		return otlpPushError{grpcCode: codes.Internal, httpCode: http.StatusServiceUnavailable, msg: pushErr.Error()}
	}

	httpCode := errorCauseToHTTPStatusCode(distributorErr.Cause())
	var httpStatusErr ErrorWithHTTPStatusCode
	if errors.As(pushErr, &httpStatusErr) {
		httpCode = httpStatusErr.HTTPStatusCode()
	}
	return otlpPushError{
		grpcCode: errorCauseToGRPCStatusCode(distributorErr.Cause()),
		httpCode: httpCode,
		msg:      pushErr.Error(),
		isSoft:   distributorErr.IsSoft(),
	}
}

// httpRetryableToOTLPRetryable maps non-retryable 5xx HTTP status codes according
// to the OTLP specifications (https://opentelemetry.io/docs/specs/otlp/#failures-1)
// to http.StatusServiceUnavailable. In case of a non-retryable HTTP status code,
// httpRetryableToOTLPRetryable returns the HTTP status code itself.
// Unlike Prometheus, which retries 429 and all 5xx HTTP status codes,
// the OTLP client only retries on HTTP status codes 429, 502, 503, and 504.
func httpRetryableToOTLPRetryable(httpStatusCode int) int {
	if httpStatusCode/100 == 5 {
		mask := httpStatusCode % 100
		// We map all 5xx except 502, 503 and 504 into 503.
		if mask <= 1 || mask > 4 {
			return http.StatusServiceUnavailable
		}
	}
	return httpStatusCode
}

// writeErrorToHTTPResponseBody converts the given error into a gRPC status and marshals it into a byte slice, in order to be written to the response body.
// See doc https://opentelemetry.io/docs/specs/otlp/#failures-1.
func writeErrorToHTTPResponseBody(r *http.Request, w http.ResponseWriter, httpCode int, grpcCode codes.Code, msg string, logger log.Logger) {
	validUTF8Msg := validUTF8Message(msg)
	if server.IsHandledByHttpgrpcServer(r.Context()) {
		w.Header().Set(server.ErrorMessageHeaderKey, validUTF8Msg) // If httpgrpc Server wants to convert this HTTP response into error, use this error message, instead of using response body.
	}

	st := status.New(grpcCode, validUTF8Msg).Proto()
	writeOTLPResponse(r, w, httpCode, st, logger)
}

func writeOTLPResponse(r *http.Request, w http.ResponseWriter, httpCode int, payload proto.Message, logger log.Logger) {
	// Per OTLP spec (see: https://opentelemetry.io/docs/specs/otlp/#otlphttp-response), the server MUST mirror
	// the request Content-Type in responses. The parser validates Content-Type and only accepts
	// application/json or application/x-protobuf. For requests with unsupported Content-Type that are rejected by the parser,
	// we default to application/x-protobuf.
	contentType := r.Header.Get("Content-Type")
	switch contentType {
	case jsonContentType, pbContentType:
		// Valid Content-Type, mirror it in the response.
	default:
		// Unsupported Content-Type, default to protobuf.
		contentType = pbContentType
	}

	w.Header().Set("X-Content-Type-Options", "nosniff")

	body, _, err := marshal(payload, contentType)
	if err != nil {
		httpCode = http.StatusInternalServerError
		level.Error(logger).Log("msg", "failed to marshal payload", "err", err, "payload", payload, "content_type", contentType)
		// Retry with a minimal Status message. If this also fails, marshaling is fundamentally broken.
		var format string
		body, format, err = marshal(status.New(codes.Internal, "failed to marshal OTLP response").Proto(), contentType)
		err = errors.Wrapf(err, "marshalling %T to %s", payload, format)
	}
	if err != nil {
		level.Error(logger).Log("msg", "OTLP response marshal failed, responding without payload", "err", err, "content_type", contentType)
		// If marshalling both the original and fallback message fails, return empty body with text/plain to signal the failure
		contentType = "text/plain"
		body = nil
	}

	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(httpCode)
	if len(body) == 0 {
		return
	}
	if _, err := w.Write(body); err != nil {
		level.Error(logger).Log("msg", "failed to write OTLP error response", "err", err, "content_type", contentType)
	}
}

func marshal(payload proto.Message, contentType string) ([]byte, string, error) {
	if contentType == jsonContentType {
		data, err := json.Marshal(payload)
		return data, "JSON", err
	}

	data, err := proto.Marshal(payload)
	return data, "protobuf", err
}

// otlpProtoUnmarshaler implements proto.Message wrapping pmetricotlp.ExportRequest.
type otlpProtoUnmarshaler struct {
	request *pmetricotlp.ExportRequest
}

func (o otlpProtoUnmarshaler) ProtoMessage() {}

func (o otlpProtoUnmarshaler) Reset() {}

func (o otlpProtoUnmarshaler) String() string {
	return ""
}

func (o otlpProtoUnmarshaler) Unmarshal(data []byte) error {
	return o.request.UnmarshalProto(data)
}

type conversionOptions struct {
	addSuffixes                       bool
	enableCTZeroIngestion             bool
	keepIdentifyingResourceAttributes bool
	convertHistogramsToNHCB           bool
	promoteScopeMetadata              bool
	promoteResourceAttributes         []string
	allowDeltaTemporality             bool
	allowUTF8                         bool
	underscoreSanitization            bool
	preserveMultipleUnderscores       bool
}

func otelMetricsToSeriesAndMetadata(
	ctx context.Context,
	converter *otlpMimirConverter,
	md pmetric.Metrics,
	opts conversionOptions,
	logger log.Logger,
) ([]mimirpb.PreallocTimeseries, []*mimirpb.MetricMetadata, int, error) {
	settings := prometheusremotewrite.Settings{
		AddMetricSuffixes:                    opts.addSuffixes,
		PromoteResourceAttributes:            prometheusremotewrite.NewPromoteResourceAttributes(config.OTLPConfig{PromoteResourceAttributes: opts.promoteResourceAttributes}),
		KeepIdentifyingResourceAttributes:    opts.keepIdentifyingResourceAttributes,
		ConvertHistogramsToNHCB:              opts.convertHistogramsToNHCB,
		PromoteScopeMetadata:                 opts.promoteScopeMetadata,
		AllowDeltaTemporality:                opts.allowDeltaTemporality,
		AllowUTF8:                            opts.allowUTF8,
		LabelNameUnderscoreSanitization:      opts.underscoreSanitization,
		LabelNamePreserveMultipleUnderscores: opts.preserveMultipleUnderscores,
	}
	converter.appender.EnableCreatedTimestampZeroIngestion = opts.enableCTZeroIngestion
	mimirTS, metadata := converter.ToSeriesAndMetadata(ctx, md, settings, logger)

	dropped := converter.DroppedTotal()
	if len(mimirTS) == 0 && dropped > 0 {
		return nil, nil, dropped, converter.Err()
	}
	return mimirTS, metadata, dropped, nil
}

type otlpMimirConverter struct {
	appender  *otlpappender.MimirAppender
	converter *prometheusremotewrite.PrometheusConverter
	// err holds OTLP parse errors
	err error
	// droppedByWarning counts metrics dropped for an unsupported temporality, which the translator reports as warnings rather than errors.
	// Metrics sharing a name count once, because annotations are keyed by message.
	droppedByWarning int
	// rejectedDataPoints counts the data points of the metrics the converter discarded entirely.
	rejectedDataPoints int
	// convertedSamples and convertedDataPoints count the samples and histograms of the converted series, and the
	// OTLP data points they stem from. Their ratio estimates how many data points the samples rejected by ingesters
	// stand for, which ingesters can't tell.
	convertedSamples, convertedDataPoints int
	// warningMsgs holds up to 5 messages of the warnings counted in droppedByWarning.
	warningMsgs []string
}

func newOTLPMimirConverter(appender *otlpappender.MimirAppender) *otlpMimirConverter {
	return &otlpMimirConverter{
		appender:  appender,
		converter: prometheusremotewrite.NewPrometheusConverter(appender),
	}
}

func (c *otlpMimirConverter) ToSeriesAndMetadata(ctx context.Context, md pmetric.Metrics, settings prometheusremotewrite.Settings, logger log.Logger) ([]mimirpb.PreallocTimeseries, []*mimirpb.MetricMetadata) {
	if c.err != nil {
		return nil, nil
	}

	var annots annotations.Annotations
	annots, c.err = c.converter.FromMetrics(ctx, md, settings)
	// Count only invalid-temporality warnings, since that's the only warning category known to discard samples.
	// The other categories either keep the data or, for empty data points, drop a metric that has no samples.
	c.droppedByWarning = prometheusremotewrite.CountWarningsByCategory(annots)[prometheusremotewrite.WarningCategoryInvalidTemporality]
	if c.droppedByWarning > 0 || c.err != nil {
		c.rejectedDataPoints = countRejectedDataPoints(md, settings)
	}
	if c.droppedByWarning > 0 {
		c.warningMsgs = c.warningMsgs[:0]
		for msg, err := range annots {
			if prometheusremotewrite.WarningCategoryOf(err) == prometheusremotewrite.WarningCategoryInvalidTemporality {
				c.warningMsgs = append(c.warningMsgs, msg)
				if len(c.warningMsgs) == 5 {
					break
				}
			}
		}
		level.Warn(logger).Log("msg", "dropped OTLP metrics with unsupported temporality", "count", c.droppedByWarning, "warnings", strings.Join(c.warningMsgs, "; "))
	}

	timeseries, metadata := c.appender.GetResult()
	c.convertedSamples, c.convertedDataPoints = 0, 0
	for _, ts := range timeseries {
		c.convertedSamples += len(ts.Samples) + len(ts.Histograms)
		c.convertedDataPoints += ts.SourceDataPoints
	}
	return timeseries, metadata
}

func (c *otlpMimirConverter) DroppedTotal() int {
	dropped := c.droppedByWarning
	if c.err != nil {
		dropped += len(multierr.Errors(c.err))
	}
	return dropped
}

func (c *otlpMimirConverter) Err() error {
	if c.err != nil {
		return fmt.Errorf("otlp parse error: %s", truncatedErrorMessage(c.err, maxErrMsgLen))
	}
	return nil
}

// RejectedDataPoints returns the number of OTLP data points the converter discarded. Metrics dropped for an unsupported
// temporality or an invalid name count all of their data points. Other conversion errors can't be attributed to a
// metric, so they count as one data point each at least. Warnings don't count on their own, because the data points
// of the metrics they drop are counted already, and a dropped metric may have none.
func (c *otlpMimirConverter) RejectedDataPoints() int {
	if c.err == nil {
		return c.rejectedDataPoints
	}
	return max(c.rejectedDataPoints, len(multierr.Errors(c.err)))
}

// PushRejectedDataPoints returns the number of OTLP data points which a soft push error rejected after the conversion.
// Rejections by the distributor are counted per data point. Ingesters only report rejected samples, and a
// data point may expand into several of them (e.g. a classic histogram), so these are scaled to data points
// by the ratio of data points to samples of the converted request. That estimate is capped by the data points the
// distributor forwarded, so that the total never exceeds the data points of the converted request.
func (c *otlpMimirConverter) PushRejectedDataPoints(pushErr error) int64 {
	var ingPushErr ingesterPushError
	var asErr activeSeriesLimitedError
	var vErr validationError
	switch {
	case errors.As(pushErr, &ingPushErr):
		forwarded := max(int64(c.convertedDataPoints)-ingPushErr.rejectedDataPoints, 0)
		scaled := int64(scaledDataPoints(int(ingPushErr.rejectedSamples), c.convertedSamples, c.convertedDataPoints))
		return ingPushErr.rejectedDataPoints + min(scaled, forwarded)
	case errors.As(pushErr, &asErr):
		return asErr.rejectedDataPoints
	case errors.As(pushErr, &vErr):
		return vErr.rejectedDataPoints
	}
	return 0
}

// countRejectedDataPoints counts the data points of the metrics which the translator discards entirely, mirroring
// its checks for temporality and metric name.
func countRejectedDataPoints(md pmetric.Metrics, settings prometheusremotewrite.Settings) int {
	namer := otlptranslator.MetricNamer{
		Namespace:          settings.Namespace,
		WithMetricSuffixes: settings.AddMetricSuffixes,
		UTF8Allowed:        settings.AllowUTF8,
	}
	rejected := 0
	rms := md.ResourceMetrics()
	for i := range rms.Len() {
		sms := rms.At(i).ScopeMetrics()
		for j := range sms.Len() {
			ms := sms.At(j).Metrics()
			for k := range ms.Len() {
				m := ms.At(k)
				var points int
				var temporality pmetric.AggregationTemporality
				hasTemporality := true
				switch m.Type() {
				case pmetric.MetricTypeGauge:
					points, hasTemporality = m.Gauge().DataPoints().Len(), false
				case pmetric.MetricTypeSummary:
					points, hasTemporality = m.Summary().DataPoints().Len(), false
				case pmetric.MetricTypeSum:
					points, temporality = m.Sum().DataPoints().Len(), m.Sum().AggregationTemporality()
				case pmetric.MetricTypeHistogram:
					points, temporality = m.Histogram().DataPoints().Len(), m.Histogram().AggregationTemporality()
				case pmetric.MetricTypeExponentialHistogram:
					points, temporality = m.ExponentialHistogram().DataPoints().Len(), m.ExponentialHistogram().AggregationTemporality()
				default:
					continue
				}
				validTemporality := !hasTemporality ||
					temporality == pmetric.AggregationTemporalityCumulative ||
					(settings.AllowDeltaTemporality && temporality == pmetric.AggregationTemporalityDelta)
				if !validTemporality {
					rejected += points
					continue
				}
				if _, err := namer.Build(prometheusremotewrite.TranslatorMetricFromOtelMetric(m)); err != nil {
					rejected += points
				}
			}
		}
	}
	return rejected
}

// DropMessage describes everything the converter dropped, including temporality warnings.
// It returns an empty string when nothing was dropped.
func (c *otlpMimirConverter) DropMessage() string {
	var parts []string
	if err := c.Err(); err != nil {
		parts = append(parts, err.Error())
	}
	if len(c.warningMsgs) > 0 {
		// Warnings quote client-supplied metric names, so the number of messages doesn't bound their size.
		warnings := "dropped metrics with unsupported temporality: " + strings.Join(c.warningMsgs, "; ")
		if len(warnings) > maxErrMsgLen {
			warnings = warnings[:maxErrMsgLen]
		}
		parts = append(parts, warnings)
	}
	return strings.Join(parts, "; ")
}

// truncatedErrorMessage returns the same message as err.Error(), truncated to maxLen bytes.
// The OTLP translator calls errors.Join() once per invalid metric, which nests the errors,
// and calling Error() on N nested errors allocates O(N^2) bytes.
// Instead, walk the joined errors and stop once maxLen bytes have been written.
func truncatedErrorMessage(err error, maxLen int) string {
	var sb strings.Builder
	stack := []error{err}
	for len(stack) > 0 && sb.Len() < maxLen {
		e := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if e == nil {
			continue
		}

		if joined, ok := e.(interface{ Unwrap() []error }); ok {
			errs := joined.Unwrap()
			for i := len(errs) - 1; i >= 0; i-- {
				stack = append(stack, errs[i])
			}
			continue
		}

		if sb.Len() > 0 {
			sb.WriteByte('\n')
		}
		sb.WriteString(e.Error())
	}

	msg := sb.String()
	if len(msg) > maxLen {
		msg = msg[:maxLen]
	}
	return msg
}

// TimeseriesToOTLPRequest is used in tests to convert Prometheus types to OTEL types.
//
// If you provide exemplars they will be placed on the first float histogram sample.
//
// NOTE: This should not be called from production code besides continuoustest.
func TimeseriesToOTLPRequest(timeseries []prompb.TimeSeries, metadata []mimirpb.MetricMetadata) pmetricotlp.ExportRequest {
	d := pmetric.NewMetrics()

	for _, ts := range timeseries {
		name := ""
		attributes := pcommon.NewMap()

		for _, l := range ts.Labels {
			if l.Name == model.MetricNameLabel {
				name = l.Value
				continue
			}

			attributes.PutStr(l.Name, l.Value)
		}

		rms := d.ResourceMetrics()
		rm := rms.AppendEmpty()
		rm.Resource().Attributes().PutStr("resource.attr", "value")
		sm := rm.ScopeMetrics()

		if len(ts.Samples) > 0 {
			metric := sm.AppendEmpty().Metrics().AppendEmpty()
			metric.SetName(name)
			metric.SetEmptyGauge()
			for _, m := range metadata {
				if m.MetricFamilyName == name {
					metric.SetDescription(m.GetHelp())
					metric.SetUnit(m.GetUnit())
				}
			}
			for i, sample := range ts.Samples {
				datapoint := metric.Gauge().DataPoints().AppendEmpty()
				datapoint.SetTimestamp(pcommon.Timestamp(sample.Timestamp * time.Millisecond.Nanoseconds()))
				datapoint.SetDoubleValue(sample.Value)
				attributes.CopyTo(datapoint.Attributes())
				if i == 0 {
					for _, tsEx := range ts.Exemplars {
						ex := datapoint.Exemplars().AppendEmpty()
						ex.SetDoubleValue(tsEx.Value)
						ex.SetTimestamp(pcommon.Timestamp(tsEx.Timestamp * time.Millisecond.Nanoseconds()))
						ex.FilteredAttributes().EnsureCapacity(len(tsEx.Labels))
						for _, label := range tsEx.Labels {
							ex.FilteredAttributes().PutStr(label.Name, label.Value)
						}
					}
				}
			}
		}

		if len(ts.Histograms) > 0 {
			metric := sm.AppendEmpty().Metrics().AppendEmpty()
			metric.SetName(name)
			metric.SetEmptyExponentialHistogram()
			for _, m := range metadata {
				if m.MetricFamilyName == name {
					metric.SetDescription(m.GetHelp())
					metric.SetUnit(m.GetUnit())
				}
			}
			metric.ExponentialHistogram().SetAggregationTemporality(pmetric.AggregationTemporalityCumulative)
			for i, histogram := range ts.Histograms {
				if _, isFloatCount := histogram.Count.(*prompb.Histogram_CountFloat); isFloatCount {
					panic(fmt.Sprintf("prometheus histograms with float counts cannot be converted to OTEL exponential histograms, this is a bug. histogram: %+v", histogram))
				}

				datapoint := metric.ExponentialHistogram().DataPoints().AppendEmpty()
				datapoint.SetTimestamp(pcommon.Timestamp(histogram.Timestamp * time.Millisecond.Nanoseconds()))
				datapoint.SetScale(histogram.Schema)
				datapoint.SetCount(histogram.GetCountInt())

				offset, counts := translateBucketsLayout(histogram.PositiveSpans, histogram.PositiveDeltas)
				datapoint.Positive().SetOffset(offset)
				datapoint.Positive().BucketCounts().FromRaw(counts)

				offset, counts = translateBucketsLayout(histogram.NegativeSpans, histogram.NegativeDeltas)
				datapoint.Negative().SetOffset(offset)
				datapoint.Negative().BucketCounts().FromRaw(counts)

				datapoint.SetSum(histogram.GetSum())
				datapoint.SetZeroCount(histogram.GetZeroCountInt())
				attributes.CopyTo(datapoint.Attributes())
				if i == 0 {
					for _, tsEx := range ts.Exemplars {
						ex := datapoint.Exemplars().AppendEmpty()
						ex.SetDoubleValue(tsEx.Value)
						ex.SetTimestamp(pcommon.Timestamp(tsEx.Timestamp * time.Millisecond.Nanoseconds()))
						ex.FilteredAttributes().EnsureCapacity(len(tsEx.Labels))
						for _, label := range tsEx.Labels {
							ex.FilteredAttributes().PutStr(label.Name, label.Value)
						}
					}
				}
			}
		}
	}

	return pmetricotlp.NewExportRequestFromMetrics(d)
}

// translateBucketLayout the test function that translates the Prometheus native histograms buckets
// layout to the OTel exponential histograms sparse buckets layout. It is the inverse function to
// https://github.com/open-telemetry/opentelemetry-collector-contrib/blob/47471382940a0d794a387b06c99413520f0a68f8/pkg/translator/prometheusremotewrite/histograms.go#L118
func translateBucketsLayout(spans []prompb.BucketSpan, deltas []int64) (int32, []uint64) {
	if len(spans) == 0 {
		return 0, []uint64{}
	}

	firstSpan := spans[0]
	bucketsCount := int(firstSpan.Length)
	for i := 1; i < len(spans); i++ {
		bucketsCount += int(spans[i].Offset) + int(spans[i].Length)
	}
	buckets := make([]uint64, bucketsCount)

	bucketIdx := 0
	deltaIdx := 0
	currCount := int64(0)

	for s, span := range spans {
		// The offset of the first span is the offset of the OTLP buckets, rather than a gap.
		if s > 0 {
			bucketIdx += int(span.Offset)
		}
		for i := 0; i < int(span.GetLength()); i++ {
			currCount += deltas[deltaIdx]
			buckets[bucketIdx] = uint64(currCount)
			deltaIdx++
			bucketIdx++
		}
	}

	return firstSpan.Offset - 1, buckets
}

type otelAttributeValueTooLongError struct {
	labelValueTooLongError
}

func (e otelAttributeValueTooLongError) Error() string {
	return fmt.Sprintf(
		"received a metric whose attribute value length of %d exceeds the limit of %d, attribute: '%s', value: '%.200s' (truncated) metric: '%.200s'. See: https://grafana.com/docs/grafana-cloud/send-data/otlp/otlp-format-considerations/#metrics-ingestion-limits",
		len(e.Label.Value), e.Limit, e.Label.Name, e.Label.Value, e.Series,
	)
}
