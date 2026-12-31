// SPDX-License-Identifier: AGPL-3.0-only
// Provenance-includes-location: https://github.com/cortexproject/cortex/blob/master/pkg/util/http.go
// Provenance-includes-license: Apache-2.0
// Provenance-includes-copyright: The Cortex Authors.

package util

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"html/template"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/gogo/protobuf/proto"
	"github.com/golang/snappy"
	"github.com/grafana/dskit/flagext"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"go.yaml.in/yaml/v3"
	"google.golang.org/grpc/codes"
)

// IsRequestBodyTooLarge returns true if the error is "http: request body too large".
func IsRequestBodyTooLarge(err error) bool {
	return err != nil && strings.Contains(err.Error(), "http: request body too large")
}

// BasicAuth configures basic authentication for HTTP clients.
type BasicAuth struct {
	Username string         `yaml:"basic_auth_username"`
	Password flagext.Secret `yaml:"basic_auth_password"`
}

func (b *BasicAuth) RegisterFlagsWithPrefix(prefix string, f *flag.FlagSet) {
	f.StringVar(&b.Username, prefix+"basic-auth-username", "", "HTTP Basic authentication username. It overrides the username set in the URL (if any).")
	f.Var(&b.Password, prefix+"basic-auth-password", "HTTP Basic authentication password. It overrides the password set in the URL (if any).")
}

// IsEnabled returns false if basic authentication isn't enabled.
func (b BasicAuth) IsEnabled() bool {
	return b.Username != "" || b.Password.String() != ""
}

// WriteJSONResponse writes some JSON as a HTTP response.
func WriteJSONResponse(w http.ResponseWriter, v interface{}) {
	w.Header().Set("Content-Type", "application/json")

	data, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// We ignore errors here, because we cannot do anything about them.
	// Write will trigger sending Status code, so we cannot send a different status code afterwards.
	// Also this isn't internal error, but error communicating with client.
	_, _ = w.Write(data)
}

// WriteYAMLResponse writes some YAML as a HTTP response.
func WriteYAMLResponse(w http.ResponseWriter, v interface{}) {
	// There is not standardised content-type for YAML, text/plain ensures the
	// YAML is displayed in the browser instead of offered as a download
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")

	data, err := yaml.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	// We ignore errors here, because we cannot do anything about them.
	// Write will trigger sending Status code, so we cannot send a different status code afterwards.
	// Also this isn't internal error, but error communicating with client.
	_, _ = w.Write(data)
}

// WriteTextResponse sends message as text/plain response with 200 status code.
func WriteTextResponse(w http.ResponseWriter, message string) {
	w.Header().Set("Content-Type", "text/plain")

	// Ignore inactionable errors.
	_, _ = w.Write([]byte(message))
}

// WriteHTMLResponse sends message as text/html response with 200 status code.
func WriteHTMLResponse(w http.ResponseWriter, message string) {
	w.Header().Set("Content-Type", "text/html")

	// Ignore inactionable errors.
	_, _ = w.Write([]byte(message))
}

// RenderHTTPResponse either responds with JSON or a rendered HTML page using the passed in template
// by checking the Accepts header.
func RenderHTTPResponse(w http.ResponseWriter, v interface{}, t *template.Template, r *http.Request) {
	accept := r.Header.Get("Accept")
	if strings.Contains(accept, "application/json") {
		WriteJSONResponse(w, v)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	err := t.Execute(w, v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// StreamWriteYAMLResponse stream writes data as http response
func StreamWriteYAMLResponse(w http.ResponseWriter, iter chan interface{}, logger log.Logger) {
	w.Header().Set("Content-Type", "application/yaml")
	for v := range iter {
		data, err := yaml.Marshal(v)
		if err != nil {
			level.Error(logger).Log("msg", "yaml marshal failed", "err", err)
			continue
		}
		_, err = w.Write(data)
		if err != nil {
			level.Error(logger).Log("msg", "write http response failed", "err", err)
			return
		}
	}
}

// CompressionType for encoding and decoding requests and responses.
type CompressionType int

// Values for CompressionType
const (
	NoCompression CompressionType = iota
	RawSnappy
	Gzip
	Lz4
	Zstd
)

// UnmarshalError wraps a proto unmarshal failure in ParseProtoReader: the
// body was fully read and decompressed, but its contents are not a valid
// proto message. Callers can match it with errors.As to tell a malformed
// payload apart from a body-read failure, which may surface as the same
// underlying error (for example io.ErrUnexpectedEOF for both a truncated
// stream and a truncated message).
type UnmarshalError struct {
	Err error
}

func (e UnmarshalError) Error() string {
	return e.Err.Error()
}

func (e UnmarshalError) Unwrap() error {
	return e.Err
}

// DecompressError wraps a decompression failure where the underlying body
// was read to a clean EOF: the client sent the whole (compressed) body, but
// it is not a valid compressed stream (for example a gzip payload with a
// truncated trailer). Callers can match it with errors.As to tell a
// malformed payload apart from a body-read failure, which may surface as
// the same underlying error (io.ErrUnexpectedEOF for both a truncated
// compressed stream and a client disconnect mid-body).
type DecompressError struct {
	Err error
}

func (e DecompressError) Error() string {
	return e.Err.Error()
}

func (e DecompressError) Unwrap() error {
	return e.Err
}

// EOFReader wraps a request body reader and records whether it was read to
// a clean EOF. Decompression code uses it to distinguish a malformed
// compressed payload that was received in full (clean EOF, then a
// decompression error) from a client disconnect mid-body (the body reader
// itself fails).
type EOFReader struct {
	Reader io.Reader
	// EOF reports whether the underlying reader returned io.EOF.
	EOF bool
}

func (r *EOFReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if err == io.EOF {
		r.EOF = true
	}
	return n, err
}

// ParseProtoReader parses a compressed proto from an io.Reader.
// You can pass in an optional RequestBuffers.
// If no error is returned, the returned actualSize is the size of the uncompressed proto.
func ParseProtoReader(ctx context.Context, reader io.Reader, expectedSize, maxSize int, buffers *RequestBuffers, req proto.Message, compression CompressionType) (actualSize int, err error) {
	sp := trace.SpanFromContext(ctx)
	sp.AddEvent("util.ParseProtoReader[start reading]")
	body, err := decompressRequest(buffers, reader, expectedSize, maxSize, compression, sp)
	if err != nil {
		return 0, err
	}
	sp.AddEvent("util.ParseProtoReader[unmarshal]", trace.WithAttributes(attribute.Int("size", len(body))))

	// We re-implement proto.Unmarshal here as it calls XXX_Unmarshal first,
	// which we can't override without upsetting golint.
	req.Reset()
	if u, ok := req.(proto.Unmarshaler); ok {
		err = u.Unmarshal(body)
	} else {
		err = proto.NewBuffer(body).Unmarshal(req)
	}
	if err != nil {
		sp.AddEvent("util.ParseProtoReader[unmarshal failed]")
		sp.RecordError(err)
		return 0, UnmarshalError{Err: err}
	}

	sp.AddEvent("util.ParseProtoReader[unmarshal done]")
	return len(body), nil
}

type MsgSizeTooLargeErr struct {
	Compressed, Actual, Limit int
}

func NewMsgCompressedSizeTooLargeErr(size, limit int) MsgSizeTooLargeErr {
	return MsgSizeTooLargeErr{Compressed: size, Limit: limit}
}

func NewMsgUncompressedSizeTooLargeErr(size, limit int) MsgSizeTooLargeErr {
	return MsgSizeTooLargeErr{Actual: size, Limit: limit}
}

func NewMsgUnknownSizeTooLargeErr(limit int) MsgSizeTooLargeErr {
	return MsgSizeTooLargeErr{Limit: limit}
}

func (e MsgSizeTooLargeErr) Error() string {
	msgSizeDesc := ""
	if e.Actual > 0 {
		msgSizeDesc = fmt.Sprintf(" of %d bytes (uncompressed)", e.Actual)
	} else if e.Compressed > 0 {
		msgSizeDesc = fmt.Sprintf(" of %d bytes (compressed)", e.Compressed)
	}
	return fmt.Sprintf("the request has been rejected because its size%s exceeds the limit of %d bytes", msgSizeDesc, e.Limit)
}

// Needed for errors.Is to work properly.
func (e MsgSizeTooLargeErr) Is(err error) bool {
	_, ok1 := err.(MsgSizeTooLargeErr)
	_, ok2 := err.(*MsgSizeTooLargeErr)
	return ok1 || ok2
}

// MarkDecompressError marks err as a DecompressError when the body was read to
// a clean EOF, meaning the compressed payload was received in full and is
// malformed; otherwise err is returned unchanged.
func MarkDecompressError(bodyReader *EOFReader, err error) error {
	if bodyReader != nil && bodyReader.EOF {
		return DecompressError{Err: err}
	}
	return err
}

func decompressRequest(buffers *RequestBuffers, reader io.Reader, expectedSize, maxSize int, compression CompressionType, sp trace.Span) ([]byte, error) {
	var bodyReader *EOFReader
	if expectedSize > maxSize {
		if compression == NoCompression {
			return nil, NewMsgUncompressedSizeTooLargeErr(expectedSize, maxSize)
		}
		return nil, NewMsgCompressedSizeTooLargeErr(expectedSize, maxSize)
	}

	switch compression {
	case NoCompression, RawSnappy:
		buf, ok := tryBufferFromReader(reader)
		if ok {
			if compression == NoCompression {
				if buf.Len() > maxSize {
					return nil, MsgSizeTooLargeErr{Actual: buf.Len(), Limit: maxSize}
				}
				return buf.Bytes(), nil
			}

			return decompressSnappyFromBuffer(buffers, buf, maxSize, sp)
		}
	case Gzip, Lz4, Zstd:
		// Track whether the body is read to a clean EOF so a decompression
		// failure on a fully received body can be marked as a malformed
		// payload (DecompressError) instead of a body-read failure.
		bodyReader = &EOFReader{Reader: reader}
		reader = bodyReader
		switch compression {
		case Gzip:
			gzReader, err := gzip.NewReader(reader)
			if err != nil {
				return nil, MarkDecompressError(bodyReader, fmt.Errorf("create gzip reader: %w", err))
			}

			defer func() {
				_ = gzReader.Close()
			}()
			reader = gzReader
		case Lz4:
			reader = lz4.NewReader(reader)
		case Zstd:
			zstdReader, err := zstd.NewReader(reader)
			if err != nil {
				return nil, MarkDecompressError(bodyReader, fmt.Errorf("unable to create zstd reader: %w", err))
			}
			// The decoder owns background goroutines, which are only released by Close.
			defer zstdReader.Close()
			reader = zstdReader
		}
	default:
		return nil, fmt.Errorf("unrecognized compression type %v", compression)
	}

	sp.AddEvent("util.ParseProtoReader[decompress]", trace.WithAttributes(attribute.Int("expectedSize", expectedSize)))

	// Limit at maxSize+1 so we can tell when the size is exceeded
	reader = io.LimitReader(reader, int64(maxSize)+1)

	sz := expectedSize
	if sz > 0 {
		// Extra space guarantees no reallocation
		sz += bytes.MinRead
	}
	buf := buffers.Get(sz)
	sp.AddEvent("util.ParseProtoReader[started_reading]")

	if _, err := buf.ReadFrom(reader); err != nil {
		if compression == Gzip {
			return nil, MarkDecompressError(bodyReader, fmt.Errorf("decompress gzip: %w", err))
		}
		if compression == Lz4 {
			return nil, MarkDecompressError(bodyReader, fmt.Errorf("decompress lz4: %w", err))
		}
		if compression == Zstd {
			return nil, MarkDecompressError(bodyReader, fmt.Errorf("decompress zstd: %w", err))
		}
		return nil, fmt.Errorf("read body: %w", err)
	}
	sp.AddEvent("util.ParseProtoReader[finished_reading]")

	if compression == RawSnappy {
		return decompressSnappyFromBuffer(buffers, buf, maxSize, sp)
	}

	if buf.Len() > maxSize {
		return nil, NewMsgUnknownSizeTooLargeErr(maxSize)
	}
	return buf.Bytes(), nil
}

func decompressSnappyFromBuffer(buffers *RequestBuffers, buffer *bytes.Buffer, maxSize int, sp trace.Span) ([]byte, error) {
	sp.AddEvent("util.ParseProtoReader[decompressSnappy]", trace.WithAttributes(attribute.Int("size", buffer.Len())))

	size, err := snappy.DecodedLen(buffer.Bytes())
	if err != nil {
		return nil, fmt.Errorf("getting snappy decoded length: %w", err)
	}
	if size > maxSize {
		return nil, MsgSizeTooLargeErr{Actual: size, Limit: maxSize}
	}

	decBuf := buffers.Get(size)
	// Snappy bases itself on the target buffer's length, not capacity
	decBufBytes := decBuf.Bytes()[0:size]

	decoded, err := snappy.Decode(decBufBytes, buffer.Bytes())
	if err != nil {
		return nil, fmt.Errorf("decompress snappy: %w", err)
	}

	return decoded, nil
}

// tryBufferFromReader attempts to cast the reader to a `*bytes.Buffer` this is possible when using httpgrpc.
// If it fails it will return nil and false.
func tryBufferFromReader(reader io.Reader) (*bytes.Buffer, bool) {
	if bufReader, ok := reader.(interface {
		BytesBuffer() *bytes.Buffer
	}); ok && bufReader != nil {
		return bufReader.BytesBuffer(), true
	}
	return nil, false
}

var snappyEncoding = snappyCheckAndEncode

// SerializeProtoResponse serializes a protobuf response into an HTTP response.
func SerializeProtoResponse(w http.ResponseWriter, resp proto.Message, compression CompressionType) error {
	data, err := proto.Marshal(resp)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return fmt.Errorf("error marshaling proto response: %v", err)
	}

	switch compression {
	case NoCompression:
	case RawSnappy:
		data, err = snappyEncoding(nil, data)
		if err != nil {
			err = fmt.Errorf("snappy encoding: %w", err)
			break
		}
	case Gzip:
		var buf bytes.Buffer
		buf.Grow(len(data))
		wr := gzip.NewWriter(&buf)
		if _, err = wr.Write(data); err != nil {
			err = fmt.Errorf("write gzip: %w", err)
			break
		}
		if err = wr.Close(); err != nil {
			err = fmt.Errorf("close gzip writer: %w", err)
			break
		}
		data = buf.Bytes()
	default:
		err = fmt.Errorf("unrecognized compression format %v", compression)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return err
	}

	if _, err := w.Write(data); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return fmt.Errorf("error sending proto response: %v", err)
	}
	return nil
}

// ParseRequestFormWithoutConsumingBody parsed and returns the request parameters (query string and/or request body)
// from the input http.Request. If the request has a Body, the request's Body is replaced so that it can be consumed again.
// It does not check the req.Body size, so it is the caller's responsibility to ensure that the body is not too large.
func ParseRequestFormWithoutConsumingBody(r *http.Request) (url.Values, error) {
	if r.Body == nil {
		if err := r.ParseForm(); err != nil {
			return nil, err
		}

		return r.Form, nil
	}

	bodyBytes, err := ReadRequestBodyWithoutConsuming(r)
	if err != nil {
		return nil, err
	}

	// Parse the request data.
	if err := r.ParseForm(); err != nil {
		return nil, err
	}

	// Store a copy of the params and restore the request state.
	// Restore the body, so it can be read again if it's used to forward the request through a roundtripper.
	// Restore the Form and PostForm, to avoid subtle bugs in middlewares, as they were set by ParseForm.
	params := copyValues(r.Form)
	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	r.Form, r.PostForm = nil, nil

	return params, nil
}

// ReadRequestBodyWithoutConsuming makes a copy of the request body bytes
// without consuming the body, so it can be read again later.
// If the request has no body, it returns nil without error.
// It does not check the req.Body size, so it is the caller's responsibility
// to ensure that the body is not too large.
func ReadRequestBodyWithoutConsuming(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, nil
	}

	// Close the original body reader. It's going to be replaced later in this function.
	origBody := r.Body
	defer func() { _ = origBody.Close() }()

	// Store the body contents, so we can read it multiple times.
	bodyBytes, err := io.ReadAll(r.Body)
	if err != nil {
		return nil, err
	}
	r.Body = io.NopCloser(bytes.NewReader(bodyBytes))

	return bodyBytes, nil
}

func copyValues(src url.Values) url.Values {
	dst := make(url.Values, len(src))
	for k, vs := range src {
		dst[k] = append([]string(nil), vs...)
	}
	return dst
}

// IsHTTPStatusCode returns true if the given code is a valid HTTP status code, or false otherwise.
func IsHTTPStatusCode(code codes.Code) bool {
	return int(code) >= 100 && int(code) < 600
}
func IsValidURL(endpoint string) bool {
	u, err := url.Parse(endpoint)
	if err != nil {
		return false
	}

	return u.Scheme != "" && u.Host != ""
}

func snappyCheckAndEncode(dst []byte, data []byte) ([]byte, error) {
	if encodeLen := snappy.MaxEncodedLen(len(data)); encodeLen == -1 {
		return nil, fmt.Errorf("data too large to encode")
	}
	return snappy.Encode(dst, data), nil
}
