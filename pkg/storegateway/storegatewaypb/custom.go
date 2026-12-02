// SPDX-License-Identifier: AGPL-3.0-only

package storegatewaypb

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/grafana/mimir/pkg/cardinality/cardinalitypb"
	"github.com/grafana/mimir/pkg/storage/cost"
	"github.com/grafana/mimir/pkg/storegateway/storepb"
	"github.com/grafana/mimir/pkg/util/globalerror"
)

// customStoreGatewayClient is a custom StoreGatewayClient which wraps well known gRPC errors into standard golang errors.
type customStoreGatewayClient struct {
	wrapped StoreGatewayClient
}

func NewCustomStoreGatewayClient(cc *grpc.ClientConn) StoreGatewayClient {
	return &customStoreGatewayClient{
		wrapped: NewStoreGatewayClient(cc),
	}
}

// Series implements StoreGatewayClient.
func (c *customStoreGatewayClient) Series(ctx context.Context, in *storepb.SeriesRequest, opts ...grpc.CallOption) (StoreGateway_SeriesClient, error) {
	client, err := c.wrapped.Series(ctx, in, opts...)
	if err != nil {
		return client, globalerror.WrapGRPCErrorWithContextError(ctx, err)
	}

	return newCustomSeriesClient(client), nil
}

// SampleQueryCost implements StoreGatewayClient.
func (c *customStoreGatewayClient) SampleQueryCost(ctx context.Context, req *cost.SamplingRequest, opts ...grpc.CallOption) (*cost.SamplingResponse, error) {
	res, err := c.wrapped.SampleQueryCost(ctx, req, opts...)
	return res, globalerror.WrapGRPCErrorWithContextError(ctx, err)
}

// LabelNames implements StoreGatewayClient.
func (c *customStoreGatewayClient) LabelNames(ctx context.Context, in *storepb.LabelNamesRequest, opts ...grpc.CallOption) (*storepb.LabelNamesResponse, error) {
	res, err := c.wrapped.LabelNames(ctx, in, opts...)
	return res, globalerror.WrapGRPCErrorWithContextError(ctx, err)
}

// LabelValues implements StoreGatewayClient.
func (c *customStoreGatewayClient) LabelValues(ctx context.Context, in *storepb.LabelValuesRequest, opts ...grpc.CallOption) (*storepb.LabelValuesResponse, error) {
	res, err := c.wrapped.LabelValues(ctx, in, opts...)
	return res, globalerror.WrapGRPCErrorWithContextError(ctx, err)
}

// SearchLabelNames implements StoreGatewayClient.
func (c *customStoreGatewayClient) SearchLabelNames(ctx context.Context, in *storepb.SearchLabelNamesRequest, opts ...grpc.CallOption) (StoreGateway_SearchLabelNamesClient, error) {
	client, err := c.wrapped.SearchLabelNames(ctx, in, opts...)
	if err != nil {
		return client, globalerror.WrapGRPCErrorWithContextError(ctx, err)
	}
	return newCustomSearchLabelNamesClient(client), nil
}

// SearchLabelValues implements StoreGatewayClient.
func (c *customStoreGatewayClient) SearchLabelValues(ctx context.Context, in *storepb.SearchLabelValuesRequest, opts ...grpc.CallOption) (StoreGateway_SearchLabelValuesClient, error) {
	client, err := c.wrapped.SearchLabelValues(ctx, in, opts...)
	if err != nil {
		return client, globalerror.WrapGRPCErrorWithContextError(ctx, err)
	}
	return newCustomSearchLabelValuesClient(client), nil
}

// SeriesCounts implements StoreGatewayClient.
func (c *customStoreGatewayClient) SeriesCounts(ctx context.Context, in *SeriesCountsRequest, opts ...grpc.CallOption) (StoreGateway_SeriesCountsClient, error) {
	client, err := c.wrapped.SeriesCounts(ctx, in, opts...)
	if err != nil {
		return client, globalerror.WrapGRPCErrorWithContextError(ctx, err)
	}
	return &customSeriesCountsClient{customClientStream: &customClientStream{client}, wrapped: client}, nil
}

// customSeriesCountsClient translates raw gRPC status errors into context errors in Recv, like customSeriesClient.
type customSeriesCountsClient struct {
	*customClientStream

	wrapped StoreGateway_SeriesCountsClient
}

func (c *customSeriesCountsClient) Recv() (*SeriesCountsResponse, error) {
	res, err := c.wrapped.Recv()
	return res, globalerror.WrapGRPCErrorWithContextError(c.Context(), err)
}

// BlockSeriesCounts implements StoreGatewayClient.
func (c *customStoreGatewayClient) BlockSeriesCounts(ctx context.Context, in *BlockSeriesCountsRequest, opts ...grpc.CallOption) (StoreGateway_BlockSeriesCountsClient, error) {
	client, err := c.wrapped.BlockSeriesCounts(ctx, in, opts...)
	if err != nil {
		return client, globalerror.WrapGRPCErrorWithContextError(ctx, err)
	}
	return &customBlockSeriesCountsClient{customClientStream: &customClientStream{client}, wrapped: client}, nil
}

// customBlockSeriesCountsClient translates raw gRPC status errors into context errors in Recv, like customSeriesClient.
type customBlockSeriesCountsClient struct {
	*customClientStream

	wrapped StoreGateway_BlockSeriesCountsClient
}

func (c *customBlockSeriesCountsClient) Recv() (*BlockSeriesCountsResponse, error) {
	res, err := c.wrapped.Recv()
	return res, globalerror.WrapGRPCErrorWithContextError(c.Context(), err)
}

// SetGroups replaces the response's groups, for cardinalitypb's streaming helpers.
func (m *BlockSeriesCountsResponse) SetGroups(groups []*cardinalitypb.SeriesCountGroup) {
	m.Groups = groups
}

// SendBlockSeriesCountsResponses streams one response per block on s, each in batches that all carry its block_id.
// The first response's series_counted and stats go on the first message only. responses must not be empty.
func SendBlockSeriesCountsResponses(s StoreGateway_BlockSeriesCountsServer, responses []*BlockSeriesCountsResponse) error {
	return sendBlockSeriesCounts(s.Send, responses, cardinalitypb.MessageGroups, cardinalitypb.MessageBytes)
}

func sendBlockSeriesCounts(send func(*BlockSeriesCountsResponse) error, responses []*BlockSeriesCountsResponse, maxGroups, maxBytes int) error {
	for _, resp := range responses {
		id := resp.BlockId
		err := cardinalitypb.SendGroups(func(msg *BlockSeriesCountsResponse) error {
			msg.BlockId = id
			return send(msg)
		}, resp, maxGroups, maxBytes)
		if err != nil {
			return err
		}
	}
	return nil
}

// Add adds o to s.
func (s *SeriesCountsStats) Add(o SeriesCountsStats) {
	s.PostingsFetchedBytes += o.PostingsFetchedBytes
	s.SeriesFetchedBytes += o.SeriesFetchedBytes
	s.IndexBytes += o.IndexBytes
	s.PostingsOffsetsTableBytes += o.PostingsOffsetsTableBytes
	s.BlocksFromOffsetsTable += o.BlocksFromOffsetsTable
}

// SetGroups replaces the response's groups, for cardinalitypb's streaming helpers.
func (m *SeriesCountsResponse) SetGroups(groups []*cardinalitypb.SeriesCountGroup) { m.Groups = groups }

// SendSeriesCountsResponse streams response on s in batches, every field but the groups on the first message.
// See cardinalitypb.SendGroups.
func SendSeriesCountsResponse(s StoreGateway_SeriesCountsServer, response *SeriesCountsResponse) error {
	return cardinalitypb.SendGroups(s.Send, response, cardinalitypb.MessageGroups, cardinalitypb.MessageBytes)
}

// customStoreGatewayClient is a custom StoreGateway_SeriesClient which wraps well known gRPC errors into standard golang errors.
type customSeriesClient struct {
	*customClientStream

	wrapped StoreGateway_SeriesClient
}

func newCustomSeriesClient(client StoreGateway_SeriesClient) *customSeriesClient {
	return &customSeriesClient{
		customClientStream: &customClientStream{client},
		wrapped:            client,
	}
}

func (c *customSeriesClient) Recv() (*storepb.SeriesResponse, error) {
	res, err := c.wrapped.Recv()
	return res, globalerror.WrapGRPCErrorWithContextError(c.Context(), err)
}

// customSearchLabelNamesClient wraps StoreGateway_SearchLabelNamesClient so
// Recv translates raw gRPC status errors into context.Canceled / DeadlineExceeded
// when the caller's context is gone. Without this, shouldRetry misclassifies
// canceled searches as retriable.
type customSearchLabelNamesClient struct {
	*customClientStream

	wrapped StoreGateway_SearchLabelNamesClient
}

func newCustomSearchLabelNamesClient(client StoreGateway_SearchLabelNamesClient) *customSearchLabelNamesClient {
	return &customSearchLabelNamesClient{
		customClientStream: &customClientStream{client},
		wrapped:            client,
	}
}

func (c *customSearchLabelNamesClient) Recv() (*storepb.SearchResultBatch, error) {
	res, err := c.wrapped.Recv()
	return res, globalerror.WrapGRPCErrorWithContextError(c.Context(), err)
}

// customSearchLabelValuesClient mirrors customSearchLabelNamesClient for
// SearchLabelValues.
type customSearchLabelValuesClient struct {
	*customClientStream

	wrapped StoreGateway_SearchLabelValuesClient
}

func newCustomSearchLabelValuesClient(client StoreGateway_SearchLabelValuesClient) *customSearchLabelValuesClient {
	return &customSearchLabelValuesClient{
		customClientStream: &customClientStream{client},
		wrapped:            client,
	}
}

func (c *customSearchLabelValuesClient) Recv() (*storepb.SearchResultBatch, error) {
	res, err := c.wrapped.Recv()
	return res, globalerror.WrapGRPCErrorWithContextError(c.Context(), err)
}

// customClientStream is a custom grpc.ClientStream which wraps well known gRPC errors into standard golang errors.
type customClientStream struct {
	wrapped grpc.ClientStream
}

// Header implements grpc.ClientStream.
func (c *customClientStream) Header() (metadata.MD, error) {
	md, err := c.wrapped.Header()
	return md, globalerror.WrapGRPCErrorWithContextError(c.Context(), err)
}

// Trailer implements grpc.ClientStream.
func (c *customClientStream) Trailer() metadata.MD {
	return c.wrapped.Trailer()
}

// CloseSend implements grpc.ClientStream.
func (c *customClientStream) CloseSend() error {
	//nolint:forbidigo // Here we're just wrapping CloseSend() so it's OK to call it.
	return globalerror.WrapGRPCErrorWithContextError(c.Context(), c.wrapped.CloseSend())
}

// Context implements grpc.ClientStream.
func (c *customClientStream) Context() context.Context {
	return c.wrapped.Context()
}

// SendMsg implements grpc.ClientStream.
func (c *customClientStream) SendMsg(m any) error {
	return globalerror.WrapGRPCErrorWithContextError(c.Context(), c.wrapped.SendMsg(m))
}

// RecvMsg implements grpc.ClientStream.
func (c *customClientStream) RecvMsg(m any) error {
	return globalerror.WrapGRPCErrorWithContextError(c.Context(), c.wrapped.RecvMsg(m))
}
