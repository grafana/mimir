// SPDX-License-Identifier: AGPL-3.0-only

package planning

import (
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/go-kit/log"
	"github.com/gogo/protobuf/proto"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/storage"

	apierror "github.com/grafana/mimir/pkg/api/error"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/limiter"
)

type QueryPlanVersion uint64

func (v QueryPlanVersion) String() string {
	return strconv.FormatUint(uint64(v), 10)
}

// IMPORTANT:
// Do not change the value or meaning of these constants once they have been merged.
// Doing so could result in queriers receiving query plans they don't understand, which could
// lead to errors or silently incorrect behaviour or results.

const QueryPlanVersionZero = QueryPlanVersion(0)

// QueryPlanV1 introduces:
// 1. DropName node
// 2. StepInvariantExpression node
const QueryPlanV1 = QueryPlanVersion(1)

// QueryPlanV2 introduces support for limitk and limit_ratio PromQL aggregates
const QueryPlanV2 = QueryPlanVersion(2)

// QueryPlanV3 introduces support for evaluating multiple query plan nodes in a single querier request.
const QueryPlanV3 = QueryPlanVersion(3)

// QueryPlanV4 introduces support for evaluating smoothed and anchored extended range modifiers.
const QueryPlanV4 = QueryPlanVersion(4)

// QueryPlanV5 introduces support for multi-aggregation nodes.
const QueryPlanV5 = QueryPlanVersion(5)

// QueryPlanV6 introduces support for query splitting with intermediate result caching.
const QueryPlanV6 = QueryPlanVersion(6)

// QueryPlanV7 introduces support for subset selector elimination.
const QueryPlanV7 = QueryPlanVersion(7)

// QueryPlanV8 introduces support for subset selector elimination in multi-aggregation nodes.
const QueryPlanV8 = QueryPlanVersion(8)

// QueryPlanV9 introduces the NoOp node.
const QueryPlanV9 = QueryPlanVersion(9)

// QueryPlanV10 introduces a matrix variant of the NoOp node.
const QueryPlanV10 = QueryPlanVersion(10)

// QueryPlanV11 introduces support for deduplicating range vector selectors in range queries as part of
// common subexpression elimination.
const QueryPlanV11 = QueryPlanVersion(11)

// QueryPlanV12 introduces a dedicated type for the second argument for the info() function.
const QueryPlanV12 = QueryPlanVersion(12)

// QueryPlanV13 derives the SplitFunctionCall inner-node cache key at materialize time
// rather than reading it from the proto.
const QueryPlanV13 = QueryPlanVersion(13)

// QueryPlanV14 introduces support for splitting a range query into smaller sub ranges.
const QueryPlanV14 = QueryPlanVersion(14)

// QueryPlanV15 introduces support for quantile aggregation in multi-aggregation nodes.
const QueryPlanV15 = QueryPlanVersion(15)

// QueryPlanV16 introduces support for caching the result of an instant vector operator.
const QueryPlanV16 = QueryPlanVersion(16)

// QueryPlanV17 introduces the EvaluationRoot node used when spinning off subqueries from instant
// queries. EvaluationRoot nodes only ever run in query-frontends, so queriers do not need to support
// this version.
const QueryPlanV17 = QueryPlanVersion(17)

// QueryPlanV18 computes the SplitFunctionCall split ranges at materialize time rather than storing
// them in the proto. The split ranges depend on the out-of-order window and current time, which are
// evaluated on the querier when the operator is materialized.
const QueryPlanV18 = QueryPlanVersion(18)

// QueryPlanV19 introduces support for deduplicating scalar expressions.
const QueryPlanV19 = QueryPlanVersion(19)

// QueryPlanV20 introduces support for the fill_left and fill_right modifiers in binary expressions.
// Queriers that do not support this version would silently ignore the fill modifier and produce
// incorrect results.
const QueryPlanV20 = QueryPlanVersion(20)

// QueryPlanV21 introduces support for splitting subqueries in range vector splitting, in addition
// to range vector selectors.
const QueryPlanV21 = QueryPlanVersion(21)

// QueryPlanV22 introduces the ReturnStartTimestamps hint on matrix selectors.
const QueryPlanV22 = QueryPlanVersion(22)

// QueryPlanV23 introduces the start_timestamp function and the ReturnStartTimestamps hint on vector selectors.
// Queriers that do not support this version would not know the function, or would ignore the hint and return
// the wrong values.
const QueryPlanV23 = QueryPlanVersion(23)

var MaximumSupportedQueryPlanVersion = QueryPlanV23

type QueryPlan struct {
	Root       Node
	Parameters *QueryParameters

	// The version of this query plan.
	//
	// Queriers use this to ensure they do not attempt to execute a query plan that contains features they
	// cannot safely or correctly execute (eg. new nodes or new meaning for existing node details).
	Version QueryPlanVersion
}

type QueryParameters struct {
	OriginalExpression       string
	TimeRange                types.QueryTimeRange
	EnableDelayedNameRemoval bool
	LookbackDelta            time.Duration
	// UseStartTimestamps is the query's override of whether PromQL functions use sample start timestamps,
	// or nil if the query has none and the tenant default is disabled. MQE uses it to decide which selectors
	// collect start timestamps, but only start_timestamp() reads them so far.
	UseStartTimestamps *bool
	Explain            []types.ExplainValue

	// CanonicalExpression identifies the whole range query before optimization.
	// It is empty when unavailable, does not describe any subquery, and is not encoded.
	CanonicalExpression string

	// CacheDisabled reflects the request's Cache-Control: no-store option, carried in the plan so the
	// querier's splitting/caching passes can honour it.
	CacheDisabled bool
}

// StartTimestampsRequested returns true if the query asked for PromQL functions to use sample start timestamps.
//
// The engine sets the override from the tenant default before planning, so a plan without an override doesn't use start timestamps.
func (p *QueryParameters) StartTimestampsRequested() bool {
	return p != nil && p.UseStartTimestamps != nil && *p.UseStartTimestamps
}

// StartTimestampsEnabled returns true if the query asked for sample start timestamps and every querier
// supports a plan that asks selectors to collect them.
//
// Optimization passes that change a plan because of start timestamps use it, so that they all agree.
func (p *QueryParameters) StartTimestampsEnabled(maximumSupportedQueryPlanVersion QueryPlanVersion) bool {
	return p.StartTimestampsRequested() && maximumSupportedQueryPlanVersion >= QueryPlanV22
}

// Node represents a node in the query plan graph.
type Node interface {
	// Details returns the properties of this node that should be encoded during serialization.
	Details() proto.Message

	// NodeType returns the identifier of this node that should be used during serialization.
	NodeType() NodeType

	// Child returns the child at index idx.
	//
	// Children are returned in the same order as they are provided to SetChildren and ReplaceChild.
	//
	// Child panics if idx is out of range. The number of children can be determined by calling ChildCount.
	Child(idx int) Node

	// ChildCount returns the number of children of this node.
	ChildCount() int

	// SetChildren replaces the children of this node with the provided nodes.
	//
	// SetChildren will return an error if an unsupported number of children is provided.
	SetChildren(children []Node) error

	// ReplaceChild replaces the child at index idx with the provided node.
	//
	// idx is zero-based and counts in the same order as ChildrenIter and SetChildren.
	//
	// ReplaceChild will return an error if idx is out of range.
	ReplaceChild(idx int, child Node) error

	// EquivalentToIgnoringHintsAndChildren returns true if other represents the same operation as this node.
	//
	// The equivalence of child nodes should not be considered when determining equivalence
	//
	// Information such as the position of the corresponding expression in the original query string
	// or hints should not be considered when determining equivalence.
	EquivalentToIgnoringHintsAndChildren(other Node) bool

	// MergeHints merges any hints from other into this node.
	//
	// It does not apply this recursively to its children.
	//
	// Calling MergeHints with two nodes that are different types or not equivalent may result
	// in an error or undefined behavior.
	MergeHints(other Node) error

	// Describe returns a human-readable representation of this node.
	//
	// Returning an empty string is valid.
	Describe() string

	// ChildrenLabels returns human-readable labels for the children of this node.
	// The number of labels returned must match the number of children returned by Children.
	// Each label must be unique.
	//
	// For example, a binary expression would return "LHS" and "RHS".
	//
	// Returning an empty string for a label is valid.
	ChildrenLabels() []string

	// ChildrenTimeRange returns the time range used by children of this node.
	//
	// Most nodes will return timeRange as is, with the exception of subqueries.
	ChildrenTimeRange(timeRange types.QueryTimeRange) types.QueryTimeRange

	// ResultType returns the kind of result this node produces.
	//
	// May return an error if the kind of result cannot be determined (eg. because the node references an unknown function).
	ResultType() (parser.ValueType, error)

	// QueriedTimeRange returns the range of data queried from ingesters and store-gateways by this node
	// and its children.
	//
	// If no data is queried by this node and its children, QueriedTimeRange.AnyDataQueried will be false.
	QueriedTimeRange(queryTimeRange types.QueryTimeRange, lookbackDelta time.Duration) (QueriedTimeRange, error)

	// ExpressionPosition returns the position of the subexpression this node represents in the original
	// expression.
	ExpressionPosition() (posrange.PositionRange, error)

	// MinimumRequiredPlanVersion returns the minimum query plan version required to execute a plan that includes this node.
	// It does not consider the query plan version required by any of its children (for that, use planning.MinimumRequiredPlanVersion).
	MinimumRequiredPlanVersion(timeRange types.QueryTimeRange) (QueryPlanVersion, error)

	// GetNodeId returns the ID assigned to this node that uniquely identifies it within a query plan.
	// The ID is 0 when unset.
	GetNodeId() int64

	// SetNodeId sets the ID for this node that uniquely identifies it within a query plan.
	SetNodeId(id int64)
}

// ChildrenIter returns an iterator over all children of n.
//
// Children are returned in the same order as they are provided to SetChildren and ReplaceChild.
func ChildrenIter(n Node) func(func(Node) bool) {
	return func(yield func(Node) bool) {
		count := n.ChildCount()

		for idx := range count {
			if !yield(n.Child(idx)) {
				return
			}
		}
	}
}

type QueriedTimeRange struct {
	// The earliest timestamp queried, or a zero time.Time value if AnyDataQueried is false.
	MinT time.Time

	// The latest timestamp queried, or a zero time.Time value if AnyDataQueried is false.
	MaxT time.Time

	// If false, the node does not query any data (eg. a number literal).
	AnyDataQueried bool
}

func NewQueriedTimeRange(minT time.Time, maxT time.Time) QueriedTimeRange {
	return QueriedTimeRange{
		MinT:           minT,
		MaxT:           maxT,
		AnyDataQueried: true,
	}
}

func NoDataQueried() QueriedTimeRange {
	return QueriedTimeRange{AnyDataQueried: false}
}

func (t QueriedTimeRange) Union(other QueriedTimeRange) QueriedTimeRange {
	if !t.AnyDataQueried {
		return other
	}

	if !other.AnyDataQueried {
		return t
	}

	minT := t.MinT
	maxT := t.MaxT

	if other.MinT.Before(t.MinT) {
		minT = other.MinT
	}

	if other.MaxT.After(t.MaxT) {
		maxT = other.MaxT
	}

	return NewQueriedTimeRange(minT, maxT)
}

type OperatorParameters struct {
	Queryable                storage.Queryable
	MemoryConsumptionTracker *limiter.MemoryConsumptionTracker
	EagerLoadSelectors       bool
	QueryParameters          *QueryParameters
	Logger                   log.Logger
}

// RangeParams describes the time range parameters for range vector selectors and subqueries.
// It includes the range duration (e.g., [5m]) and optional time modifiers (offset and @ timestamp).
type RangeParams struct {
	IsSet  bool
	Range  time.Duration
	Offset time.Duration
	// Timestamp is a non-pointer value with HasTimestamp flag to make RangeParams
	// suitable for use as a map key in OperatorFactoryKey.
	HasTimestamp bool
	Timestamp    time.Time
}

// SplitNode represents a planning node that supports range vector splitting with intermediate result caching.
// Nodes implementing this interface can be split into sub-ranges for parallel execution and caching.
type SplitNode interface {
	Node

	// IsSplittable returns true if the node can actually be split. While a node satisfying this interface can usually
	// be split, there might be some edge cases where it's not possible or not implemented yet.
	IsSplittable() bool

	GetRangeParams() RangeParams

	// QueriedTimeRangeWithSubRange returns the range of data queried from ingesters and store-gateways when this node
	// is evaluated with overrideRangeParams instead of its original range parameters.
	QueriedTimeRangeWithSubRange(queryTimeRange types.QueryTimeRange, overrideRangeParams RangeParams, lookbackDelta time.Duration) (QueriedTimeRange, error)
}

// ToEncodedPlan converts this query plan to its encoded form.
//
// If nodes is not empty:
// - only nodes reachable from the provided nodes will be encoded
// - the corresponding indices in the encoded plan for the provided nodes will be returned
// - RootNode on the returned plan will not be populated
//
// If nodes is empty:
// - all nodes reachable from the plan's root will be encoded
// - the corresponding index in the encoded plan for the root node will be returned
// - RootNode on the returned plan will be populated
func (p *QueryPlan) ToEncodedPlan(options QueryPlanEncodingOptions, nodes ...Node) (*EncodedQueryPlan, []int64, error) {
	encoder := newQueryPlanEncoder(options)

	encoded := &EncodedQueryPlan{
		TimeRange:                p.Parameters.TimeRange.Encode(),
		OriginalExpression:       p.Parameters.OriginalExpression,
		EnableDelayedNameRemoval: p.Parameters.EnableDelayedNameRemoval,
		LookbackDelta:            p.Parameters.LookbackDelta,
		UseStartTimestamps:       p.Parameters.UseStartTimestamps,
		CacheDisabled:            p.Parameters.CacheDisabled,
		Explain:                  p.Parameters.Explain,
		Version:                  p.Version,
	}

	var encodedNodeIndices []int64

	if len(nodes) > 0 {
		encodedNodeIndices = make([]int64, 0, len(nodes))

		for _, n := range nodes {
			idx, err := encoder.encodeNode(n)
			if err != nil {
				return nil, nil, err
			}

			encodedNodeIndices = append(encodedNodeIndices, idx)
		}
	} else {
		idx, err := encoder.encodeNode(p.Root)
		if err != nil {
			return nil, nil, err
		}
		encoded.RootNode = idx
		encodedNodeIndices = []int64{idx}
	}

	encoded.Nodes = encoder.nodes

	return encoded, encodedNodeIndices, nil
}

// DeterminePlanVersion will set the plan Version to the largest MinimumRequiredPlanVersion found within the plan nodes.
func (p *QueryPlan) DeterminePlanVersion() error {
	if p.Root == nil {
		return errors.New("query plan version can not be determined without a root node")
	}

	var err error
	p.Version, err = MinimumRequiredPlanVersion(p.Root, p.Parameters.TimeRange)
	return err
}

// MinimumRequiredPlanVersion returns the minimum required query plan version of node and all its children.
func MinimumRequiredPlanVersion(node Node, timeRange types.QueryTimeRange) (QueryPlanVersion, error) {
	maxVersion, err := node.MinimumRequiredPlanVersion(timeRange)
	if err != nil {
		return 0, err
	}

	childTimeRange := node.ChildrenTimeRange(timeRange)
	for child := range ChildrenIter(node) {
		childVersion, err := MinimumRequiredPlanVersion(child, childTimeRange)
		if err != nil {
			return 0, err
		}

		maxVersion = max(maxVersion, childVersion)
	}

	return maxVersion, nil
}

// DefaultQueryPlanEncodingOptions returns a QueryPlanEncodingOptions suitable for encoding
// a plan to be sent between query-frontend and querier for remote execution. It does not include
// descriptions, does include details, and does include node IDs.
func DefaultQueryPlanEncodingOptions() QueryPlanEncodingOptions {
	return QueryPlanEncodingOptions{
		IncludeDescriptions: false,
		IncludeDetails:      true,
		IncludeNodeId:       true,
	}
}

type QueryPlanEncodingOptions struct {
	// Include descriptions of nodes and their children, for display to a human.
	IncludeDescriptions bool
	// Include details of nodes, for reconstruction in another process.
	IncludeDetails bool
	// Include the unique ID of each node within the plan.
	IncludeNodeId bool
}

type queryPlanEncoder struct {
	nodes        []*EncodedNode
	nodesToIndex map[Node]int64
	options      QueryPlanEncodingOptions
}

func newQueryPlanEncoder(options QueryPlanEncodingOptions) *queryPlanEncoder {
	return &queryPlanEncoder{
		nodesToIndex: make(map[Node]int64),
		options:      options,
	}
}

func (e *queryPlanEncoder) encodeNode(n Node) (int64, error) {
	if idx, haveWritten := e.nodesToIndex[n]; haveWritten {
		return idx, nil
	}

	encoded := &EncodedNode{}

	childCount := n.ChildCount()

	if childCount > 0 {
		childIndices := make([]int64, 0, childCount)

		// Check all children have been encoded already.
		for childIdx := range childCount {
			child := n.Child(childIdx)
			idx, err := e.encodeNode(child)
			if err != nil {
				return -1, err
			}

			childIndices = append(childIndices, idx)
		}

		encoded.Children = childIndices
	}

	if e.options.IncludeDetails {
		encoded.NodeType = n.NodeType()
		var err error
		encoded.Details, err = proto.Marshal(n.Details())
		if err != nil {
			return -1, err
		}
	}

	if e.options.IncludeDescriptions {
		encoded.Type = NodeTypeName(n)
		encoded.Description = n.Describe()
		encoded.ChildrenLabels = n.ChildrenLabels()
	}

	if e.options.IncludeNodeId {
		encoded.NodeId = n.GetNodeId()
	}

	e.nodes = append(e.nodes, encoded)
	idx := int64(len(e.nodes) - 1)
	e.nodesToIndex[n] = idx

	return idx, nil
}

// NodeTypeName returns the human-readable name of the type of n.
//
// This should not be used in performance-sensitive code.
func NodeTypeName(n Node) string {
	return reflect.TypeOf(n).Elem().Name()
}

// DecodeNodes decodes nodes for the provided nodeIndices from the encoded plan.
func (p *EncodedQueryPlan) DecodeNodes(nodeIndices ...int64) ([]Node, error) {
	if p.Version > MaximumSupportedQueryPlanVersion {
		return nil, apierror.Newf(apierror.TypeNotAcceptable, "query plan has version %v, but the maximum supported query plan version is %v", p.Version, MaximumSupportedQueryPlanVersion)
	}

	decoder := newQueryPlanDecoder(p.Nodes)

	nodes := make([]Node, 0, len(nodeIndices))
	for _, idx := range nodeIndices {
		n, err := decoder.decodeNode(idx)
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}

	return nodes, nil
}

func (p *EncodedQueryPlan) DecodeParameters() *QueryParameters {
	return &QueryParameters{
		OriginalExpression:       p.OriginalExpression,
		TimeRange:                p.TimeRange.Decode(),
		EnableDelayedNameRemoval: p.EnableDelayedNameRemoval,
		LookbackDelta:            p.LookbackDelta,
		UseStartTimestamps:       p.UseStartTimestamps,
		CacheDisabled:            p.CacheDisabled,
		Explain:                  p.Explain,
	}
}

type queryPlanDecoder struct {
	encodedNodes []*EncodedNode
	nodes        []Node
}

func newQueryPlanDecoder(encodedNodes []*EncodedNode) *queryPlanDecoder {
	return &queryPlanDecoder{
		encodedNodes: encodedNodes,
		nodes:        make([]Node, len(encodedNodes)),
	}
}

func (d *queryPlanDecoder) decodeNode(idx int64) (Node, error) {
	if idx < 0 || idx >= int64(len(d.nodes)) {
		return nil, fmt.Errorf("node index %v out of range with %v nodes in plan", idx, len(d.nodes))
	}

	if d.nodes[idx] != nil {
		return d.nodes[idx], nil
	}

	encodedNode := d.encodedNodes[idx]
	children := make([]Node, 0, len(encodedNode.Children))
	for _, childIdx := range encodedNode.Children {
		child, err := d.decodeNode(childIdx)
		if err != nil {
			return nil, err
		}

		children = append(children, child)
	}

	nodeFactory, exists := knownNodeTypes[encodedNode.NodeType]
	if !exists {
		return nil, fmt.Errorf("unknown node type: %d", encodedNode.NodeType)
	}

	node := nodeFactory()
	node.SetNodeId(encodedNode.NodeId)

	if err := proto.Unmarshal(encodedNode.Details, node.Details()); err != nil {
		return nil, err
	}

	if err := node.SetChildren(children); err != nil {
		return nil, err
	}

	d.nodes[idx] = node

	return node, nil
}

type NodeFactory func() Node

// Map of node type to a factory method that returns a new instance of that type of node (eg. Subquery).
var knownNodeTypes = map[NodeType]NodeFactory{}

// RegisterNodeFactory registers a NodeFactory used during deserialization of a query plan.
func RegisterNodeFactory(f NodeFactory) {
	node := f()
	id := node.NodeType()

	if _, exists := knownNodeTypes[id]; exists {
		panic(fmt.Sprintf("RegisterNodeFactory already registered node type %d", id))
	}

	knownNodeTypes[id] = f
}

// String returns a human-readable representation of the query plan, intended for use during debugging and tests.
func (p *QueryPlan) String() string {
	printer := &planPrinter{
		builder:                     &strings.Builder{},
		nodeReferenceCounts:         make(map[Node]int),
		repeatedNodesPrintedAlready: make(map[Node]struct{}),
		repeatedNodeLabels:          make(map[Node]string),
	}

	printer.identifyRepeatedNodes(p.Root)
	printer.printNode(p.Root, 0, "")

	return strings.TrimRight(printer.builder.String(), "\n")
}

type planPrinter struct {
	builder                     *strings.Builder
	nodeReferenceCounts         map[Node]int
	repeatedNodesPrintedAlready map[Node]struct{}
	repeatedNodeLabels          map[Node]string
}

func (p *planPrinter) identifyRepeatedNodes(n Node) {
	if p.nodeReferenceCounts[n] > 1 {
		// We already know this node is repeated, nothing more to do.
		return
	}

	p.nodeReferenceCounts[n]++
	if p.nodeReferenceCounts[n] > 1 {
		// Just saw this node for the second time, assign a label to it and then we are done.
		p.repeatedNodeLabels[n] = fmt.Sprintf("ref#%v", len(p.repeatedNodeLabels)+1)
		return
	}

	for child := range ChildrenIter(n) {
		p.identifyRepeatedNodes(child)
	}
}

func (p *planPrinter) printNode(n Node, indent int, label string) {
	p.builder.WriteString(strings.Repeat("\t", indent))
	p.builder.WriteString("- ")

	if label != "" {
		p.builder.WriteString(label)
		p.builder.WriteString(": ")
	}

	ref, repeated := p.repeatedNodeLabels[n]
	if repeated {
		_, printedAlready := p.repeatedNodesPrintedAlready[n]
		p.builder.WriteString(ref)
		p.builder.WriteRune(' ')

		if printedAlready {
			p.builder.WriteString(NodeTypeName(n))
			p.builder.WriteString(" ...\n")
			return
		}

		p.repeatedNodesPrintedAlready[n] = struct{}{}
	}

	p.builder.WriteString(NodeTypeName(n))

	description := n.Describe()
	if description != "" {
		p.builder.WriteString(": ")
		p.builder.WriteString(description)
	}

	p.builder.WriteRune('\n')

	for childIdx, label := range n.ChildrenLabels() {
		p.printNode(n.Child(childIdx), indent+1, label)
	}
}
