// SPDX-License-Identifier: AGPL-3.0-only

package commonsubexpressionelimination

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"

	"github.com/go-kit/log"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/common/model"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/promql/parser"
	"github.com/prometheus/prometheus/schema"

	"github.com/grafana/mimir/pkg/streamingpromql/operators/functions"
	"github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting"
	"github.com/grafana/mimir/pkg/streamingpromql/planning"
	"github.com/grafana/mimir/pkg/streamingpromql/planning/core"
	"github.com/grafana/mimir/pkg/streamingpromql/types"
	"github.com/grafana/mimir/pkg/util/spanlogger"
)

// This file implements common subexpression elimination.
//
// This allows us to skip evaluating the same expression multiple times.
// For example, in the expression "sum(a) / (sum(a) + sum(b))", we can skip evaluating the "sum(a)" expression a second time
// and instead reuse the result from the first evaluation.
//
// OptimizationPass is an optimization pass that identifies common subexpressions and injects Duplicate nodes
// into the query plan where needed.
//
// When the query plan is materialized, a InstantVectorDuplicationBuffer or RangeVectorDuplicationBuffer is created to
// buffer the results of the common subexpression, and a InstantVectorDuplicationConsumer or
// RangeVectorDuplicationConsumer is created for each consumer of the common subexpression.

type OptimizationPass struct {
	duplicationNodesIntroduced   prometheus.Counter
	duplicateSelectorsEliminated prometheus.Counter
	subsetSelectorsEliminated    prometheus.Counter
	selectorsInspected           prometheus.Counter

	subsetSelectorEliminationEnabled        bool
	rangeQueryRangeVectorEliminationEnabled bool
	logger                                  log.Logger
}

func NewOptimizationPass(subsetSelectorEliminationEnabled bool, rangeQueryRangeVectorEliminationEnabled bool, reg prometheus.Registerer, logger log.Logger) *OptimizationPass {
	selectorsEliminated := promauto.With(reg).NewCounterVec(prometheus.CounterOpts{
		Name: "cortex_mimir_query_engine_common_subexpression_elimination_selectors_eliminated_total",
		Help: "Number of selectors eliminated by the common subexpression elimination optimization pass.",
	}, []string{"reason"})

	return &OptimizationPass{
		duplicationNodesIntroduced: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_mimir_query_engine_common_subexpression_elimination_duplication_nodes_introduced_total",
			Help: "Number of duplication nodes introduced by the common subexpression elimination optimization pass.",
		}),
		duplicateSelectorsEliminated: selectorsEliminated.WithLabelValues("duplicate"),
		subsetSelectorsEliminated:    selectorsEliminated.WithLabelValues("subset"),
		selectorsInspected: promauto.With(reg).NewCounter(prometheus.CounterOpts{
			Name: "cortex_mimir_query_engine_common_subexpression_elimination_selectors_inspected_total",
			Help: "Number of selectors inspected by the common subexpression elimination optimization pass, before elimination.",
		}),

		subsetSelectorEliminationEnabled:        subsetSelectorEliminationEnabled,
		rangeQueryRangeVectorEliminationEnabled: rangeQueryRangeVectorEliminationEnabled,
		logger:                                  logger,
	}
}

func (e *OptimizationPass) Name() string {
	return "Eliminate common subexpressions"
}

func (e *OptimizationPass) Apply(ctx context.Context, plan *planning.QueryPlan, maximumSupportedQueryPlanVersion planning.QueryPlanVersion) (*planning.QueryPlan, error) {
	// Find all the paths to leaves
	paths := e.accumulatePaths(plan)

	// For each path: find all the other paths that terminate in duplicate or subset selectors, then inject a duplication node
	groups, err := e.groupPathsForFirstIteration(paths, maximumSupportedQueryPlanVersion >= planning.QueryPlanV7)
	if err != nil {
		return nil, err
	}

	rangeQueryRangeVectorEliminationEnabled := e.rangeQueryRangeVectorEliminationEnabled && maximumSupportedQueryPlanVersion >= planning.QueryPlanV11
	scalarEliminationEnabled := maximumSupportedQueryPlanVersion >= planning.QueryPlanV19
	stats, err := e.applyDeduplicationToGroups(groups, 0, plan.Parameters.EnableDelayedNameRemoval, rangeQueryRangeVectorEliminationEnabled, scalarEliminationEnabled)
	if err != nil {
		return nil, err
	}

	// Range vector splitting can materialize and execute a nested Subquery/StepInvariantExpression more than
	// once, once per split block, insert Duplicate nodes here.
	splitSubqueryDuplicatesInserted, err := e.insertSplitSubqueryDuplicates(plan.Root)
	if err != nil {
		return nil, err
	}

	e.selectorsInspected.Add(float64(len(paths)))
	e.duplicateSelectorsEliminated.Add(float64(stats.duplicateSelectorsEliminated))
	e.subsetSelectorsEliminated.Add(float64(stats.subsetSelectorsEliminated))

	spanLog := spanlogger.FromContext(ctx, e.logger)
	spanLog.DebugLog(
		"msg", "attempted common subexpression elimination",
		"selectors_inspected", len(paths),
		"duplicate_selectors_eliminated", stats.duplicateSelectorsEliminated,
		"subset_selectors_eliminated", stats.subsetSelectorsEliminated,
		"split_subquery_duplicates_inserted", splitSubqueryDuplicatesInserted,
	)

	return plan, nil
}

// accumulatePaths returns a list of paths from root that terminate in VectorSelector or MatrixSelector nodes.
func (e *OptimizationPass) accumulatePaths(plan *planning.QueryPlan) []path {
	return e.accumulatePath(path{
		{
			node:       plan.Root,
			childIndex: 0,
			timeRange:  plan.Parameters.TimeRange,
		},
	})
}

func (e *OptimizationPass) accumulatePath(soFar path) []path {
	node, nodeTimeRange := soFar.NodeAtOffsetFromLeaf(0)

	_, isSelector := node.(selector)

	if isSelector {
		return []path{soFar}
	}

	childCount := node.ChildCount()
	if childCount == 0 {
		// No children and not a vector selector or matrix selector, we're not interested in this path.
		return nil
	}

	childTimeRange := node.ChildrenTimeRange(nodeTimeRange)

	if childCount == 1 {
		// If there's only one child, we can reuse soFar.
		soFar = soFar.Append(node.Child(0), 0, childTimeRange)
		return e.accumulatePath(soFar)
	}

	paths := make([]path, 0, childCount)

	for childIdx := range childCount {
		if e.ShouldSkipChild(node, childIdx) {
			continue
		}
		path := soFar.Clone()
		path = path.Append(node.Child(childIdx), childIdx, childTimeRange)
		childPaths := e.accumulatePath(path)
		paths = append(paths, childPaths...)
	}

	return paths
}

// ShouldSkipChild determines if a child node should be skipped during common subexpression elimination.
// Currently this is only used to skip the 2nd argument to info function calls, as we don't want to
// deduplicate these as we need the matchers calculated by the info function at evaluation time to be
// applied, and these are ignored by the Duplicate operator.
func (e *OptimizationPass) ShouldSkipChild(node planning.Node, childIdx int) bool {
	functionCall, ok := node.(*core.FunctionCall)
	if !ok {
		return false
	}

	if functionCall.Function == functions.FUNCTION_INFO && childIdx == 1 {
		return true
	}

	return false
}

func (e *OptimizationPass) applyDeduplicationToGroups(groups []SharedSelectorGroup, offset int, delayedNameRemovalEnabled bool, rangeQueryRangeVectorEliminationEnabled bool, scalarEliminationEnabled bool) (deduplicationStats, error) {
	totalStats := deduplicationStats{}

	for _, group := range groups {
		groupStats, err := e.applyDeduplication(group, offset, delayedNameRemovalEnabled, rangeQueryRangeVectorEliminationEnabled, scalarEliminationEnabled)
		if err != nil {
			return deduplicationStats{}, err
		}

		totalStats.add(groupStats)
	}

	return totalStats, nil
}

type deduplicationStats struct {
	duplicateSelectorsEliminated int
	subsetSelectorsEliminated    int
}

func (s *deduplicationStats) add(other deduplicationStats) {
	s.duplicateSelectorsEliminated += other.duplicateSelectorsEliminated
	s.subsetSelectorsEliminated += other.subsetSelectorsEliminated
}

type SharedSelectorGroup struct {
	Paths   []path
	Filters [][]core.LabelMatcher // Will be nil if all selectors are exact duplicates, and not nil if any selector is a subset of another.
}

func (g *SharedSelectorGroup) add(p path, additionalMatchers []core.LabelMatcher) {
	if len(g.Paths) == 0 {
		// First duplicate or subset selector we've seen, create the list of paths.
		g.Paths = make([]path, 0, 2)
	}

	g.Paths = append(g.Paths, p)

	if g.Filters == nil && len(additionalMatchers) > 0 {
		// First subset selector we've seen, create a slice of filters for all the other existing nodes.
		g.Filters = make([][]core.LabelMatcher, len(g.Paths)-1, len(g.Paths))
	}

	if g.Filters != nil {
		// If any part of this group has a subset selector, we need to keep track of the additional matchers that apply to this path.
		g.Filters = append(g.Filters, additionalMatchers)
	}
}

func (g *SharedSelectorGroup) len() int {
	return len(g.Paths)
}

func (g *SharedSelectorGroup) hasSubsetSelectors() bool {
	return g.Filters != nil
}

func (g *SharedSelectorGroup) getFilterForPath(pathIdx int) []core.LabelMatcher {
	if g.Filters == nil {
		return nil
	}

	return g.Filters[pathIdx]
}

func (g *SharedSelectorGroup) computeStats() deduplicationStats {
	stats := deduplicationStats{}

	for idx := range g.Paths {
		if filters := g.getFilterForPath(idx); len(filters) > 0 {
			stats.subsetSelectorsEliminated++
		} else {
			stats.duplicateSelectorsEliminated++
		}
	}

	stats.duplicateSelectorsEliminated-- // Don't count the original selector.

	return stats
}

func (g *SharedSelectorGroup) haveAnyFiltersForLabel(name string) bool {
	for _, filters := range g.Filters {
		for _, filter := range filters {
			if filter.Name == name {
				return true
			}
		}
	}

	return false
}

// haveAnyFiltersForMetadataLabels returns true if any filter applies to __name__, __type__ or __unit__, the metadata labels.
// Prometheus' engine drops __type__ and __unit__ together with __name__, and MQE is meant to match it, so a filter
// on any of them can change the result of an operation that drops the metric name.
func (g *SharedSelectorGroup) haveAnyFiltersForMetadataLabels() bool {
	for _, filters := range g.Filters {
		for _, filter := range filters {
			if schema.IsMetadataLabel(filter.Name) {
				return true
			}
		}
	}

	return false
}

// groupPathsForFirstIteration returns paths grouped by each path's leaf nodes.
// Paths with leaf nodes that don't match any other leaf nodes are not returned.
// It considers subset selectors, if SSE is enabled and supported.
func (e *OptimizationPass) groupPathsForFirstIteration(paths []path, subsetSelectorEliminationSupported bool) ([]SharedSelectorGroup, error) {
	// If SSE is disabled or not supported, we can just use groupPathsForSubsequentIteration.
	if !e.subsetSelectorEliminationEnabled || !subsetSelectorEliminationSupported {
		return e.groupPathsForSubsequentIteration(paths, 0), nil
	}

	// Sort the list of paths so that the broadest selectors appear first.
	// This ensures that we examine the broadest selectors first in the loop below, and only see possible subsets afterwards.
	slices.SortFunc(paths, func(a, b path) int {
		aSelector, _, err := a.Selector()
		if err != nil {
			// We'll capture and return the error in the loop below.
			return 0
		}

		bSelector, _, err := b.Selector()
		if err != nil {
			// We'll capture and return the error in the loop below.
			return 0
		}

		aMatchers := aSelector.GetMatchers()
		bMatchers := bSelector.GetMatchers()

		// The wider scope comes first
		// Fewer matchers means wider scope, if the difference is non-zero we use that
		if diff := len(aMatchers) - len(bMatchers); diff != 0 {
			return diff
		}

		// If the difference is 0, we use the number of regex matchers to identify the wider scope
		aRegexMatcherCount := countRegexMatches(aMatchers)
		bRegexMatcherCount := countRegexMatches(bMatchers)
		return bRegexMatcherCount - aRegexMatcherCount
	})

	alreadyGrouped := make([]bool, len(paths)) // ignoreunpooledslice
	var groups []SharedSelectorGroup

	for pathIdx, p := range paths {
		if alreadyGrouped[pathIdx] {
			continue
		}

		alreadyGrouped[pathIdx] = true
		selector, selectorTimeRange, err := p.Selector()
		if err != nil {
			return nil, err
		}

		group := SharedSelectorGroup{}

		// Check all the other paths that could terminate in a selector that is a duplicate or subset of this
		// path's selector. (This is enforced by the sorting done above.)
		for otherPathOffset, otherPath := range paths[pathIdx+1:] {
			otherPathIdx := otherPathOffset + pathIdx + 1

			if alreadyGrouped[otherPathIdx] {
				continue
			}

			otherSelector, otherTimeRange, err := otherPath.Selector()
			if err != nil {
				return nil, err
			}

			if !selectorTimeRange.Equal(otherTimeRange) || !selector.EquivalentToIgnoringMatchersAndHints(otherSelector) {
				continue
			}

			relationship, additionalMatchers := SelectorsAreDuplicateOrSubset(selector.GetMatchers(), otherSelector.GetMatchers())
			if relationship == NotDuplicateOrSubset {
				continue
			}

			if group.len() == 0 {
				// This is the first path we've found so far that is a subset or duplicate of p, so create a group now.
				// (This saves unnecessarily creating groups for paths that have no duplicates or subsets.)
				group.add(p, nil)
			}

			group.add(otherPath, additionalMatchers)

			alreadyGrouped[otherPathIdx] = true
		}

		if group.len() > 0 {
			groups = append(groups, group)
		}
	}

	return groups, nil
}

// countRegexMatchers counts the number of matchers that match a regular expression rather than a specific value
func countRegexMatches(matchers []core.LabelMatcher) int {
	count := 0

	for _, m := range matchers {
		if m.Type == labels.MatchRegexp || m.Type == labels.MatchNotRegexp {
			count++
		}
	}

	return count
}

// groupPathsForSubsequentIteration returns paths grouped by the node at offset from the leaf.
// offset 0 means group by the leaf, offset 1 means group by the leaf node's parent etc.
// Paths that don't match any other paths are not returned.
// It does not consider subset selectors, as they are not relevant for subsequent iterations.
func (e *OptimizationPass) groupPathsForSubsequentIteration(paths []path, offset int) []SharedSelectorGroup {
	alreadyGrouped := make([]bool, len(paths)) // ignoreunpooledslice
	var groups []SharedSelectorGroup

	// FIXME: is there a better way to do this? This is currently O(n!) in the worst case (where n is the number of paths)
	for pathIdx, p := range paths {
		if alreadyGrouped[pathIdx] {
			continue
		}

		alreadyGrouped[pathIdx] = true
		leaf, leafTimeRange := p.NodeAtOffsetFromLeaf(offset)
		group := SharedSelectorGroup{}

		for otherPathOffset, otherPath := range paths[pathIdx+1:] {
			otherPathIdx := otherPathOffset + pathIdx + 1

			if alreadyGrouped[otherPathIdx] {
				continue
			}

			otherPathLeaf, otherPathTimeRange := otherPath.NodeAtOffsetFromLeaf(offset)
			if leaf == otherPathLeaf {
				// If we've found two paths with the same ancestor, then we don't consider these the same, as there's no duplication.
				// eg. if the expression is "a + a":
				// - if offset is 0 (group by leaf nodes): these are duplicates, group them together
				// - if offset is 1 (group by parent of leaf nodes): same node, no duplication, don't group together
				continue
			}

			if !equivalentNodes(leaf, otherPathLeaf, nil, nil) || !leafTimeRange.Equal(otherPathTimeRange) {
				continue
			}

			if group.Paths == nil {
				group.add(p, nil)
			}

			group.add(otherPath, nil)
			alreadyGrouped[otherPathIdx] = true
		}

		if group.Paths != nil {
			groups = append(groups, group)
		}
	}

	return groups
}

// applyDeduplication replaces duplicate expressions at the tails of paths in group with a single expression.
// It searches for duplicate expressions from offset, and returns the number of duplicates eliminated.
func (e *OptimizationPass) applyDeduplication(group SharedSelectorGroup, offset int, delayedNameRemovalEnabled bool, rangeQueryRangeVectorEliminationEnabled bool, scalarEliminationEnabled bool) (deduplicationStats, error) {
	duplicatePathLength, err := e.findCommonSubexpressionLength(group, offset+1, delayedNameRemovalEnabled)
	if err != nil {
		return deduplicationStats{}, err
	}

	firstPath := group.Paths[0]
	duplicatedExpression, timeRange := firstPath.NodeAtOffsetFromLeaf(duplicatePathLength - 1)
	resultType, err := duplicatedExpression.ResultType()

	if err != nil {
		return deduplicationStats{}, err
	}

	skipLongerExpressions := false
	skippedBecauseResultTypeUnsupported := false
	stats := group.computeStats()

	switch resultType {
	case parser.ValueTypeVector:
		skipLongerExpressions, err = e.introduceDuplicateNode(group, duplicatePathLength)
	case parser.ValueTypeScalar:
		if scalarEliminationEnabled {
			skipLongerExpressions, err = e.introduceDuplicateNode(group, duplicatePathLength)
		} else {
			skippedBecauseResultTypeUnsupported = true
			stats = deduplicationStats{}
		}
	case parser.ValueTypeMatrix:
		if rangeQueryRangeVectorEliminationEnabled || timeRange.IsInstant {
			skipLongerExpressions, err = e.introduceDuplicateNode(group, duplicatePathLength)
		} else if _, isSubquery := duplicatedExpression.(*core.Subquery); isSubquery {
			// We've identified a subquery is duplicated (but not the function that encloses it), and the parent is not an instant
			// query, and range query range vector CSE is not enabled.
			// We don't want to deduplicate the subquery itself, but we do want to deduplicate the inner expression of the
			// subquery.
			skipLongerExpressions, err = e.introduceDuplicateNode(group, duplicatePathLength-1)
		} else {
			// Duplicated range vector selector in a range query with range query range vector CSE disabled, and the function that encloses
			// each instance isn't the same (or isn't the same on all paths).
			skippedBecauseResultTypeUnsupported = true
			stats = deduplicationStats{}
		}
	default:
		return deduplicationStats{}, fmt.Errorf("unexpected result type in common subexpression elimination: %v", resultType)
	}

	if err != nil {
		return deduplicationStats{}, err
	}

	if skipLongerExpressions {
		return stats, nil
	}

	if group.len() <= 2 {
		// Can't possibly have any more common subexpressions. We're done.
		return stats, nil
	}

	// Check if a subset of the paths we just examined share an even longer common subexpression.
	// eg. if the expression is "a + max(a) + max(a)", then we may have just deduplicated the "a" selectors,
	// but we can also deduplicate the "max(a)" expressions.
	// This applies even if we just saw a common subexpression that returned something other than an instant vector
	// eg. in "rate(foo[5m]) + rate(foo[5m]) + increase(foo[5m])", we may have just identified the "foo[5m]" expression,
	// but we can also deduplicate the "rate(foo[5m])" expressions.
	subsequentGroups := e.groupPathsForSubsequentIteration(group.Paths, duplicatePathLength)
	if nextLevelStats, err := e.applyDeduplicationToGroups(subsequentGroups, duplicatePathLength, delayedNameRemovalEnabled, rangeQueryRangeVectorEliminationEnabled, scalarEliminationEnabled); err != nil {
		return deduplicationStats{}, err
	} else if skippedBecauseResultTypeUnsupported {
		// If we didn't eliminate any paths at this level (for example, because the duplicate expression was a range vector selector
		// in a range query with range query range vector CSE disabled), return the number returned by the next level.
		stats = nextLevelStats
	}

	return stats, nil
}

// introduceDuplicateNode introduces a Duplicate node for each path in the group and returns false.
// If a Duplicate node already exists at the expected location, then introduceDuplicateNode does not introduce a new node and returns true.
func (e *OptimizationPass) introduceDuplicateNode(group SharedSelectorGroup, duplicatePathLength int) (skipLongerExpressions bool, err error) {
	// Check that we haven't already applied deduplication here because we found this subexpression earlier.
	// For example, if the original expression is "(a + b) + (a + b)", then we will have already found the
	// duplicate "a + b" subexpression when searching from the "a" selectors, so we don't need to do this again
	// when searching from the "b" selectors.
	basisPath := group.Paths[0] // The broadest selector always appears first in the group, so this is the node we must duplicate.
	parentOfDuplicate, _ := basisPath.NodeAtOffsetFromLeaf(duplicatePathLength)
	expectedDuplicatedExpression := parentOfDuplicate.Child(basisPath.ChildIndexAtOffsetFromLeaf(duplicatePathLength - 1)) // Note that we can't take this from the path, as the path will not reflect any Duplicate nodes introduced previously.

	if isDuplicateNode(expectedDuplicatedExpression) {
		return true, nil
	}

	duplicatedExpressionOffset := duplicatePathLength - 1
	duplicatedExpression, _ := basisPath.NodeAtOffsetFromLeaf(duplicatedExpressionOffset)
	duplicate := &Duplicate{Inner: duplicatedExpression, DuplicateDetails: &DuplicateDetails{}}
	e.duplicationNodesIntroduced.Inc()
	leaf, _ := basisPath.NodeAtOffsetFromLeaf(0)

	for pathIdx, path := range group.Paths {
		parentOfDuplicate, _ := path.NodeAtOffsetFromLeaf(duplicatePathLength)
		var newChild planning.Node = duplicate

		if filters := group.getFilterForPath(pathIdx); len(filters) > 0 {
			selector, _, err := path.Selector()
			if err != nil {
				return false, err
			}

			subsetIndex, err := e.findOrAddSubsetToSelector(leaf, selector.GetMatchers(), filters)
			if err != nil {
				return false, err
			}

			newChild = &DuplicateFilter{
				Inner: duplicate,
				DuplicateFilterDetails: &DuplicateFilterDetails{
					Filters:     filters,
					SubsetIndex: int64(subsetIndex),
				},
			}
		}

		err = parentOfDuplicate.ReplaceChild(path.ChildIndexAtOffsetFromLeaf(duplicatedExpressionOffset), newChild)
		if err != nil {
			return false, err
		}

		eliminatedExpression, _ := path.NodeAtOffsetFromLeaf(duplicatedExpressionOffset)
		if err := mergeHints(duplicatedExpression, eliminatedExpression); err != nil {
			return false, err
		}
	}

	return false, nil
}

func (e *OptimizationPass) findOrAddSubsetToSelector(targetSelector planning.Node, allMatchers []core.LabelMatcher, subset []core.LabelMatcher) (int, error) {
	switch targetSelector := targetSelector.(type) {
	case *core.VectorSelector:
		var subsetIndex int
		targetSelector.Subsets, subsetIndex = e.findOrAddSubsetToList(targetSelector.Subsets, allMatchers, subset)
		return subsetIndex, nil
	case *core.MatrixSelector:
		var subsetIndex int
		targetSelector.Subsets, subsetIndex = e.findOrAddSubsetToList(targetSelector.Subsets, allMatchers, subset)
		return subsetIndex, nil
	default:
		return -1, fmt.Errorf("expected a selector type to add subsets to, but got %T", targetSelector)
	}
}

func (e *OptimizationPass) findOrAddSubsetToList(subsets []core.SubsetMatchers, allMatchers []core.LabelMatcher, subset []core.LabelMatcher) ([]core.SubsetMatchers, int) {
	idx := slices.IndexFunc(subsets, func(e core.SubsetMatchers) bool {
		return labelMatcherSlicesEqual(e.Filter, subset) && labelMatcherSlicesEqual(e.AllMatchers, allMatchers)
	})

	if idx != -1 {
		return subsets, idx
	}

	idx = len(subsets)
	return append(subsets, core.SubsetMatchers{Filter: subset, AllMatchers: allMatchers}), idx
}

func labelMatcherSlicesEqual(first, second []core.LabelMatcher) bool {
	return slices.EqualFunc(first, second, func(a core.LabelMatcher, b core.LabelMatcher) bool {
		return a.Equal(b)
	})
}

// findCommonSubexpressionLength returns the length of the common expression present at the end of each path
// in group, starting at offset.
// offset 0 means start from leaf of all paths.
// If a non-zero offset is provided, then it is assumed all paths in group already have a common subexpression of length offset.
func (e *OptimizationPass) findCommonSubexpressionLength(group SharedSelectorGroup, offset int, delayedNameRemovalEnabled bool) (int, error) {
	length := offset
	firstPath := group.Paths[0]

	for length < len(firstPath)-1 { // -1 to exclude root node (otherwise the longest common subexpression for "a + a" would be 2, not 1)
		firstNode, firstNodeTimeRange := firstPath.NodeAtOffsetFromLeaf(length)
		firstSelector, _ := firstPath.NodeAtOffsetFromLeaf(0)

		if group.hasSubsetSelectors() {
			if safe, err := IsSafeToApplyFilteringAfter(firstNode, group, delayedNameRemovalEnabled); err != nil {
				return -1, err
			} else if !safe {
				return length, nil
			}
		}

		for _, path := range group.Paths[1:] {
			if length >= len(path) {
				// We've reached the end of this path, so the longest common subexpression is the length of this path.
				return length, nil
			}

			otherNode, otherNodeTimeRange := path.NodeAtOffsetFromLeaf(length)
			if firstNode == otherNode {
				// If we've found two paths with the same ancestor, then we don't consider these the same, as there's no duplication.
				// eg. if the expression is "a + a":
				// - if offset is 0 (group by leaf nodes): these are duplicates, group them together
				// - if offset is 1 (group by parent of leaf nodes): same node, no duplication, don't group together
				return length, nil
			}

			otherSelector, _ := path.NodeAtOffsetFromLeaf(0)

			if !equivalentNodes(firstNode, otherNode, firstSelector, otherSelector) || !firstNodeTimeRange.Equal(otherNodeTimeRange) {
				// Nodes aren't the same, so the longest common subexpression is the length of the path not including the current node.
				return length, nil
			}
		}

		length++
	}

	return length, nil
}

func IsSafeToApplyFilteringAfter(node planning.Node, group SharedSelectorGroup, delayedNameRemovalEnabled bool) (bool, error) {
	switch node := node.(type) {
	case *core.Subquery:
		// Subqueries return the inner series' labels as-is, so it's always safe to apply filtering afterwards.
		return true, nil

	case *core.FunctionCall:
		return IsSafeToApplyFilteringAfterFunction(node, group, delayedNameRemovalEnabled)

	case *rangevectorsplitting.SplitFunctionCall:
		// SplitFunctionCall produces the same series as its inner FunctionCall, so filtering after it is safe
		// when filtering after that FunctionCall is.
		return IsSafeToApplyFilteringAfterFunction(node.Inner, group, delayedNameRemovalEnabled)

	case *core.UnaryExpression:
		if delayedNameRemovalEnabled {
			return true, nil
		}

		return !group.haveAnyFiltersForMetadataLabels(), nil

	case *core.AggregateExpression:
		if node.Without {
			// Safe to apply filtering provided 'without' will remove none of the filter labels.
			for _, label := range node.Grouping {
				if group.haveAnyFiltersForLabel(label) {
					return false, nil
				}
			}

			if group.haveAnyFiltersForMetadataLabels() {
				// __name__ (and __type__ and __unit__, like Prometheus' engine) is always implicitly dropped, even if not given
				// in the grouping labels, so we have to apply any filters on them before the aggregation.
				return false, nil
			}

			return true, nil
		}

		// Aggregation with 'by': safe to apply filtering provided all the filter labels appear in 'by'.
		for _, filters := range group.Filters {
			for _, filter := range filters {
				if !slices.Contains(node.Grouping, filter.Name) {
					return false, nil
				}
			}
		}

		return true, nil

	case *core.DeduplicateAndMerge:
		// It's always safe to apply filtering after a DeduplicateAndMerge node given DeduplicateAndMerge produces
		// the same series as the inner node, just with samples for series with identical labels merged into one series.
		return true, nil

	// FIXME: we can apply filtering later for some binary operations (eg. vector/scalar combinations like foo{env="bar"} * 2)
	// but these have been omitted for now in the interests of simplicity, as they're not common scenarios.

	default:
		return false, nil
	}
}

func IsSafeToApplyFilteringAfterFunction(functionCall *core.FunctionCall, group SharedSelectorGroup, delayedNameRemovalEnabled bool) (safe bool, err error) {
	switch functionCall.Function {

	case functions.FUNCTION_ABS,
		functions.FUNCTION_ACOS,
		functions.FUNCTION_ACOSH,
		functions.FUNCTION_ASIN,
		functions.FUNCTION_ASINH,
		functions.FUNCTION_ATAN,
		functions.FUNCTION_ATANH,
		functions.FUNCTION_AVG_OVER_TIME,
		functions.FUNCTION_CEIL,
		functions.FUNCTION_CHANGES,
		functions.FUNCTION_CLAMP,
		functions.FUNCTION_CLAMP_MAX,
		functions.FUNCTION_CLAMP_MIN,
		functions.FUNCTION_COS,
		functions.FUNCTION_COSH,
		functions.FUNCTION_COUNT_OVER_TIME,
		functions.FUNCTION_DAYS_IN_MONTH,
		functions.FUNCTION_DAY_OF_MONTH,
		functions.FUNCTION_DAY_OF_WEEK,
		functions.FUNCTION_DAY_OF_YEAR,
		functions.FUNCTION_DEG,
		functions.FUNCTION_DELTA,
		functions.FUNCTION_DERIV,
		functions.FUNCTION_DOUBLE_EXPONENTIAL_SMOOTHING,
		functions.FUNCTION_EXP,
		functions.FUNCTION_FLOOR,
		functions.FUNCTION_HISTOGRAM_AVG,
		functions.FUNCTION_HISTOGRAM_COUNT,
		functions.FUNCTION_HISTOGRAM_STDDEV,
		functions.FUNCTION_HISTOGRAM_STDVAR,
		functions.FUNCTION_HISTOGRAM_SUM,
		functions.FUNCTION_HOUR,
		functions.FUNCTION_IDELTA,
		functions.FUNCTION_INCREASE,
		functions.FUNCTION_IRATE,
		functions.FUNCTION_LN,
		functions.FUNCTION_LOG10,
		functions.FUNCTION_LOG2,
		functions.FUNCTION_MAD_OVER_TIME,
		functions.FUNCTION_MAX_OVER_TIME,
		functions.FUNCTION_MINUTE,
		functions.FUNCTION_MIN_OVER_TIME,
		functions.FUNCTION_MONTH,
		functions.FUNCTION_PREDICT_LINEAR,
		functions.FUNCTION_PRESENT_OVER_TIME,
		functions.FUNCTION_QUANTILE_OVER_TIME,
		functions.FUNCTION_RAD,
		functions.FUNCTION_RATE,
		functions.FUNCTION_RESETS,
		functions.FUNCTION_ROUND,
		functions.FUNCTION_SGN,
		functions.FUNCTION_SIN,
		functions.FUNCTION_SINH,
		functions.FUNCTION_SQRT,
		functions.FUNCTION_STDDEV_OVER_TIME,
		functions.FUNCTION_STDVAR_OVER_TIME,
		functions.FUNCTION_SUM_OVER_TIME,
		functions.FUNCTION_TAN,
		functions.FUNCTION_TANH,
		functions.FUNCTION_TIMESTAMP,
		functions.FUNCTION_TS_OF_FIRST_OVER_TIME,
		functions.FUNCTION_TS_OF_LAST_OVER_TIME,
		functions.FUNCTION_TS_OF_MAX_OVER_TIME,
		functions.FUNCTION_TS_OF_MIN_OVER_TIME,
		functions.FUNCTION_YEAR:
		// Functions that remove __name__ (and __type__ and __unit__, like Prometheus' engine) if delayed name removal is disabled:
		// - if delayed name removal is enabled: safe to apply filtering after the function call (as the function call will pass through all labels as-is)
		// - if delayed name removal is disabled: safe if no filters on the metadata labels
		return delayedNameRemovalEnabled || !group.haveAnyFiltersForMetadataLabels(), nil

	case
		functions.FUNCTION_ADAPTIVE_METRICS_RESERVED_1,
		functions.FUNCTION_ADAPTIVE_METRICS_RESERVED_2,
		functions.FUNCTION_LAST_OVER_TIME,
		functions.FUNCTION_SHARDING_AVG,
		functions.FUNCTION_SHARDING_CONCAT,
		functions.FUNCTION_SORT,
		functions.FUNCTION_SORT_BY_LABEL,
		functions.FUNCTION_SORT_BY_LABEL_DESC,
		functions.FUNCTION_SORT_DESC,
		functions.FUNCTION_FIRST_OVER_TIME:
		// These functions return the labels as-is, so it's always safe to apply filtering after them.
		return true, nil

	case functions.FUNCTION_SCALAR:
		// It's never safe to apply filtering after scalar() as all labels are dropped in the transformation to
		// a scalar value.
		return false, nil

	case functions.FUNCTION_ABSENT, functions.FUNCTION_ABSENT_OVER_TIME:
		// It's never safe to apply filtering after absent functions.
		return false, nil

	case functions.FUNCTION_INFO:
		// It's never safe to apply filtering after info() as we don't know if the labels from the data selector
		// are overridden by the info selector.
		return false, nil

	case functions.FUNCTION_LABEL_JOIN, functions.FUNCTION_LABEL_REPLACE:
		// It's only safe to apply filtering after these functions if the destination label doesn't appear in the
		// filters.
		destinationLabelName, err := extractDestinationLabel(functionCall)
		if err != nil {
			return false, err
		}

		return !group.haveAnyFiltersForLabel(destinationLabelName), nil

	case functions.FUNCTION_HISTOGRAM_FRACTION, functions.FUNCTION_HISTOGRAM_QUANTILE:
		// These functions drop the 'le' label on native histograms, so we can never apply filtering after the function
		// if the filter is on that label.
		if group.haveAnyFiltersForLabel(model.BucketLabel) {
			return false, nil
		}

		// These functions drop __name__ (and __type__ and __unit__, like Prometheus' engine) if delayed name removal is not enabled, so it's only safe to apply
		// filtering after these functions if delayed name removal is enabled, or there is no filtering by them.
		if delayedNameRemovalEnabled {
			return true, nil
		}

		return !group.haveAnyFiltersForMetadataLabels(), nil

	case functions.FUNCTION_HISTOGRAM_QUANTILES:
		// Like histogram_quantile, this drops the 'le' label on native histograms, so we can never apply filtering
		// after the function if the filter is on that label.
		if group.haveAnyFiltersForLabel(model.BucketLabel) {
			return false, nil
		}

		// histogram_quantiles also adds the configured quantile label (its second argument), so it's not safe to
		// push filtering on that label through the function call.
		quantileLabelName, err := extractDestinationLabel(functionCall)
		if err != nil {
			return false, err
		}

		if group.haveAnyFiltersForLabel(quantileLabelName) {
			return false, nil
		}

		// It drops __name__ (and __type__ and __unit__, like Prometheus' engine) if delayed name removal is not enabled, so it's only safe to apply filtering
		// after the function if delayed name removal is enabled, or there is no filtering by them.
		if delayedNameRemovalEnabled {
			return true, nil
		}

		return !group.haveAnyFiltersForMetadataLabels(), nil

	case functions.FUNCTION_MAX_OF,
		functions.FUNCTION_MIN_OF,
		functions.FUNCTION_PI,
		functions.FUNCTION_VECTOR,
		functions.FUNCTION_TIME:
		// These functions should never directly contain a selector, so this method should never be called for
		// these functions, but return false to be safe.
		return false, nil

	default:
		return false, fmt.Errorf("IsSafeToApplyFilteringAfterFunction: unknown function %s", functionCall.Function.PromQLName())
	}
}

// extractDestinationLabel returns the destination label name for a label_join() or label_replace() call.
func extractDestinationLabel(functionCall *core.FunctionCall) (string, error) {
	if len(functionCall.Args) < 2 {
		return "", fmt.Errorf("expected %s call to have at least 2 arguments, got %d", functionCall.Function.PromQLName(), len(functionCall.Args))
	}

	destinationLabel, ok := functionCall.Args[1].(*core.StringLiteral)
	if !ok {
		return "", fmt.Errorf("expected second argument of %s call to be a string literal, got %T", functionCall.Function.PromQLName(), functionCall.Args[1])
	}

	return destinationLabel.Value, nil
}

func mergeHints(retainedNode planning.Node, eliminatedNode planning.Node) error {
	if isDuplicateNode(retainedNode) {
		// If we reach another Duplicate node, then we don't need to continue, as we would
		// have previously merged hints for the children of this node.
		return nil
	}

	if err := retainedNode.MergeHints(eliminatedNode); err != nil {
		return err
	}

	retainedNodeChildCount := retainedNode.ChildCount()
	eliminatedNodeChildCount := eliminatedNode.ChildCount()

	if retainedNodeChildCount != eliminatedNodeChildCount {
		return fmt.Errorf("retained and eliminated nodes have different number of children: %d vs %d", retainedNodeChildCount, eliminatedNodeChildCount)
	}

	for idx := range retainedNodeChildCount {
		if err := mergeHints(retainedNode.Child(idx), eliminatedNode.Child(idx)); err != nil {
			return err
		}
	}

	return nil
}

func isDuplicateNode(node planning.Node) bool {
	_, isDuplicate := node.(*Duplicate)
	return isDuplicate
}

// insertSplitSubqueryDuplicates finds SplitFunctionCall nodes wrapping a subquery, and inserts Duplicate nodes
// (via insertDuplicatesAcrossSplitBlocks) around any Subquery/StepInvariantExpression inside that subquery's inner expression.
// Returns the number of Duplicate nodes introduced.
func (e *OptimizationPass) insertSplitSubqueryDuplicates(n planning.Node) (int, error) {
	introduced := 0

	if splitCall, ok := n.(*rangevectorsplitting.SplitFunctionCall); ok {
		if splitCall.Inner.ChildCount() != 1 {
			return 0, fmt.Errorf("expected SplitFunctionCall's inner function call to have exactly one child, got %d", splitCall.Inner.ChildCount())
		}

		if subquery, isSubquery := unwrapDuplicate(splitCall.Inner.Child(0)).(*core.Subquery); isSubquery {
			count, err := e.insertDuplicatesAcrossSplitBlocks(subquery)
			if err != nil {
				return 0, err
			}

			introduced += count
		}
	}

	for child := range planning.ChildrenIter(n) {
		count, err := e.insertSplitSubqueryDuplicates(child)
		if err != nil {
			return 0, err
		}

		introduced += count
	}

	return introduced, nil
}

func unwrapDuplicate(n planning.Node) planning.Node {
	switch n := n.(type) {
	case *Duplicate:
		return unwrapDuplicate(n.Inner)
	case *DuplicateFilter:
		return unwrapDuplicate(n.Inner)
	default:
		return n
	}
}

// insertDuplicatesAcrossSplitBlocks wraps the child of every core.Subquery/core.StepInvariantExpression in n's
// subtree in a Duplicate node, at any nesting depth, so different split blocks can safely materialize it more
// than once (see hour_collision_metric test case in range_vector_splitting_2h.test).
// Returns the number of Duplicate nodes introduced.
func (e *OptimizationPass) insertDuplicatesAcrossSplitBlocks(n planning.Node) (int, error) {
	if isSubqueryOrStepInvariantExpression(n) {
		if n.ChildCount() != 1 {
			return 0, fmt.Errorf("expected node of type %s to have exactly one child, got %d", n.NodeType(), n.ChildCount())
		}

		child := n.Child(0)

		if isDuplicateNode(child) {
			// keep recursing since a further nested Subquery/StepInvariantExpression inside it may still need its own Duplicate.
			return e.insertDuplicatesAcrossSplitBlocks(child)
		}

		// Result type is always Vector or Scalar in practice (see planning.go's StepInvariantExpr handling).
		// This is a defensive check in case that invariant is ever broken.
		if resultType, err := child.ResultType(); err != nil {
			return 0, err
		} else if resultType != parser.ValueTypeVector && resultType != parser.ValueTypeScalar {
			return 0, fmt.Errorf("cannot insert a Duplicate node for %s node (%s) across split blocks: unexpected result type %s", n.NodeType(), n.Describe(), resultType)
		}

		introduced, err := e.insertDuplicatesAcrossSplitBlocks(child)
		if err != nil {
			return 0, err
		}

		duplicate := &Duplicate{Inner: child, DuplicateDetails: &DuplicateDetails{}}
		e.duplicationNodesIntroduced.Inc()

		if err := n.ReplaceChild(0, duplicate); err != nil {
			return 0, err
		}

		return introduced + 1, nil
	}

	introduced := 0
	for child := range planning.ChildrenIter(n) {
		count, err := e.insertDuplicatesAcrossSplitBlocks(child)
		if err != nil {
			return 0, err
		}

		introduced += count
	}

	return introduced, nil
}

func isSubqueryOrStepInvariantExpression(n planning.Node) bool {
	switch n.(type) {
	case *core.Subquery, *core.StepInvariantExpression:
		return true
	default:
		return false
	}
}

type path []pathElement

type pathElement struct {
	node       planning.Node
	childIndex int // The position of node in its parent. 0 for root nodes.
	timeRange  types.QueryTimeRange
}

func (p path) Append(n planning.Node, childIndex int, timeRange types.QueryTimeRange) path {
	return append(p, pathElement{
		node:       n,
		childIndex: childIndex,
		timeRange:  timeRange,
	})
}

func (p path) NodeAtOffsetFromLeaf(offset int) (planning.Node, types.QueryTimeRange) {
	idx := len(p) - offset - 1
	e := p[idx]
	return e.node, e.timeRange
}

func (p path) Selector() (selector, types.QueryTimeRange, error) {
	leaf, leafTimeRange := p.NodeAtOffsetFromLeaf(0)

	selector, ok := leaf.(selector)
	if !ok {
		return nil, types.QueryTimeRange{}, fmt.Errorf("node at leaf position is not a selector: %T", leaf)
	}

	return selector, leafTimeRange, nil
}

func (p path) ChildIndexAtOffsetFromLeaf(offset int) int {
	return p[len(p)-offset-1].childIndex
}

func (p path) Clone() path {
	return slices.Clone(p)
}

// String returns a string representation of the path, useful for debugging.
func (p path) String() string {
	b := &strings.Builder{}
	b.WriteRune('[')

	for i, e := range p {
		if i != 0 {
			b.WriteString(" -> ")
		}

		b.WriteString(planning.NodeTypeName(e.node))
		desc := e.node.Describe()

		if desc != "" {
			b.WriteString(": ")
			b.WriteString(desc)
		}
	}

	b.WriteRune(']')
	return b.String()
}

// equivalentNodes returns true if a and b are equivalent, including their corresponding children.
// The provided selectors are assumed to be equivalent.
func equivalentNodes(a, b planning.Node, aSelector, bSelector planning.Node) bool {
	if aSelector != nil && bSelector != nil && a == aSelector && b == bSelector {
		return true
	}

	if !binaryExpressionFillValuesHaveSameBits(a, b) {
		return false
	}

	if !a.EquivalentToIgnoringHintsAndChildren(b) {
		return false
	}

	aChildCount := a.ChildCount()
	bChildCount := b.ChildCount()

	if aChildCount != bChildCount {
		return false
	}

	for idx := range aChildCount {
		if !equivalentNodes(a.Child(idx), b.Child(idx), aSelector, bSelector) {
			return false
		}
	}

	return true
}

func binaryExpressionFillValuesHaveSameBits(a, b planning.Node) bool {
	aBinary, aOK := a.(*core.BinaryExpression)
	bBinary, bOK := b.(*core.BinaryExpression)
	if !aOK || !bOK || aBinary.VectorMatching == nil || bBinary.VectorMatching == nil {
		return true
	}

	aFill := aBinary.VectorMatching.FillValues
	bFill := bBinary.VectorMatching.FillValues

	if aFill.LhsSet && bFill.LhsSet && math.Float64bits(aFill.Lhs) != math.Float64bits(bFill.Lhs) {
		return false
	}

	return !aFill.RhsSet || !bFill.RhsSet || math.Float64bits(aFill.Rhs) == math.Float64bits(bFill.Rhs)
}

type SelectorRelationship int

const (
	NotDuplicateOrSubset SelectorRelationship = iota
	ExactDuplicateSelectors
	SubsetSelectors
)

// SelectorsAreDuplicateOrSubset returns ExactDuplicateSelectors if first and second are the same,
// SubsetSelectors if second is a subset of first, or NotDuplicateOrSubset otherwise.
// SelectorsAreDuplicateOrSubset does not check if first is a subset of second.
//
// The matchers in first and second must be sorted in the order produced by core.CompareMatchers.
func SelectorsAreDuplicateOrSubset(first, second []core.LabelMatcher) (SelectorRelationship, []core.LabelMatcher) {
	// Take the fast path out of here if the first selector is longer than the second as they can't be subsets
	if len(first) > len(second) {
		return NotDuplicateOrSubset, nil
	}

	// If they're equal lengths we check if they're exactly identical
	if len(first) == len(second) {
		same := slices.EqualFunc(first, second, func(a, b core.LabelMatcher) bool {
			return a.Equal(b)
		})

		if same {
			return ExactDuplicateSelectors, nil
		}

		// If they're not exactly equal they might be regex subset matches so we'll continue to check for that
	}

	nextSecondIdx := 0
	var subsetMatchers []core.LabelMatcher // We deliberately don't pre-allocate this to avoid allocating if second isn't a subset of first, which is expected to be common.
	var checkAndAllocateSubsetMatchers = func() {
		if subsetMatchers == nil {
			subsetMatchers = make([]core.LabelMatcher, 0, max(1, len(second)-len(first)))
		}
	}

	for _, firstMatcher := range first {
		foundMatch := false

		for nextSecondIdx < len(second) {
			secondMatcher := second[nextSecondIdx]
			comparisonResult := core.CompareMatchers(firstMatcher.Name, secondMatcher.Name, firstMatcher.Type, secondMatcher.Type, firstMatcher.Value, secondMatcher.Value)

			if comparisonResult == 0 {
				// Same matcher in both selectors.
				nextSecondIdx++
				foundMatch = true
				break
			} else if comparisonResult < 0 {
				// First matcher sorts before second matcher, so it can't appear in second,
				// so second is not a subset of first.
				return NotDuplicateOrSubset, nil
			}

			// we'll check if subset matchers array has been allocated and create it if not as both of the below cases will append to it.
			checkAndAllocateSubsetMatchers()

			// Second matcher sorts before first matcher, and might be a subset
			if secondMatcher.Name == firstMatcher.Name && secondMatcherIsSubsetOfFirstMatcher(firstMatcher, secondMatcher) {
				// If they have the same label and the inner (first) is a subset of the outer (second) matcher, we treat the outer (second) as a match
				subsetMatchers = append(subsetMatchers, secondMatcher)
				nextSecondIdx++
				foundMatch = true
				break
			}

			// Different label, or same label with an extra constraint in a different-length selector:
			// it's an extra matcher in second that narrows the selection further.
			subsetMatchers = append(subsetMatchers, secondMatcher)
			nextSecondIdx++
		}

		if !foundMatch {
			// First matcher doesn't appear in second, so second is not a subset of first.
			return NotDuplicateOrSubset, nil
		}
	}

	// If there are any matchers in second that sort after the last matcher in first, then they are all
	// subset matchers, so add them to the list.
	subsetMatchers = append(subsetMatchers, second[nextSecondIdx:]...)

	return SubsetSelectors, subsetMatchers
}

// secondMatcherIsSubsetOfFirstMatcher returns true if all label values matching second also match first.
// Handles the cases where outer is MatchRegexp or MatchNotRegexp and inner is MatchEqual.
func secondMatcherIsSubsetOfFirstMatcher(first, second core.LabelMatcher) bool {
	if second.Type != labels.MatchEqual {
		return false
	}

	switch first.Type {
	case labels.MatchRegexp, labels.MatchNotRegexp:
	default:
		return false
	}

	m, err := labels.NewMatcher(labels.MatchRegexp, first.Name, first.Value)
	if err != nil {
		// We shouldn't have an invalid regex this far into parsing the query
		return false
	}

	if first.Type == labels.MatchNotRegexp {
		return !m.Matches(second.Value)
	}

	return m.Matches(second.Value)
}

type selector interface {
	planning.Node
	EquivalentToIgnoringMatchersAndHints(other planning.Node) bool
	GetMatchers() []core.LabelMatcher
}
