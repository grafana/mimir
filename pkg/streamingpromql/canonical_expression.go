// SPDX-License-Identifier: AGPL-3.0-only

package streamingpromql

import (
	"fmt"
	"math"
	"strconv"
	"time"

	"github.com/prometheus/prometheus/model/timestamp"
	"github.com/prometheus/prometheus/promql/parser"
)

// canonicalExpression prints a parsed expression after subquery step defaulting
// and PromQL preprocessing, but before MQE AST optimization. Unlike the original
// expression, the text includes the resolved duration expressions and @ times.
// It does not modify the expression or preserve source positions.
func canonicalExpression(expr parser.Expr) (string, error) {
	normalized, err := expressionForCanonicalPrinting(expr)
	if err != nil {
		return "", err
	}
	return normalized.String(), nil
}

// expressionForCanonicalPrinting copies the AST nodes that need to change. The
// parser's printer prefers duration syntax over the resolved duration when both
// are present, so remove the syntax from the copy. Do not use parser.Children:
// the node type switch must reject new expression types until reviewed.
func expressionForCanonicalPrinting(expr parser.Expr) (parser.Expr, error) {
	switch n := expr.(type) {
	case *parser.AggregateExpr:
		out := *n
		var err error
		out.Expr, err = expressionForCanonicalPrinting(n.Expr)
		if err == nil && n.Param != nil {
			out.Param, err = expressionForCanonicalPrinting(n.Param)
		}
		return &out, err
	case *parser.BinaryExpr:
		if n.VectorMatching != nil {
			fill := n.VectorMatching.FillValues
			// The printer combines equal fills into one value, but +0 and -0
			// can give different results (for example, when used as divisors).
			if fill.LHS != nil && fill.RHS != nil && *fill.LHS == 0 && *fill.RHS == 0 && math.Signbit(*fill.LHS) != math.Signbit(*fill.RHS) {
				return nil, fmt.Errorf("cannot print different signed zero fill values")
			}
		}

		out := *n
		var err error
		out.LHS, err = expressionForCanonicalPrinting(n.LHS)
		if err == nil {
			out.RHS, err = expressionForCanonicalPrinting(n.RHS)
		}
		return &out, err
	case *parser.Call:
		switch n.Func.Name {
		case "start", "end", "range", "step":
			return nil, fmt.Errorf("unresolved query context function %s()", n.Func.Name)
		}
		out := *n
		out.Args = make(parser.Expressions, len(n.Args))
		for i, arg := range n.Args {
			var err error
			out.Args[i], err = expressionForCanonicalPrinting(arg)
			if err != nil {
				return nil, err
			}
		}
		return &out, nil
	case *parser.MatrixSelector:
		if n.Range <= 0 {
			return nil, fmt.Errorf("unresolved matrix selector range")
		}
		out := *n
		out.RangeExpr = nil
		var err error
		out.VectorSelector, err = expressionForCanonicalPrinting(n.VectorSelector)
		return &out, err
	case *parser.SubqueryExpr:
		if n.Range <= 0 || n.Step <= 0 {
			return nil, fmt.Errorf("unresolved subquery range or step")
		}
		if err := validateCanonicalTimestamp(n.Timestamp, n.StartOrEnd); err != nil {
			return nil, err
		}
		out := *n
		out.RangeExpr, out.StepExpr, out.OriginalOffsetExpr = nil, nil, nil
		out.StartOrEnd = 0
		var err error
		out.Expr, err = expressionForCanonicalPrinting(n.Expr)
		return &out, err
	case *parser.VectorSelector:
		if err := validateCanonicalTimestamp(n.Timestamp, n.StartOrEnd); err != nil {
			return nil, err
		}
		out := *n
		out.OriginalOffsetExpr = nil
		out.StartOrEnd = 0
		return &out, nil
	case *parser.ParenExpr:
		out := *n
		var err error
		out.Expr, err = expressionForCanonicalPrinting(n.Expr)
		return &out, err
	case *parser.UnaryExpr:
		out := *n
		var err error
		out.Expr, err = expressionForCanonicalPrinting(n.Expr)
		return &out, err
	case *parser.StepInvariantExpr:
		return expressionForCanonicalPrinting(n.Expr)
	case *parser.NumberLiteral:
		// A scalar duration literal is a number in seconds. Print the number
		// directly instead of converting it back through time.Duration.
		out := *n
		out.Duration = false
		return &out, nil
	case *parser.StringLiteral:
		return n, nil
	default:
		return nil, fmt.Errorf("cannot print PromQL expression type %T", expr)
	}
}

// validateCanonicalTimestamp rejects unresolved @ modifiers and timestamps that
// the parser's float-based printer cannot round-trip at millisecond precision.
func validateCanonicalTimestamp(ts *int64, startOrEnd parser.ItemType) error {
	if ts == nil {
		if startOrEnd != 0 {
			return fmt.Errorf("unresolved @ modifier %s()", startOrEnd)
		}
		return nil
	}
	printed := strconv.FormatFloat(float64(*ts)/float64(time.Second/time.Millisecond), 'f', 3, 64)
	seconds, err := strconv.ParseFloat(printed, 64)
	if err != nil || timestamp.FromFloatSeconds(seconds) != *ts {
		return fmt.Errorf("@ timestamp %d cannot be printed without losing precision", *ts)
	}
	return nil
}
