// SPDX-License-Identifier: AGPL-3.0-only

package querierpb

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/prometheus/promql/parser/posrange"
	"github.com/prometheus/prometheus/util/annotations"
)

// unknownPosition is the position of annotations whose position wasn't sent.
var unknownPosition = posrange.PositionRange{Start: -1, End: -1}

// Prometheus' annotations.Annotations type stores Golang error types and checks if they
// are annotations.PromQLInfo or annotations.PromQLWarning, so this type allows us to
// create errors with arbitrary strings received from remote executors or retrieved from
// caches that satisfy this requirement. These annotations are never merged with others.
type stringAnnotation struct {
	msg   string
	inner error
	pos   posrange.PositionRange
}

var _ annotations.Error = (*stringAnnotation)(nil)

func NewWarningAnnotation(msg string) error {
	return &stringAnnotation{msg: msg, inner: annotations.PromQLWarning, pos: unknownPosition}
}

func NewInfoAnnotation(msg string) error {
	return &stringAnnotation{msg: msg, inner: annotations.PromQLInfo, pos: unknownPosition}
}

func (a *stringAnnotation) Error() string { return a.msg }
func (a *stringAnnotation) Unwrap() error { return a.inner }

func (a *stringAnnotation) Render(query string) string {
	if query == "" || a.pos.Start < 0 {
		return a.msg
	}
	return fmt.Sprintf("%s (%s)", a.msg, a.pos.StartPosInput(query, 0))
}

func (a *stringAnnotation) Merge(error) error                   { return a }
func (a *stringAnnotation) GetPosition() posrange.PositionRange { return a.pos }

// WithoutDetails returns the annotation itself: its message is already rendered, so any
// details in it can't be removed.
func (a *stringAnnotation) WithoutDetails() error { return a }

// Decode rebuilds the annotations. logger is used to report typed annotations that are decoded
// without their kind, so that they are not merged.
func (a *Annotations) Decode(logger log.Logger) annotations.Annotations {
	if len(a.Typed) > 0 {
		annos := make(annotations.Annotations, len(a.Typed))
		for _, t := range a.Typed {
			annos.Add(t.decode(logger))
		}
		return annos
	}

	// Only queriers and cache entries from before typed annotations have no typed annotations.
	// Their strings can't be merged, so they are kept as they are.
	if len(a.Infos) == 0 && len(a.Warnings) == 0 {
		return nil
	}

	annos := make(annotations.Annotations, len(a.Infos)+len(a.Warnings))

	for _, a := range a.Infos {
		annos.Add(NewInfoAnnotation(a))
	}

	for _, a := range a.Warnings {
		annos.Add(NewWarningAnnotation(a))
	}

	return annos
}

func (a *Annotation) decode(logger log.Logger) error {
	pos := unknownPosition
	if a.Position != nil {
		pos = posrange.PositionRange{Start: posrange.Pos(a.Position.Start), End: posrange.Pos(a.Position.End)}
	}

	// If the kind is unknown or its state can't be decoded, still show the annotation, even though it won't be merged.
	// An unknown kind is expected during a rolling upgrade, if only newer versions know it. A state that can't be
	// decoded is a bug or an incompatible change to the state. In both cases, merged details such as sample counts can
	// be wrong, so log it to help explain them.
	if a.Kind != "" {
		if kind, ok := annotationKinds[a.Kind]; !ok {
			level.Debug(logger).Log("msg", "annotation has an unknown kind, so it is not merged", "kind", a.Kind)
		} else if anno, err := kind.Decode(a.Message, pos, a.State); err != nil {
			level.Debug(logger).Log("msg", "failed to decode annotation state, so it is not merged", "kind", a.Kind, "err", err)
		} else {
			return anno
		}
	}

	inner := annotations.PromQLWarning
	if a.Info {
		inner = annotations.PromQLInfo
	}

	return &stringAnnotation{msg: a.Message, inner: inner, pos: pos}
}

// EncodeAnnotations encodes annotations both as strings rendered with originalExpression and as
// typed annotations. Positions are offsets into the query expression, so typed annotations only
// include them if originalExpression is set: without it, for example in cache entries shared by
// queries with different expressions, a position could point to the wrong place.
func EncodeAnnotations(a annotations.Annotations, originalExpression string) Annotations {
	if len(a) == 0 {
		return Annotations{}
	}

	// Only query-frontends from before typed annotations read the strings, and they only remove
	// annotations that are the same string. With details such as sample counts, the same annotation
	// from each shard, split time range or cache entry would be a different string, and they would
	// return all of them. So the strings have no details, like before typed annotations.
	// WithoutDetails changes the map, so it gets a copy.
	warnings, infos := maps.Clone(a).WithoutDetails().AsStrings(originalExpression, 0, 0)

	typed := make([]Annotation, 0, len(a))
	for _, err := range a {
		typed = append(typed, encodeAnnotation(err, originalExpression != ""))
	}

	// Sort, so that encoding the same annotations always gives the same result, whatever the
	// map's iteration order. Messages are unique, because they are the map's keys.
	slices.SortFunc(typed, func(x, y Annotation) int { return strings.Compare(x.Message, y.Message) })

	return Annotations{
		Warnings: warnings,
		Infos:    infos,
		Typed:    typed,
	}
}

func encodeAnnotation(err error, includePosition bool) Annotation {
	encoded := Annotation{
		Message: err.Error(),
		Info:    errors.Is(err, annotations.PromQLInfo),
	}

	if anErr, ok := errors.AsType[annotations.Error](err); ok && includePosition {
		if pos := anErr.GetPosition(); pos.Start >= 0 {
			encoded.Position = &AnnotationPosition{Start: int64(pos.Start), End: int64(pos.End)}
		}
	}

	if named, ok := errors.AsType[NamedAnnotation](err); ok {
		name := named.AnnotationKind()
		if kind, ok := annotationKinds[name]; ok {
			if state, ok := kind.Encode(err); ok {
				encoded.Kind = name
				encoded.State = state
			}
		}
	}

	return encoded
}
