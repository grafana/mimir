// SPDX-License-Identifier: AGPL-3.0-only

// Package formatversions compares the versions of persisted formats between two builds of Mimir.
//
// A persisted format outlives the process that wrote it: Kafka records, snapshots in object storage.
// A rollback starts the previous build on data the newer build wrote, and an upgrade does the opposite,
// so each build declares the range of versions it can read and the version it writes by default.
package formatversions

import (
	"fmt"
	"sort"
)

// Format is one persisted format, as declared by a single build.
type Format struct {
	Name                string `json:"name"`
	Description         string `json:"description"`
	MinReadVersion      int    `json:"min_read_version"`
	MaxReadVersion      int    `json:"max_read_version"`
	DefaultWriteVersion int    `json:"default_write_version"`
}

type Violation struct {
	Format  string
	Message string
}

func (v Violation) String() string {
	return fmt.Sprintf("%s: %s", v.Format, v.Message)
}

// Compare checks head against previous, where previous is a build that head may be rolled back to
// and upgraded from. It returns the violations, and notes about formats that only one build declares.
func Compare(head, previous []Format) (violations []Violation, notes []string) {
	prevByName := make(map[string]Format, len(previous))
	for _, f := range previous {
		prevByName[f.Name] = f
	}

	headNames := make(map[string]struct{}, len(head))
	for _, h := range head {
		headNames[h.Name] = struct{}{}

		p, ok := prevByName[h.Name]
		if !ok {
			notes = append(notes, fmt.Sprintf("%s: not declared by the previous build, which ignores or does not know this format", h.Name))
			continue
		}
		if h.DefaultWriteVersion > p.MaxReadVersion {
			violations = append(violations, Violation{
				Format: h.Name,
				Message: fmt.Sprintf(
					"rollback: this build writes version %d by default but the previous build reads up to version %d; ship the reader in one release and switch the default writer in a later one",
					h.DefaultWriteVersion, p.MaxReadVersion),
			})
		}
		if h.DefaultWriteVersion < p.MinReadVersion {
			violations = append(violations, Violation{
				Format: h.Name,
				Message: fmt.Sprintf(
					"rollback: this build writes version %d by default but the previous build reads version %d or newer",
					h.DefaultWriteVersion, p.MinReadVersion),
			})
		}
		if p.DefaultWriteVersion > h.MaxReadVersion {
			violations = append(violations, Violation{
				Format: h.Name,
				Message: fmt.Sprintf(
					"upgrade: the previous build writes version %d by default but this build reads up to version %d",
					p.DefaultWriteVersion, h.MaxReadVersion),
			})
		}
		if p.DefaultWriteVersion < h.MinReadVersion {
			violations = append(violations, Violation{
				Format: h.Name,
				Message: fmt.Sprintf(
					"upgrade: the previous build writes version %d by default but this build reads version %d or newer; keep the reader until no supported release writes that version by default",
					p.DefaultWriteVersion, h.MinReadVersion),
			})
		}
	}

	for _, p := range previous {
		if _, ok := headNames[p.Name]; !ok {
			notes = append(notes, fmt.Sprintf("%s: declared by the previous build but not by this one", p.Name))
		}
	}

	sort.Slice(violations, func(i, j int) bool { return violations[i].String() < violations[j].String() })
	sort.Strings(notes)
	return violations, notes
}
