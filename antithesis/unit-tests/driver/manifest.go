// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"bufio"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
)

// testPackage is one line of manifest.tsv: a package, its directory in the source tree, its
// compressed test binary, its top-level tests, and the ones skip.txt excludes from them.
type testPackage struct {
	name    string // import path without the module prefix, such as pkg/ingester
	dir     string // relative to the source root
	binary  string // file name in the tests directory
	tests   []string
	skipped []string
}

type manifest struct {
	packages []*testPackage
	areas    []*area
}

// area is a part of the codebase, such as pkg/ingester and the packages under it, or tools.
// Areas are drawn with a weight of the square root of their test count, so neither one with many
// small packages, such as pkg/streamingpromql, nor one with many tests swamps the others.
type area struct {
	name     string
	packages []*testPackage
	tests    []areaTest
	weight   float64
}

type areaTest struct {
	pkg  *testPackage
	test string
}

func areaName(pkg string) string {
	parts := strings.SplitN(pkg, "/", 3)
	if parts[0] == "pkg" && len(parts) > 1 {
		return parts[0] + "/" + parts[1]
	}
	return parts[0]
}

func (m *manifest) buildAreas() {
	byName := map[string]*area{}
	for _, p := range m.packages {
		name := areaName(p.name)
		a := byName[name]
		if a == nil {
			a = &area{name: name}
			byName[name] = a
			m.areas = append(m.areas, a)
		}
		a.packages = append(a.packages, p)
		for _, t := range p.tests {
			a.tests = append(a.tests, areaTest{pkg: p, test: t})
		}
	}
	for _, a := range m.areas {
		a.weight = math.Sqrt(float64(max(len(a.tests), 1)))
	}
}

func readManifest(testsDir string) (*manifest, error) {
	f, err := os.Open(filepath.Join(testsDir, "manifest.tsv"))
	if err != nil {
		return nil, err
	}
	defer f.Close()

	m := &manifest{}
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 1<<20), 16<<20)
	for line := 1; scanner.Scan(); line++ {
		text := scanner.Text()
		if text == "" || strings.HasPrefix(text, "#") {
			continue
		}
		fields := strings.Split(text, "\t")
		if len(fields) != 5 {
			return nil, fmt.Errorf("manifest.tsv:%d: want 5 tab-separated fields, got %d", line, len(fields))
		}
		pkg := &testPackage{name: shortName(fields[0]), dir: fields[1], binary: fields[2]}
		if fields[3] != "" {
			pkg.tests = strings.Split(fields[3], ",")
		}
		if fields[4] != "" {
			pkg.skipped = strings.Split(fields[4], ",")
		}
		m.packages = append(m.packages, pkg)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if len(m.packages) == 0 {
		return nil, fmt.Errorf("manifest.tsv lists no packages")
	}
	m.buildAreas()
	return m, nil
}

func (m *manifest) testCount() int {
	n := 0
	for _, p := range m.packages {
		n += len(p.tests)
	}
	return n
}

func (m *manifest) find(name string) *testPackage {
	name = shortName(name)
	for _, p := range m.packages {
		if p.name == name {
			return p
		}
	}
	return nil
}
