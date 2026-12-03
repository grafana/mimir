// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestScanOutput(t *testing.T) {
	cases := map[string]struct {
		output      string
		kinds       []string
		failedTests []string
		excerpt     []string
	}{
		"pass": {
			output: "PASS\n",
		},
		"testify failure in a subtest": {
			output: `--- FAIL: TestPush (0.01s)
    --- FAIL: TestPush/with_metadata (0.00s)
        push_test.go:42:
            	Error Trace:	push_test.go:42
            	Error:      	Not equal
FAIL
`,
			kinds:       []string{"fail"},
			failedTests: []string{"TestPush", "TestPush/with_metadata"},
			excerpt:     []string{"Error:      \tNot equal"},
		},
		"data race": {
			output: `==================
WARNING: DATA RACE
Write at 0x00c000123 by goroutine 7:
  github.com/grafana/mimir/pkg/ingester.(*Ingester).push()
==================
--- FAIL: TestIngest (0.10s)
    testing.go:1490: race detected during execution of test
FAIL
`,
			kinds:       []string{"fail", "race"},
			failedTests: []string{"TestIngest"},
			excerpt:     []string{"pkg/ingester.(*Ingester).push()", "race detected during execution of test"},
		},
		"timeout": {
			output: `panic: test timed out after 15m0s
	running tests:
		TestQuery (15m0s)

goroutine 1 [chan receive]:
`,
			kinds:   []string{"timeout"},
			excerpt: []string{"TestQuery (15m0s)"},
		},
		"panic and fatal error": {
			output: `fatal error: concurrent map writes

goroutine 12 [running]:
panic: runtime error: index out of range [3] with length 3
`,
			kinds:   []string{"fatal", "panic"},
			excerpt: []string{"concurrent map writes", "index out of range"},
		},
		"no tests": {
			output: "testing: warning: no tests to run\nPASS\n",
			kinds:  []string{"no-tests"},
		},
		"disk full": {
			output: `level=error msg="failed to consume job" err="write chunks: preallocate: no space left on device"
--- FAIL: TestBlockBuilder (1.57s)
    blockbuilder_test.go:321: expected job completion
FAIL
`,
			kinds:       []string{"disk-full", "fail"},
			failedTests: []string{"TestBlockBuilder"},
			excerpt:     []string{"no space left on device", "expected job completion"},
		},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "out.log")
			require.NoError(t, os.WriteFile(path, []byte(c.output), 0o644))
			r := result{outputPath: path, kinds: map[kind]bool{}}
			r.scanOutput()

			require.Equal(t, c.kinds, r.kindList())
			require.Equal(t, c.failedTests, r.failedTests)
			for _, want := range c.excerpt {
				require.Contains(t, r.excerpt, want)
			}
			failing := slices.ContainsFunc(c.kinds, func(k string) bool { return k != "no-tests" && k != "disk-full" })
			require.Equal(t, !failing, r.passed())
		})
	}
}

func TestScanOutputBoundsTheExcerpt(t *testing.T) {
	var b strings.Builder
	b.WriteString("panic: test timed out after 1s\n")
	for range 100000 {
		b.WriteString("goroutine 1 [select]:\n" + strings.Repeat("x", 5000) + "\n")
	}
	path := filepath.Join(t.TempDir(), "out.log")
	require.NoError(t, os.WriteFile(path, []byte(b.String()), 0o644))
	r := result{outputPath: path, kinds: map[kind]bool{}}
	r.scanOutput()

	require.Equal(t, []string{"timeout"}, r.kindList())
	require.LessOrEqual(t, len(r.excerpt), maxExcerptBytes+len("\n[truncated]"))
}

func TestScanOutputKeepsAssertionsBehindLogs(t *testing.T) {
	var b strings.Builder
	b.WriteString("--- FAIL: TestBlockBuilder (2.01s)\n")
	for range 5000 {
		b.WriteString("    logger.go:41: level=info msg=\"fetched records\" " + strings.Repeat("y", 200) + "\n")
	}
	b.WriteString("    blockbuilder_test.go:321:\n")
	b.WriteString("        \tError Trace:\tblockbuilder_test.go:321\n")
	b.WriteString("        \tError:      \tNot equal:\n")
	b.WriteString("        \t            \texpected: 30\n")
	b.WriteString("        \t            \tactual  : 29\n")
	b.WriteString("    gateway_test.go:778: expected 2, got 1\n")
	b.WriteString("FAIL\n")
	path := filepath.Join(t.TempDir(), "out.log")
	require.NoError(t, os.WriteFile(path, []byte(b.String()), 0o644))
	r := result{outputPath: path, kinds: map[kind]bool{}}
	r.scanOutput()

	for _, want := range []string{"Error Trace:\tblockbuilder_test.go:321", "Error:      \tNot equal:", "expected: 30", "actual  : 29", "gateway_test.go:778: expected 2, got 1"} {
		require.Contains(t, r.excerpt, want)
	}
}

func TestDrawAreaWeights(t *testing.T) {
	m := &manifest{packages: []*testPackage{
		{name: "pkg/streamingpromql/a", tests: []string{"TestA"}},
		{name: "pkg/streamingpromql/b", tests: []string{"TestB"}},
		{name: "pkg/ingester", tests: []string{"TestC", "TestD", "TestE", "TestF"}},
		{name: "tools/x", tests: []string{"TestG"}},
	}}
	m.buildAreas()

	weights := map[string]float64{}
	for _, a := range m.areas {
		weights[a.name] = a.weight
	}
	require.InDelta(t, 1.414, weights["pkg/streamingpromql"], 0.001)
	require.InDelta(t, 2, weights["pkg/ingester"], 0.001)
	require.InDelta(t, 1, weights["tools"], 0.001)
}
