// SPDX-License-Identifier: AGPL-3.0-only

// Command driver runs Mimir's unit tests in Antithesis. Over and over, it draws a package, one of
// its tests (or, sometimes, the whole package in a shuffled order) and a GOMAXPROCS from
// Antithesis, runs the package's test binary, and asserts that the run passes. The binaries are
// built with the race detector and Antithesis coverage instrumentation, so thread pausing and
// CPU modulation explore interleavings that a normal test run rarely sees.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/antithesishq/antithesis-sdk-go/assert"
	// antithesis-go-toolexec resolves its coverage runtime through the module being built, and
	// Mimir builds with -mod=vendor, so the runtime must stay vendored.
	_ "github.com/antithesishq/antithesis-sdk-go/instrumentation"
	"github.com/antithesishq/antithesis-sdk-go/lifecycle"
	"github.com/antithesishq/antithesis-sdk-go/random"
)

const modulePrefix = "github.com/grafana/mimir/"

func main() {
	var (
		cfg              runnerConfig
		activeFile       string
		packagePercent   uint64
		baseline         bool
		baselineParallel int
		baselineOut      string
		onePackage       string
		oneTest          string
		oneCPU           int
		oneShuffle       int64
		oneCount         int
	)
	flag.StringVar(&cfg.testsDir, "tests-dir", "/tests", "Directory with manifest.tsv and the compressed test binaries.")
	flag.StringVar(&cfg.srcDir, "src-dir", "/src", "Root of the source tree. Each test runs in its package's directory.")
	flag.StringVar(&cfg.workDir, "work-dir", "/tmp/unit-tests", "Scratch directory for decompressed binaries, test output and TMPDIRs.")
	flag.DurationVar(&cfg.testTimeout, "test-timeout", 15*time.Minute, "-test.timeout for a run of one test.")
	flag.DurationVar(&cfg.packageTimeout, "package-timeout", 45*time.Minute, "-test.timeout for a run of a whole package.")
	flag.StringVar(&activeFile, "active-file", "/workload-active", "File whose appearance starts the workload.")
	flag.Uint64Var(&packagePercent, "package-percent", 10, "Percentage of runs that run a whole package, shuffled, rather than one test.")
	flag.BoolVar(&baseline, "baseline", false, "Run every package once, as CI does, report the failures, and exit.")
	flag.IntVar(&baselineParallel, "baseline-parallel", 2, "Packages to run at once in -baseline mode.")
	flag.StringVar(&baselineOut, "baseline-out", "", "Directory to keep each package's output in -baseline mode.")
	flag.StringVar(&onePackage, "package", "", "Run only this package (as in the manifest, such as pkg/ingester), then exit.")
	flag.StringVar(&oneTest, "test", "", "With -package, the test to run. Empty runs the whole package.")
	flag.IntVar(&oneCPU, "cpu", 0, "With -package, the GOMAXPROCS to run with. 0 keeps the default.")
	flag.Int64Var(&oneShuffle, "shuffle", 0, "With -package, the -test.shuffle seed. 0 doesn't shuffle.")
	flag.IntVar(&oneCount, "count", 1, "With -package, how many times to run it.")
	flag.Parse()

	m, err := readManifest(cfg.testsDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "reading manifest:", err)
		os.Exit(1)
	}
	if baseline {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		os.Exit(runBaseline(ctx, cfg, m, baselineParallel, baselineOut))
	}
	r, err := newRunner(cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "creating runner:", err)
		os.Exit(1)
	}

	switch {
	case onePackage != "":
		os.Exit(runOne(r, m, onePackage, oneTest, oneCPU, oneShuffle, oneCount))
	default:
		runWorkload(r, m, activeFile, packagePercent)
	}
}

// runWorkload is the Antithesis mode: it never returns.
func runWorkload(r *runner, m *manifest, activeFile string, packagePercent uint64) {
	fmt.Printf("manifest: %d packages, %d tests, %d areas\n", len(m.packages), m.testCount(), len(m.areas))
	lifecycle.SetupComplete(map[string]any{"packages": len(m.packages), "tests": m.testCount()})

	fmt.Printf("waiting for %s\n", activeFile)
	for {
		if _, err := os.Stat(activeFile); err == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	assert.Reachable("the workload starts", nil)

	for n := 1; ; n++ {
		sel := drawSelection(m, packagePercent)
		res := r.run(n, sel)
		report(sel, res)
	}
}

var cpuChoices = []int{1, 2, 4, 8}

func drawSelection(m *manifest, packagePercent uint64) selection {
	a := drawArea(m.areas)
	var sel selection
	if len(a.tests) == 0 || random.GetRandom()%100 < packagePercent {
		sel.pkg, _ = random.RandomChoice(a.packages)
		sel.shuffle = int64(random.GetRandom()>>1) | 1
	} else {
		t, _ := random.RandomChoice(a.tests)
		sel.pkg, sel.test = t.pkg, t.test
	}
	sel.cpu, _ = random.RandomChoice(cpuChoices)
	return sel
}

func drawArea(areas []*area) *area {
	total := 0.0
	for _, a := range areas {
		total += a.weight
	}
	x := float64(random.GetRandom()>>11) / (1 << 53) * total
	for _, a := range areas {
		if x < a.weight {
			return a
		}
		x -= a.weight
	}
	return areas[len(areas)-1]
}

func report(sel selection, res result) {
	details := res.details(sel)
	assert.Always(res.passed(), "unit tests pass in "+sel.pkg.name, details)
	assert.Always(!res.has(kindNoTests), "every selected test exists", details)
	assert.Sometimes(res.passed(), "a unit test run passes", nil)
	assert.Sometimes(!res.passed(), "a unit test run fails", nil)
}

func runOne(r *runner, m *manifest, pkgName, test string, cpu int, shuffle int64, count int) int {
	pkg := m.find(pkgName)
	if pkg == nil {
		fmt.Fprintf(os.Stderr, "package %q is not in the manifest\n", pkgName)
		return 1
	}
	failures := 0
	for i := 1; i <= count; i++ {
		sel := selection{pkg: pkg, test: test, cpu: cpu, shuffle: shuffle}
		res := r.run(i, sel)
		if !res.passed() {
			failures++
		}
	}
	fmt.Printf("%d of %d runs failed\n", failures, count)
	if failures > 0 {
		return 1
	}
	return 0
}

func shortName(importPath string) string {
	return strings.TrimPrefix(importPath, modulePrefix)
}
