// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"context"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

// runBaseline runs every package once, whole and unshuffled, as CI does, on parallel workers,
// and prints a line per package and a summary. It finds the tests that fail in this environment
// without any faults, so they aren't mistaken for findings.
func runBaseline(ctx context.Context, cfg runnerConfig, m *manifest, parallel int, outDir string) int {
	if outDir == "" {
		outDir = filepath.Join(cfg.workDir, "baseline")
	}
	type outcome struct {
		sel selection
		res result
	}
	work := make(chan *testPackage)
	outcomes := make(chan outcome)
	var wg sync.WaitGroup
	for i := range parallel {
		wcfg := cfg
		wcfg.workDir = filepath.Join(cfg.workDir, fmt.Sprintf("worker-%d", i))
		wcfg.outputDir = outDir
		r, err := newRunner(wcfg)
		if err != nil {
			fmt.Println("creating runner:", err)
			return 1
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for pkg := range work {
				sel := selection{pkg: pkg}
				outcomes <- outcome{sel: sel, res: r.run(0, sel)}
			}
		}()
	}
	go func() {
		defer close(work)
		for _, pkg := range m.packages {
			select {
			case work <- pkg:
			case <-ctx.Done():
				return
			}
		}
	}()
	go func() {
		wg.Wait()
		close(outcomes)
	}()

	start := time.Now()
	var failed, passed []outcome
	for o := range outcomes {
		if o.res.passed() {
			passed = append(passed, o)
		} else {
			failed = append(failed, o)
		}
	}

	slices.SortFunc(passed, func(a, b outcome) int { return int(b.res.duration - a.res.duration) })
	fmt.Printf("\n%d packages passed in %s. The slowest:\n", len(passed), time.Since(start).Round(time.Second))
	for _, o := range passed[:min(len(passed), 15)] {
		fmt.Printf("  %-70s %6.1fs\n", o.sel.pkg.name, o.res.duration.Seconds())
	}
	slices.SortFunc(failed, func(a, b outcome) int { return strings.Compare(a.sel.pkg.name, b.sel.pkg.name) })
	fmt.Printf("\n%d packages failed:\n", len(failed))
	for _, o := range failed {
		fmt.Printf("  %-70s %6.1fs kinds=%s failed=%s\n", o.sel.pkg.name, o.res.duration.Seconds(),
			strings.Join(o.res.kindList(), ","), strings.Join(o.res.failedTests, ","))
	}
	fmt.Printf("\nOutput of the failed packages is in %s\n", outDir)
	if len(failed) > 0 {
		return 1
	}
	return 0
}
