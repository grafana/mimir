// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/klauspost/compress/zstd"
)

type runnerConfig struct {
	testsDir       string
	srcDir         string
	workDir        string
	testTimeout    time.Duration
	packageTimeout time.Duration
	// outputDir, when set, replaces <workDir>/output and keeps the output of every failed run.
	outputDir string
}

// selection is one run of a test binary: one test, or the whole package when test is empty.
type selection struct {
	pkg     *testPackage
	test    string
	cpu     int   // GOMAXPROCS, 0 for the default
	shuffle int64 // -test.shuffle seed, 0 for no shuffling
}

func (s selection) String() string {
	test := s.test
	if test == "" {
		test = "(all)"
	}
	return fmt.Sprintf("package=%s test=%s cpu=%d shuffle=%d", s.pkg.name, test, s.cpu, s.shuffle)
}

const (
	// Decompressed binaries live in the container's RAM-backed filesystem, so keep only a few.
	maxCachedBinaries = 2
	// Output of failed runs is kept for debugging at the failing moment.
	maxKeptOutputs = 10
	// Bounds on what a failure reports in its assertion details and in the log.
	maxExcerptBytes   = 6000
	maxWholeLines     = 80
	maxAssertionLines = 30
	maxBlockLines     = 40
	maxTailLines      = 20
	maxLineBytes      = 1000
	maxFailedTests    = 20
	// How long past -test.timeout the driver waits before killing the test's process group.
	killGrace = 3 * time.Minute
)

type runner struct {
	cfg        runnerConfig
	binDir     string
	outDir     string
	cached     []string // decompressed binaries, most recently used last
	keptOutput []string
}

func newRunner(cfg runnerConfig) (*runner, error) {
	r := &runner{cfg: cfg, binDir: filepath.Join(cfg.workDir, "bin"), outDir: filepath.Join(cfg.workDir, "output")}
	if cfg.outputDir != "" {
		r.outDir = cfg.outputDir
	}
	for _, dir := range []string{cfg.workDir, r.binDir, r.outDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	return r, nil
}

// binary returns the path of pkg's decompressed test binary, decompressing it if needed.
func (r *runner) binary(pkg *testPackage) (string, error) {
	path := filepath.Join(r.binDir, strings.TrimSuffix(pkg.binary, ".zst"))
	if i := slices.Index(r.cached, path); i >= 0 {
		r.cached = append(slices.Delete(r.cached, i, i+1), path)
		return path, nil
	}
	for len(r.cached) >= maxCachedBinaries {
		_ = os.Remove(r.cached[0])
		r.cached = r.cached[1:]
	}
	if err := decompress(filepath.Join(r.cfg.testsDir, pkg.binary), path); err != nil {
		return "", err
	}
	r.cached = append(r.cached, path)
	return path, nil
}

func decompress(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	dec, err := zstd.NewReader(in)
	if err != nil {
		return err
	}
	defer dec.Close()
	tmp := dst + ".tmp"
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, dec); err != nil {
		out.Close()
		return fmt.Errorf("decompressing %s: %w", src, err)
	}
	if err := out.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, dst)
}

func (r *runner) args(sel selection) []string {
	timeout := r.cfg.testTimeout
	if sel.test == "" {
		timeout = r.cfg.packageTimeout
	}
	args := []string{"-test.count=1", "-test.timeout=" + timeout.String()}
	if sel.test != "" {
		args = append(args, "-test.run=^"+regexp.QuoteMeta(sel.test)+"$")
	} else if len(sel.pkg.skipped) > 0 {
		args = append(args, "-test.skip=^("+strings.Join(sel.pkg.skipped, "|")+")$")
	}
	if sel.shuffle != 0 {
		args = append(args, fmt.Sprintf("-test.shuffle=%d", sel.shuffle))
	}
	if sel.cpu > 0 {
		args = append(args, fmt.Sprintf("-test.cpu=%d", sel.cpu))
	}
	return args
}

// run runs one selection and logs a line for its start and its end, plus an excerpt of the
// output when it fails.
func (r *runner) run(n int, sel selection) result {
	fmt.Printf("=== RUN %d %s\n", n, sel)
	res := r.exec(n, sel)
	if res.passed() {
		fmt.Printf("=== PASS %d %s (%.1fs)\n", n, sel.pkg.name, res.duration.Seconds())
		_ = os.Remove(res.outputPath)
		return res
	}
	fmt.Printf("=== FAIL %d %s (%.1fs) kinds=%s exit=%d signal=%s failed=%s output=%s\n",
		n, sel, res.duration.Seconds(), strings.Join(res.kindList(), ","), res.exitCode, res.signal,
		strings.Join(res.failedTests, ","), res.outputPath)
	if res.err != nil {
		fmt.Printf("    error: %v\n", res.err)
	}
	for _, line := range strings.Split(strings.TrimRight(res.excerpt, "\n"), "\n") {
		fmt.Printf("    | %s\n", line)
	}
	fmt.Printf("=== END %d\n", n)
	r.keepOutput(res.outputPath)
	return res
}

func (r *runner) keepOutput(path string) {
	if r.cfg.outputDir != "" {
		return
	}
	r.keptOutput = append(r.keptOutput, path)
	for len(r.keptOutput) > maxKeptOutputs {
		_ = os.Remove(r.keptOutput[0])
		r.keptOutput = r.keptOutput[1:]
	}
}

func (r *runner) exec(n int, sel selection) result {
	name := fmt.Sprintf("run-%d.log", n)
	if r.cfg.outputDir != "" {
		name = strings.ReplaceAll(sel.pkg.name, "/", "_") + ".log"
	}
	res := result{n: n, outputPath: filepath.Join(r.outDir, name), kinds: map[kind]bool{}}

	bin, err := r.binary(sel.pkg)
	if err != nil {
		res.err = err
		res.kinds[kindStart] = true
		return res
	}
	tmpDir, err := os.MkdirTemp(r.cfg.workDir, "tmp-")
	if err != nil {
		res.err = err
		res.kinds[kindStart] = true
		return res
	}
	defer os.RemoveAll(tmpDir)

	out, err := os.Create(res.outputPath)
	if err != nil {
		res.err = err
		res.kinds[kindStart] = true
		return res
	}
	defer out.Close()

	args := r.args(sel)
	fmt.Fprintf(out, "# %s %s\n", bin, strings.Join(args, " "))
	cmd := exec.Command(bin, args...)
	cmd.Dir = filepath.Join(r.cfg.srcDir, sel.pkg.dir)
	cmd.Env = append(os.Environ(), "TMPDIR="+tmpDir, "GORACE=atexit_sleep_ms=0")
	cmd.Stdout = out
	cmd.Stderr = out
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	timeout := r.cfg.testTimeout
	if sel.test == "" {
		timeout = r.cfg.packageTimeout
	}
	start := time.Now()
	if err := cmd.Start(); err != nil {
		res.err = err
		res.kinds[kindStart] = true
		return res
	}
	var killed atomic.Bool
	timer := time.AfterFunc(timeout+killGrace, func() {
		killed.Store(true)
		_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
	})
	waitErr := cmd.Wait()
	timer.Stop()
	res.duration = time.Since(start)
	// Leave nothing the test started behind for the next run.
	_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)

	var exitErr *exec.ExitError
	switch {
	case waitErr == nil:
	case errors.As(waitErr, &exitErr):
		res.exitCode = exitErr.ExitCode()
		if ws, ok := exitErr.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
			res.signal = ws.Signal().String()
			res.kinds[kindSignal] = true
		}
	default:
		res.err = waitErr
		res.kinds[kindStart] = true
	}
	if killed.Load() {
		res.kinds[kindDeadline] = true
	}

	if err := out.Sync(); err == nil {
		res.scanOutput()
	}
	if res.exitCode != 0 && !res.hasFailureKind() {
		res.kinds[kindExit] = true
	}
	return res
}

type kind string

const (
	kindFail     kind = "fail"            // a test reported --- FAIL
	kindRace     kind = "race"            // the race detector reported a data race
	kindPanic    kind = "panic"           // a panic other than the test timeout
	kindFatal    kind = "fatal"           // a runtime fatal error, such as concurrent map writes or a deadlock
	kindTimeout  kind = "timeout"         // -test.timeout expired
	kindTSan     kind = "tsan"            // ThreadSanitizer itself failed, outside a race report
	kindSignal   kind = "signal"          // the binary was killed by a signal
	kindDeadline kind = "driver-deadline" // the driver killed the binary after -test.timeout and a grace period
	kindExit     kind = "exit"            // a non-zero exit with none of the above
	kindStart    kind = "start"           // the binary couldn't be prepared or started
	kindNoTests  kind = "no-tests"        // the selected test doesn't exist
	kindDiskFull kind = "disk-full"       // the output mentions ENOSPC: the container's RAM-backed disk filled up
)

type result struct {
	n           int
	duration    time.Duration
	exitCode    int
	signal      string
	err         error
	kinds       map[kind]bool
	failedTests []string
	excerpt     string
	outputPath  string
}

func (r result) has(k kind) bool { return r.kinds[k] }

// hasFailureKind ignores the kinds that only annotate a run: kindNoTests, which "every selected
// test exists" reports on its own, and kindDiskFull, which a passing test can log too.
func (r result) hasFailureKind() bool {
	for k := range r.kinds {
		if k != kindNoTests && k != kindDiskFull {
			return true
		}
	}
	return false
}

func (r result) passed() bool {
	return r.exitCode == 0 && r.err == nil && !r.hasFailureKind()
}

func (r result) kindList() []string {
	var out []string
	for k := range r.kinds {
		out = append(out, string(k))
	}
	slices.Sort(out)
	return out
}

func (r result) details(sel selection) map[string]any {
	d := map[string]any{
		"package":      sel.pkg.name,
		"test":         sel.test,
		"cpu":          sel.cpu,
		"shuffle":      sel.shuffle,
		"run":          r.n,
		"duration_s":   math.Round(r.duration.Seconds()*10) / 10,
		"exit_code":    r.exitCode,
		"kinds":        r.kindList(),
		"failed_tests": r.failedTests,
		"output":       r.outputPath,
	}
	if r.signal != "" {
		d["signal"] = r.signal
	}
	if r.err != nil {
		d["error"] = r.err.Error()
	}
	if !r.passed() {
		d["excerpt"] = r.excerpt
	}
	return d
}

// testErrorLine matches what t.Error and t.Fatal print, such as "    foo_test.go:12: expected 2, got 1".
var testErrorLine = regexp.MustCompile(`^\s+\S+_test\.go:\d+: \S`)

// isAssertionLine reports whether line is part of a failed assertion: a t.Error line, or a key
// line of a testify failure, which can be preceded by many lines of test logs.
func isAssertionLine(line string) bool {
	trimmed := strings.TrimSpace(line)
	for _, key := range []string{"Error Trace:", "Error:", "Messages:", "Test:", "expected:", "actual  :"} {
		if strings.HasPrefix(trimmed, key) {
			return true
		}
	}
	return testErrorLine.MatchString(line)
}

// scanOutput classifies the run from its output and builds the excerpt: the whole output if it's
// short, and otherwise the assertion lines, the first block of each kind of failure, and the last
// lines.
func (r *result) scanOutput() {
	f, err := os.Open(r.outputPath)
	if err != nil {
		return
	}
	defer f.Close()

	var (
		whole      []string
		assertions []string
		blocks     []string
		current    []string
		inBlock    bool
		inRace     bool
		seen       = map[kind]bool{}
		tail       []string
	)
	flush := func() {
		if len(current) > 0 {
			blocks = append(blocks, strings.Join(current, "\n"))
		}
		current, inBlock, inRace = nil, false, false
	}

	reader := bufio.NewReaderSize(f, 64<<10)
	for {
		line, err := readLine(reader)
		if err != nil {
			break
		}

		k := classifyLine(line)
		if k != "" {
			r.kinds[k] = true
		}
		if k == kindFail {
			name := failedTestName(line)
			if len(r.failedTests) < maxFailedTests && !slices.Contains(r.failedTests, name) {
				r.failedTests = append(r.failedTests, name)
			}
		}

		switch {
		case k != "" && k != kindNoTests && !seen[k]:
			seen[k] = true
			flush()
			current, inBlock, inRace = []string{line}, true, k == kindRace
		case inBlock:
			current = append(current, line)
			if (inRace && strings.HasPrefix(line, "==================")) || len(current) >= maxBlockLines {
				flush()
			}
		}
		if len(assertions) < maxAssertionLines && isAssertionLine(line) {
			assertions = append(assertions, line)
		}
		if len(whole) <= maxWholeLines {
			whole = append(whole, line)
		}
		tail = append(tail, line)
		if len(tail) > maxTailLines {
			tail = tail[1:]
		}
	}
	flush()

	var b strings.Builder
	if len(whole) <= maxWholeLines {
		b.WriteString(strings.Join(whole, "\n"))
	} else {
		if len(assertions) > 0 {
			b.WriteString(strings.Join(assertions, "\n"))
			b.WriteString("\n...\n")
		}
		for _, block := range blocks {
			b.WriteString(block)
			b.WriteString("\n...\n")
		}
		b.WriteString(strings.Join(tail, "\n"))
	}
	r.excerpt = b.String()
	if len(r.excerpt) > maxExcerptBytes {
		r.excerpt = r.excerpt[:maxExcerptBytes] + "\n[truncated]"
	}
}

func classifyLine(line string) kind {
	switch {
	case strings.Contains(line, "WARNING: DATA RACE"):
		return kindRace
	case strings.HasPrefix(line, "panic: test timed out after"):
		return kindTimeout
	case strings.HasPrefix(line, "panic: "):
		return kindPanic
	case strings.HasPrefix(line, "fatal error: "):
		return kindFatal
	case strings.Contains(line, "ThreadSanitizer") && strings.Contains(line, "FATAL"):
		return kindTSan
	case strings.Contains(line, "testing: warning: no tests to run"):
		return kindNoTests
	case strings.Contains(line, "no space left on device"):
		return kindDiskFull
	case strings.Contains(line, "--- FAIL: "):
		return kindFail
	}
	return ""
}

func failedTestName(line string) string {
	_, rest, _ := strings.Cut(line, "--- FAIL: ")
	name, _, _ := strings.Cut(rest, " ")
	return name
}

// readLine reads one line, without its newline, truncating lines longer than maxLineBytes.
func readLine(r *bufio.Reader) (string, error) {
	var line []byte
	for {
		chunk, isPrefix, err := r.ReadLine()
		if err != nil {
			if len(line) > 0 {
				return string(line), nil
			}
			return "", err
		}
		if len(line) < maxLineBytes {
			line = append(line, chunk...)
		}
		if !isPrefix {
			break
		}
	}
	if len(line) > maxLineBytes {
		line = line[:maxLineBytes]
	}
	return string(line), nil
}
