// SPDX-License-Identifier: AGPL-3.0-only

package main

/*
	This tool prints the versions of the persisted formats this build reads and writes, and checks them
	against previous releases.

	Without flags it prints the formats as JSON, which is committed as cmd/mimir/format-versions.json.
	With -check it compares that file with the same file in previous weekly release branches, and fails
	if this build writes by default a version that a previous release can't read, or can't read a version
	that a previous release writes by default.
*/

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"sort"
	"strconv"
	"strings"

	"github.com/grafana/dskit/flagext"
	"github.com/grafana/regexp"

	"github.com/grafana/mimir/pkg/storage/ingest"
	"github.com/grafana/mimir/pkg/usagetracker"
	"github.com/grafana/mimir/pkg/util/formatversions"
)

// gitFunc runs git with the given arguments and returns its standard output.
type gitFunc func(args ...string) (string, error)

type config struct {
	check        bool
	file         string
	refs         string
	previousFile string
	remote       string
	baseRef      string
	releaseCount int
}

func main() {
	cfg := config{}
	flag.BoolVar(&cfg.check, "check", false, "Compare the committed format versions with previous releases instead of printing the current ones.")
	flag.StringVar(&cfg.file, "file", "cmd/mimir/format-versions.json", "Path, relative to the repository root, of the committed format versions.")
	flag.StringVar(&cfg.refs, "refs", "", "Comma-separated local git revisions to compare with. Defaults to the most recent weekly release branches of the remote.")
	flag.StringVar(&cfg.previousFile, "previous-file", "", "Compare with this local file instead of git revisions.")
	flag.StringVar(&cfg.remote, "remote", "origin", "Git remote that has the weekly release branches.")
	flag.StringVar(&cfg.baseRef, "base-ref", os.Getenv("GITHUB_BASE_REF"), "Branch this change targets. If it's a weekly release branch, only older releases are compared.")
	flag.IntVar(&cfg.releaseCount, "release-count", 3, "Number of previous weekly release branches to compare with.")
	if err := flagext.ParseFlagsWithoutArguments(flag.CommandLine); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	if !cfg.check {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(currentFormats()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
		return
	}

	git := func(args ...string) (string, error) {
		out, err := exec.Command("git", args...).Output()
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return "", fmt.Errorf("git %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return string(out), err
	}

	compatible, err := check(cfg, git, os.ReadFile, os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "format versions check could not run:", err)
		os.Exit(2)
	}
	if !compatible {
		os.Exit(1)
	}
}

// currentFormats returns the persisted formats of this build. Add a format here when it carries a version
// and is read by a different process, or a later run, than the one that wrote it.
func currentFormats() []formatversions.Format {
	kafka := ingest.KafkaConfig{}
	kafka.RegisterFlagsWithPrefix("", flag.NewFlagSet("", flag.ContinueOnError))

	return []formatversions.Format{
		{
			Name:                "ingest-storage-record",
			Description:         "Kafka record written by distributors and read by ingesters and block-builders. The write version is the default of -ingest-storage.kafka.producer-record-version.",
			MinReadVersion:      ingest.OldestRecordVersion,
			MaxReadVersion:      ingest.LatestRecordVersion,
			DefaultWriteVersion: kafka.ProducerRecordVersion,
		},
		{
			Name:                "usage-tracker-snapshot",
			Description:         "Per-shard series snapshot written to object storage by the usage-tracker and loaded on startup.",
			MinReadVersion:      usagetracker.SnapshotMinReadVersion,
			MaxReadVersion:      usagetracker.SnapshotMaxReadVersion,
			DefaultWriteVersion: usagetracker.SnapshotWriteVersion,
		},
		{
			Name:                "usage-tracker-received-series-snapshot",
			Description:         "Received series estimation snapshot written to object storage by the usage-tracker and loaded on startup.",
			MinReadVersion:      usagetracker.ReceivedSeriesSnapshotMinReadVersion,
			MaxReadVersion:      usagetracker.ReceivedSeriesSnapshotMaxReadVersion,
			DefaultWriteVersion: usagetracker.ReceivedSeriesSnapshotWriteVersion,
		},
	}
}

// check reports whether the committed format versions are compatible with every previous release compared.
func check(cfg config, git gitFunc, readFile func(string) ([]byte, error), out io.Writer) (bool, error) {
	headJSON, err := readFile(cfg.file)
	if err != nil {
		return false, err
	}
	head, err := parseFormats(headJSON)
	if err != nil {
		return false, fmt.Errorf("%s: %w", cfg.file, err)
	}

	// previous maps a label for the release to the content of its format versions file.
	previous := map[string][]byte{}
	switch {
	case cfg.previousFile != "":
		content, err := readFile(cfg.previousFile)
		if err != nil {
			return false, err
		}
		previous[cfg.previousFile] = content

	case cfg.refs != "":
		for _, ref := range strings.Split(cfg.refs, ",") {
			content, err := git("show", ref+":"+cfg.file)
			if err != nil {
				if isMissingPath(err) {
					fmt.Fprintf(out, "%s: skipped, it has no %s\n", ref, cfg.file)
					continue
				}
				return false, err
			}
			previous[ref] = []byte(content)
		}

	default:
		branches, err := previousReleaseBranches(cfg, git)
		if err != nil {
			return false, err
		}
		// Limiting the depth turns a complete clone into a shallow one, so only do it where the clone already is.
		fetch := []string{"fetch", "--quiet"}
		shallow, err := git("rev-parse", "--is-shallow-repository")
		if err != nil {
			return false, err
		}
		if strings.TrimSpace(shallow) == "true" {
			fetch = append(fetch, "--depth=1")
		}
		for _, branch := range branches {
			if _, err := git(append(fetch, cfg.remote, branch)...); err != nil {
				return false, err
			}
			content, err := git("show", "FETCH_HEAD:"+cfg.file)
			if err != nil {
				if isMissingPath(err) {
					fmt.Fprintf(out, "%s: skipped, it has no %s\n", branch, cfg.file)
					continue
				}
				return false, err
			}
			previous[branch] = []byte(content)
		}
	}

	compatible := true
	labels := make([]string, 0, len(previous))
	for label := range previous {
		labels = append(labels, label)
	}
	sort.Strings(labels)

	for _, label := range labels {
		prev, err := parseFormats(previous[label])
		if err != nil {
			return false, fmt.Errorf("%s: %w", label, err)
		}
		violations, notes := formatversions.Compare(head, prev)
		for _, n := range notes {
			fmt.Fprintf(out, "%s: note: %s\n", label, n)
		}
		for _, v := range violations {
			compatible = false
			fmt.Fprintf(out, "%s: INCOMPATIBLE: %s\n", label, v)
		}
		if len(violations) == 0 {
			fmt.Fprintf(out, "%s: compatible (%d formats)\n", label, len(head))
		}
	}
	if len(previous) == 0 {
		fmt.Fprintln(out, "no previous release declares format versions yet, nothing was compared")
	}
	return compatible, nil
}

// previousReleaseBranches returns the most recent weekly release branches (r<number>) of the remote, newest first.
// When the change targets a weekly release branch, only older releases are returned.
func previousReleaseBranches(cfg config, git gitFunc) ([]string, error) {
	releaseBranch := regexp.MustCompile(`^r(\d+)$`)

	maxRelease := -1
	if m := releaseBranch.FindStringSubmatch(cfg.baseRef); m != nil {
		maxRelease, _ = strconv.Atoi(m[1])
	}

	listed, err := git("ls-remote", "--heads", cfg.remote, "r[0-9]*")
	if err != nil {
		return nil, err
	}

	var releases []int
	for _, line := range strings.Split(listed, "\n") {
		_, ref, found := strings.Cut(line, "\trefs/heads/")
		if !found {
			continue
		}
		m := releaseBranch.FindStringSubmatch(strings.TrimSpace(ref))
		if m == nil {
			continue
		}
		release, _ := strconv.Atoi(m[1])
		if maxRelease >= 0 && release >= maxRelease {
			continue
		}
		releases = append(releases, release)
	}
	if len(releases) == 0 {
		return nil, fmt.Errorf("no weekly release branches found on remote %q", cfg.remote)
	}

	sort.Sort(sort.Reverse(sort.IntSlice(releases)))
	if len(releases) > cfg.releaseCount {
		releases = releases[:cfg.releaseCount]
	}

	branches := make([]string, 0, len(releases))
	for _, release := range releases {
		branches = append(branches, "r"+strconv.Itoa(release))
	}
	return branches, nil
}

func parseFormats(content []byte) ([]formatversions.Format, error) {
	var formats []formatversions.Format
	if err := json.Unmarshal(content, &formats); err != nil {
		return nil, fmt.Errorf("invalid format versions: %w", err)
	}
	return formats, nil
}

// isMissingPath reports whether "git show <revision>:<path>" failed because the revision doesn't have the path.
func isMissingPath(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "does not exist in") || strings.Contains(msg, "exists on disk, but not in")
}
