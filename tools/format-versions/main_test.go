// SPDX-License-Identifier: AGPL-3.0-only

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/grafana/mimir/pkg/util/formatversions"
)

const testFile = "cmd/mimir/format-versions.json"

func formatsJSON(t *testing.T, maxRead, defaultWrite int) []byte {
	t.Helper()
	content, err := json.Marshal([]formatversions.Format{{Name: "record", MaxReadVersion: maxRead, DefaultWriteVersion: defaultWrite}})
	require.NoError(t, err)
	return content
}

// fakeRemote simulates a remote whose branches hold the given content of the format versions file.
// A nil content means the branch exists without the file.
func fakeRemote(branches map[string][]byte) gitFunc {
	return fakeRemoteWithClone(branches, false, nil)
}

// fakeRemoteWithClone is fakeRemote for a local clone that is or isn't shallow. It appends every fetch to fetches.
func fakeRemoteWithClone(branches map[string][]byte, shallowClone bool, fetches *[]string) gitFunc {
	fetched := ""
	return func(args ...string) (string, error) {
		switch args[0] {
		case "rev-parse":
			return fmt.Sprintf("%t\n", shallowClone), nil
		case "ls-remote":
			var out strings.Builder
			for branch := range branches {
				fmt.Fprintf(&out, "0000000000000000000000000000000000000000\trefs/heads/%s\n", branch)
			}
			return out.String(), nil
		case "fetch":
			fetched = args[len(args)-1]
			if fetches != nil {
				*fetches = append(*fetches, strings.Join(args, " "))
			}
			return "", nil
		case "show":
			revision, _, _ := strings.Cut(args[1], ":")
			if revision == "FETCH_HEAD" {
				revision = fetched
			}
			content, ok := branches[revision]
			if !ok {
				return "", fmt.Errorf("fatal: invalid object name '%s'", revision)
			}
			if content == nil {
				return "", fmt.Errorf("fatal: path '%s' does not exist in '%s'", testFile, revision)
			}
			return string(content), nil
		}
		return "", errors.New("unexpected git command: " + strings.Join(args, " "))
	}
}

func TestCheck(t *testing.T) {
	for name, tc := range map[string]struct {
		cfg                config
		head               []byte
		branches           map[string][]byte
		expectedCompatible bool
		expectedOutput     string
		expectedErr        string
	}{
		"compares with the most recent releases only": {
			cfg:  config{releaseCount: 2},
			head: formatsJSON(t, 3, 3),
			branches: map[string][]byte{
				"r101":          formatsJSON(t, 3, 2),
				"r100":          formatsJSON(t, 3, 2),
				"r99":           formatsJSON(t, 2, 2),
				"r101-hotfix-1": formatsJSON(t, 2, 2),
				"release-3.0":   formatsJSON(t, 2, 2),
			},
			expectedCompatible: true,
			expectedOutput:     "r100: compatible (1 formats)\nr101: compatible (1 formats)\n",
		},
		"default writer switched before every compared release can read it": {
			cfg:  config{releaseCount: 2},
			head: formatsJSON(t, 3, 3),
			branches: map[string][]byte{
				"r101": formatsJSON(t, 3, 2),
				"r100": formatsJSON(t, 2, 2),
			},
			expectedCompatible: false,
			expectedOutput: "r100: INCOMPATIBLE: record: rollback: this build writes version 3 by default but the previous build reads up to version 2; ship the reader in one release and switch the default writer in a later one\n" +
				"r101: compatible (1 formats)\n",
		},
		"change targeting a release branch is compared with older releases": {
			cfg:  config{releaseCount: 2, baseRef: "r101"},
			head: formatsJSON(t, 2, 2),
			branches: map[string][]byte{
				"r102": formatsJSON(t, 3, 3),
				"r101": formatsJSON(t, 3, 3),
				"r100": formatsJSON(t, 2, 2),
			},
			expectedCompatible: true,
			expectedOutput:     "r100: compatible (1 formats)\n",
		},
		"releases from before the file existed are skipped": {
			cfg:                config{releaseCount: 2},
			head:               formatsJSON(t, 2, 2),
			branches:           map[string][]byte{"r101": nil, "r100": nil},
			expectedCompatible: true,
			expectedOutput: "r101: skipped, it has no " + testFile + "\n" +
				"r100: skipped, it has no " + testFile + "\n" +
				"no previous release declares format versions yet, nothing was compared\n",
		},
		"explicit revisions are read without fetching": {
			cfg:                config{refs: "r100"},
			head:               formatsJSON(t, 3, 3),
			branches:           map[string][]byte{"r100": formatsJSON(t, 2, 2)},
			expectedCompatible: false,
			expectedOutput:     "r100: INCOMPATIBLE: record: rollback: this build writes version 3 by default but the previous build reads up to version 2; ship the reader in one release and switch the default writer in a later one\n",
		},
		"no release branches is an error, not a pass": {
			cfg:         config{releaseCount: 2},
			head:        formatsJSON(t, 2, 2),
			branches:    map[string][]byte{"main": formatsJSON(t, 2, 2)},
			expectedErr: `no weekly release branches found on remote "origin"`,
		},
		"unreadable revision is an error, not a pass": {
			cfg:         config{refs: "r100"},
			head:        formatsJSON(t, 2, 2),
			branches:    map[string][]byte{},
			expectedErr: "fatal: invalid object name 'r100'",
		},
	} {
		t.Run(name, func(t *testing.T) {
			tc.cfg.file = testFile
			tc.cfg.remote = "origin"
			readFile := func(string) ([]byte, error) { return tc.head, nil }

			var out bytes.Buffer
			compatible, err := check(tc.cfg, fakeRemote(tc.branches), readFile, &out)
			if tc.expectedErr != "" {
				require.EqualError(t, err, tc.expectedErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tc.expectedCompatible, compatible)
			require.Equal(t, tc.expectedOutput, out.String())
		})
	}
}

func TestCheck_FetchDepth(t *testing.T) {
	for name, tc := range map[string]struct {
		shallowClone    bool
		expectedFetches []string
	}{
		"complete clone is not made shallow": {
			shallowClone:    false,
			expectedFetches: []string{"fetch --quiet origin r100"},
		},
		"shallow clone fetches only the branch tip": {
			shallowClone:    true,
			expectedFetches: []string{"fetch --quiet --depth=1 origin r100"},
		},
	} {
		t.Run(name, func(t *testing.T) {
			var fetches []string
			git := fakeRemoteWithClone(map[string][]byte{"r100": formatsJSON(t, 2, 2)}, tc.shallowClone, &fetches)
			readFile := func(string) ([]byte, error) { return formatsJSON(t, 2, 2), nil }

			compatible, err := check(config{file: testFile, remote: "origin", releaseCount: 1}, git, readFile, &bytes.Buffer{})
			require.NoError(t, err)
			require.True(t, compatible)
			require.Equal(t, tc.expectedFetches, fetches)
		})
	}
}

func TestCheck_PreviousFile(t *testing.T) {
	previous := filepath.Join(t.TempDir(), "previous.json")
	require.NoError(t, os.WriteFile(previous, formatsJSON(t, 2, 2), 0o600))

	readFile := func(path string) ([]byte, error) {
		if path == previous {
			return os.ReadFile(path)
		}
		return formatsJSON(t, 3, 3), nil
	}

	var out bytes.Buffer
	compatible, err := check(config{file: testFile, previousFile: previous}, fakeRemote(nil), readFile, &out)
	require.NoError(t, err)
	require.False(t, compatible)
}

func TestCurrentFormats(t *testing.T) {
	names := map[string]struct{}{}
	for _, f := range currentFormats() {
		require.NotContains(t, names, f.Name)
		names[f.Name] = struct{}{}

		require.NotEmpty(t, f.Description, f.Name)
		// A build has to be able to read what it writes.
		require.LessOrEqual(t, f.MinReadVersion, f.DefaultWriteVersion, f.Name)
		require.LessOrEqual(t, f.DefaultWriteVersion, f.MaxReadVersion, f.Name)
	}
}
