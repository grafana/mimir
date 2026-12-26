# SPDX-License-Identifier: AGPL-3.0-only

import difflib
import json
import subprocess
from pathlib import Path

from yaml import CSafeLoader, load_all


def canonical_manifests(content):
    # Renderers can emit the same resources in different orders and YAML styles.
    docs = load_all(content, Loader=CSafeLoader)
    manifests = sorted(json.dumps(doc, indent=2, sort_keys=True) for doc in docs)
    return ("\n".join(manifests) + "\n").splitlines(keepends=True)


def main():
    pattern = "*-generated.yaml"
    directory = Path("operations/mimir-tests")
    tracked = subprocess.check_output(
        ["git", "ls-files", "-z", "--", str(directory / pattern)], text=True
    )
    expected = {Path(path) for path in tracked.split("\0") if path}
    actual = set(directory.glob(pattern))

    for path in sorted(expected - actual):
        print(f"Missing generated manifest: {path}")
    for path in sorted(actual - expected):
        print(f"Untracked generated manifest: {path}")

    failed = expected != actual
    for path in sorted(expected & actual):
        before = subprocess.check_output(["git", "show", f":{path.as_posix()}"])
        after = path.read_bytes()
        if before == after:
            continue
        diff = "".join(
            difflib.unified_diff(
                canonical_manifests(before),
                canonical_manifests(after),
                fromfile=f"expected/{path}",
                tofile=f"generated/{path}",
            )
        )
        if diff:
            print(diff, end="")
            failed = True

    if failed:
        print("Regenerate the Jsonnet fixtures with 'make build-jsonnet-tests'.")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
