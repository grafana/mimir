Welcome! We're excited that you're interested in contributing. Below are some basic guidelines.

## Workflow

Grafana Mimir follows a standard GitHub pull request workflow. If you're unfamiliar with this workflow, read the very helpful [Understanding the GitHub flow](https://guides.github.com/introduction/flow/) guide from GitHub.

You are welcome to create draft PRs at any stage of readiness.

Doing so can be a helpful way of asking for assistance or to develop an idea.

When you open a PR as a draft, add a short description of what you’re still working on, what you are seeking assistance with, or both.

There is an automated GitHub action which closes PRs after 180 days of inactivity to keep the PR list clean. 30 days before closing, the GitHub action will add `stale` label to the PR. If you need more time, please remove the `stale` label.

Keep each pull request focused on a single coherent topic. Move independently useful changes into separate pull requests unless they are required for the primary change to work correctly.

Before a piece of work is finished:

- Organize it into one or more commits, and include a commit message for each that describes all of the changes that you made in that commit. It is more helpful to explain _why_ more than _what_, which are available via `git diff`.
- Each commit should build towards the whole - don't leave in back-tracks and mistakes that you later corrected.
- Have unit and/or [integration](./how-integration-tests-work.md) tests for new functionality or tests that would have caught the bug being fixed.
- Include a [CHANGELOG](#changelog) message if users of Grafana Mimir need to hear about what you did.
- If you have made any changes to flags or config, run `make reference-help doc` and commit the changed files to update the config file documentation.
- Follow the [pull request template](.github/PULL_REQUEST_TEMPLATE.md) when creating PRs.

### Use signed and verified commits

Effective June 22, 2026, all Grafana Labs repositories, including Mimir, [require signed and verified commits](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/about-protected-branches#require-signed-commits).
Commits must be both **signed and verified**: you sign a commit with your GPG or SSH key, and GitHub marks it as verified once you've added that key to your GitHub profile. A signed commit whose key isn't on your profile still shows as "Unverified" and doesn't satisfy the requirement.
To learn how to enable commit verification, refer to [about commit signature verification](https://docs.github.com/en/authentication/managing-commit-signature-verification/about-commit-signature-verification), and to [checking your commit signature verification status](https://docs.github.com/en/authentication/troubleshooting-commit-signature-verification/checking-your-commit-and-tag-signature-verification-status) to confirm your commits are verified.

**NOTE** Branch protection blocks merging a pull request until all of its commits are signed and verified. If your pull request contains unsigned or unverified commits, a maintainer will ask you to sign them and rebase before it can be merged. This applies to commits authored in whole or in part by AI coding tools.

## Experimental features

By default, new experimental features should be disabled and gated behind a per-tenant limit or configuration flag, so that they can be tested and introduced gradually. Document the feature in [`docs/sources/mimir/configure/about-versioning.md`](../../sources/mimir/configure/about-versioning.md#experimental-features).

## Grafana Mimir Helm chart

The `mimir-distributed` Helm chart moved to [grafana-community/helm-charts](https://github.com/grafana-community/helm-charts). Refer to [#17112](https://github.com/grafana/mimir/issues/17112) for details.

## Formatting

### Go

Grafana Mimir uses `goimports` tool (`go get golang.org/x/tools/cmd/goimports` to install) to format the Go files, and sort imports.
We use goimports with `-local github.com/grafana/mimir` parameter, to put Grafana Mimir internal imports into a separate group.

We try to keep imports sorted into three groups:

- imports from standard library
- imports of 3rd party packages and
- internal Grafana Mimir imports.

Goimports will fix the order, but will keep existing newlines between imports in the groups. We try to avoid extra newlines like that.

Use `go.uber.org/atomic` instead of `sync/atomic` for atomic values.
The lint rules block direct imports of `sync/atomic`; only use it for exceptional cases that cannot use `go.uber.org/atomic`, and document the exception with a lint ignore.

You're using an IDE you may find useful the following settings for the Grafana Mimir project:

- [VSCode](vscode-goimports-settings.json)

**Always run `make format` before creating commits**, or configure your IDE to run goimports on save. This prevents formatting-only commits and keeps the git history clean.

### Jsonnet

When making changes to jsonnet/libsonnet files, always format before creating commits:

- **Mixin files** (`operations/mimir-mixin/`): Run `make format-mixin` then `make build-mixin` to render compiled YAML outputs
- **All other jsonnet files** (anywhere outside `operations/mimir-mixin/`): Run `make format-jsonnet-manifests`

This prevents formatting-only commits and ensures your jsonnet changes compile correctly.

### Other formatters

- **Makefiles**: Run `make format-makefiles` for any Makefile changes
- **Protobuf files**: Run `make format-protobuf` for `.proto` file changes
- **PromQL test files**: Run `make format-promql-tests` for PromQL test changes

## Building Grafana Mimir

To build:

```
make
```

You can use `make help` to see the available targets.
(By default, the build runs in a Docker container, using an image built
with all the tools required. The source code is mounted from where you
run `make` into the build container as a Docker volume.
The mount options can be adjusted with `CONTAINER_MOUNT_OPTIONS`.)

To run the unit tests suite:

```
make test
```

To run the integration tests suite please see "[How integration tests work](./how-integration-tests-work.md)".

If using macOS, make sure you have `gnu-sed` installed; otherwise, some make targets will not work properly.

Depending on how Docker is installed and configured and also the hardening applied to your workstation, using the Docker mount options might not work properly.
This is also true if you are using an alternative to Docker like Podman. In such case, you can use `CONTAINER_MOUNT_OPTIONS` to adjust the mount option.

Example:

```
make CONTAINER_MOUNT_OPTIONS=delegated
```

To compile Protobuf files (`.proto`) to Go code (`.pb.go`), run:

```
make protos
```

### Run Grafana Mimir locally

To easily run Grafana Mimir locally during development, use the docker-compose setup at `development/<deployment-mode>/`:

```bash
development/mimir-monolithic-mode/compose-up.sh -d
```

Doing so builds the local version of the code and starts the Mimir components that are part of the chosen deployment mode as a set of containers. Use the `compose-down.sh` script to tear down the containers when you no longer need them.

### Dependency management

We uses [Go modules](https://golang.org/cmd/go/#hdr-Modules__module_versions__and_more) to manage dependencies on external packages.
This requires a working Go environment with version 1.11 or greater, git and [bzr](http://wiki.bazaar.canonical.com/Download) installed.

To add or update a new dependency, use the `go get` command:

```bash
# Pick the latest tagged release.
go get example.com/some/module/pkg

# Pick a specific version.
go get example.com/some/module/pkg@vX.Y.Z
```

Tidy up the `go.mod` and `go.sum` files:

```bash
go mod tidy
go mod vendor
git add go.mod go.sum vendor
git commit
```

You have to commit the changes to `go.mod` and `go.sum` before submitting the pull request.

## Design patterns and Code conventions

Please see the dedicated "[Design patterns and Code conventions](design-patterns-and-conventions.md)" page.

Prefer inlining unexported functions and local helpers used at only one call site. Keep a single-caller helper only when inlining would make the caller materially harder to read, such as by making it too long.

For new Go code that combines multiple errors, prefer the standard library `errors.Join` over project-specific multi-error helpers unless surrounding APIs or existing local patterns require a specific error type or formatting.

When returning a sentinel or exported classification error for invalid caller input, wrap it with `%w` so callers can use `errors.Is`; if there is a lower-level cause that helps debugging, preserve that cause too.

In Go tests, prefer `t.Context()` over `context.Background()` for contexts tied to test-scoped work.
Use an explicit background context only when the operation must intentionally outlive the test context or exercise non-cancelable cleanup behavior.

In Go tests, assert concrete expected errors when the error is deterministic. Prefer `require.ErrorIs`, `require.EqualError`, or status-code/detail assertions over generic `require.Error` checks.

In Go tests, do not discard returned errors from test setup, handlers, or cleanup; assert them, or route them back to the test goroutine when they occur in callbacks or servers.
Only ignore an error when it is intentionally irrelevant, and make that explicit.

## ⚠️ Unsafe memory tricks

For performance, buffers used for decompressing gRPC requests into are kept in a pool shared between requests.

Also, when unmarshaling those byte buffers into structured Go values, we construct strings that aren't actually references to immutable memory, but to those same shared buffers. The codebase refers to this trick as `yoloString`, and in some places (but not exhaustively), such strings are denoted as type `unsafeMutableString`, which is an alias of `string`.

This means that innocent-looking string values that outlive the window between taking a request buffer from the pool and releasing it back may actually **refer to another request's buffer**. Given Mimir is multi-tenant, it's likely to result in **cross-tenant data leakage**.

Take into account that copying `string`s around actually moves _references_ around. Make sure strings that must outlive the handling window (e. g. for error messages) are deep-copied, e. g. with `strings.Clone` or `strings.Builder`. Note that, if those strings are within a slice, it is **not enough** to clone the slice with `slices.Clone` or similar, as only the references will be cloned, not the underlying bytes in memory. The same applies if there are inside a struct or array.

There are currently no guardrails around this, beyond tests.

Some (but maybe not all) specific critical areas are:

- In the distributor, those strings must not outlive the `PushFunc` passed to `Handler`.
  - The `PushFunc` decompresses an incoming request into a reused buffer, then unmarshals the buffer into a `PreallocWriteRequest` that holds `unsafeMutableString`s (indirectly through `unsafeMutableLabel`) into that same buffer, and then, before returning, returns the buffer to the pool to be reused. If any strings from the `PreallocWriteRequest` are still alive at that point, they will be referring to a buffer that could be reused for a new request at any point.

## Documentation

The Grafana Mimir documentation and the Helm chart documentation for Mimir and GEM are compiled and published to [https://grafana.com/docs/mimir/latest/](https://grafana.com/docs/mimir/latest/) and [https://grafana.com/docs/helm-charts/mimir-distributed/latest/](https://grafana.com/docs/helm-charts/mimir-distributed/latest/). Run `make docs` to build and serve the documentation locally.
For more detail on style and organisation of the documentation, refer to the dedicated page "[How to write documentation](how-to-write-documentation.md)".

Note: if you attempt to view pages on GitHub, it's likely that you might find broken links or pages. That is expected and should not be addressed unless it is causing issues with the site that occur as part of the build.

Please see dedicated [instructions for documentation authoring](documentation-authoring.md) for more information on the Docs toolkit.

## Errors catalog

We document the common user-visible errors so it is easy for the user to search for how to address those errors when they see them.

To add a new error:

- Under `pkg/util/globalerror/user.go`, create a new unique ID string as a constant. After your changes make it into a public release, do not change this string.
- When returning the error, use one of the functions in `globalerror` to generate the message. If you return the same error from multiple places, create a new function to return that error so that its message string is defined in only one place. Then, add a simple test for that function to compare its actual output with the expected message which is defined as a hard-coded string.
- Update the runbook in `docs/sources/mimir/manage/mimir-runbooks/_index.md` with details about why the error happens, and if possible how to address it.

## Changelog

### Changelog scope

When appending to the changelog, the changes must be listed with a corresponding scope. A scope denotes the type of change that has occurred.

The ordering of entries in the changelog should be `[CHANGE]`, `[FEATURE]`, `[ENHANCEMENT]`, `[BUGFIX]`.

#### [CHANGE]

The CHANGE scope denotes a change that changes the expected behavior of the project while not adding new functionality or fixing an underling issue. This commonly occurs when renaming things to make them more consistent or to accommodate updated versions of vendored dependencies.

#### [FEATURE]

The FEATURE scope denotes a change that adds new functionality to the project/service.

#### [ENHANCEMENT]

The ENHANCEMENT scope denotes a change that improves upon the current functionality of the project/service. Generally, an enhancement is something that improves upon something that is already present. Either by making it simpler, more powerful, or more performant. For example:

- An optimization on a particular process in a service that makes it more performant
- Simpler syntax for setting a configuration value, like allowing `1m` instead of 60 for a duration setting.

#### [BUGFIX]

The BUGFIX scope denotes a change that fixes an issue with the project in question. A BUGFIX should align the behaviour of the service with the current expected behaviour of the service. If a BUGFIX introduces new unexpected behaviour to ameliorate the issue, a corresponding FEATURE or ENHANCEMENT scope should also be added to the changelog.

### Referencing the PR number in the changelog entry

When adding an entry to the changelog, the first line of the entry must end with `#<PR>` where `<PR>` is the GitHub pull request ID. You get the next `<PR>` ID right before opening the PR by executing the script `./tools/github-next-pr-number.sh`.
