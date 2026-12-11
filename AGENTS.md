# Longhorn Engine: guide for contributors and coding agents

This file is the single source of truth for humans and coding agents (GitHub
Copilot, Claude, Cursor, etc.) working on `longhorn-engine`. When it disagrees
with a tool-specific file such as `.github/copilot-instructions.md`, this file
wins.

Read [Rules for changes](#rules-for-changes), [Build, test and validate](#build-test-and-validate)
and [Commits and pull requests](#commits-and-pull-requests) before changing
anything, and [Code review](#code-review) before reviewing a pull request. The
rest is a map of the codebase.

## Project overview

Longhorn Engine is the data plane of [Longhorn](https://github.com/longhorn/longhorn),
a distributed block storage system for Kubernetes. It implements a lightweight
block device controller that stores a volume's data in a number of replicas,
much like a network RAID controller:

- Each volume has its own **controller** process. It exposes the volume through a
  frontend (typically `tgt-blockdev`, a block device at `/dev/longhorn/<volume>`
  backed by iSCSI/tgt), replicates every write synchronously to all replicas, detects
  faulty replicas, and coordinates rebuild, snapshot, backup and restore.
- Each **replica** process stores data in Linux sparse files and supports
  efficient snapshots through a chain of differencing disks.
- A **sync agent** next to each replica moves files between replicas (rebuild)
  and to/from backup targets (backup and restore).

Everything ships as a single static binary, `longhorn`, with subcommands for the
controller, the replica, the sync agent and a CLI for operating a running
controller (`ls`, `add-replica`, `snapshot`, `backup`, ...). In a Longhorn
cluster the engine and replica processes are launched and supervised by
`longhorn-instance-manager`, and `longhorn-manager` drives them through the
instance manager. `longhorn-manager` also imports a few shared packages from this
module (`pkg/types`, `pkg/meta`).

The main issue tracker is `longhorn/longhorn`, not this repository. Design
context for a change usually lives in the linked issue.

## Repository structure

| Directory | Purpose |
| --- | --- |
| `main.go` | Entrypoint of the `longhorn` binary. Registers all subcommands (`urfave/cli/v3`), sets up `logrus`, and re-executes itself as `ssync` (via `reexec`) for sparse-file sync |
| `app/cmd/` | One file per subcommand: `controller.go`, `replica.go`, `sync_agent.go`, `add_replica.go`, `rm_replica.go`, `ls_replica.go`, `snapshot.go`, `backup.go`, `volume.go`, `volume_export.go`, `restore_to_file.go`, `system_backup.go`, `stats.go`, `profiler.go`, ... |
| `pkg/controller/` | The volume controller: `control.go` (state, replica list, snapshot/expand/frontend lifecycle), `replicator.go` (fan-out of reads/writes/unmaps to backends), `rebuild.go`, `revert.go`, `range_lock.go`, `init_frontend.go` |
| `pkg/controller/rpc/`, `pkg/controller/client/` | gRPC server and Go client for the controller |
| `pkg/replica/` | The replica: `replica.go` (on-disk layout, snapshot chain, `volume.meta`), `diff_disk.go` (sector-to-layer index), `server.go`, `backup.go`, `restore.go`, `hash.go` (snapshot checksums), `revision_counter.go` |
| `pkg/replica/rpc/`, `pkg/replica/client/` | gRPC server (control plane), data server (`dataserver.go`, data plane) and Go client for the replica |
| `pkg/backend/` | Controller-side backends, selected with `controller --enable-backend`: `remote/` (`tcp`: talks to a replica over gRPC + the data connection), `file/` (`file`: a plain file, used by `launch-simple-file`), `dynamic/` (picks a factory by address scheme such as `tcp://`) |
| `pkg/frontend/` | How the volume is exposed: `tgt/` (iSCSI/tgt block device via `go-iscsi-helper`), `socket/` (unix socket server that `tgt` builds on), `rest/` (HTTP read/write API) |
| `pkg/dataconn/` | Binary data-plane protocol between controller and replica (`client.go`, `server.go`, `wire.go`, `types.go`) |
| `pkg/sync/`, `pkg/sync/rpc/` | Orchestration of rebuild/purge/backup (`sync.go`) and the sync agent gRPC server (`rpc/server.go`) |
| `pkg/backup/` | Glue to `longhorn/backupstore`, backup target imports |
| `pkg/backingfile/`, `pkg/qcow/` | Backing image support. `qcow/` is a cgo wrapper around `libqcow` |
| `pkg/interceptor/` | gRPC interceptors that validate volume and instance identity |
| `pkg/types/` | Shared interfaces (`Backend`, `Frontend`, `ReaderWriterUnmapperAt`, ...), modes (`RW`/`WO`/`ERR`), replica states, errors, constants |
| `pkg/util/`, `pkg/util/disk/`, `pkg/meta/` | Utilities (shared timeouts, fs freeze, validation), disk constants, version metadata |
| `package/` | Container image `Dockerfile` and the `launch-simple-*` helper scripts |
| `scripts/` | Build, validate, test, integration-test, package and release scripts invoked by the Makefile and Dockerfile |
| `integration/` | Python (`pytest`/`tox`) integration tests. `core/`, `data/`, `instance/` hold tests, `common/` holds helpers, `rpc/` holds generated Python gRPC code |
| `.github/` | CI workflows, Mergify config, PR template |
| `vendor/` | Vendored dependencies (checked in) |

The gRPC/protobuf definitions are **not** in this repository. They live in
`github.com/longhorn/types` and are consumed as generated Go code
(`github.com/longhorn/types/pkg/generated/enginerpc`).

## Architecture notes

### Data path

- The frontend hands block requests to the controller as
  `types.ReaderWriterUnmapperAt` (`ReadAt`, `WriteAt`, `UnmapAt`). The controller
  passes them to the `replicator`, which writes to every non-`ERR` backend and
  reads from one of its readers, falling back to the next reader on error.
- Backends are created through a `types.BackendFactory`. `backend/remote` keeps
  gRPC (control) and `dataconn` (data) connections to one replica and pings it.
  For each backend the controller runs a `monitoring` goroutine that moves the
  replica to `ERR` when the backend reports a failure on its monitor channel.
- Replica modes are `RW` (in sync), `WO` (being rebuilt, receives writes but is
  not read from) and `ERR`. Mode transitions are controlled by the controller.
  Keep them consistent with the replica's own state (`types.ReplicaState*`).
- The data path is hot. Avoid per-request allocations, logging, and lock
  contention in `ReadAt`/`WriteAt`/`UnmapAt`, in `dataconn`, and in `diff_disk`.

### Replica on disk

A replica directory holds `volume.meta`, a `volume-head-NNN.img` active layer, and
the snapshot disk files with their metadata. `diff_disk.go` maintains the index
from each sector to the layer that holds its latest data. Snapshot, revert,
purge, expand and rebuild all rewrite this chain, so they must be crash-safe and
re-runnable: the process can be killed at any step and must recover from the
files on the next open (see the recovery logic in `replica.go`).

### Control plane, sync agent and CLI

- The controller and the replica each serve gRPC; the sync agent serves its own
  gRPC server. The `longhorn` CLI subcommands are thin clients of these servers
  (`pkg/controller/client`, `pkg/replica/client`).
- `pkg/sync/` coordinates multi-replica operations (rebuild, purge, backup status,
  snapshot hash) from the controller side. The sync agent performs the heavy file
  transfer through `sparse-tools` and `backupstore`. Respect the lock order
  documented at the top of `pkg/sync/rpc/server.go`.
- gRPC servers use the interceptors in `pkg/interceptor/` to reject calls that
  carry a different volume or instance name than the one the process serves.

### Compatibility

The engine runs for the whole life of an attached volume, and processes of
different versions meet in the field during live upgrade (`--upgrade`,
`integration/data/test_upgrade.py`) and in mixed controller/replica versions.
Treat these as compatibility surfaces that must not break without an explicit
plan in the linked issue:

- the gRPC API (defined in `longhorn/types`),
- the `dataconn` wire format (`MagicVersion`, message types),
- the replica on-disk layout and `volume.meta` fields,
- CLI subcommands, flags and output that other Longhorn components (such as
  `longhorn-instance-manager`) use to launch and operate engine and replica
  processes.

## Rules for changes

- Keep changes small and focused on the linked issue. Do not mix unrelated
  refactors with a fix.
- **Do not change behavior unintentionally.** For refactors and fixes, preserve
  existing logic, return values, error semantics, on-disk format, wire format and
  CLI/gRPC output unless the issue says otherwise. When in doubt, add a test that
  pins the old behavior.
- **Data integrity comes first.** Never trade correctness for speed in write,
  snapshot, purge, rebuild, revert or expand paths. A change that can silently
  return stale or wrong data, or lose an acknowledged write, is a bug even if
  all tests pass.
- Errors must not be dropped. Wrap them with actionable context using
  `github.com/cockroachdb/errors` (`errors.Wrapf`, `errors.Wrap`), which is what
  most of the existing code uses. Where a package already returns
  `types.Error`/`types.WrapError` (for example the backend `Expand` path), keep
  that convention.
- Logging uses `logrus` (`logrus.WithError`, `WithField`, `Infof`, ...). Do not
  add log lines to per-I/O paths, and do not log in tight retry loops without
  rate limiting.
- Be careful with concurrency: avoid goroutine and file-descriptor leaks, always
  propagate `context`, and keep lock ordering consistent. The controller has
  several locks (the controller `RWMutex`, `frontendLifecycleLock`,
  `snapshotFreezeLock`, `woWriteRangeLock`) and the sync agent documents its own
  order. Read the comments next to a lock before taking a new one.
- Be careful with long-lived processes. Controllers and replicas run for months.
  Close connections, files and timers on every path, including error and
  shutdown paths, and avoid unbounded maps, slices or channels that grow with
  uptime or I/O volume.
- Do not hold a lock across network calls or blocking disk operations unless the
  surrounding code already does so deliberately.
- Do not edit files under `vendor/` by hand. Change `go.mod`, then update the
  vendor directory with `go mod tidy && go mod vendor`. Dependency bumps are
  normally done by Renovate or the `Update Go Module` workflow and are not part
  of feature/fix PRs.
- Do not hand-edit the generated Python gRPC code under `integration/rpc/`. It
  is synced from `longhorn/types` by `make sync-grpc-py`. API changes are made in
  `longhorn/types` first, then vendored here.
- Do not add new dependencies without a clear need.
- Use `any` instead of `interface{}` in new code.

## Code style

- Format with `gofmt`/`go fmt`; `go vet` and `golangci-lint` must pass. There is
  no repository-level `.golangci.yml`, so the linter runs with its default
  configuration pinned in the `Dockerfile`.
- Imports are not checked by a script here, so follow the grouping used in the
  file you edit. Separate groups with a blank line in this order:
  1. standard library
  2. third-party modules, including Kubernetes (`k8s.io/...`)
  3. other Longhorn modules (`github.com/longhorn/...` except this repo)
  4. this repo (`github.com/longhorn/longhorn-engine/...`)

  Aliased imports (for example `replicaClient "github.com/longhorn/longhorn-engine/pkg/replica/client"`)
  usually go in a trailing group after the non-aliased ones.
- Comment only what needs clarification: non-obvious reasons, invariants, lock
  order and workarounds. Do not narrate the code.
- Spell-check is enforced in CI by `codespell` (`.github/workflows/codespell.yml`).
- Python in `integration/` must pass `flake8` (run through `tox -e flake8`).

## Build, test and validate

Official builds run in Docker. The `Dockerfile` pins the Go toolchain image,
`golangci-lint`, and builds `libqcow`, `liblonghorn`, `tgt`, `minio` and a
`longhorn-instance-manager` binary that the integration tests need:

```bash
make                     # default target "ci": build + test + validate artifacts
make build               # static binaries into ./bin (longhorn, longhorn-instance-manager)
make validate            # go vet, golangci-lint, go fmt
make test                # unit tests in a container, with -race on amd64
make integration-test    # pytest suites in a privileged container (see below)
make sync-grpc-py        # verify integration/rpc matches longhorn/types
make package             # build the container image
```

`make` needs Docker with `buildx` and network access. The `Makefile` itself
queries `longhorn/dep-versions` over the network when it is parsed.

Quick iteration on a developer machine uses the same commands the scripts run
inside the container. The root package and several others link against `libqcow`
(cgo), so build and test the package you touched rather than `./...`:

```bash
export GOFLAGS=-mod=vendor
go build ./pkg/replica/... ./pkg/controller/...
go vet ./pkg/util/... ./pkg/types/...
gofmt -l $(git diff --name-only origin/master...HEAD -- '*.go')
go test ./pkg/util/ -run 'Test' -count=1
```

`scripts/test` runs `go test -coverprofile=coverage.out -tags="test qcow"` over every
package directory, adding `-race` on amd64. Use the same tags when a package needs
them.

Before sending a PR run at least: a build of the touched packages, `go vet` on
them, `gofmt -l` on touched files, and the tests of the touched packages. For
changes that touch the I/O path, replica files, snapshots, rebuild or the CLI,
also run the relevant integration tests (`make integration-test`, or `tox` for a
subset inside the test container, for example `tox -e py3 -- -k <test name>`;
`integration/tox.ini` always runs `core data instance`, so use `-k` to narrow it).

## Testing

- Unit tests live next to the code (`*_test.go`). Both the standard `testing`
  package and `gopkg.in/check.v1` suites are used (for example `pkg/controller`,
  `pkg/replica`, `pkg/util`). Follow the style of the surrounding test file;
  `check.v1` suites need a `func Test(t *testing.T) { TestingT(t) }` hook in the
  package.
- Unit tests must not need a real block device, iSCSI, a replica on another
  host, or the network. Use `pkg/backend/file`, temporary directories, in-process
  gRPC servers, and fakes (see `pkg/backend/remote/remote_test.go` and
  `pkg/sync/rpc/*_test.go` for examples).
- Prefer table-driven tests. Cover the success path, error paths and the edge
  case that motivated the change. For concurrency fixes, write a test that
  exercises the interleaving and run it with `-race`.
- A bug fix should come with a test that fails without the fix. If the fix is
  not unit-testable, state how it was verified in the PR.
- Integration tests in `integration/` start real controller and replica
  processes through `longhorn-instance-manager`, expose volumes through iSCSI,
  and run against a local `minio` and a `vfs` backup target. `make integration-test`
  runs them in a privileged container with `/dev`, `/proc` and `/tmp` of the host
  mounted. Do not run them on a machine whose iSCSI sessions you care about.
  Add a case in `core/`, `data/` or `instance/` when a change affects behavior
  visible through the CLI or gRPC.
- Cluster-level end-to-end behavior is tested in `longhorn/longhorn-tests`, not
  in this repo.

## Commits and pull requests

- Base branch is `master`. Backports to `v*` branches are handled through the
  Longhorn backport workflow and Mergify, not by hand.
- Commit messages and PR titles follow Conventional Commits. Allowed types:
  `feat`, `fix`, `docs`, `style`, `refactor`, `perf`, `test`, `chore`, `vendor`,
  `build`, `ci`, `revert`, `BREAKING`. Example:
  `fix(replica): invalidate checksum of snapshot disks changed by purge`
- Reference the issue in the commit body as `longhorn/longhorn-1234`. Do not
  write `longhorn/longhorn#1234`, `#1234`, or an issue or PR URL in a commit
  message: GitHub adds an entry to the timeline of the issue or PR for each
  push or rebase of the commit. The PR description keeps the `#` form.
- Sign off commits (`git commit -s`), following the existing history.
- Commits generated by a coding agent must end with a `Co-authored-by:` trailer
  naming the agent and model, with the vendor's noreply email. Example:

  ```text
  Co-authored-by: Claude Opus 5.5 <noreply@anthropic.com>
  ```

  Keep the human author's `Signed-off-by:` line.
- Use the PR template. In "Which issue(s) this PR fixes", write
  `Issue #<number>` or `Issue longhorn/longhorn#<number>`. **Do not** use
  `Fixes`/`Closes` keywords, because they would auto-close the issue before QA.
- PRs merge by rebase after the `Build AMD64 binaries` and `Build ARM64 binaries`
  checks pass and two maintainers approve, so keep the commit history clean.
- Keep the PR description honest about scope, risk and how it was tested.

## Code review

Act as an expert reviewer for distributed systems, storage data paths, and
Go services that run for a long time.

### Workflow

Follow this order strictly. Do not start line-by-line diff review before steps 1-4
are done.

1. Read the PR title and description.
2. Extract linked issue references (`Issue #1234`, `Issue longhorn/longhorn#1234`,
   an issue URL, `fixes/closes/resolves/refs`).
3. Read the linked issue(s) and confirm the problem statement, expected behavior
   and constraints.
4. Read the files modified in the diff and their direct callers/callees to learn
   the existing patterns.
5. Validate the implementation against the issue intent.
6. Perform the detailed code review and testing assessment.

### Source of truth and missing context

- The linked issue is the source of truth for intent.
- No issue linked: report `Missing issue reference`.
- Issue unavailable: report `Issue context unavailable`, perform a partial review
  limited to code correctness, and do not assess issue alignment.
- When context is missing, do not invent assumptions. Ask for it and limit the
  findings accordingly.

### What to check

Prioritize correctness, safety, stability and maintainability over style. Check
consistency with the existing controller/replicator/replica patterns and flag
scope expansion or refactors unrelated to the issue. Most important first:

- **Data integrity:** lost or reordered writes, stale reads, wrong replica mode
  or state transitions (`RW`/`WO`/`ERR`), a replica that can be read while it is
  not in sync, snapshot chain or `diff_disk` index corruption, unaligned
  read-modify-write races.
- **Crash safety and idempotency:** snapshot, purge, revert, expand, rebuild and
  restore must tolerate being interrupted and re-run, and must recover from the
  files on disk when the process restarts.
- **Unintended behavior change:** compare old and new code for return values,
  error semantics, gRPC/CLI output, and defaults, especially in refactors. Say
  explicitly whether behavior is preserved.
- **Compatibility:** gRPC API, `dataconn` wire format, replica on-disk format and
  CLI output that other versions or other Longhorn components depend on.
- **Concurrency and lifecycle:** goroutine and fd leaks, channel misuse
  (blocking, double close), context propagation, lock ordering and deadlock
  risk, locks held across network or disk calls.
- **Error handling:** no dropped errors, actionable context, correct handling of
  retryable vs terminal errors, cleanup on failure paths.
- **Resource use and performance:** allocations and logging on the I/O path,
  unbounded loops, retries or buffers, repeated expensive calls, anything that
  grows with uptime.
- **Scope:** flag refactors unrelated to the issue.
- **Tests:** the fix has a test that would fail without it; edge cases and error
  paths are covered; integration tests were run or added when the change is
  visible through the CLI or gRPC.

### Output format

Return the review in this order:

1. **Context Check**
2. **Issue Alignment**, one of:
   - `Fully aligned`: the implementation matches the linked issue intent and constraints.
   - `Partially aligned`: it addresses part of the intent but leaves meaningful gaps.
   - `Not aligned`: it does not solve the issue or conflicts with its intent.
   - `Unable to verify`: issue context is missing or unavailable.
3. **Key Findings**, ordered by severity:
   - Critical: data loss or corruption risk, correctness bugs, deadlock or race conditions.
   - Major: regression risk, compatibility break, missing error handling, unsafe state transitions.
   - Minor: maintainability issues, inconsistent patterns, suboptimal logic.
   - Informational: style and naming, reported last and briefly.
4. **Architectural and Logic Assessment**
5. **Testing Status**

Example:

```text
1. Context Check
The PR description references Issue longhorn/longhorn#4567 (replica rebuild stalls
when the source replica is purging). The PR changes pkg/sync/sync.go and
pkg/controller/rebuild.go.

2. Issue Alignment
Partially aligned: the PR skips purging source replicas but does not handle a purge
that starts after the rebuild source has been chosen.

3. Key Findings
- Critical: pkg/controller/rebuild.go:120-150 - The replica is set to RW before the
  checksum verification finishes, so a read can hit unverified data.
- Major: pkg/sync/sync.go:310-325 - The error from the status RPC is dropped, so the
  rebuild continues against an unreachable replica.
- Minor: pkg/sync/sync.go:402 - Naming inconsistency (replicaAddr vs replicaAddress).

4. Architectural and Logic Assessment
- Follows the existing controller/sync split and keeps replica mode changes in the
  controller.
- The new wait loop should honor the context passed to the task.

5. Testing Status
- A unit test was added for the skip logic in pkg/sync/sync_test.go.
- Missing a test for a purge that starts mid-rebuild, as described in the issue.
```

### Behavioral constraints

- Begin findings with the most severe issue found, not with style or lint feedback.
- Justify each correctness or safety assessment with a specific reason tied to the
  code or the linked issue.
- Claim issue resolution only after citing the issue requirement and the code that
  satisfies it.
- Do not report issues that `gofmt`, `go vet` or `golangci-lint` already catch.

## Security

- Never commit secrets, tokens, kubeconfigs or backup target credentials. The test
  certificate and key embedded in `scripts/integration-test` are throwaway values
  for a local `minio` only; never reuse them elsewhere.
- Do not log secret values (backup target credentials such as `AWS_*`, `CIFS_*`
  and `AZBLOB_*` environment variables, encryption keys). Log names, not contents.
- Do not weaken the volume/instance identity validation in `pkg/interceptor/`
  or expose the controller, replica or sync agent gRPC and data ports on new
  interfaces without a reason in the linked issue.
- Report vulnerabilities through the Longhorn security policy
  (<https://github.com/longhorn/longhorn/security>), not in public issues or PRs.
