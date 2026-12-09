# Kind qualification with Dockyard

This suite provisions the MaaS/AI Gateway platform with Dockyard and qualifies it
with Go tests. It owns its manifests, recorder source and migration fingerprints;
execution does not invoke the shell/Python harness or read its assets.
[Coverage and validation status](COVERAGE.md) maps the legacy contracts to tests.

## Run the complete suite

Set the source checkout paths, then run from this repository:

```sh
export MAAS_CONTROLLER_REPO=/absolute/path/to/models-as-a-service
export KSERVE_REPO=/absolute/path/to/kserve
export PRAXIS_EXTPROC_REPO=/absolute/path/to/praxis-extproc
make test-kind-env KIND_ENV_FLAGS='--cluster-name=aigc-qualification'
```

Docker, Kind, Go and network access to image/chart registries are required. Docker
builds supply the product build toolchains. Provisioning builds the controllers,
MaaS API, ExtProc and recorder, creates a run registry, installs the platform and
waits for subscriptions to become active. All scenarios run serially. Cold image
builds and projected ConfigMap updates make a full run substantially slower than
unit tests; the Make target allows 180 minutes. Provider cleanup waits for the
controller's 310-second drain before removing backends and credentials. Kind uses
a five-second Kuadrant authentication timeout for concurrent cold-cache traffic;
authentication remains fail-closed and every failed sample fails qualification.

Native provisioning is the default. `--native-provision` is accepted only for
compatibility with earlier migration commands. `--keep-cluster` retains the
created cluster and registry for diagnosis. Otherwise both are removed when the
suite finishes. A run using `--create-cluster=false` never destroys that cluster.
Do not run concurrent suites against the same cluster.

For machine-readable results, use:

```sh
go test -json -tags=e2e -count=1 -timeout=180m ./test/kind-env-go \
  -args --cluster-name=aigc-qualification > qualification.jsonl
```

Go test events replace the legacy assertion JSON layout. Source commits and
content fingerprints, immutable image checks, assessments and cleanup errors are
reported without capturing raw credentials, authorization policies or source diffs.

## Run across independent clusters

Dockyard owns the orchestration; [dockyard.json](dockyard.json) supplies this
suite's package, duration estimates, image isolation and owned registry names.
This uses the unreleased Dockyard runner from the local checkout selected by
the root `go.work`; Dockyard v0.1.1 does not include it. Keep workspace mode enabled
for this target until a Dockyard release containing the runner is pinned.
With the same source-checkout environment variables, use:

```sh
make test-kind-env-parallel KIND_ENV_WORKERS=3
```

The runner compiles the suite once, discovers every top-level cluster test, and
partitions them into roughly balanced groups using observed duration estimates.
New tests are included automatically. Each group provisions its own cluster,
registry, kubeconfig and local image tags; tests inside a group remain serial.
Sharing one cluster with `t.Parallel` is unsafe because scenarios mutate the same
tenant models, credentials, gateway configuration and controller replicas.

Three clusters trade additional CPU and memory for shorter wall time. Image
builds run per cluster with isolated tags and can reuse Docker's build cache.
All groups finish even if one fails, and any test or cleanup failure makes the
overall command fail. Normal teardown runs in the suite; the runner also cleans
its owned clusters and registries after cancellation, setup failure or timeout.
Per-cluster logs and a combined `summary.json` are written under
`evidence/dockyard/<run>/`. The timeout includes each group's provisioning.

Preview the partition without provisioning anything:

```sh
make test-kind-env-parallel KIND_ENV_PARALLEL_FLAGS='-dry-run'
```

This target runs the complete deterministic cluster suite by default. For a
focused parallel run, pass a top-level test regex through
`KIND_ENV_PARALLEL_FLAGS='-run=TestPlatform'`.
It does not accept `KIND_ENV_RUN` or `KIND_ENV_FLAGS`, and paid probes remain
skipped. Use the serial target for cluster reuse or paid-provider opt-in. Source paths and
build modes are inherited; local image tags and the MaaS runtime registry override
are replaced with per-cluster values. Run cluster-free checks separately with
`make test-kind-env-contracts`.

## Reuse a provisioned cluster

```sh
kind export kubeconfig --name aigc-qualification --kubeconfig /tmp/aigc.kubeconfig
make test-kind-env KIND_ENV_RUN='^TestIPPTranslationMigration' \
  KIND_ENV_FLAGS='--kubeconfig=/tmp/aigc.kubeconfig --create-cluster=false --install-deps=false --keep-cluster'
```

Omit `KIND_ENV_RUN` to run everything. Provisioning is still executed when using
`go test -run '^$'` unless `--install-deps=false` is supplied. To compile without
running setup:

```sh
make test-kind-env-contracts
go test -c -tags=e2e -o /tmp/kind-env.test ./test/kind-env-go
```

If invoking the compiled binary directly, run it from this directory so its
fixture and source paths resolve correctly.

## Focused qualification and demos

Use `KIND_ENV_RUN` with these Go test selectors on the retained cluster:

| Scenario | Selector |
| --- | --- |
| Topology, routing, auth, streaming | `TestPlatformContracts\|TestExtProcRouting\|TestExtProcStreaming` |
| Weights, selection, affinity, removal | `Test.*Weights\|TestAdministrativeSwitch\|TestEqualSelectionAndAffinity\|TestProviderSetTransition\|TestProviderRemovalDrain` |
| All-zero withdrawal and healthy siblings | `Test.*Withdrawal` |
| Translation, wire formats, limits, streams | `TestProviderTranslationMatrix\|TestSharedAPITranslation\|TestTranslationStreamLifecycle` |
| IPP cutover and rollback | `TestIPPCutoverRollback` |
| IPP translation fingerprints, gates and restart | `TestIPPTranslationMigration` |

For an interactive demo, retain the cluster, run the selected test with `-v`, and
inspect the explicitly exported kubeconfig. Tests restore their fixture baseline
and revoke minted MaaS keys during cleanup. Failed cleanup fails the test.

## Build options

| Environment variable | Meaning |
| --- | --- |
| `AI_CONTROLLER_IMAGE`, `MAAS_CONTROLLER_IMAGE`, `MAAS_API_IMAGE`, `PROVIDER_RECORDER_IMAGE` | Local build tags |
| `EXTPROC_IMAGE` | Local source-build tag, or immutable published reference |
| `EXTPROC_IMAGE_MODE=source` | Default: build the selected ExtProc checkout |
| `EXTPROC_IMAGE_MODE=published` | Pull and verify an immutable `@sha256:` reference |
| `EXPECTED_EXTPROC_SOURCE_SHA` | Require checkout HEAD to match this full commit; required in published mode (`EXPECTED_EXTPROC_MAIN_SHA` is an alias) |
| `EXPECTED_EXTPROC_PLATFORM` | Published artifact platform, default `linux/amd64`; also accepts `linux/arm64` |
| `PRAXIS_AI_REPO` | Optional local AI source override; copied to a temporary build context, requiring host Cargo and an offline dependency cache |
| `BUILD_KATAN=true`, `LLM_KATAN_REPO` | Build Katan from source |
| `KATAN_IMAGE` | Published pull reference, or source-build tag with `BUILD_KATAN=true` |
| `KATAN_KIND_IMAGE` | Plain local transport tag loaded into Kind |
| `MAAS_API_TRANSLATION_SCHEMA_REPO`, `MAAS_API_TRANSLATION_SCHEMA_REV` | Optional legacy CRD schema overlay; rejects changes beyond `spec.apiTranslation` |
| `MAAS_API_TRANSLATION_SCHEMA_FILE` | Explicit file alternative to the schema repository |

Published ExtProc mode requires a clean provenance checkout and matching OCI
source/revision, `git.commit`, platform and repository digest. The platform tests
compare running container content IDs with local images. Local AI overrides cannot
be combined with published mode. Alternate build modes have input-contract tests;
see the coverage ledger for which modes have also been exercised live.

## Optional paid providers

The default suite uses local deterministic recorders. Paid probes are skipped
unless explicitly selected with `--live-provider=openai`, `anthropic`, `bedrock`,
`openai-anthropic` or `all`.

For each selected provider, set `LIVE_<PROVIDER>_KEY_FILE` to a file containing
exactly one API key and `LIVE_<PROVIDER>_MODEL` to the desired model identifier.
Bedrock additionally requires `BEDROCK_MANTLE_REGION`. For example:

```sh
export LIVE_OPENAI_KEY_FILE=/absolute/path/to/openai-key
export LIVE_OPENAI_MODEL=your-model-id
make test-kind-env KIND_ENV_RUN='^TestLiveProviderTranslation$' \
  KIND_ENV_FLAGS='--kubeconfig=/tmp/aigc.kubeconfig --create-cluster=false --install-deps=false --keep-cluster --live-provider=openai'
```

These probes send JSON and SSE requests through the authenticated gateway, verify
model/response contracts and restore routing before removing the credential.
Explicitly selected providers with missing configuration fail; they do not silently
skip. Credentials are never auto-discovered from home directories or printed.

## Current IPP migration contract

The current MaaS controller preserves omitted request-translation intent as
`enabled=true` for both recognized legacy IPP configurations. Supported Anthropic
bindings migrate; unsupported Azure bindings block with a compatibility warning.
An explicit retry succeeds after restoring compatible bindings. Explicit
`enabled=false` permits cleanup while retaining its warning. The restart test
waits for a completed reconciliation in the new MaaS pod before issuing the retry.
These expectations supersede the older Python script's Anthropic-block behavior.

Tests embed the exact [IPP fingerprints](testdata/ipp-migration/), snapshot the
original intent, annotations, ConfigMaps, provider refs and replica count, and use
independent cleanup deadlines. The [coverage ledger](COVERAGE.md) distinguishes
implemented checks from live validation and identifies unexercised optional build
modes. The legacy shell/Python entrypoints have been retired.
