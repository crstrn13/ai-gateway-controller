# Kind qualification has moved

Use the [native Dockyard harness](../kind-env-go/README.md). It owns provisioning,
fixtures, the provider recorder and all qualification test families. The former
shell/Python entrypoints and duplicate assets have been retired.

Run `make test-kind-env` from the repository root after configuring the source
checkout paths documented in the new README. Use `make test-kind-env-contracts`
for the cluster-free checks.

The [coverage ledger](../kind-env-go/COVERAGE.md) maps the legacy scenarios to Go
tests and records validation results and current product contract changes.
