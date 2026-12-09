# Kind harness migration

The shell/Python harness has been replaced by native Dockyard provisioning and Go
qualification. [COVERAGE.md](COVERAGE.md) records behavior-by-behavior validation,
source revisions and limitations. [README.md](README.md) documents the runner.
The legacy directory now contains a redirect; its entrypoints and duplicate assets
have been retired, preserving pre-existing untracked user files.

## Implementation boundaries

- **Dockyard** owns reusable cluster lifecycle, installers, manifest application,
  certificate helpers, registry wiring, port forwarding, statistical tests and
  multi-cluster test orchestration. The unreleased `dockyard-test` runner owns
  partitioning, concurrent workers, deadlines, diagnostics and fallback cleanup.
- **This suite** owns product source builds, tenant setup, MaaS auth, fixture
  manifests, provider recorder and the qualification scenarios. Its execution
  has no dependency on the legacy directory.
  [dockyard.json](dockyard.json) supplies the runner with duration estimates and
  product-specific image/registry isolation. The parallel target currently uses
  the local Dockyard checkout via `go.work`; the serial suite still supports v0.1.1.
- **Product controllers and ExtProc** remain the systems under test. Harness
  assertions follow the current supported product contract, including the MaaS
  Anthropic migration behavior described in the README.

## Legacy suite mapping

| Legacy entrypoint | Replacement |
| --- | --- |
| `run.sh` | `MaaSPlatform`, Dockyard setup/finish and source/image contracts |
| `e2e.sh`, `e2e-extproc.sh` | Go tests for routing, auth, overlays, credentials, CA, isolation and streaming |
| `e2e-static-provider-weights.py` | Two/three-provider weights, exact wire revisions, withdrawal matrix and healthy sibling |
| `e2e-equal-provider-selection.py` | Equal distributions, session affinity, provider transitions and drain |
| `e2e-api-translation.py` | Provider/shared translation matrices, limits, stream lifecycle and explicit live-provider probes |
| `e2e-ipp-translation-migration.py` | IPP cutover/rollback, exact legacy fingerprints, compatibility gates, retry and restart |
| Shell/Python helper tests | Cluster-free Go contracts and runtime assessments |
| `demo.sh`, suite dispatch | Documented Go selectors and `make test-kind-env` |

Go test events replace the legacy evidence JSON format. Native checks use
structured Kubernetes resources, correlated provider receipts, gateway traces,
metrics and running-image identities. Source fingerprints replace raw source diff
artifacts. All qualification processes must run serially within their cluster.

## Qualification and retirement

1. Run cluster-free tests with the race detector, compile the e2e suite and vet it.
2. Provision fresh isolated clusters and run deterministic scenarios serially
   within each cluster.
3. Investigate failures without discarding failed requests or relaxing contracts
   solely to obtain a green run. Distinguish harness bugs from product failures.
4. Qualify corrected families with focused reruns, including cleanup, and record
   the results without presenting earlier failed full runs as green.
5. Remove legacy entrypoints and duplicate fixtures, preserve user files, and
   verify the native contracts and e2e binary without the legacy sources.

After the cumulative focused qualification, one uninterrupted full serial run
passed on 2026-11-27: all 28 deterministic tests passed, the paid-provider probe
was skipped, and fixture cleanup plus cluster teardown succeeded. The run took
2 hours 7 minutes with the source revisions recorded in the coverage ledger.
The parallel runner's contracts pass, but live parallel application qualification
remains blocked by the host inotify limit; the ledger records the failed attempts.

Paid provider probes require explicit opt-in and credentials. Published-image,
local AI and source-built Katan modes retain validation contracts, but their live
execution depends on the selected source/artifact inputs and is reported separately
from deterministic source-mode qualification.
