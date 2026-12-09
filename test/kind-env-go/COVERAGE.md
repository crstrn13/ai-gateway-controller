# Legacy qualification coverage

This ledger maps behavior, not file names or line counts. Status reflects observed
live results, including focused reruns after harness fixes. The validation record
below distinguishes cumulative qualification from a single monolithic run.

| Legacy suite / contract | Go coverage | Status |
| --- | --- | --- |
| Core ExtProc topology, namespace split, filter order, exact image content | `TestPlatformContracts` | Live passed, including all three MaaS API images, Always pulls, shared Service target and five Katan deployments |
| Auth 401, authorized provider, spoofed selection, unknown model | `TestExtProcRouting` | Live passed |
| Overlay digest publication/mount/accept/serve, hot reload, no-op | `TestOverlayConvergence` | Live passed |
| Last-known-good rejection/recovery | `TestLastKnownGood` | Live passed: invalid mounted content, fresh rejection, prior snapshot serving and valid-content recovery |
| Credential override delete/recreate/remove | `TestModelCredentialOverride` | Live passed |
| Duplicate active provider rejection/recovery | `TestDuplicateProviderBinding` | Live passed |
| CA Secret failure/redaction, SDS trust, system-root rejection, file-CA recovery | `TestProviderCATrust` | Live passed |
| Pre-auth outage fails closed, no provider ingress, recovery | `TestPreAuthTrustBoundary` | Live passed |
| Sink fails closed, Secret API denied | `TestExtProcIsolation` | Live passed |
| SSE timing | `TestExtProcStreaming` | Live passed |
| API-key revocation | `TestMaaSKeyRevocation` | Live passed |
| Credential fixture manifests, runtime args, direct HTTP probes | `boundary`, `TestProviderCredentialEnforcement` | Transition and both tenants live passed |
| Translation recorder exact image and direct missing/wrong provider credential controls | `TestProviderTranslationMatrix`, fixture image checks | Live passed for all three wire formats |
| Namespace predicate regressions and live boundary | `boundary`, `TestNamespaceBoundaryLive` | Live passed; list failures now fatal |
| 50:50, 95:5, 2:1 distributions | `TestStaticProviderWeights` | Live passed; every request counted and serving wire weights matched |
| 50:25:25 and 2:1:1, distinct revisions, configured wire weights | `TestThreeProviderWeights`, `contract.WeightsMatch` | Live passed, including unready-provider exclusion and cleanup |
| Administrative 100:0 / 0:100 | `TestAdministrativeSwitch` | Live passed with 50/50 requests reaching each active provider and zero reaching the disabled one |
| Ready/unready/missing provider all-zero withdrawal and recovery | `TestWithdrawalMatrix`, `TestAllZeroWithdrawal` | Live passed, including no-ingress receipts, recovery and fixture cleanup |
| Healthy sibling survives primary withdrawal; restore before sibling deletion | `TestWithdrawalMatrix` | Live passed: primary 404, sibling 200, primary recovery and full fixture cleanup |
| One/two/one provider sets | `TestProviderSetTransition` | Live passed; every request counted |
| Two independent samples and session affinity | `TestEqualSelectionAndAffinity` | Live passed, including correlated gateway traces and cleanup |
| Staged provider removal and credential/route drain | `TestProviderRemovalDrain` | Live passed, including cleanup |
| Shared route translation disabled/enabled; JSON and SSE; unrelated OpenAI stream | `TestSharedAPITranslation` | Live passed after waiting for terminating old replicas |
| Inherited MaaS route auth, current Ready/Available AuthConfigs, no bypass policy | `waitInheritedRouteAuth`, `contract.AuthConfigReady` | Live passed in shared and provider translation scenarios |
| Provider-aware OpenAI/Anthropic/Bedrock profiles, mixed and opposite selections | `TestProviderTranslationMatrix` | Live passed, including cleanup |
| Request defaults, explicit token limits and precedence, legacy option drops, images, tools, usage | `TestProviderTranslationMatrix` | Live passed |
| Split JSON, trailers, invalid JSON, response size limit, provider errors | `TestProviderTranslationMatrix` | Live passed |
| 1.5 MiB and exact 10 MiB -1 / at / +1 request sizes; same-pod rejection evidence | `TestProviderTranslationMatrix`, `contract` | Live passed; +1 rejection attributed to pre-auth |
| OpenAI large response integrity and permission-off control | `TestProviderTranslationMatrix` | Live passed |
| Progressive streams, inflight profile retention across reload, cancellation isolation | `TestTranslationStreamLifecycle` | Live passed for Anthropic, Bedrock and cancellation, including cleanup |
| IPP cutover/rollback | `TestIPPCutoverRollback` | Live passed |
| IPP legacy fingerprints, compatibility gates, persistent intent, retry, warnings, restart | `TestIPPTranslationMigration`, `TestIPPTranslationMigrationRestart`, `migration` | Live passed |
| Recorder correctness | `provider-recorder` (original Go tests moved with source) | Race tests passed |
| Optional paid live provider probes | `TestLiveProviderTranslation`, explicit credential files and model/region inputs | Implemented; deliberately not run without paid-provider opt-in |
| Source/build provenance and published-image modes | `build.go`, source fingerprints, image/schema contracts and runtime image checks | Native source provisioning passed; alternate build modes not live exercised |
| Demo commands and suite dispatch | Native `go test -run` selectors, README and Make targets | Implemented |

## Deliberate contract updates

- Current MaaS supports the Anthropic handoff and persists request-translation
  intent for both recognized IPP baselines. Azure covers the unsupported gate.
- Current ExtProc authenticates metrics. Rejection checks use a short-lived
  service-account token authorized only for GET `/metrics`. A temporary
  `system:auth-delegator` binding lets the tenant-local metrics server validate
  that token and its authorization; cleanup removes both bindings and the reader.
- Current shared post-auth configuration strips caller Authorization and API-key
  headers before forwarding, including when translation is disabled. The Go
  checks enforce this policy instead of the older script's header passthrough.
- Current pre-auth ExtProc also enforces a 10 MiB body bound. Boundary checks
  bracket both processors' counters and container identities and report which
  stage rejected the request. A pre-auth rejection proves the end-to-end limit;
  it does not prove the downstream selected-provider guard ran. The downstream
  server and translator limits are checked separately in the mounted config.
- Concurrent cold-cache authorization exceeded Kuadrant's 200 ms default in
  Kind. Native provisioning sets `AUTH_SERVICE_TIMEOUT=5s`, retaining fail-closed
  behavior. Failed samples are counted and never retried or discarded.
- Fixture teardown waits for the controller's 310-second drain before deleting
  credentials and provider backends. Cleanup failures fail the test.
- Recovery waits for active Envoy routes and selected provider clusters, as well
  as current controller generations and published/mounted/accepted/serving overlay
  agreement. Partial-provider tests allow an accepted route to retain an unresolved
  draining backend only when that provider is absent from the serving candidates;
  every selected provider must have an active Envoy cluster.
- Current MaaS rejects inference with HTTP 403 when withdrawal leaves a
  subscription with no healthy models. These cases require the subscription to
  be `Failed`, the specific authorization error, no route/candidate and zero
  provider receipts. With a healthy sibling, the withdrawn model must return
  HTTP 404 or the specific HTTP 403 for an independently observed `Degraded`
  subscription whose withdrawn model's rate-limit policy lost its target.
  The sibling must continue serving successful, correlated provider traffic.
- Shell-source text matching tests and subprocess-wrapper tests must be replaced
  by native configuration/lifecycle contracts, not by assertions about Go source
  spelling. Cleanup errors must fail the enclosing Go test.
- Go test output (`-json`) replaces the legacy assertion JSON layout. No raw
  Authorization headers, credential values, policy expressions or provider
  response dumps are required in qualification artifacts.

## Retirement checks

The legacy entrypoints and duplicate fixtures were removed. Cluster-free race
tests, e2e compilation against released Dockyard, external-model static checks and
`git diff --check` pass with those files absent. The pre-existing untracked recorder
binary was preserved and its checksum verified. The old README redirects to the
native runner.

## Qualification inputs (2026-11-27)

| Component | Source revision |
| --- | --- |
| AI Gateway Controller | `73e82ac6af26dff3b54b8e4a0d0917712b1a159a`, with this harness worktree |
| MaaS | `68b70af1ac0da732a098170eaf7f44f56d6dd529` |
| KServe CRDs | `77ef35c12c26dd9ba69efc81b00446420bd84014` |
| ExtProc | `507c177200e909088efe87b05cabf80409ad920e` |
| Dockyard | Released Go module `v0.1.1` (`GOWORK=off`) |

Cluster-free checks:

```sh
GOWORK=off go test -race ./test/kind-env-go/...
GOWORK=off go vet -tags=e2e ./test/kind-env-go/...
GOWORK=off go test -c -tags=e2e -o /tmp/aigc-routes-final.test ./test/kind-env-go
GOWORK=off go test -c -tags=e2e -o /tmp/aigc-retired.test ./test/kind-env-go
bash test/external-model/test-static.sh
git diff --check
```

Live runs used separate, natively provisioned Kind clusters and ran scenarios
serially inside each cluster. Initial qualification runs exposed harness
convergence and cleanup bugs; focused reruns validated the corrected families.
Those earlier failed monolithic attempts remain failures.

### Complete serial green run

On 2026-11-27, one uninterrupted full run on `aigc-complete-green` passed:
**28 deterministic top-level tests passed, zero failed, and one optional
paid-provider test was skipped**. The process exited zero after fixture cleanup
and cluster teardown. The owned cluster, registry container and registry network
were confirmed absent afterward. Total elapsed time was **7649.188 seconds
(2 hours 7 minutes 29 seconds)**, from 12:53:20 to 15:00:49 Europe/Madrid.

With the source checkout environment variables documented in the README:

```sh
GOWORK=off go test -json -tags=e2e -count=1 -timeout=180m ./test/kind-env-go \
  -args --cluster-name=aigc-complete-green > /tmp/aigc-complete-green.jsonl 2>&1
```

This used the source revisions in the table above, released Dockyard v0.1.1,
and controller worktree fingerprint
`d19fa53600fff347c2bcbd972b1551ca3103d2daf343b4ef5c7ce3f0f5764d37`.
All 42 cluster-free checks also passed with the race detector; e2e vet passed.
The withdrawal matrix, including the healthy-sibling scenario and all cleanup,
took 1878.57 seconds. Its measured duration informs the parallel scheduling config.
No assertion changes or retries were needed during this complete run.

Paid-provider probes and alternate build modes were not exercised live. The
later ExtProc checkout used by the parallel attempts below is not covered by
this successful serial run.

## Multi-cluster orchestration validation

The parallel target delegates to the unreleased runner in the local Dockyard
checkout; [dockyard.json](dockyard.json) is this suite's only orchestration config.
Dockyard's race-enabled package tests and vet pass, including test discovery,
exactly-once partitioning, independent worker environments, concurrent execution,
failure aggregation and cleanup after failure, timeout and cancellation. Full
and focused dry-run plans select the expected tests. The released-module
cluster-free checks and e2e vet also continue to pass.

The first two-cluster application smoke failed during cert-manager provisioning.
A second attempt through the extracted Dockyard runner exposed kube-proxy's
`fsnotify watcher init: too many open files`: the host's
`fs.inotify.max_user_instances=256` was exhausted with the other clusters running.
That attempt was cancelled, and both owned clusters were removed successfully.
Neither attempt reached its test assertions; this is not a successful parallel
qualification. No host setting was changed. These smoke attempts used the newer
ExtProc checkout `de7e3f300cf5585d865116078866e5ef71ff2d30`, unlike the serial
qualification inputs above.
