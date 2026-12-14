import ast
import http.client
import io
import json
import pathlib
import sys
import unittest
import urllib.parse
from types import SimpleNamespace

from api_translation_contract import (
    strict_sse_events,
    authorino_expression_fingerprints,
    authorino_authconfig_readiness,
    authorino_event_context,
    authorino_logged_header_facts,
    authorino_scopes_for_path,
    classify_body_rejection,
    chat_request_json_with_exact_size,
    chat_request_with_exact_json_size,
    compact_translation_diagnostic_id,
    extproc_translation_limits,
    extproc_counter_delta,
    is_owned_translation_diagnostic_authpolicy,
    prometheus_counter_total,
    prometheus_counter_total_or_zero,
    route_authconfigs_ready,
)


def harness_functions(names, namespace):
    source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
    functions = [node for node in ast.parse(source.read_text()).body
                 if isinstance(node, ast.FunctionDef) and node.name in names]
    exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), namespace)
    return namespace


class TranslationRuntimeContractTest(unittest.TestCase):
    def test_malformed_cancellation_payloads_still_run_backend_checks_and_recovery(self):
        for protocol, payload in (
            ("openai", {"choices": None}),
            ("openai", {"choices": {"delta": {}}}),
            ("openai", {"choices": [None]}),
            ("openai", {"choices": [{"delta": None}]}),
            ("openai", {"choices": [{"delta": {"content": ["partial reply"]}}]}),
            ("anthropic", {"type": "content_block_delta", "delta": None}),
            ("anthropic", {"type": "content_block_delta", "delta": {"text": ["partial reply"]}}),
        ):
            with self.subTest(protocol=protocol, payload=payload):
                raw = StrictStreamingContractTest.wire([payload], anthropic=protocol == "anthropic")
                closed, controls, backend_checks, records = [], [], [], []
                response = SimpleNamespace(status=200, readline=io.BytesIO(raw).readline,
                                           close=lambda: closed.append("response"))
                connection = SimpleNamespace(request=lambda *args, **kwargs: None,
                                             getresponse=lambda: response,
                                             close=lambda: closed.append("connection"))
                receipts = [{"diagnostic_id": f"shared-stream-{mode}{suffix}",
                             "path": "/v1/chat/completions", "model": "demo"}
                            for mode in ("error", "truncate", "cancel") for suffix in ("", "-control")]
                def curl_request(name, *args, **kwargs):
                    controls.append(name)
                    body = ({"type": "message", "content": [{"type": "text", "text": "translated reply"}]}
                            if protocol == "anthropic" else {"choices": [{"message": {"content": "translated reply"}}]})
                    return 0, "200", json.dumps({"model": "demo", **body})
                namespace = harness_functions(
                    {"cancel_stream_request", "qualify_stream_failures", "openai_message_content"}, {
                        "http": SimpleNamespace(client=SimpleNamespace(HTTPConnection=lambda *args, **kwargs: connection,
                                                                       HTTPException=http.client.HTTPException)),
                        "urllib": urllib,
                        "json": json, "KEY_VALUE": "synthetic-key", "GATEWAY_AUTHORITY": None,
                        "GATEWAY_PORT": None, "EVIDENCE": pathlib.Path("/unused"), "ROUTE_TRACE_PREFIX": "",
                        "observations": lambda **kwargs: receipts, "provider_aware_observations": None,
                        "compact_translation_diagnostic_id": lambda prefix, name: name,
                        "progressive_stream_request": lambda *args, **kwargs: (0, "200", b"", 0, 0, "text/event-stream"),
                        "strict_sse_events": strict_sse_events, "assert_failed_stream": lambda *args, **kwargs: {},
                        "wait_stream_terminated": lambda name, *args, **kwargs: backend_checks.append(name),
                        "curl_request": curl_request, "save_json": lambda *args: None,
                        "redact_text": lambda text: text,
                        "record": lambda name, passed, details, **kwargs: records.append((name, passed)),
                    })
                namespace["qualify_stream_failures"]("http://localhost:1234", protocol=protocol,
                                                     provider=False, auth_file=None, label="shared")
                self.assertIn(("shared-stream-cancel-client-contract", False), records)
                self.assertIn(("shared-stream-cancel-control-recovers", True), records)
                self.assertEqual(len(controls), 3)
                self.assertEqual(len(backend_checks), 3)
                self.assertEqual(closed, ["response", "connection"])

    def test_strict_stream_failures_are_recorded_and_respect_keep_going(self):
        for keep_going in (False, True):
            result = {"assertions": [], "keep_going": keep_going}
            namespace = harness_functions({"record", "record_stream_contract"}, {
                "RESULT": result, "RESULTS": None, "save_json": lambda *args: None,
                "redact_text": lambda text: text, "print": lambda *args: None,
            })
            def invalid_stream(*args, **kwargs):
                raise AssertionError("missing terminal")
            if keep_going:
                namespace["record_stream_contract"]("strict", invalid_stream, b"", model="demo")
            else:
                with self.assertRaises(RuntimeError):
                    namespace["record_stream_contract"]("strict", invalid_stream, b"", model="demo")
            self.assertEqual(result["assertions"][0]["result"], "FAIL")
            self.assertIn("missing terminal", result["assertions"][0]["details"]["error"])

    def test_rejected_request_receipts_are_detected_without_diagnostic_headers(self):
        for contacted in (False, True):
            receipts, records, markers = [], [], []
            def curl_request(name, url, body, **kwargs):
                diagnostic_id = kwargs["extra_headers"][0].split(": ")[1]
                if "-invalid-" in name:
                    marker = body["messages"][0]["content"]
                    markers.append(marker)
                    if contacted:
                        receipts.append({"message_text": [marker]})
                    return 0, "400", '{"error":{"message":"unsupported"}}'
                receipts.append({"diagnostic_id": diagnostic_id, "path": "/v1/messages"})
                return 0, "200", '{"choices":[{"message":{"content":"anthropic translated reply"}}]}'
            namespace = harness_functions({"qualify_unsupported_translation_inputs"}, {
                "json": json, "ROUTE_TRACE_PREFIX": "run",
                "compact_translation_diagnostic_id": compact_translation_diagnostic_id,
                "curl_request": curl_request, "provider_aware_observations": lambda **kwargs: receipts,
                "record": lambda name, passed, details: records.append((name, passed)),
            })
            namespace["qualify_unsupported_translation_inputs"](None, "http://unused")
            self.assertEqual(len(set(markers)), 2)
            self.assertEqual([passed for name, passed in records if "rejected_before" in name],
                             [not contacted, not contacted])
            self.assertTrue(all(passed for name, passed in records if "valid_control" in name))

    def test_externalmodel_snapshot_waits_for_replaced_deployment(self):
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                        and node.name == "externalmodel_runtime_snapshot")
        calls = []
        def kubectl(*args, **kwargs):
            calls.append(args)
            if "deployment" in args:
                self.assertIn("--ignore-not-found", args)
                return SimpleNamespace(stdout="", returncode=0)
            self.assertNotIn("pods", args)
            return SimpleNamespace(stdout=json.dumps({"data": {}, "items": []}), returncode=0)
        namespace = {"kubectl": kubectl, "json": json, "NAMESPACE": "models-as-a-service",
                     "EVIDENCE": pathlib.Path("/unused"), "save_json": lambda *args: None}
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), namespace)
        snapshot = namespace["externalmodel_runtime_snapshot"]("replacement")
        self.assertEqual(snapshot["pods"], [])
        self.assertEqual(snapshot["deployment_generation"], 0)
        self.assertEqual(snapshot["deployment_observed_generation"], 0)
        self.assertEqual(snapshot["deployment_replicas"], 0)

    def test_keep_going_retains_recorded_failure(self):
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                        and node.name == "record")
        for keep_going in (False, True):
            with self.subTest(keep_going=keep_going):
                result = {"assertions": [], "keep_going": keep_going}
                namespace = {"RESULT": result, "RESULTS": None, "save_json": lambda *args: None,
                             "print": lambda *args: None}
                exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), namespace)
                if keep_going:
                    namespace["record"]("failure", False, {})
                else:
                    with self.assertRaises(RuntimeError):
                        namespace["record"]("failure", False, {})
                self.assertEqual(result["assertions"][0]["result"], "FAIL")

    def test_stream_failure_runs_recovery_and_later_cases_after_client_failure(self):
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        tree = ast.parse(source.read_text())
        functions = [node for node in tree.body if isinstance(node, ast.FunctionDef)
                     and node.name in {"qualify_stream_failures", "openai_message_content"}]
        records, controls = [], []
        def record(name, passed, details, *, abort_on_failure=True):
            records.append((name, passed))
            if not passed and abort_on_failure:
                raise RuntimeError(name)
        def assert_failed_stream(raw, **kwargs):
            if kwargs["expect_error"]:
                raise AssertionError("missing protocol error event")
            return {}
        def curl_request(name, url, body, **kwargs):
            controls.append(name)
            if len(controls) == 1:
                return 0, "200", '{"model":"demo","choices":[]}'
            if len(controls) == 2:
                return 0, "200", '[]'
            return 0, "200", json.dumps({"model": "demo", "choices": [
                {"message": {"content": "translated reply"}}]})
        receipts = [{"diagnostic_id": f"shared-stream-{mode}{suffix}",
                     "path": "/v1/chat/completions", "model": "demo"}
                    for mode in ("error", "truncate", "cancel") for suffix in ("", "-control")]
        namespace = {"json": json, "EVIDENCE": pathlib.Path("/unused"), "ROUTE_TRACE_PREFIX": "",
                     "http": http,
                     "observations": lambda **kwargs: receipts, "provider_aware_observations": None,
                     "compact_translation_diagnostic_id": lambda prefix, name: name,
                     "progressive_stream_request": lambda *args, **kwargs: (0, "200", b"", 0, 0, "text/event-stream"),
                     "cancel_stream_request": lambda *args, **kwargs: ("200", b"data: {}\n\n"),
                     "strict_sse_events": lambda raw: [], "assert_failed_stream": assert_failed_stream,
                     "wait_stream_terminated": lambda *args, **kwargs: None,
                     "curl_request": curl_request, "save_json": lambda *args: None,
                     "redact_text": lambda text: text, "record": record}
        exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), namespace)
        namespace["qualify_stream_failures"]("http://unused", protocol="openai", provider=False,
                                             auth_file=None, label="shared")
        self.assertIn(("shared-stream-error-client-contract", False), records)
        self.assertEqual(len(controls), 3)
        self.assertIn(("shared-stream-error-control-recovers", False), records)
        self.assertIn(("shared-stream-truncate-recovery-contract", False), records)
        self.assertIn(("shared-stream-cancel-control-recovers", True), records)

    def test_pod_image_identity_accepts_only_correlated_runtime_digest(self):
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                        and node.name == "pod_runtime_identity_matches")
        namespace = {}
        exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), namespace)
        for pod_id, expected in (("containerd://sha256:config", True),
                                 ("docker.io/library/import@sha256:manifest", True),
                                 ("docker-pullable://repo/image@sha256:manifest", True),
                                 ("repo/image@sha256:other", False),
                                 ("containerd://sha256:other", False)):
            with self.subTest(pod_id=pod_id):
                identity = {"runtime_imageID": "sha256:config", "pod_imageID": pod_id,
                            "repoDigests": ["repo/image@sha256:manifest"]}
                self.assertEqual(namespace["pod_runtime_identity_matches"](identity), expected)

    def test_diagnostic_auth_policy_cleanup_matches_route_names(self):
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                        and node.name == "remove_interrupted_translation_auth_diagnostics")
        for owned, remains, expected_pass in ((True, False, True), (True, True, False), (False, True, False)):
            with self.subTest(owned=owned, remains=remains):
                policy = {"metadata": {"name": "api-translation-messages-auth", "namespace": "models-as-a-service"},
                          "spec": {"targetRef": {"group": "gateway.networking.k8s.io", "kind": "HTTPRoute",
                                                 "name": "api-translation-messages"}}}
                calls, records = [], []
                def kubectl(*args, **kwargs):
                    calls.append(args)
                    items = [policy] if len(calls) == 1 or remains else []
                    return SimpleNamespace(stdout=json.dumps({"items": items}), returncode=0)
                ticks = iter((0, 0, 100))
                namespace = {"kubectl": kubectl, "json": json, "NAMESPACE": "models-as-a-service",
                             "EVIDENCE": pathlib.Path("/unused"), "save_json": lambda *args: None,
                             "is_owned_translation_diagnostic_authpolicy": lambda *args: owned,
                             "time": SimpleNamespace(monotonic=lambda: next(ticks), sleep=lambda _: None),
                             "record": lambda name, passed, details: records.append(passed)}
                exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), namespace)
                namespace["remove_interrupted_translation_auth_diagnostics"]()
                self.assertEqual(records, [expected_pass])
                self.assertEqual(any("delete" in args for args in calls), owned)

    def test_wrapper_returns_nonzero_when_cleanup_fails(self):
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        tree = ast.parse(source.read_text())
        wrapper = next(node for node in tree.body if isinstance(node, ast.FunctionDef) and node.name == "main_wrapper")
        for initial_status, cleanup_fails, expected_exit in [
            ("PASS", False, 0), ("PARTIAL", False, 3),
            ("PASS", True, 1), ("PARTIAL", True, 1),
        ]:
            with self.subTest(initial_status=initial_status, cleanup_fails=cleanup_fails):
                failures = []
                namespace = {
                    "main": lambda: None,
                    "cleanup": lambda: failures.append("restoration failed") if cleanup_fails else None,
                    "RESULT": {"status": initial_status}, "CLEANUP_FAILURES": failures,
                    "RESULTS": SimpleNamespace(exists=lambda: False),
                    "save_json": lambda *_args: None, "sys": sys,
                }
                exec(compile(ast.Module(body=[wrapper], type_ignores=[]), str(source), "exec"), namespace)
                if expected_exit:
                    with self.assertRaises(SystemExit) as caught:
                        namespace["main_wrapper"]()
                    self.assertEqual(caught.exception.code, expected_exit)
                else:
                    namespace["main_wrapper"]()

    def test_exact_size_chat_json_builder_preserves_valid_model_identity(self):
        body = chat_request_with_exact_json_size(512)
        encoded = json.dumps(body, separators=(",", ":"), ensure_ascii=True).encode()
        self.assertEqual(len(encoded), 512)
        self.assertEqual(json.loads(encoded)["model"], "demo")

    def test_trailing_json_whitespace_offsets_only_target_model_expansion(self):
        size = 512
        body, payload = chat_request_json_with_exact_size(
            size, trailing_whitespace_bytes=13
        )
        self.assertEqual(len(payload.encode()), size)
        self.assertEqual(json.loads(payload), body)
        self.assertEqual(body["model"], "demo")
        rewritten = {**body, "model": "mock-openai-model"}
        rewritten_payload = json.dumps(rewritten, separators=(",", ":"), ensure_ascii=True)
        self.assertEqual(len(rewritten_payload.encode()), size)

    def test_exact_size_chat_json_builder_rejects_invalid_padding(self):
        with self.assertRaises(ValueError):
            chat_request_json_with_exact_size(32, trailing_whitespace_bytes=32)

    def test_compact_diagnostic_ids_fit_recorder_character_and_length_contract(self):
        diagnostic_id = compact_translation_diagnostic_id(
            "ipp-route-trace-20261029T003533-31c04cac4690-",
            "anthropic-legacy-parallel_tool_calls",
        )
        self.assertRegex(diagnostic_id, r"^[A-Za-z0-9.-]{1,80}$")
        self.assertIn("parallel-tool-calls", diagnostic_id)
        self.assertNotIn("_", diagnostic_id)

    def test_route_authconfig_wait_result_requires_complete_stable_readiness(self):
        evidence = {
            "result": "PASS",
            "authconfig_scopes_selected_from_live_action_sets": ["scope-a", "scope-b"],
            "stable_ready_polls": 2,
            "authconfigs": [
                {"exists": True, "ready": True, "route_identity_matches": True,
                 "current_generation": True},
                {"exists": True, "ready": True, "route_identity_matches": True,
                 "current_generation": True},
            ],
        }
        self.assertTrue(route_authconfigs_ready(evidence))
        self.assertFalse(route_authconfigs_ready({**evidence, "result": "FAIL"}))
        self.assertFalse(route_authconfigs_ready({**evidence, "stable_ready_polls": 1}))
        self.assertFalse(route_authconfigs_ready({**evidence, "authconfigs": evidence["authconfigs"][:1]}))
        stale = {**evidence, "authconfigs": [
            evidence["authconfigs"][0], {**evidence["authconfigs"][1], "current_generation": False},
        ]}
        self.assertFalse(route_authconfigs_ready(stale))

    def test_authconfig_fingerprints_never_include_policy_expression_text(self):
        spec = {"metadata": {"apiKeyValidation": {"when": [{
            "predicate": 'auth.identity.matches("^Bearer sk-oai-.*")',
        }]}}, "response": {"success": {"headers": {"Authorization": {
            "plain": {"expression": "do not fingerprint secret-bearing header policy"},
        }}}}}
        fingerprints = authorino_expression_fingerprints(spec)
        self.assertEqual(len(fingerprints), 1)
        self.assertEqual(fingerprints[0]["field_path"], "spec.metadata.apiKeyValidation.when[0].predicate")
        self.assertTrue(fingerprints[0]["mentions_identity"])
        self.assertNotIn("expression", repr(fingerprints))
        self.assertNotIn("sk-oai", repr(fingerprints))

    def test_reads_server_and_filter_limits_without_confusing_them(self):
        config = """server:
  max_body_bytes: 10485760
filter_chains:
  - name: post-auth
    filters:
      - filter: intelligent_route
      - filter: openai_chat_completions_to_anthropic_stream
        max_partial_event_bytes: 1048576
      - filter: openai_chat_completions_to_anthropic
        max_request_body_bytes: 2097152
        max_response_body_bytes: 1048576
      - filter: credential_inject
"""
        self.assertEqual(extproc_translation_limits(config), {
            "server_max_body_bytes": 10485760,
            "translator_max_request_body_bytes": 2097152,
            "translator_max_response_body_bytes": 1048576,
            "translator_filter_present": True,
        })

    def test_missing_translator_has_no_translation_limits(self):
        limits = extproc_translation_limits("server:\n  max_body_bytes: 10485760\nfilter_chains: []\n")
        self.assertEqual(limits["server_max_body_bytes"], 10485760)
        self.assertIsNone(limits["translator_max_request_body_bytes"])
        self.assertIsNone(limits["translator_max_response_body_bytes"])
        self.assertFalse(limits["translator_filter_present"])

    def test_sums_body_rejection_counter_and_ignores_comments(self):
        metrics = """# TYPE praxis_extproc_body_size_rejections_total counter
praxis_extproc_body_size_rejections_total{processor="a"} 2
praxis_extproc_body_size_rejections_total{processor="b"} 3
other_metric 99
"""
        self.assertEqual(prometheus_counter_total(metrics, "praxis_extproc_body_size_rejections_total"), 5)
        self.assertIsNone(prometheus_counter_total("# no samples\n", "missing_metric"))

    def test_omitted_zero_counter_sample_is_read_as_zero(self):
        self.assertEqual(prometheus_counter_total_or_zero(
            "# TYPE lazy_counter_total counter\n", "lazy_counter_total"), 0)
        self.assertEqual(prometheus_counter_total_or_zero(
            "lazy_counter_total 4\n", "lazy_counter_total"), 4)

    def test_body_rejection_attribution_requires_counter_evidence(self):
        self.assertEqual(classify_body_rejection("200", 1), "not_a_413")
        self.assertEqual(classify_body_rejection("413", 1), "extproc_body_size_rejection_observed")
        self.assertEqual(classify_body_rejection("413", 0),
                         "not_attributed_to_extproc_body_size_counter")
        self.assertEqual(classify_body_rejection("413", None),
                         "unattributed_counter_unavailable_or_ambiguous")

    def test_extproc_counter_delta_requires_same_pod_identity(self):
        before = {"count": 2, "pod_uid": "pod-a", "container_id_sha256": "container-a",
                  "container_restart_count": 0}
        self.assertEqual(extproc_counter_delta(before, {**before, "count": 3}), 1)
        self.assertIsNone(extproc_counter_delta(before, {**before, "pod_uid": "pod-b", "count": 0}))
        self.assertIsNone(extproc_counter_delta(before, {**before, "container_id_sha256": "container-b"}))
        self.assertIsNone(extproc_counter_delta(before, {**before, "container_restart_count": 1}))
        self.assertIsNone(extproc_counter_delta(before, {**before, "count": None}))

    def test_recognizes_only_exact_owned_translation_route_policy(self):
        policy = {
            "metadata": {
                "namespace": "models-as-a-service",
                "name": "api-translation-messages-auth",
                "labels": {"app.kubernetes.io/managed-by": "api-translation-kind-e2e-diagnostic"},
            },
            "spec": {"targetRef": {
                "group": "gateway.networking.k8s.io",
                "kind": "HTTPRoute",
                "name": "api-translation-messages",
            }},
        }
        self.assertTrue(is_owned_translation_diagnostic_authpolicy(
            policy, "models-as-a-service", "api-translation-messages-auth", "api-translation-messages"))
        self.assertFalse(is_owned_translation_diagnostic_authpolicy(
            policy, "other-namespace", "api-translation-messages-auth", "api-translation-messages"))
        self.assertFalse(is_owned_translation_diagnostic_authpolicy(
            policy, "models-as-a-service", "api-translation-messages-auth", "another-route"))
        foreign = {**policy, "metadata": {**policy["metadata"], "labels": {}}}
        self.assertFalse(is_owned_translation_diagnostic_authpolicy(
            foreign, "models-as-a-service", "api-translation-messages-auth", "api-translation-messages"))

    def test_extracts_only_auth_service_scopes_for_matching_route_prefix(self):
        config = {
            "actionSets": [
                {"routeRuleConditions": {"predicates": [
                    "request.url_path.startsWith('/models-as-a-service/demo')",
                ]}, "actions": [
                    {"service": "auth-service", "scope": "a" * 64},
                    {"service": "ratelimit-check-service", "scope": "b" * 64},
                ]},
                {"routeRuleConditions": {"predicates": [
                    "request.url_path.startsWith('/v1/messages')",
                ]}, "actions": [{"service": "auth-service", "scope": "c" * 64}]},
                {"routeRuleConditions": {"predicates": [
                    "request.url_path.startsWith('/models-as-a-service/demo')",
                ]}, "actions": [{"service": "auth-service", "scope": "a" * 64}]},
            ],
        }
        self.assertEqual(authorino_scopes_for_path(config, "/models-as-a-service/demo"), ["a" * 64])

    def test_scope_extraction_accepts_json_and_rejects_malformed_or_unrelated_actions(self):
        valid = {
            "actionSets": [{
                "routeRuleConditions": {"predicates": ["path startsWith('/tenant/model')"]},
                "actions": [
                    {"service": "auth-service", "scope": "d" * 64},
                    {"service": "metadata-service", "scope": "e" * 64},
                    {"service": "auth-service", "scope": "not-a-scope"},
                ],
            }],
        }
        self.assertEqual(authorino_scopes_for_path(
            __import__("json").dumps(valid), "/tenant/model"), ["d" * 64])
        self.assertEqual(authorino_scopes_for_path("not-json", "/tenant/model"), [])
        self.assertEqual(authorino_scopes_for_path(valid, "/another-model"), [])

    def test_authconfig_readiness_requires_route_identity_and_both_conditions(self):
        config = {
            "metadata": {
                "name": "a" * 64,
                "generation": 3,
                "annotations": {
                    "HTTPRouteRule.gateway.networking.k8s.io":
                        "httproute.gateway.networking.k8s.io:models-as-a-service/external-model-demo-model#rule-3",
                },
            },
            "spec": {
                "authentication": {"api-keys": {}, "openshift-identities": {}},
                "metadata": {"apiKeyValidation": {}, "subscription-info": {}},
                "authorization": {"auth-valid": {}, "subscription-valid": {}},
            },
            "status": {"conditions": [
                {"type": "Available", "status": "True", "reason": "HostsLinked"},
                {"type": "Ready", "status": "True", "reason": "Reconciled"},
            ]},
        }
        expected = "httproute.gateway.networking.k8s.io:models-as-a-service/external-model-demo-model#"
        ready = authorino_authconfig_readiness(config, expected)
        self.assertTrue(ready["ready"])
        self.assertEqual(ready["authentication_rule_names"], ["api-keys", "openshift-identities"])
        self.assertEqual(ready["metadata_rule_names"], ["apiKeyValidation", "subscription-info"])
        self.assertEqual(ready["authorization_rule_names"], ["auth-valid", "subscription-valid"])
        not_ready = {**config, "status": {"conditions": [
            {"type": "Available", "status": "True"}, {"type": "Ready", "status": "False"},
        ]}}
        self.assertFalse(authorino_authconfig_readiness(not_ready, expected)["ready"])
        wrong_route = {**config, "metadata": {**config["metadata"], "annotations": {
            "HTTPRouteRule.gateway.networking.k8s.io": "httproute.gateway.networking.k8s.io:other/route#rule-0",
        }}}
        self.assertFalse(authorino_authconfig_readiness(wrong_route, expected)["ready"])
        stale_generation = {**config, "metadata": {**config["metadata"], "generation": 4},
                            "status": {"conditions": [
                                {"type": "Available", "status": "True", "observedGeneration": 3},
                                {"type": "Ready", "status": "True", "observedGeneration": 4},
                            ]}}
        stale = authorino_authconfig_readiness(stale_generation, expected)
        self.assertFalse(stale["current_generation"])
        self.assertFalse(stale["ready"])

    def test_missing_authorino_log_headers_are_unknown_not_absent(self):
        facts = authorino_logged_header_facts({"id": "request-id", "path": "/v1/messages"})
        self.assertFalse(facts["headers_logged"])
        self.assertIsNone(facts["authorization_present"])
        self.assertEqual(facts["authorization_token_family"], "not_logged")

    def test_authorino_log_header_summary_never_returns_credential_values(self):
        facts = authorino_logged_header_facts({"headers": {
            "Authorization": "Bearer sk-oai-never-persist-this",
            "x-api-key": "provider-key-never-persist-this",
            "x-maas-group": "system:authenticated",
        }})
        self.assertEqual(facts["authorization_token_family"], "sk-oai")
        self.assertTrue(facts["authorization_present"])
        self.assertTrue(facts["x_api_key_present"])
        self.assertEqual(facts["client_identity_header_names"], ["x-maas-group"])
        self.assertNotIn("sk-oai-never-persist-this", repr(facts))
        self.assertNotIn("provider-key-never-persist-this", repr(facts))

    def test_unknown_authorization_scheme_cannot_expose_a_credential(self):
        for value in ("sk-oai-never-persist-this extra", "sk-oai-never-persist-this"):
            facts = authorino_logged_header_facts({"headers": {"Authorization": value}})
            self.assertNotIn("sk-oai-never-persist-this", repr(facts))
            self.assertIn(facts["authorization_scheme"], ("other", None))

    def test_authorino_event_context_keeps_evaluator_identity_but_redacts_values(self):
        event = authorino_event_context({
            "request id": "request-123",
            "authconfig": "a" * 64,
            "evaluator": "subscription-valid",
            "rule_name": "provider-key-check",
            "status": 403,
            "authorization": "Bearer sk-oai-do-not-save",
            "error": "secret=never-save",
            "headers": {"Authorization": "Bearer sk-oai-do-not-save"},
        })
        self.assertEqual(event["evaluator_context"], {
            "authconfig": "a" * 64,
            "evaluator": "subscription-valid",
            "rule_name": "provider-key-check",
            "status": 403,
        })
        self.assertIn("authorization", event["structured_field_names"])
        self.assertNotIn("sk-oai-do-not-save", repr(event))
        self.assertNotIn("never-save", repr(event))


class StrictStreamingContractTest(unittest.TestCase):
    @staticmethod
    def openai_events():
        def chunk(delta, reason=None):
            return {"id": "chat-1", "object": "chat.completion.chunk", "model": "demo",
                    "choices": [{"index": 0, "delta": delta, "finish_reason": reason}]}
        return [chunk({"role": "assistant"}), chunk({"content": "hello "}), chunk({"content": "world"}),
                chunk({}, "stop"),
                {"id": "chat-1", "object": "chat.completion.chunk", "model": "demo", "choices": [],
                 "usage": {"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10}}, "[DONE]"]

    @staticmethod
    def anthropic_events():
        return [
            {"type": "message_start", "message": {"id": "msg-1", "type": "message", "role": "assistant",
             "model": "demo", "usage": {"input_tokens": 7, "output_tokens": 0}}},
            {"type": "content_block_start", "index": 0, "content_block": {"type": "text", "text": ""}},
            {"type": "content_block_delta", "index": 0, "delta": {"type": "text_delta", "text": "hello world"}},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": "end_turn"}, "usage": {"output_tokens": 3}},
            {"type": "message_stop"},
        ]

    @staticmethod
    def wire(events, anthropic=False):
        return "".join((f"event: {event['type']}\n" if anthropic else "")
                       + "data: " + (event if event == "[DONE]" else json.dumps(event)) + "\n\n"
                       for event in events).encode()

    def check_openai(self, events, **kwargs):
        from api_translation_contract import assert_openai_stream
        return assert_openai_stream(self.wire(events), model="demo", text="hello world", finish_reason="stop",
                                    usage={"prompt_tokens": 7, "completion_tokens": 3, "total_tokens": 10}, **kwargs)

    def check_anthropic(self, events):
        from api_translation_contract import assert_anthropic_stream
        return assert_anthropic_stream(self.wire(events, anthropic=True), model="demo", text="hello world",
                                       stop_reason="end_turn", usage={"input_tokens": 7, "output_tokens": 3})

    def test_openai_text_usage_and_completion(self):
        self.check_openai(self.openai_events())

    def test_anthropic_text_usage_and_completion(self):
        self.check_anthropic(self.anthropic_events())

    def test_usage_must_be_a_separate_chunk_after_finish(self):
        for position in (1, 3):
            events = self.openai_events()
            events[position]["usage"] = events.pop(-2)["usage"]
            with self.subTest(position=position), self.assertRaises(AssertionError):
                self.check_openai(events)

    def test_anthropic_block_indices_are_integers_not_booleans_or_floats(self):
        for value in (False, 0.0):
            for positions in ((1,), (2,), (3,), (1, 2, 3)):
                events = self.anthropic_events()
                for position in positions:
                    events[position]["index"] = value
                with self.subTest(value=value, positions=positions), self.assertRaises(AssertionError):
                    self.check_anthropic(events)

    def test_openai_rejects_missing_duplicate_or_early_terminal(self):
        events = self.openai_events()
        for broken in (events[:-1], events + ["[DONE]"], ["[DONE]"] + events, events[:3] + ["[DONE]"]):
            with self.subTest(broken=broken), self.assertRaises(AssertionError):
                self.check_openai(broken)

    def test_openai_rejects_wrong_model_content_usage_or_finish_reason(self):
        for kind in ("model", "content", "usage", "finish_reason", "index", "id"):
            events = self.openai_events()
            if kind in {"model", "id"}:
                events[1][kind] = "wrong"
            elif kind == "content":
                events[1]["choices"][0]["delta"]["content"] = "wrong"
            elif kind == "usage":
                events[-2]["usage"]["total_tokens"] = 999
            else:
                events[-3]["choices"][0][kind] = "wrong"
            with self.subTest(kind=kind), self.assertRaises(AssertionError):
                self.check_openai(events)

    def test_openai_rejects_content_before_role_or_after_finish(self):
        events = self.openai_events()
        for broken in (events[1:], events[:4] + [events[1]] + events[4:]):
            with self.subTest(broken=broken), self.assertRaises(AssertionError):
                self.check_openai(broken)

    def test_fragmented_tool_arguments_are_reconstructed_and_validated(self):
        events = self.openai_events()
        events.insert(3, {"id": "chat-1", "object": "chat.completion.chunk", "model": "demo", "choices": [
            {"index": 0, "delta": {"tool_calls": [{"index": 0, "id": "call-1", "type": "function",
             "function": {"name": "lookup", "arguments": '{"ok":'}}]}, "finish_reason": None}]})
        events.insert(4, {"id": "chat-1", "object": "chat.completion.chunk", "model": "demo", "choices": [
            {"index": 0, "delta": {"tool_calls": [{"index": 0, "function": {"arguments": "true}"}}]},
             "finish_reason": None}]})
        self.check_openai(events, tool={"name": "lookup", "arguments": {"ok": True}})
        later = events[4]["choices"][0]["delta"]["tool_calls"][0]
        for field, value in (("id", "call-2"), ("type", "not-function")):
            later[field] = value
            with self.subTest(field=field), self.assertRaises(AssertionError):
                self.check_openai(events, tool={"name": "lookup", "arguments": {"ok": True}})
            del later[field]
        with self.assertRaises(AssertionError):
            self.check_openai(events, tool={"name": "lookup", "arguments": {"ok": False}})
        events[4]["choices"][0]["delta"]["tool_calls"][0]["index"] = 2
        with self.assertRaises(AssertionError):
            self.check_openai(events, tool={"name": "lookup", "arguments": {"ok": True}})

    def test_tool_arguments_preserve_json_types_but_ignore_object_order_and_formatting(self):
        expected = {"enabled": True, "items": [False, 1, {"label": "ok"}]}
        for raw, valid in (
            ('{ "items": [false, 1, {"label": "ok"}], "enabled": true }', True),
            ('{"enabled":true,"items":[false,1.0,{"label":"ok"}]}', True),
            ('{"enabled":1,"items":[false,1,{"label":"ok"}]}', False),
            ('{"enabled":true,"items":[0,1,{"label":"ok"}]}', False),
            ('{"enabled":true,"items":[false,true,{"label":"ok"}]}', False),
        ):
            events = self.openai_events()
            events.insert(3, {"id": "chat-1", "object": "chat.completion.chunk", "model": "demo", "choices": [
                {"index": 0, "delta": {"tool_calls": [{"index": 0, "id": "call-1", "type": "function",
                 "function": {"name": "lookup", "arguments": raw}}]}, "finish_reason": None}]})
            with self.subTest(raw=raw):
                if valid:
                    self.check_openai(events, tool={"name": "lookup", "arguments": expected})
                else:
                    with self.assertRaisesRegex(AssertionError, "tool arguments differ"):
                        self.check_openai(events, tool={"name": "lookup", "arguments": expected})

    def test_anthropic_rejects_open_or_unknown_blocks_and_duplicate_terminal(self):
        events = self.anthropic_events()
        for broken in (events[:3] + events[4:], events[:1] + events[2:], events + [events[-1]], events[:-1]):
            with self.subTest(broken=broken), self.assertRaises(AssertionError):
                self.check_anthropic(broken)

    def test_anthropic_rejects_wrong_usage_stop_reason_and_event_type(self):
        for field in ("usage", "stop_reason", "type", "index"):
            events = self.anthropic_events()
            if field == "usage":
                events[-2]["usage"]["output_tokens"] = 999
            elif field == "stop_reason":
                events[-2]["delta"]["stop_reason"] = "max_tokens"
            elif field == "index":
                events[2]["index"] = 1
            else:
                events[2]["type"] = "unknown"
            with self.subTest(field=field), self.assertRaises(AssertionError):
                self.check_anthropic(events)

    def test_optional_usage_details_do_not_change_token_count_assertions(self):
        events = self.openai_events()
        events[-2]["usage"]["prompt_tokens_details"] = {"cached_tokens": 0}
        self.check_openai(events)
        events = self.anthropic_events()
        events[0]["message"]["usage"]["cache_read_input_tokens"] = None
        self.check_anthropic(events)

    def test_optional_heartbeats_do_not_change_message_order(self):
        events = self.anthropic_events()
        self.check_anthropic([{"type": "ping"}] + events + [{"type": "ping"}])

    def test_parser_accepts_comments_crlf_and_multiline_data(self):
        from api_translation_contract import strict_sse_events
        raw = b': heartbeat\r\nevent: ping\r\ndata: {"type":\r\ndata: "ping"}\r\n\r\n'
        self.assertEqual(strict_sse_events(raw), [{"event": "ping", "data": {"type": "ping"}}])

    def test_parser_rejects_malformed_json_utf8_and_partial_frames(self):
        from api_translation_contract import strict_sse_events
        for raw in (b'data: {broken}\n\n', b'data: {}\n', b'data: []\n\n', b'data: "[DONE]"\n\n'):
            with self.subTest(raw=raw), self.assertRaises(AssertionError):
                strict_sse_events(raw)
        with self.assertRaises(UnicodeDecodeError):
            strict_sse_events(b'data: {"text":"\xff"}\n\n')

    def test_parser_rejects_non_json_numeric_constants(self):
        from api_translation_contract import strict_sse_events
        for constant in ("NaN", "Infinity", "-Infinity"):
            with self.subTest(constant=constant), self.assertRaises(AssertionError):
                strict_sse_events(('data: {"value":' + constant + '}\n\n').encode())
        self.assertEqual(strict_sse_events(b'data: {"value":7}\n\n')[0]["data"], {"value": 7})


class FailedStreamingContractTest(unittest.TestCase):
    def test_failed_stream_rejects_all_protocol_data_after_terminal(self):
        from api_translation_contract import assert_failed_stream
        for protocol in ("openai", "anthropic"):
            partial = ({"choices": [{"delta": {"content": "partial reply"}}]} if protocol == "openai"
                       else {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "partial reply"}})
            error = {"type": "error", "error": {"message": "synthetic failure"}}
            terminal = "[DONE]" if protocol == "openai" else {"type": "message_stop"}
            wire = lambda events: StrictStreamingContractTest.wire(events, anthropic=protocol == "anthropic")
            assert_failed_stream(wire([partial, error, terminal]), protocol=protocol, expect_error=True)
            for events in ([terminal, partial, error], [partial, terminal, error],
                           [partial, error, terminal, error], [partial, error, terminal, terminal]):
                with self.subTest(protocol=protocol, events=events), self.assertRaises(AssertionError):
                    assert_failed_stream(wire(events), protocol=protocol, expect_error=True)

    def test_error_must_be_valid_and_follow_output_without_later_content(self):
        from api_translation_contract import assert_failed_stream
        for protocol in ("openai", "anthropic"):
            partial = ({"choices": [{"delta": {"content": "partial reply"}}]} if protocol == "openai"
                       else {"type": "content_block_delta", "delta": {"type": "text_delta", "text": "partial reply"}})
            error = {"type": "error", "error": {"type": "overloaded_error", "message": "failure"}}
            wire = lambda events: StrictStreamingContractTest.wire(events, anthropic=protocol == "anthropic")
            assert_failed_stream(wire([partial, error]), protocol=protocol, expect_error=True)
            for events in ([partial, {**error, "error": None}], [error, partial],
                           [partial, error, partial], [partial, {**error, "type": "ping"}]):
                if protocol == "openai" and events[-1].get("type") == "ping":
                    continue
                with self.subTest(protocol=protocol, events=events), self.assertRaises(AssertionError):
                    assert_failed_stream(wire(events), protocol=protocol, expect_error=True)
            if protocol == "anthropic":
                raw = wire([partial, error]).replace(b"event: error", b"event: ping")
                with self.assertRaises(AssertionError):
                    assert_failed_stream(raw, protocol=protocol, expect_error=True)

    def test_partial_openai_stream_requires_error_or_missing_terminal(self):
        from api_translation_contract import assert_failed_stream
        chunks = [
            {"choices": [{"delta": {"content": "partial "}, "finish_reason": None}]},
            {"choices": [{"delta": {"content": "reply"}, "finish_reason": None}]},
        ]
        wire = StrictStreamingContractTest.wire
        self.assertFalse(assert_failed_stream(wire(chunks), protocol="openai", expect_error=False)["terminal"])
        with self.assertRaises(AssertionError):
            assert_failed_stream(wire(chunks), protocol="openai", expect_error=True)
        error_chunks = chunks + [{"error": {"message": "synthetic failure"}}, "[DONE]"]
        self.assertTrue(assert_failed_stream(wire(error_chunks), protocol="openai", expect_error=True)["error_event"])
        for successful in (chunks + ["[DONE]"], chunks + [{"choices": [{"delta": {}, "finish_reason": "stop"}]}]):
            with self.assertRaises(AssertionError):
                assert_failed_stream(wire(successful), protocol="openai", expect_error=False)
        with self.assertRaises(AssertionError):
            assert_failed_stream(wire([{"error": {"message": "failed before output"}}]),
                                 protocol="openai", expect_error=True)

    def test_anthropic_error_after_partial_content_is_not_success(self):
        from api_translation_contract import assert_failed_stream
        events = [{"type": "content_block_delta", "index": 0,
                   "delta": {"type": "text_delta", "text": "partial reply"}},
                  {"type": "error", "error": {"type": "overloaded_error"}}]
        raw = StrictStreamingContractTest.wire(events, anthropic=True)
        self.assertTrue(assert_failed_stream(raw, protocol="anthropic", expect_error=True)["error_event"])
        events.append({"type": "message_delta", "delta": {"stop_reason": "end_turn"}})
        with self.assertRaises(AssertionError):
            assert_failed_stream(StrictStreamingContractTest.wire(events, anthropic=True),
                                 protocol="anthropic", expect_error=True)

    def test_unavailable_observations_cannot_prove_request_was_rejected(self):
        import urllib.error
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        functions = [node for node in ast.parse(source.read_text()).body if isinstance(node, ast.FunctionDef)
                     and node.name in {"observations", "provider_aware_observations"}]
        def unavailable(*_args, **_kwargs):
            raise urllib.error.URLError("test endpoint unavailable")
        namespace = {
            "RECORDER_PORT": 1234, "PROVIDER_RECORDER_PORT": 2345, "PROVIDER_CA_FILE": "synthetic-ca.crt",
            "urllib": SimpleNamespace(request=SimpleNamespace(urlopen=unavailable), error=urllib.error),
            "run": lambda *_args, **_kwargs: SimpleNamespace(returncode=1),
        }
        exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), namespace)
        for name in ("observations", "provider_aware_observations"):
            with self.subTest(name=name):
                self.assertEqual(namespace[name](), [])
                with self.assertRaises((RuntimeError, urllib.error.URLError)):
                    namespace[name](required=True)

    def test_cancellation_wait_rejects_natural_completion_and_deadline(self):
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        tree = ast.parse(source.read_text())
        function = next(node for node in tree.body if isinstance(node, ast.FunctionDef)
                        and node.name == "wait_stream_terminated")
        for actual, expected_pass in (("cancelled", True), ("completed", False), ("deadline", False)):
            with self.subTest(actual=actual):
                records = []
                namespace = {
                    "time": SimpleNamespace(monotonic=lambda: 0),
                    "backend_stream_lifecycle": lambda *args, **kwargs: {
                        "diagnostic_id": "request-a", "active": False, "state": actual},
                    "record": lambda name, passed, details: records.append(passed),
                }
                exec(compile(ast.Module(body=[function], type_ignores=[]), str(source), "exec"), namespace)
                namespace["wait_stream_terminated"]("request-a", "cancelled", provider=True)
                self.assertEqual(records, [expected_pass])


class StreamingHTTPClientTest(unittest.TestCase):
    def setUp(self):
        import http.client
        import http.server
        import tempfile
        import threading
        import time
        import urllib.parse

        self.disconnected = threading.Event()
        disconnected = self.disconnected

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def do_POST(self):
                self.rfile.read(int(self.headers.get("Content-Length", 0)))
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.send_header("Transfer-Encoding", "chunked")
                self.end_headers()
                if self.path == "/first-cut":
                    frame = b'data: {"partial":'
                elif self.path == "/cancel":
                    frame = (b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n'
                             b'data: {"choices":[{"delta":{"content":"partial "}}]}\n\n'
                             b'data: {"choices":[{"delta":{"content":"reply"}}]}\n\n')
                elif self.path == "/cancel-anthropic":
                    frame = (b'event: message_start\ndata: {"type":"message_start"}\n\n'
                             b'event: content_block_delta\ndata: {"type":"content_block_delta",'
                             b'"delta":{"type":"text_delta","text":"partial reply"}}\n\n')
                else:
                    frame = b'data: {"partial":true}\n\n'
                declared_size = len(frame) + (10 if self.path == "/first-cut" else 0)
                self.wfile.write(f"{declared_size:x}\r\n".encode() + frame)
                if self.path != "/first-cut":
                    self.wfile.write(b"\r\n")
                if self.path == "/body-cut":
                    self.wfile.write(b'100\r\ndata: {"second":')
                self.wfile.flush()
                if self.path in {"/cancel", "/cancel-anthropic"}:
                    self.connection.settimeout(3)
                    try:
                        closed = self.rfile.read(1) == b""
                    except ConnectionResetError:
                        closed = True
                    if closed:
                        disconnected.set()
                self.close_connection = True

            def log_message(self, *_args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        worker = threading.Thread(target=server.serve_forever, daemon=True)
        worker.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.evidence = {}
        self.namespace = {
            "http": http, "urllib": urllib, "json": json, "time": time,
            "KEY_VALUE": "synthetic-client-key", "GATEWAY_AUTHORITY": None,
            "GATEWAY_PORT": None, "RESULT": {"requests": []},
            "RESULTS": pathlib.Path(temp.name) / "results.json", "EVIDENCE": pathlib.Path(temp.name),
            "save_json": lambda path, value: self.evidence.update({path.name: value}),
            "redact_text": lambda text: text,
            "strict_sse_events": strict_sse_events,
        }
        source = pathlib.Path(__file__).with_name("e2e-api-translation.py")
        functions = [node for node in ast.parse(source.read_text()).body if isinstance(node, ast.FunctionDef)
                     and node.name in {"progressive_stream_request", "cancel_stream_request"}]
        exec(compile(ast.Module(body=functions, type_ignores=[]), str(source), "exec"), self.namespace)
        self.base_url = f"http://127.0.0.1:{server.server_port}"

    def test_truncation_is_evidence_only_for_explicit_failure_probes(self):
        import http.client
        request = self.namespace["progressive_stream_request"]
        with self.assertRaises(http.client.IncompleteRead):
            request("normal", self.base_url + "/truncate", {})
        result = request("failure", self.base_url + "/truncate", {}, allow_incomplete=True)
        self.assertEqual(result[1], "200")
        self.assertIn(b'"partial":true', result[2])
        self.assertEqual(self.evidence["failure-progressive-response.json"]["transport_error"], "IncompleteRead")

    def test_cancellation_really_closes_the_socket_after_first_event(self):
        callback = []
        status, first_event = self.namespace["cancel_stream_request"](
            self.base_url + "/cancel", {}, on_first_event=lambda: callback.append(True))
        self.assertEqual(status, "200")
        self.assertTrue(first_event.endswith(b"\n\n"))
        text = "".join(choice.get("delta", {}).get("content", "")
                       for event in strict_sse_events(first_event) for choice in event["data"]["choices"])
        self.assertEqual(text, "partial reply")
        self.assertEqual(callback, [True])
        self.assertTrue(self.disconnected.wait(2), "client left its streaming socket open")

    def test_first_frame_truncation_preserves_partial_bytes_and_transport_error(self):
        import http.client
        request = self.namespace["progressive_stream_request"]
        with self.assertRaises(http.client.IncompleteRead):
            request("strict-first-cut", self.base_url + "/first-cut", {})
        result = request("first-cut", self.base_url + "/first-cut", {}, allow_incomplete=True)
        self.assertEqual(result[2], b'data: {"partial":')
        self.assertEqual(self.evidence["first-cut-progressive-response.json"]["transport_error"], "IncompleteRead")
        with self.assertRaises(AssertionError):
            strict_sse_events(result[2])

    def test_cancellation_waits_for_anthropic_text(self):
        status, captured = self.namespace["cancel_stream_request"](
            self.base_url + "/cancel-anthropic", {}, protocol="anthropic")
        self.assertEqual(status, "200")
        self.assertIn(b'"partial reply"', captured)
        self.assertTrue(self.disconnected.wait(2))

    def test_body_truncation_preserves_bytes_inside_the_last_http_chunk(self):
        result = self.namespace["progressive_stream_request"](
            "body-cut", self.base_url + "/body-cut", {}, allow_incomplete=True)
        self.assertEqual(result[2], b'data: {"partial":true}\n\ndata: {"second":')
        self.assertEqual(self.evidence["body-cut-progressive-response.json"]["transport_error"], "IncompleteRead")

    def test_cancellation_rejects_a_stream_without_partial_text(self):
        with self.assertRaises(AssertionError):
            self.namespace["cancel_stream_request"](self.base_url + "/truncate", {})


if __name__ == "__main__":
    unittest.main()
