package contract

import "testing"

func TestRouteReadinessRequiresBothCurrentParentConditions(t *testing.T) {
	conditions := []any{map[string]any{"type": "Accepted", "status": "True", "observedGeneration": int64(3)}, map[string]any{"type": "ResolvedRefs", "status": "True", "observedGeneration": int64(3)}}
	route := map[string]any{"metadata": map[string]any{"generation": int64(3), "namespace": "tenant"}, "status": map[string]any{"parents": []any{map[string]any{"parentRef": map[string]any{"name": "gateway", "namespace": "infra"}, "conditions": conditions}}}}
	if !RouteReady(route, "infra", "gateway") {
		t.Fatal("current ready route rejected")
	}
	if RouteReady(route, "tenant", "gateway") {
		t.Fatal("wrong parent accepted")
	}
	conditions[1].(map[string]any)["status"] = "False"
	if RouteReady(route, "infra", "gateway") || !RouteAccepted(route, "infra", "gateway") {
		t.Fatal("partial backend failure must remain accepted without being fully resolved")
	}
	if RouteAccepted(route, "tenant", "gateway") {
		t.Fatal("partial readiness accepted the wrong parent")
	}
	conditions[0].(map[string]any)["observedGeneration"] = int64(2)
	if RouteAccepted(route, "infra", "gateway") {
		t.Fatal("partial readiness accepted a stale generation")
	}
	conditions[0].(map[string]any)["observedGeneration"] = int64(3)
	conditions[1].(map[string]any)["status"] = "True"
	conditions[1].(map[string]any)["observedGeneration"] = int64(2)
	if RouteReady(route, "infra", "gateway") {
		t.Fatal("stale resolved refs accepted")
	}
	conditions[1].(map[string]any)["observedGeneration"] = int64(3)
	conditions[0].(map[string]any)["status"] = "False"
	if RouteReady(route, "infra", "gateway") {
		t.Fatal("unaccepted route reported ready")
	}
	if RouteAccepted(route, "infra", "gateway") {
		t.Fatal("partial readiness accepted a rejected route")
	}
}
