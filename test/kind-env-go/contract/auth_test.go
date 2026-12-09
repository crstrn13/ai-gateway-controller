package contract

import "testing"

func TestAuthConfigRequiresCurrentReadyAvailableAndRoute(t *testing.T) {
	const prefix = "httproute.gateway.networking.k8s.io:tenant/model#"
	config := func(route string, generation int64, ready, available string, observed int64) map[string]any {
		return map[string]any{
			"metadata": map[string]any{"generation": generation, "annotations": map[string]any{"HTTPRouteRule.gateway.networking.k8s.io": route}},
			"status":   map[string]any{"conditions": []any{map[string]any{"type": "Ready", "status": ready, "observedGeneration": observed}, map[string]any{"type": "Available", "status": available, "observedGeneration": observed}}},
		}
	}
	for _, tc := range []struct {
		name string
		obj  map[string]any
		want bool
	}{
		{"current", config(prefix+"rule-0", 3, "True", "True", 3), true},
		{"stale", config(prefix+"rule-0", 4, "True", "True", 3), false},
		{"unready", config(prefix+"rule-0", 3, "False", "True", 3), false},
		{"unavailable", config(prefix+"rule-0", 3, "True", "False", 3), false},
		{"wrong-route", config("other/route#rule-0", 3, "True", "True", 3), false},
		{"missing", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := AuthConfigReady(tc.obj, prefix); got != tc.want {
				t.Fatalf("ready=%v want=%v", got, tc.want)
			}
		})
	}
}
