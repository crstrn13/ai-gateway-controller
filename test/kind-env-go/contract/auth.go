package contract

import (
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

// AuthConfigReady requires both conditions from the current route-owned object.
// Absence is never evidence of readiness; policy expressions are not returned.
func AuthConfigReady(config map[string]any, routePrefix string) bool {
	u := &unstructured.Unstructured{Object: config}
	if routePrefix == "" || !strings.HasPrefix(u.GetAnnotations()["HTTPRouteRule.gateway.networking.k8s.io"], routePrefix) {
		return false
	}
	conditions, found, err := unstructured.NestedSlice(config, "status", "conditions")
	if err != nil || !found {
		return false
	}
	ready, available := false, false
	for _, item := range conditions {
		condition, ok := item.(map[string]any)
		if !ok {
			return false
		}
		observed, exists, err := unstructured.NestedInt64(condition, "observedGeneration")
		if err != nil || (exists && observed != u.GetGeneration()) {
			return false
		}
		switch condition["type"] {
		case "Ready":
			ready = condition["status"] == "True"
		case "Available":
			available = condition["status"] == "True"
		}
	}
	return ready && available
}
