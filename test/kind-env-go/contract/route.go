package contract

import "k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

// RouteReady requires the intended parent to accept and resolve the current route.
func RouteReady(route map[string]any, gatewayNamespace, gatewayName string) bool {
	return routeConditions(route, gatewayNamespace, gatewayName, true)
}

// RouteAccepted also supports partial-provider failure: a draining, unselected
// backend can keep ResolvedRefs false while the healthy rules remain accepted.
func RouteAccepted(route map[string]any, gatewayNamespace, gatewayName string) bool {
	return routeConditions(route, gatewayNamespace, gatewayName, false)
}

func routeConditions(route map[string]any, gatewayNamespace, gatewayName string, requireResolved bool) bool {
	u := &unstructured.Unstructured{Object: route}
	parents, found, err := unstructured.NestedSlice(route, "status", "parents")
	if err != nil || !found {
		return false
	}
	for _, item := range parents {
		parent, ok := item.(map[string]any)
		if !ok {
			continue
		}
		ref, _, _ := unstructured.NestedMap(parent, "parentRef")
		ns, _ := ref["namespace"].(string)
		if ns == "" {
			ns = u.GetNamespace()
		}
		if ref["name"] != gatewayName || ns != gatewayNamespace {
			continue
		}
		conditions, _, _ := unstructured.NestedSlice(parent, "conditions")
		accepted, resolved := false, false
		for _, raw := range conditions {
			condition, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			generation, found, err := unstructured.NestedInt64(condition, "observedGeneration")
			if err != nil || !found || generation != u.GetGeneration() || condition["status"] != "True" {
				continue
			}
			switch condition["type"] {
			case "Accepted":
				accepted = true
			case "ResolvedRefs":
				resolved = true
			}
		}
		if accepted && (!requireResolved || resolved) {
			return true
		}
	}
	return false
}
