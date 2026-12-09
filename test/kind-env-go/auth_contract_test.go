//go:build e2e

package kindenv

import (
	"context"
	"fmt"
	"reflect"
	"time"

	"github.com/opendatahub-io/ai-gateway-controller/test/kind-env-go/contract"
	"github.com/praxis-proxy/dockyard/funcs"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

// Read the live action-set scopes before declaring authentication ready. Merely
// finding some Ready AuthConfig can accept a stale or unrelated route policy.
func waitInheritedRouteAuth(ctx context.Context, c *envconf.Config, route, path string) error {
	r := c.Client().Resources()
	policies := &unstructured.UnstructuredList{}
	policies.SetAPIVersion("kuadrant.io/v1")
	policies.SetKind("AuthPolicyList")
	if err := r.WithNamespace(tenantNamespace).List(ctx, policies); err != nil {
		return err
	}
	for _, policy := range policies.Items {
		kind, _, _ := unstructured.NestedString(policy.Object, "spec", "targetRef", "kind")
		name, _, _ := unstructured.NestedString(policy.Object, "spec", "targetRef", "name")
		if kind == "HTTPRoute" && name == route {
			return fmt.Errorf("route %s has competing AuthPolicy %s", route, policy.GetName())
		}
	}
	stable := 0
	var last []string
	return funcs.Retry(ctx, 3*time.Minute, time.Second, "inherited MaaS route authentication", func(ctx context.Context) error {
		plugin := &unstructured.Unstructured{}
		plugin.SetAPIVersion("extensions.istio.io/v1alpha1")
		plugin.SetKind("WasmPlugin")
		if err := r.Get(ctx, "kuadrant-maas-default-gateway", apiNamespace, plugin); err != nil {
			stable = 0
			return err
		}
		config, _, _ := unstructured.NestedFieldCopy(plugin.Object, "spec", "pluginConfig")
		scopes := contract.AuthorinoScopesForPath(config, path)
		if len(scopes) == 0 {
			stable = 0
			return fmt.Errorf("no live auth scopes for %s", path)
		}
		for _, scope := range scopes {
			auth := &unstructured.Unstructured{}
			auth.SetAPIVersion("authorino.kuadrant.io/v1beta3")
			auth.SetKind("AuthConfig")
			if err := r.Get(ctx, scope, "kuadrant-system", auth); err != nil {
				stable = 0
				return err
			}
			if !contract.AuthConfigReady(auth.Object, "httproute.gateway.networking.k8s.io:"+tenantNamespace+"/"+route+"#") {
				stable = 0
				return fmt.Errorf("AuthConfig for %s not current/Ready/Available", route)
			}
			// The inherited policy must retain MaaS subscription authorization.
			metadata, _, _ := unstructured.NestedMap(auth.Object, "spec", "metadata")
			if _, ok := metadata["subscription-info"]; !ok {
				return fmt.Errorf("AuthConfig lacks MaaS subscription metadata")
			}
		}
		if reflect.DeepEqual(scopes, last) {
			stable++
		} else {
			stable = 1
		}
		last = scopes
		if stable < 2 {
			return fmt.Errorf("waiting for stable auth scopes")
		}
		return nil
	})
}
