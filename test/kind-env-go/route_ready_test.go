//go:build e2e

package kindenv

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"

	inferencev1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/inference/v1alpha1"
	"github.com/opendatahub-io/ai-gateway-controller/test/kind-env-go/contract"
	"github.com/praxis-proxy/dockyard/funcs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

func modelRouteReady(ctx context.Context, c *envconf.Config) error {
	return namedModelRouteReady(ctx, c, externalModelName)
}

func namedModelRouteReady(ctx context.Context, c *envconf.Config, model string) error {
	return modelCandidateRoutesReady(ctx, c, model, nil)
}

func modelCandidateRoutesReady(ctx context.Context, c *envconf.Config, model string, candidates map[string]bool) error {
	var em inferencev1alpha1.ExternalModel
	if err := c.Client().Resources().Get(ctx, model, tenantNamespace, &em); err != nil {
		return err
	}
	if em.Status.ObservedGeneration != em.Generation {
		return fmt.Errorf("model %s has not observed generation %d", model, em.Generation)
	}
	name := em.Status.HTTPRouteName
	if name == "" {
		return fmt.Errorf("model has not published its route name")
	}
	route := &unstructured.Unstructured{}
	route.SetAPIVersion("gateway.networking.k8s.io/v1")
	route.SetKind("HTTPRoute")
	if err := c.Client().Resources().Get(ctx, name, tenantNamespace, route); err != nil {
		return err
	}
	partial := false
	if candidates != nil {
		for _, ref := range em.Spec.ExternalProviderRefs {
			if (ref.Weight != nil && *ref.Weight == 0) || candidates["provider-"+ref.Ref.Name] {
				continue
			}
			var provider inferencev1alpha1.ExternalProvider
			err := c.Client().Resources().Get(ctx, ref.Ref.Name, tenantNamespace, &provider)
			if apierrors.IsNotFound(err) || (err == nil && provider.Status.Phase != "Ready") {
				partial = true
			} else if err != nil {
				return err
			}
		}
	}
	ready := contract.RouteReady(route.Object, apiNamespace, "maas-default-gateway")
	if partial {
		ready = contract.RouteAccepted(route.Object, apiNamespace, "maas-default-gateway")
	}
	if !ready {
		return fmt.Errorf("route %s is not Accepted/ResolvedRefs at its current generation", name)
	}
	// Accepted describes the control plane. After withdrawal/recreation the
	// gateway can still have the previous (empty) route table. Inspect Envoy's
	// active routes before counting any qualification traffic.
	dump, err := funcs.ExecInDeployment(ctx, c, apiNamespace, "maas-default-gateway-istio", "pilot-agent", "request", "GET", "config_dump")
	if err != nil {
		return err
	}
	var config struct {
		Configs []struct {
			DynamicRoutes []struct {
				RouteConfig struct {
					VirtualHosts []struct {
						Routes []struct {
							Name  string
							Route struct{ Cluster string }
						} `json:"routes"`
					} `json:"virtual_hosts"`
				} `json:"route_config"`
			} `json:"dynamic_route_configs"`
			ActiveClusters []struct {
				Cluster struct{ Name string }
			} `json:"dynamic_active_clusters"`
		} `json:"configs"`
	}
	if err := json.Unmarshal([]byte(dump), &config); err != nil {
		return fmt.Errorf("decode gateway route configuration: %w", err)
	}
	prefix := tenantNamespace + "." + name + "."
	active := map[string]string{}
	clusters := map[string]bool{}
	for _, section := range config.Configs {
		for _, cluster := range section.ActiveClusters {
			clusters[cluster.Cluster.Name] = true
		}
		for _, dynamic := range section.DynamicRoutes {
			for _, host := range dynamic.RouteConfig.VirtualHosts {
				for _, rule := range host.Routes {
					if strings.HasPrefix(rule.Name, prefix) {
						active[rule.Name] = rule.Route.Cluster
					}
				}
			}
		}
	}
	rules, _, _ := unstructured.NestedSlice(route.Object, "spec", "rules")
	for index, raw := range rules {
		cluster, present := active[fmt.Sprintf("%s%d", prefix, index)]
		if !present {
			return fmt.Errorf("gateway has not activated rule %d of %s", index, name)
		}
		rule, _ := raw.(map[string]any)
		backends, _, _ := unstructured.NestedSlice(rule, "backendRefs")
		for _, raw := range backends {
			backend, _ := raw.(map[string]any)
			backendName, _ := backend["name"].(string)
			if candidates[backendName] && !clusters[cluster] {
				return fmt.Errorf("gateway has no active cluster for selected provider %s", backendName)
			}
		}
	}
	return nil
}
