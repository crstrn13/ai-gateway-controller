//go:build e2e

package kindenv

import (
	"context"
	"fmt"
	"time"

	"github.com/praxis-proxy/dockyard/funcs"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/e2e-framework/klient/k8s/resources"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
)

// Kind has no cloud load balancer. Once a gateway listener and its endpoints
// are ready, publish its reachable in-cluster hostname on the owned Service.
// Istio then reports the address on the Gateway for MaaS endpoint discovery.
// Unlike patching Gateway status directly, this survives an istiod restart.
func publishKindGatewayAddresses(ctx context.Context, c *envconf.Config) error {
	for _, name := range []string{"maas-default-gateway", "maas-tenant-b-gateway", "maas-transition-gateway"} {
		service := name + "-istio"
		if err := waitDeploymentRolledOut(ctx, c, gatewayNamespace, service, 3*time.Minute); err != nil {
			return err
		}
		if err := funcs.Retry(ctx, 3*time.Minute, 2*time.Second, "Kind gateway address for "+name, func(ctx context.Context) error {
			r := c.Client().Resources()
			gateway := &unstructured.Unstructured{}
			gateway.SetAPIVersion("gateway.networking.k8s.io/v1")
			gateway.SetKind("Gateway")
			if err := r.Get(ctx, name, gatewayNamespace, gateway); err != nil {
				return err
			}
			listeners, _, _ := unstructured.NestedSlice(gateway.Object, "status", "listeners")
			if len(listeners) == 0 {
				return fmt.Errorf("gateway has no programmed listeners")
			}
			for _, item := range listeners {
				listener, _ := item.(map[string]any)
				conditions, _, _ := unstructured.NestedSlice(listener, "conditions")
				programmed := false
				for _, raw := range conditions {
					condition, _ := raw.(map[string]any)
					if condition["type"] == "Programmed" && condition["status"] == "True" && condition["observedGeneration"] == gateway.GetGeneration() {
						programmed = true
					}
				}
				if !programmed {
					return fmt.Errorf("gateway listener is not programmed at its current generation")
				}
			}
			var endpoints discoveryv1.EndpointSliceList
			if err := r.WithNamespace(gatewayNamespace).List(ctx, &endpoints, resources.WithLabelSelector(discoveryv1.LabelServiceName+"="+service)); err != nil {
				return err
			}
			ready := false
			for _, slice := range endpoints.Items {
				for _, endpoint := range slice.Endpoints {
					if endpoint.Conditions.Ready != nil && *endpoint.Conditions.Ready && len(endpoint.Addresses) > 0 {
						ready = true
					}
				}
			}
			if !ready {
				return fmt.Errorf("gateway Service has no ready endpoints")
			}
			var svc corev1.Service
			if err := r.Get(ctx, service, gatewayNamespace, &svc); err != nil {
				return err
			}
			if len(svc.Status.LoadBalancer.Ingress) == 0 {
				if svc.Spec.Type != corev1.ServiceTypeLoadBalancer {
					return fmt.Errorf("expected the Istio-managed LoadBalancer Service")
				}
				svc.Status.LoadBalancer.Ingress = []corev1.LoadBalancerIngress{{Hostname: service + "." + gatewayNamespace + ".svc.cluster.local"}}
				if err := r.UpdateStatus(ctx, &svc); err != nil {
					return err
				}
			}
			addresses, _, _ := unstructured.NestedSlice(gateway.Object, "status", "addresses")
			if len(addresses) == 0 {
				return fmt.Errorf("Istio has not published the gateway address")
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}
