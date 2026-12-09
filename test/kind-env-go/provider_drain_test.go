//go:build e2e

package kindenv

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	inferencev1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/inference/v1alpha1"
	"github.com/praxis-proxy/dockyard/funcs"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

func TestProviderRemovalDrain(t *testing.T) {
	testenv.Test(t, features.New("provider removal drains routing and credentials").Assess("A+B to A removes B runtime binding after drain", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
			defer cancel()
			teardownProofStack(cleanup, t, c)
		})
		if err := provisionProofStack(ctx, t, c); err != nil {
			t.Fatal(err)
		}
		p := newTranslationProbe(ctx, t, c)
		if err := setProofWeights(ctx, c, [3]int{1, 1, 0}); err != nil {
			t.Fatal(err)
		}
		if err := waitOverlayCandidates(ctx, c, []string{"provider-provider-proof-a", "provider-provider-proof-b"}, 3*time.Minute); err != nil {
			t.Fatal(err)
		}
		assertProofRequest(t, p, demoChatPath, "demo", 200)
		if err := updateDemoModelRefs(ctx, c, []inferencev1alpha1.ExternalProviderRef{translationRef("provider-proof-a", "demo", "openai-chat", "/v1/chat/completions", 1)}); err != nil {
			t.Fatal(err)
		}
		if err := waitOverlayCandidates(ctx, c, []string{"provider-provider-proof-a"}, 3*time.Minute); err != nil {
			t.Fatal(err)
		}
		// Provider B's transport remains provider-owned, while this model's binding,
		// credential mount and resolver input must disappear after old streams drain.
		if err := waitRuntimeProviderAbsent(ctx, c, "provider-proof-b", "provider-proof-b-credentials"); err != nil {
			t.Fatal(err)
		}
		for _, kind := range []string{"Service", "ServiceEntry"} {
			obj := &unstructured.Unstructured{}
			obj.SetKind(kind)
			obj.SetAPIVersion("v1")
			if kind == "ServiceEntry" {
				obj.SetAPIVersion("networking.istio.io/v1beta1")
			}
			if err := c.Client().Resources().Get(ctx, "provider-provider-proof-b", tenantNamespace, obj); err != nil {
				t.Fatalf("provider-owned %s unexpectedly removed: %v", kind, err)
			}
		}
		for i := 0; i < 20; i++ {
			resp, id := p.request(t, demoChatPath, chatBody("after-drain"), true)
			raw := readResponse(t, resp, 200)
			if classifyProof(string(raw)) != "a" {
				t.Fatalf("request %s not served exclusively by A", id)
			}
		}
		return ctx
	}).Feature())
}

func waitRuntimeProviderAbsent(ctx context.Context, c *envconf.Config, provider, secret string) error {
	return funcs.Retry(ctx, 8*time.Minute, 2*time.Second, "provider route/credential drain", func(ctx context.Context) error {
		r := c.Client().Resources()
		route := &unstructured.Unstructured{}
		route.SetAPIVersion("gateway.networking.k8s.io/v1")
		route.SetKind("HTTPRoute")
		routeName, err := modelRouteName(ctx, c)
		if err != nil {
			return err
		}
		if err := r.Get(ctx, routeName, tenantNamespace, route); err != nil {
			return err
		}
		rules, _, _ := unstructured.NestedSlice(route.Object, "spec", "rules")
		for _, item := range rules {
			rule, _ := item.(map[string]any)
			backends, _, _ := unstructured.NestedSlice(rule, "backendRefs")
			for _, raw := range backends {
				backend, _ := raw.(map[string]any)
				if backend["name"] == "provider-"+provider {
					return fmt.Errorf("provider backend rule still draining")
				}
			}
		}
		var dep appsv1.Deployment
		if err := r.Get(ctx, extDeployment, tenantNamespace, &dep); err != nil {
			return err
		}
		for _, volume := range dep.Spec.Template.Spec.Volumes {
			if volume.Secret != nil && volume.Secret.SecretName == secret {
				return fmt.Errorf("credential Secret still mounted")
			}
			if volume.Projected != nil {
				for _, source := range volume.Projected.Sources {
					if source.Secret != nil && source.Secret.Name == secret {
						return fmt.Errorf("credential still projected")
					}
				}
			}
		}
		if err := waitDeploymentRolledOut(ctx, c, tenantNamespace, extDeployment, 10*time.Second); err != nil {
			return err
		}
		raw, err := funcs.ExecInDeployment(ctx, c, tenantNamespace, extDeployment, "cat", "/etc/praxis/extproc.yaml")
		if err != nil {
			return err
		}
		if strings.Contains(raw, secret) || strings.Contains(raw, "provider-"+provider) {
			return fmt.Errorf("mounted runtime retains removed binding")
		}
		// The source Secret belongs to the test, not the controller. It must survive
		// removal from the runtime, ready for an explicit later rebind.
		var source corev1.Secret
		return r.Get(ctx, secret, tenantNamespace, &source)
	})
}
