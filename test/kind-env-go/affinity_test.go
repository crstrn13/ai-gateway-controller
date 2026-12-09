//go:build e2e

package kindenv

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/praxis-proxy/dockyard/funcs"
	"github.com/praxis-proxy/dockyard/gateway"
	"github.com/praxis-proxy/dockyard/stats"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

func TestEqualSelectionAndAffinity(t *testing.T) {
	testenv.Test(t, features.New("equal selection and session affinity").Assess("independent samples and sticky sessions", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
			defer cancel()
			teardownProofStack(cleanup, t, c)
		})
		if err := provisionProofStack(ctx, t, c); err != nil {
			t.Fatal(err)
		}
		if err := setProofWeights(ctx, c, [3]int{1, 1, 0}); err != nil {
			t.Fatal(err)
		}
		if err := waitOverlayCandidates(ctx, c, []string{"provider-provider-proof-a", "provider-provider-proof-b"}, 3*time.Minute); err != nil {
			t.Fatal(err)
		}
		enableAffinityFixture(ctx, t, c)
		trace := gatewayTraceFixture(ctx, t, c)
		p := newTranslationProbe(ctx, t, c)
		client := gateway.New(p.url, gateway.WithBearer(p.key), gateway.WithTimeout(30*time.Second))
		for i := 1; i <= 2; i++ {
			t.Run(fmt.Sprintf("sample-%d", i), func(t *testing.T) {
				counts := sampleProofSplit(ctx, client, demoChatPath, 100)
				fits, ok, result := stats.FitsDistribution(counts, map[string]int{"a": 1, "b": 1}, statisticalAlpha)
				if counts["failed"] != 0 || counts["c"] != 0 || !fits || !ok {
					t.Fatalf("equal sample=%v chi-square=%.3f", counts, result.Statistic)
				}
			})
		}
		sessions := map[string]string{}
		sequence := 0
		requestSession := func(t *testing.T, session, header string) string {
			sequence++
			id := fmt.Sprintf("affinity-%d-%d", time.Now().UnixNano(), sequence)
			resp, err := client.Post(ctx, demoChatPath, chatBody("affinity"), gateway.Header(header, session), gateway.Header("x-ipp-diagnostic-id", id))
			if err != nil {
				t.Fatal(err)
			}
			provider := classifyProof(resp.String())
			if resp.StatusCode != 200 || (provider != "a" && provider != "b") {
				t.Fatal("affinity request failed transport/provider attribution")
			}
			event := trace(t, id)
			if event.Status != "200" || event.SessionHash != fmt.Sprintf("%x", sha256.Sum256([]byte(session))) {
				t.Fatal("gateway did not observe the expected session header for this request")
			}
			return provider
		}
		for i := 0; i < 60 && len(sessions) < 2; i++ {
			session := fmt.Sprintf("dockyard-affinity-%d", i)
			provider := requestSession(t, session, "X-Session-ID")
			sessions[provider] = session
		}
		if len(sessions) != 2 {
			t.Fatal("could not bind a session to each provider in 60 attempts")
		}
		for provider, session := range sessions {
			t.Run("sticky-"+provider, func(t *testing.T) {
				for i := 0; i < 10; i++ {
					if requestSession(t, session, "x-session-id") != provider {
						t.Fatalf("request %d lost affinity to %s", i, provider)
					}
				}
			})
		}
		return ctx
	}).Feature())
}

func enableAffinityFixture(ctx context.Context, t *testing.T, c *envconf.Config) {
	t.Helper()
	r := c.Client().Resources()
	var controller appsv1.Deployment
	if err := r.Get(ctx, ippControllerName, ippControllerNamespace, &controller); err != nil {
		t.Fatal(err)
	}
	state := &ippMigrationState{c: c, controller: controller}
	var original corev1.ConfigMap
	const name = "payload-processing-external-model-plugins"
	if err := r.Get(ctx, name, tenantNamespace, &original); err != nil {
		t.Fatal(err)
	}
	var dep appsv1.Deployment
	if err := r.Get(ctx, extDeployment, tenantNamespace, &dep); err != nil {
		t.Fatal(err)
	}
	const hashAnnotation = "ai-gateway-controller.opendatahub.io/extproc-config-sha256"
	originalHash := dep.Spec.Template.Annotations[hashAnnotation]
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
		defer cancel()
		if err := setRuntimeConfig(cleanup, c, name, original.Data["extproc.yaml"], originalHash); err != nil {
			t.Errorf("restore affinity config: %v", err)
		}
		if err := state.scaleController(cleanup, controller.Spec.Replicas); err != nil {
			t.Errorf("resume controller: %v", err)
		}
		if err := waitDeploymentRolledOut(cleanup, c, tenantNamespace, extDeployment, 3*time.Minute); err != nil {
			t.Errorf("restore ExtProc: %v", err)
		}
	})
	if err := state.scaleController(ctx, new(int32)); err != nil {
		t.Fatal(err)
	}
	raw := original.Data["extproc.yaml"]
	const reload = "        reload: {enabled: true, debounce_ms: 500}\n"
	if strings.Count(raw, reload) != 1 {
		t.Fatal("expected one intelligent-route reload setting")
	}
	raw = strings.Replace(raw, reload, reload+"        session_affinity: {enabled: true, header: x-session-id, ttl_secs: 3600}\n", 1)
	digest := fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
	if err := setRuntimeConfig(ctx, c, name, raw, digest); err != nil {
		t.Fatal(err)
	}
	if err := waitDeploymentRolledOut(ctx, c, tenantNamespace, extDeployment, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	mounted, err := funcs.ExecInDeployment(ctx, c, tenantNamespace, extDeployment, "cat", "/etc/praxis/extproc.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if mounted != raw {
		t.Fatal("affinity mounted config differs from test configuration")
	}
}

func setRuntimeConfig(ctx context.Context, c *envconf.Config, name, raw, digest string) error {
	r := c.Client().Resources()
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cm corev1.ConfigMap
		if err := r.Get(ctx, name, tenantNamespace, &cm); err != nil {
			return err
		}
		cm.Data["extproc.yaml"] = raw
		return r.Update(ctx, &cm)
	}); err != nil {
		return err
	}
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var dep appsv1.Deployment
		if err := r.Get(ctx, extDeployment, tenantNamespace, &dep); err != nil {
			return err
		}
		if dep.Spec.Template.Annotations == nil {
			dep.Spec.Template.Annotations = map[string]string{}
		}
		dep.Spec.Template.Annotations["ai-gateway-controller.opendatahub.io/extproc-config-sha256"] = digest
		return r.Update(ctx, &dep)
	})
}
