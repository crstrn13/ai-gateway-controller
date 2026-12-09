//go:build e2e

package kindenv

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/opendatahub-io/ai-gateway-controller/pkg/envelope"
	"github.com/praxis-proxy/dockyard/funcs"
	"github.com/praxis-proxy/dockyard/gateway"
)

// Invalid mounted content must be rejected while the prior accepted snapshot
// continues serving. Restoring valid content then reconverges all digests.
func TestLastKnownGood(t *testing.T) {
	f := features.New("Last-known-good: invalid overlay keeps the last valid revision serving").
		Assess("invalid mounted overlay is rejected while the prior revision serves, then recovers", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			apiFwd, err := funcs.PortForwardService(ctx, c, apiNamespace, maasAPIService, maasAPIHTTPSPort)
			if err != nil {
				t.Fatalf("port-forward maas-api: %v", err)
			}
			defer apiFwd.Close()
			caPEM, err := runOwnedCA(ctx, c)
			if err != nil {
				t.Fatalf("read run-owned CA: %v", err)
			}
			key, err := mintMaaSKey(ctx, t, c, apiFwd.Addr(), caPEM)
			if err != nil {
				t.Fatalf("mint MaaS key: %v", err)
			}
			gwFwd, err := funcs.PortForwardService(ctx, c, apiNamespace, gatewayService, gatewayHTTPPort)
			if err != nil {
				t.Fatalf("port-forward gateway: %v", err)
			}
			defer gwFwd.Close()
			authed := gateway.New(gwFwd.URL("http"), gateway.WithBearer(key))
			demoPath := "/" + tenantNamespace + "/demo/v1/chat/completions"
			chat := gateway.ChatRequest{Model: "demo", Messages: gateway.User("hello")}

			// Precondition: converged on provider-a. Capture the valid content + digest.
			if err := waitOverlay(ctx, c, "a", 2*time.Minute); err != nil {
				t.Fatalf("precondition overlay on provider-a: %v", err)
			}
			validContent, err := overlayContent(ctx, c)
			if err != nil {
				t.Fatalf("read valid overlay content: %v", err)
			}
			validDigest, err := envelope.ComputeDigestFromWire([]byte(validContent))
			if err != nil {
				t.Fatalf("recompute valid digest: %v", err)
			}

			// Always restore the valid overlay content, whatever happens.
			defer func() {
				if err := setOverlayContent(ctx, c, validContent); err != nil {
					t.Errorf("restore valid overlay content: %v", err)
					return
				}
				if err := waitOverlay(ctx, c, "a", 2*time.Minute); err != nil {
					t.Errorf("recover overlay on provider-a: %v", err)
				}
			}()

			injectedAt := time.Now()
			if err := setOverlayContent(ctx, c, "{invalid-overlay"); err != nil {
				t.Fatalf("write invalid overlay: %v", err)
			}
			if err := waitLastKnownGood(ctx, c, validDigest, injectedAt, 3*time.Minute); err != nil {
				t.Fatalf("did not hold last-known-good: %v", err)
			}
			lkg := postChat(ctx, t, authed, demoPath, chat)
			assertStatus(t, lkg, http.StatusOK, "last_known_good")
			if classifyKatan(lkg.String()) != "a" {
				t.Error("last-known-good request did not reach the prior provider A")
			}

			// 23 is asserted by the deferred restore + overlay re-convergence on A.
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

// overlayContent returns the current routing-overlay.json payload from the ConfigMap.
func overlayContent(ctx context.Context, c *envconf.Config) (string, error) {
	var cm corev1.ConfigMap
	if err := c.Client().Resources().Get(ctx, overlayConfigMap, tenantNamespace, &cm); err != nil {
		return "", err
	}
	return cm.Data[overlayContentKey], nil
}

// setOverlayContent overwrites the routing-overlay.json payload (retry-on-conflict).
func setOverlayContent(ctx context.Context, c *envconf.Config, content string) error {
	r := c.Client().Resources()
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var cm corev1.ConfigMap
		if err := r.Get(ctx, overlayConfigMap, tenantNamespace, &cm); err != nil {
			return err
		}
		if cm.Data == nil {
			cm.Data = map[string]string{}
		}
		cm.Data[overlayContentKey] = content
		return r.Update(ctx, &cm)
	})
}

// Require a rejection emitted after this injection, with invalid bytes actually
// mounted. A stale valid projection cannot satisfy the check before kubelet syncs.
func waitLastKnownGood(ctx context.Context, c *envconf.Config, expectedDigest string, injectedAt time.Time, timeout time.Duration) error {
	stable := 0
	return funcs.Retry(ctx, timeout, 2*time.Second, "last-known-good rejection", func(ctx context.Context) error {
		mounted, err := funcs.ExecInDeployment(ctx, c, tenantNamespace, extDeployment, "cat", overlayMountPath)
		if err != nil {
			return err
		}
		if strings.TrimSpace(mounted) != "{invalid-overlay" {
			stable = 0
			return fmt.Errorf("invalid overlay is not yet mounted")
		}
		logs, err := funcs.DeploymentLogs(ctx, c, tenantNamespace, extDeployment, "", 200)
		if err != nil {
			return err
		}
		accepted, serving := lastRevisions(logs)
		rejected := false
		for _, line := range strings.Split(logs, "\n") {
			line = ansiRE.ReplaceAllString(line, "")
			fields := strings.Fields(line)
			if len(fields) == 0 {
				continue
			}
			at, err := time.Parse(time.RFC3339Nano, fields[0])
			if err == nil && !at.Before(injectedAt) && strings.Contains(line, "overlay reload failed") && strings.Contains(line, "retained_serving_revision="+expectedDigest) {
				rejected = true
			}
		}
		if !rejected || accepted != expectedDigest || serving != expectedDigest {
			stable = 0
			return fmt.Errorf("fresh rejection=%v accepted=%s serving=%s", rejected, accepted, serving)
		}
		stable++
		if stable >= 2 {
			return nil
		}
		return fmt.Errorf("waiting for two stable retained-snapshot samples")
	})
}
