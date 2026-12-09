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
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"

	"github.com/praxis-proxy/dockyard/funcs"
	"github.com/praxis-proxy/dockyard/gateway"
)

// Core routing qualification checks authentication, provider attribution, caller
// selection spoof resistance and unknown models. Dockyard port-forwards the API
// and gateway; key minting verifies the API's certificate against the run-owned CA.
const (
	tenantNamespace = "models-as-a-service"
	// gatewayService is the istio-provisioned Service for the Gateway (<name>-istio),
	// which e2e-extproc.sh port-forwards on :80 — not the Gateway object's own name.
	gatewayService    = "maas-default-gateway-istio"
	gatewayHTTPPort   = 80
	maasAPIService    = "maas-api"
	maasAPIHTTPSPort  = 8443
	maasAPIServerName = "maas-api.maas-system.svc.cluster.local"
	keySubscription   = "kind-e2e-subscription"
)

func TestExtProcRouting(t *testing.T) {
	f := features.New("ExtProc routing: auth gate, provider request, unknown model").
		Assess("gateway returns 401/200/404 for the core request matrix", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
			// Port-forward the maas-api (HTTPS) and mint an ephemeral key.
			apiFwd, err := funcs.PortForwardService(ctx, c, "maas-system", maasAPIService, maasAPIHTTPSPort)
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

			// Port-forward the gateway (HTTP) and drive the request matrix.
			gwFwd, err := funcs.PortForwardService(ctx, c, "maas-system", gatewayService, gatewayHTTPPort)
			if err != nil {
				t.Fatalf("port-forward gateway: %v", err)
			}
			defer gwFwd.Close()

			unauth := gateway.New(gwFwd.URL("http"))
			authed := gateway.New(gwFwd.URL("http"), gateway.WithBearer(key))
			demoPath := "/" + tenantNamespace + "/demo/v1/chat/completions"
			chat := gateway.ChatRequest{Model: "demo", Messages: gateway.User("hello")}

			// 10. No credential → 401.
			assertStatus(t, postChat(ctx, t, unauth, demoPath, chat), http.StatusUnauthorized, "unauthenticated")

			// 11/12. Authorized request → 200, attributed to katan-a (provider A).
			a := postChat(ctx, t, authed, demoPath, chat)
			assertStatus(t, a, http.StatusOK, "provider_a_request")
			assertBackend(t, a, "katan-a-", "katan-b-")

			// 13/14. A caller-supplied routing candidate must be ignored (still katan-a).
			spoof := postChat(ctx, t, authed, demoPath, chat, gateway.Header("x-ai-routing-candidate", "provider-provider-b"))
			assertStatus(t, spoof, http.StatusOK, "caller_selection_spoof")
			assertBackend(t, spoof, "katan-a-", "katan-b-")

			// 16. Unknown model → 404.
			unknown := postChat(ctx, t, authed, "/"+tenantNamespace+"/unknown-model/v1/chat/completions",
				gateway.ChatRequest{Model: "unknown-model", Messages: gateway.User("hello")})
			assertStatus(t, unknown, http.StatusNotFound, "unknown_model")
			return ctx
		}).
		Feature()
	testenv.Test(t, f)
}

// postChat POSTs a chat request to path and returns the response (fatal on transport error).
func postChat(ctx context.Context, t *testing.T, c *gateway.Client, path string, req gateway.ChatRequest, opts ...gateway.RequestOption) *gateway.Response {
	t.Helper()
	resp, err := c.Post(ctx, path, chatPayload(req), opts...)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	return resp
}

// assertStatus checks an HTTP status code.
func assertStatus(t *testing.T, r *gateway.Response, want int, name string) {
	t.Helper()
	if r.StatusCode != want {
		t.Errorf("%s: status = %d, want %d (body: %s)", name, r.StatusCode, want, truncate(r.String(), 200))
	}
}

// assertBackend checks the response body was stamped by the expected katan backend
// (wantMarker present, otherMarker absent) — the e2e-extproc.sh attribution contract.
func assertBackend(t *testing.T, r *gateway.Response, wantMarker, otherMarker string) {
	t.Helper()
	body := r.String()
	if !strings.Contains(body, wantMarker) || strings.Contains(body, otherMarker) {
		t.Errorf("attribution: want %q present and %q absent", wantMarker, otherMarker)
	}
}

func chatPayload(r gateway.ChatRequest) map[string]any {
	msgs := make([]map[string]any, len(r.Messages))
	for i, m := range r.Messages {
		msgs[i] = map[string]any{"role": m.Role, "content": m.Content}
	}
	return map[string]any{"model": r.Model, "messages": msgs}
}

// runOwnedCA reads the run-owned CA PEM from the Authorino CA ConfigMap.
func runOwnedCA(ctx context.Context, c *envconf.Config) ([]byte, error) {
	var cm corev1.ConfigMap
	if err := c.Client().Resources().Get(ctx, "authorino-maas-api-ca", "kuadrant-system", &cm); err != nil {
		return nil, err
	}
	ca := cm.Data["ca.crt"]
	if ca == "" {
		return nil, fmt.Errorf("authorino-maas-api-ca has no ca.crt")
	}
	return []byte(ca), nil
}

// mintMaaSKey creates an ephemeral MaaS API key over the maas-api HTTPS port-forward,
// verifying the server cert against the run-owned CA (SNI pinned to the Service DNS).
func mintMaaSKey(ctx context.Context, t *testing.T, c *envconf.Config, apiAddr string, caPEM []byte) (string, error) {
	if err := funcs.Retry(ctx, 3*time.Minute, time.Second, "subscription ready for key minting", func(ctx context.Context) error {
		sub := &unstructured.Unstructured{}
		sub.SetGroupVersionKind(maasSubscriptionGVK)
		if err := c.Client().Resources().Get(ctx, keySubscription, tenantNamespace, sub); err != nil {
			return err
		}
		phase, _, _ := unstructured.NestedString(sub.Object, "status", "phase")
		conditions, _, _ := unstructured.NestedSlice(sub.Object, "status", "conditions")
		for _, raw := range conditions {
			condition, _ := raw.(map[string]any)
			if phase == "Active" && condition["type"] == "Ready" && condition["status"] == "True" && condition["observedGeneration"] == sub.GetGeneration() {
				return nil
			}
		}
		return fmt.Errorf("subscription has not reached current-generation Active/Ready")
	}); err != nil {
		return "", err
	}
	client, err := maasAPIClient(caPEM)
	if err != nil {
		return "", err
	}
	id, key, err := createMaaSKey(ctx, client, apiAddr)
	if err != nil {
		return "", err
	}
	if id == "" || key == "" {
		return "", fmt.Errorf("key response lacks id or value")
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		fwd, err := funcs.PortForwardService(cleanup, c, apiNamespace, maasAPIService, maasAPIHTTPSPort)
		if err != nil {
			t.Errorf("key revocation port-forward: %v", err)
			return
		}
		defer fwd.Close()
		status, err := revokeMaaSKey(cleanup, client, fwd.Addr(), id)
		if err != nil || (status != 200 && status != 204 && status != 404) {
			t.Errorf("key revocation failed: status=%d error=%v", status, err)
		}
	})
	return key, nil
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}
