//go:build e2e

package kindenv

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	inferencev1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/inference/v1alpha1"
	"github.com/praxis-proxy/dockyard/funcs"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

func TestWithdrawalMatrix(t *testing.T) {
	testenv.Test(t, features.New("zero-weight withdrawal under partial provider failure").Assess("ready, unready, missing and healthy sibling", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
			defer cancel()
			teardownProofStack(cleanup, t, c)
		})
		if err := provisionProofStack(ctx, t, c); err != nil {
			t.Fatal(err)
		}
		trace := gatewayTraceFixture(ctx, t, c)
		p := newTranslationProbe(ctx, t, c)
		p.trace = trace
		var provider inferencev1alpha1.ExternalProvider
		if err := c.Client().Resources().Get(ctx, "provider-proof-b", tenantNamespace, &provider); err != nil {
			t.Fatal(err)
		}
		restoreProvider := func(ctx context.Context) error {
			copy := provider.DeepCopy()
			copy.ResourceVersion = ""
			copy.UID = ""
			copy.Finalizers = nil
			copy.ManagedFields = nil
			copy.Status = inferencev1alpha1.ExternalProviderStatus{}
			if err := c.Client().Resources().Create(ctx, copy); err != nil && !apierrors.IsAlreadyExists(err) {
				return err
			}
			return setSecretKey(ctx, c, tenantNamespace, "provider-proof-b-credentials", "api-key", "proof-key-provider-proof-b")
		}
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
			defer cancel()
			if err := restoreProvider(cleanup); err != nil {
				t.Errorf("restore provider B: %v", err)
			}
		})
		for _, mode := range []string{"ready", "unready", "missing"} {
			t.Run(mode, func(t *testing.T) {
				t.Cleanup(func() {
					cleanup, cancel := context.WithTimeout(context.Background(), 6*time.Minute)
					defer cancel()
					if err := restoreProvider(cleanup); err != nil {
						t.Errorf("restore %s provider fixture: %v", mode, err)
						return
					}
					if err := setProofWeights(cleanup, c, [3]int{1, 1, 1}); err != nil {
						t.Errorf("restore %s weights: %v", mode, err)
						return
					}
					if err := waitOverlayCandidates(cleanup, c, []string{"provider-provider-proof-a", "provider-provider-proof-b", "provider-provider-proof-c"}, 3*time.Minute); err != nil {
						t.Errorf("restore %s serving baseline: %v", mode, err)
					}
				})
				if err := setProofWeights(ctx, c, [3]int{1, 1, 1}); err != nil {
					t.Fatal(err)
				}
				want := []string{"provider-provider-proof-a", "provider-provider-proof-b", "provider-provider-proof-c"}
				if mode == "unready" {
					if err := clearSecretKey(ctx, c, tenantNamespace, "provider-proof-b-credentials", "api-key"); err != nil {
						t.Fatal(err)
					}
					if err := waitExternalProviderNotReady(ctx, c, "provider-proof-b", 2*time.Minute); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "missing" {
					// A referenced provider is protected by its drain finalizer. Remove
					// the binding first, delete normally, then restore the now-missing
					// reference to exercise partial readiness without bypassing cleanup.
					if err := updateDemoModelRefs(ctx, c, []inferencev1alpha1.ExternalProviderRef{
						translationRef("provider-proof-a", "demo", "openai-chat", "/v1/chat/completions", 1),
						translationRef("provider-proof-c", "demo", "openai-chat", "/v1/chat/completions", 1),
					}); err != nil {
						t.Fatal(err)
					}
					if err := waitRuntimeProviderAbsent(ctx, c, provider.Name, "provider-proof-b-credentials"); err != nil {
						t.Fatal(err)
					}
					if err := deleteExternalProvider(ctx, c, provider.Name); err != nil {
						t.Fatal(err)
					}
					if err := setProofWeights(ctx, c, [3]int{1, 1, 1}); err != nil {
						t.Fatal(err)
					}
				}
				if mode != "ready" {
					want = []string{"provider-provider-proof-a", "provider-provider-proof-c"}
				}
				if err := waitOverlayCandidates(ctx, c, want, 3*time.Minute); err != nil {
					t.Fatal(err)
				}
				t.Log("serving baseline converged; checking provider receipt")
				assertProofRequest(t, p, demoChatPath, "demo", 200)
				route, err := modelRouteName(ctx, c)
				if err != nil {
					t.Fatal(err)
				}
				if err := setProofWeights(ctx, c, [3]int{}); err != nil {
					t.Fatal(err)
				}
				if err := waitModelWithdrawn(ctx, c, route, 8*time.Minute); err != nil {
					t.Fatal(err)
				}
				t.Log("model withdrawn and route removed; checking auth rejection and absence of provider receipts")
				assertNoModelCandidates(ctx, t, c, externalModelName)
				// MaaS rejects inference once the subscription's last healthy model
				// is withdrawn. Verify that specific auth failure, not an arbitrary 4xx.
				assertProofRequest(t, p, demoChatPath, "demo", 403)
				if err := restoreProvider(ctx); err != nil {
					t.Fatal(err)
				}
				if err := setProofWeights(ctx, c, [3]int{1, 1, 1}); err != nil {
					t.Fatal(err)
				}
				if err := waitOverlayCandidates(ctx, c, []string{"provider-provider-proof-a", "provider-provider-proof-b", "provider-provider-proof-c"}, 3*time.Minute); err != nil {
					t.Fatal(err)
				}
				t.Log("recovery converged; checking provider receipt")
				assertProofRequest(t, p, demoChatPath, "demo", 200)
			})
		}
		t.Run("healthy-sibling", func(t *testing.T) {
			provisionSibling(ctx, t, c)
			// The sibling setup updates the subscription before this key is minted.
			siblingClient := newTranslationProbe(ctx, t, c)
			siblingClient.trace = trace
			siblingPath := "/" + tenantNamespace + "/healthy-sibling/v1/chat/completions"
			assertProofRequest(t, siblingClient, siblingPath, "healthy-sibling", 200)
			route, err := modelRouteName(ctx, c)
			if err != nil {
				t.Fatal(err)
			}
			if err := setProofWeights(ctx, c, [3]int{}); err != nil {
				t.Fatal(err)
			}
			if err := waitModelWithdrawn(ctx, c, route, 8*time.Minute); err != nil {
				t.Fatal(err)
			}
			assertNoModelCandidates(ctx, t, c, externalModelName)
			if err := waitOverlayCandidates(ctx, c, []string{"provider-provider-proof-a"}, 3*time.Minute); err != nil {
				t.Fatal(err)
			}
			assertProofRequest(t, p, demoChatPath, "demo", 404)
			assertProofRequest(t, siblingClient, siblingPath, "healthy-sibling", 200)
			// Restore the primary before sibling finalization touches tenant routing state.
			if err := setProofWeights(ctx, c, [3]int{1, 1, 1}); err != nil {
				t.Fatal(err)
			}
			if err := waitOverlayCandidates(ctx, c, []string{"provider-provider-proof-a", "provider-provider-proof-b", "provider-provider-proof-c"}, 3*time.Minute); err != nil {
				t.Fatal(err)
			}
			assertProofRequest(t, p, demoChatPath, "demo", 200)
		})
		return ctx
	}).Feature())
}

func assertNoModelCandidates(ctx context.Context, t *testing.T, c *envconf.Config, model string) {
	t.Helper()
	if err := funcs.Retry(ctx, 3*time.Minute, time.Second, "model removed from overlay", func(ctx context.Context) error {
		raw, err := overlayContent(ctx, c)
		// The controller deletes the overlay entirely when the tenant has no
		// remaining routes. A sibling instead leaves a reduced candidate set.
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		var wire struct {
			Overlay struct {
				Candidates []struct {
					StableID string `json:"stable_id"`
				} `json:"candidates"`
			} `json:"overlay"`
		}
		if err := json.Unmarshal([]byte(raw), &wire); err != nil {
			return err
		}
		for _, candidate := range wire.Overlay.Candidates {
			if strings.HasPrefix(candidate.StableID, model+"/") {
				return fmt.Errorf("model candidate remains")
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func assertProofRequest(t *testing.T, p *translationProbe, path, model string, status int) {
	t.Helper()
	if status == http.StatusForbidden {
		if err := funcs.Retry(p.ctx, 3*time.Minute, time.Second, "withdrawn subscription Failed", func(ctx context.Context) error {
			subscription := &unstructured.Unstructured{}
			subscription.SetAPIVersion("maas.opendatahub.io/v1alpha1")
			subscription.SetKind("MaaSSubscription")
			if err := p.c.Client().Resources().Get(ctx, keySubscription, tenantNamespace, subscription); err != nil {
				return err
			}
			phase, _, _ := unstructured.NestedString(subscription.Object, "status", "phase")
			if phase != "Failed" {
				return fmt.Errorf("subscription phase=%q, want Failed after its last model withdrew", phase)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	body := chatBody("withdrawal")
	body["model"] = model
	resp, id := p.request(t, path, body, true)
	raw := readResponse(t, resp, resp.StatusCode)
	rejectionMessage := "subscription is in Failed phase"
	if status == http.StatusNotFound && resp.StatusCode == http.StatusForbidden {
		// With a healthy sibling MaaS keeps the subscription Degraded. It may
		// reject the withdrawn model before routing because that model's TRLP
		// lost its target. Only this specific, independently observed condition
		// can replace the no-route 404; unrelated authorization failures fail.
		subscription := &unstructured.Unstructured{}
		subscription.SetAPIVersion("maas.opendatahub.io/v1alpha1")
		subscription.SetKind("MaaSSubscription")
		if err := p.c.Client().Resources().Get(p.ctx, keySubscription, tenantNamespace, subscription); err != nil {
			t.Fatal(err)
		}
		phase, _, _ := unstructured.NestedString(subscription.Object, "status", "phase")
		policies, _, _ := unstructured.NestedSlice(subscription.Object, "status", "tokenRateLimitStatuses")
		unavailable := false
		for _, item := range policies {
			policy, _ := item.(map[string]any)
			if policy["model"] == model && policy["ready"] == false {
				unavailable = true
			}
		}
		if phase == "Degraded" && unavailable {
			status = http.StatusForbidden
			rejectionMessage = "subscription rate limiting policies are not ready"
		}
	}
	if resp.StatusCode != status {
		if p.trace != nil {
			t.Logf("withdrawal probe gateway trace: %+v", p.trace(t, id))
		}
		t.Fatalf("status=%d want=%d", resp.StatusCode, status)
	}
	if status == http.StatusForbidden {
		var rejection struct {
			Error struct {
				Type    string `json:"type"`
				Message string `json:"message"`
				Code    int    `json:"code"`
			} `json:"error"`
		}
		if err := json.Unmarshal(raw, &rejection); err != nil || rejection.Error.Type != "authorization_error" || rejection.Error.Code != 403 || !strings.Contains(rejection.Error.Message, rejectionMessage) {
			t.Fatal("withdrawal was not rejected for the observed subscription condition")
		}
	}
	var receipts []recorderObservation
	for _, suffix := range []string{"a", "b", "c"} {
		service := "provider-proof-" + suffix + "-ext"
		fwd, err := funcs.PortForwardService(p.ctx, p.c, apiNamespace, service, 8443)
		if err != nil {
			t.Fatal(err)
		}
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(p.ca)
		transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: service + ".maas-system.svc.cluster.local"}}
		client := &http.Client{Timeout: 15 * time.Second, Transport: transport}
		req, err := http.NewRequestWithContext(p.ctx, http.MethodGet, fwd.URL("https")+"/__test/observations", nil)
		if err != nil {
			t.Fatal(err)
		}
		observationResp, err := client.Do(req)
		if err != nil {
			fwd.Close()
			t.Fatal(err)
		}
		data, err := io.ReadAll(observationResp.Body)
		_ = observationResp.Body.Close()
		transport.CloseIdleConnections()
		fwd.Close()
		if err != nil {
			t.Fatal(err)
		}
		if observationResp.StatusCode != 200 {
			t.Fatalf("recorder observations status=%d", observationResp.StatusCode)
		}
		for _, line := range strings.Split(string(data), "\n") {
			if line == "" {
				continue
			}
			var o recorderObservation
			if err := json.Unmarshal([]byte(line), &o); err != nil {
				t.Fatal(err)
			}
			if o.DiagnosticID == id {
				receipts = append(receipts, o)
			}
		}
	}
	if status == http.StatusNotFound || status == http.StatusForbidden {
		if len(receipts) != 0 {
			t.Fatal("withdrawn model contacted provider")
		}
		return
	}
	if len(receipts) != 1 || classifyProof(string(raw)) == "" {
		t.Fatalf("expected exactly one verified provider response and receipt; receipts=%d", len(receipts))
	}
	o := receipts[0]
	if o.Model != model || o.Path != "/v1/chat/completions" || !o.CredentialOK || !o.TLS || !o.SNI || !o.AuthorityOK {
		t.Fatal("provider receipt failed model/transport contract")
	}
}

func provisionSibling(ctx context.Context, t *testing.T, c *envconf.Config) {
	t.Helper()
	r := c.Client().Resources()
	var primary inferencev1alpha1.ExternalModel
	if err := r.Get(ctx, externalModelName, tenantNamespace, &primary); err != nil {
		t.Fatal(err)
	}
	sibling := &inferencev1alpha1.ExternalModel{ObjectMeta: metav1.ObjectMeta{Name: "dockyard-healthy-sibling", Namespace: tenantNamespace}, Spec: *primary.Spec.DeepCopy()}
	sibling.Spec.ModelName = "healthy-sibling"
	sibling.Spec.ExternalProviderRefs = []inferencev1alpha1.ExternalProviderRef{translationRef("provider-proof-a", "healthy-sibling", "openai-chat", "/v1/chat/completions", 1)}
	if err := r.Create(ctx, sibling); err != nil {
		t.Fatal(err)
	}
	sub := &unstructured.Unstructured{}
	sub.SetAPIVersion("maas.opendatahub.io/v1alpha1")
	sub.SetKind("MaaSSubscription")
	if err := r.Get(ctx, keySubscription, tenantNamespace, sub); err != nil {
		t.Fatal(err)
	}
	originalRefs, _, _ := unstructured.NestedSlice(sub.Object, "spec", "modelRefs")
	var created []*unstructured.Unstructured
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
		defer cancel()
		if err := setProofWeights(cleanup, c, [3]int{1, 1, 1}); err != nil {
			t.Errorf("restore primary: %v", err)
		}
		if err := waitOverlayCandidates(cleanup, c, []string{"provider-provider-proof-a", "provider-provider-proof-b", "provider-provider-proof-c"}, 3*time.Minute); err != nil {
			t.Errorf("primary recovery: %v", err)
		}
		if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			if err := r.Get(cleanup, keySubscription, tenantNamespace, sub); err != nil {
				return err
			}
			_ = unstructured.SetNestedSlice(sub.Object, originalRefs, "spec", "modelRefs")
			return r.Update(cleanup, sub)
		}); err != nil {
			t.Errorf("restore subscription: %v", err)
		}
		for _, obj := range created {
			if err := r.Delete(cleanup, obj); err != nil {
				t.Errorf("delete sibling access: %v", err)
			}
		}
		if err := r.Delete(cleanup, sibling); err != nil {
			t.Errorf("delete sibling: %v", err)
		}
		if err := funcs.Retry(cleanup, 8*time.Minute, time.Second, "sibling finalized", func(ctx context.Context) error {
			var live inferencev1alpha1.ExternalModel
			err := r.Get(ctx, sibling.Name, sibling.Namespace, &live)
			if apierrors.IsNotFound(err) {
				return nil
			}
			if err != nil {
				return err
			}
			return fmt.Errorf("sibling still exists")
		}); err != nil {
			t.Errorf("finalize sibling: %v", err)
		}
	})
	for kind, spec := range map[string]map[string]any{
		"MaaSModelRef":   {"modelRef": map[string]any{"kind": "ExternalModel", "name": sibling.Name}},
		"MaaSAuthPolicy": {"modelRefs": []any{map[string]any{"name": sibling.Name, "namespace": tenantNamespace}}, "subjects": map[string]any{"users": []any{"kind-user"}}},
	} {
		obj := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "maas.opendatahub.io/v1alpha1", "kind": kind, "metadata": map[string]any{"name": sibling.Name, "namespace": tenantNamespace}, "spec": spec}}
		if err := r.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
		created = append(created, obj)
	}
	refs := append(originalRefs, map[string]any{"name": sibling.Name, "namespace": tenantNamespace, "tokenRateLimits": []any{map[string]any{"limit": int64(10000), "window": "1m"}}})
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := r.Get(ctx, keySubscription, tenantNamespace, sub); err != nil {
			return err
		}
		_ = unstructured.SetNestedSlice(sub.Object, refs, "spec", "modelRefs")
		return r.Update(ctx, sub)
	}); err != nil {
		t.Fatal(err)
	}
	if err := funcs.Retry(ctx, 3*time.Minute, 2*time.Second, "sibling model and authorization ready", func(ctx context.Context) error {
		if err := r.Get(ctx, sibling.Name, tenantNamespace, sibling); err != nil {
			return err
		}
		if sibling.Status.Phase != "Ready" || sibling.Status.ObservedGeneration != sibling.Generation {
			return fmt.Errorf("sibling not Ready")
		}
		if err := namedModelRouteReady(ctx, c, sibling.Name); err != nil {
			return err
		}
		for _, obj := range created {
			if err := r.Get(ctx, obj.GetName(), tenantNamespace, obj); err != nil {
				return err
			}
			conditions, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
			ready := false
			for _, item := range conditions {
				cond, _ := item.(map[string]any)
				if cond["type"] == "Ready" && cond["status"] == "True" {
					ready = true
				}
			}
			if !ready {
				return fmt.Errorf("%s not Ready", obj.GetKind())
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	stable := 0
	if err := funcs.Retry(ctx, 3*time.Minute, 2*time.Second, "sibling candidate serving", func(ctx context.Context) error {
		raw, err := overlayContent(ctx, c)
		if err != nil {
			return err
		}
		var wire struct {
			Overlay struct {
				Candidates []struct {
					StableID string `json:"stable_id"`
				} `json:"candidates"`
			} `json:"overlay"`
		}
		if err := json.Unmarshal([]byte(raw), &wire); err != nil {
			return err
		}
		count := 0
		for _, candidate := range wire.Overlay.Candidates {
			if candidate.StableID == sibling.Name+"/provider-provider-proof-a" {
				count++
			}
		}
		state, err := readOverlayState(ctx, c)
		if err != nil {
			return err
		}
		if count != 1 || state.declared == "" || state.declared != state.recomputed || state.declared != state.mounted || state.declared != state.accepted || state.declared != state.serving {
			stable = 0
			return fmt.Errorf("sibling candidate has not converged through publication, mount and serving")
		}
		stable++
		if stable < 2 {
			return fmt.Errorf("waiting for two sibling serving samples")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
