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

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/e2e-framework/pkg/envconf"

	inferencev1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/inference/v1alpha1"
	"github.com/praxis-proxy/dockyard/funcs"
)

// Shared fixtures for deterministic provider-aware translation qualification.
const (
	translationBackendDeploy     = "api-translation-provider-aware-mock"
	openaiTranslationProvider    = "api-translation-openai"
	anthropicTranslationProvider = "api-translation-anthropic"
	bedrockTranslationProvider   = "api-translation-bedrock-mantle"
)

type translationProvider struct {
	name, provider, endpoint, secret string
}

var translationProviders = []translationProvider{
	{openaiTranslationProvider, "openai", "provider-translation-openai-ext.maas-system.svc.cluster.local", "api-translation-openai-credentials"},
	{anthropicTranslationProvider, "anthropic", "provider-translation-ext.maas-system.svc.cluster.local", "api-translation-anthropic-credentials"},
	{bedrockTranslationProvider, "bedrock-openai", "provider-translation-bedrock-ext.maas-system.svc.cluster.local", "api-translation-bedrock-credentials"},
}

// translationClientSetup port-forwards the maas-api, reads the run CA, and mints a key,
// returning the open forward (caller closes), the CA PEM, and the bearer key.
func translationClientSetup(ctx context.Context, t *testing.T, c *envconf.Config) (*funcs.ForwardedPort, []byte, string) {
	t.Helper()
	apiFwd, err := funcs.PortForwardService(ctx, c, apiNamespace, maasAPIService, maasAPIHTTPSPort)
	if err != nil {
		t.Fatalf("port-forward maas-api: %v", err)
	}
	caPEM, err := runOwnedCA(ctx, c)
	if err != nil {
		apiFwd.Close()
		t.Fatalf("read run-owned CA: %v", err)
	}
	key, err := mintMaaSKey(ctx, t, c, apiFwd.Addr(), caPEM)
	if err != nil {
		apiFwd.Close()
		t.Fatalf("mint MaaS key: %v", err)
	}
	return apiFwd, caPEM, key
}

// recorderObservation is the subset of the provider-aware recorder's per-request record
// that proves translation correctness on the wire.
type recorderObservation struct {
	Model                string   `json:"model"`
	TLS                  bool     `json:"tls"`
	MessageText          []string `json:"message_text"`
	ToolNames            []string `json:"tool_names"`
	XAPIKeyPresent       bool     `json:"x_api_key_present"`
	AuthorizationPresent bool     `json:"authorization_present"`
	RequestBodyBytes     int      `json:"request_body_bytes"`
	RoutingCandidate     string   `json:"routing_candidate"`
	RoutingRevision      string   `json:"routing_revision"`
	DiagnosticID         string   `json:"diagnostic_id"`
	Provider             string   `json:"provider"`
	Path                 string   `json:"path"`
	CredentialOK         bool     `json:"credential_ok"`
	SNI                  bool     `json:"sni_ok"`
	AuthorityOK          bool     `json:"authority_ok"`
	AnthropicRequestOK   bool     `json:"anthropic_request_ok"`
	AnthropicMaxTokens   int      `json:"anthropic_max_tokens"`
	AnthropicBlockTypes  []string `json:"anthropic_block_types"`
	AnthropicImageSource []string `json:"anthropic_image_source_types"`
	LegacyOptionsAbsent  bool     `json:"legacy_options_absent"`
}

// fetchTranslationObservations reads the provider-aware recorder's NDJSON observation log
// over HTTPS (run-CA-verified, SNI pinned to the recorder's cluster DNS).
func fetchTranslationObservations(ctx context.Context, t *testing.T, c *envconf.Config, caPEM []byte) ([]recorderObservation, error) {
	t.Helper()
	fwd, err := funcs.PortForwardService(ctx, c, apiNamespace, "provider-translation-ext", 8443)
	if err != nil {
		return nil, err
	}
	defer fwd.Close()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("invalid CA PEM")
	}
	client := &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: "provider-translation-ext.maas-system.svc.cluster.local"},
	}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+fwd.Addr()+"/__test/observations", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	var out []recorderObservation
	for _, line := range strings.Split(string(body), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var o recorderObservation
		if err := json.Unmarshal([]byte(line), &o); err != nil {
			return nil, fmt.Errorf("decode recorder receipt: %w", err)
		}
		out = append(out, o)
	}
	return out, nil
}

// --- provisioning ---

func provisionTranslationStack(ctx context.Context, t *testing.T, c *envconf.Config) error {

	// Backend + provider-auth credential secrets (same token both sides).
	for _, p := range translationProviders {
		token := "translation-test-key-" + p.provider
		if err := ensureSecret(ctx, c, tenantNamespace, p.secret, token); err != nil {
			return err
		}
		if err := ensureSecret(ctx, c, apiNamespace, backendSecretName(p.secret), token); err != nil {
			return err
		}
	}
	// Provider-aware recorder backend (Deployment + 3 Services).
	if _, err := recorderManifest("api-translation-provider-aware-backend.yaml")(ctx, c); err != nil {
		return fmt.Errorf("apply backend manifest: %w", err)
	}
	if err := waitDeploymentRolledOut(ctx, c, apiNamespace, translationBackendDeploy, 3*time.Minute); err != nil {
		return fmt.Errorf("translation backend not ready (is %s loaded into kind?): %w", platformImagesFromEnv().providerRecorder, err)
	}
	verifyRuntimeImage(ctx, t, c, apiNamespace, translationBackendDeploy, platformImagesFromEnv().providerRecorder)

	// Three translation ExternalProviders.
	for _, p := range translationProviders {
		if err := ensureExternalProvider(ctx, c, p); err != nil {
			return err
		}
	}
	for _, p := range translationProviders {
		if err := waitExternalProviderReady(ctx, c, p.name, 3*time.Minute); err != nil {
			return err
		}
	}

	// Grant the tenant translation permission.
	if err := setTenantTranslation(ctx, c, true); err != nil {
		return err
	}

	// Rewire demo-model to the translation refs (openai + anthropic).
	if err := setTranslationRefs(ctx, c); err != nil {
		return err
	}
	if err := waitOverlayCandidates(ctx, c, []string{"provider-api-translation-openai", "provider-api-translation-anthropic"}, 3*time.Minute); err != nil {
		return err
	}
	return waitInheritedRouteAuth(ctx, c, "external-model-demo-model", "/models-as-a-service/demo")
}

func teardownTranslationStack(ctx context.Context, t *testing.T, c *envconf.Config) {
	// Restore demo-model to the provider-a baseline the rest of the suite expects.
	if err := restoreDemoModelBaseline(ctx, c); err != nil {
		t.Errorf("restore demo-model: %v", err)
		return
	}
	if err := waitOverlay(ctx, c, "a", 2*time.Minute); err != nil {
		t.Errorf("demo-model did not reconverge on provider-a: %v", err)
		return
	}
	if err := setTenantTranslation(ctx, c, false); err != nil {
		t.Errorf("restore translation permission: %v", err)
	}
	for _, p := range translationProviders {
		if !cleanupProviderFixture(ctx, t, c, p.name, p.secret, backendSecretName(p.secret)) {
			return
		}
	}
	deleteFixture(ctx, t, c, deploymentObj(apiNamespace, translationBackendDeploy))
	for _, svc := range []string{"provider-translation-ext", "provider-translation-openai-ext", "provider-translation-bedrock-ext"} {
		deleteFixture(ctx, t, c, serviceObj(apiNamespace, svc))
	}
	// Ensure the ext-proc is on a single healthy pod before the next test runs.
	if err := waitDeploymentRolledOut(ctx, c, tenantNamespace, extDeployment, 2*time.Minute); err != nil {
		t.Errorf("restore runtime: %v", err)
	}
}

func backendSecretName(providerSecret string) string {
	// api-translation-openai-credentials → api-translation-openai-backend-credential
	return providerSecret[:len(providerSecret)-len("-credentials")] + "-backend-credential"
}

func ensureSecret(ctx context.Context, c *envconf.Config, ns, name, token string) error {
	err := c.Client().Resources().Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns},
		Type:       corev1.SecretTypeOpaque,
		StringData: map[string]string{"api-key": token},
	})
	if apierrors.IsAlreadyExists(err) {
		var existing corev1.Secret
		if err := c.Client().Resources().Get(ctx, name, ns, &existing); err != nil {
			return err
		}
		if string(existing.Data["api-key"]) != token {
			return fmt.Errorf("fixture Secret %s/%s has unexpected credentials", ns, name)
		}
		return nil
	}
	return err
}

func ensureExternalProvider(ctx context.Context, c *envconf.Config, p translationProvider) error {
	ep := &inferencev1alpha1.ExternalProvider{
		ObjectMeta: metav1.ObjectMeta{
			Name: p.name, Namespace: tenantNamespace,
			Labels: map[string]string{"app.kubernetes.io/managed-by": "api-translation-kind-e2e"},
		},
		Spec: inferencev1alpha1.ExternalProviderSpec{
			Provider: p.provider,
			Endpoint: p.endpoint,
			Auth:     inferencev1alpha1.AuthConfig{Type: "apikey", SecretRef: inferencev1alpha1.NameReference{Name: p.secret}},
			Config:   map[string]string{"tls.caCertificates": providerCAPath},
		},
	}
	err := c.Client().Resources().Create(ctx, ep)
	if apierrors.IsAlreadyExists(err) {
		return nil
	}
	return err
}

func deleteExternalProvider(ctx context.Context, c *envconf.Config, name string) error {
	r := c.Client().Resources()
	ep := &inferencev1alpha1.ExternalProvider{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: tenantNamespace}}
	if err := r.Delete(ctx, ep); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	return funcs.Retry(ctx, 8*time.Minute, time.Second, "provider finalization", func(ctx context.Context) error {
		var live inferencev1alpha1.ExternalProvider
		err := r.Get(ctx, name, tenantNamespace, &live)
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("provider %s still finalizing", name)
	})
}

func waitExternalProviderReady(ctx context.Context, c *envconf.Config, name string, timeout time.Duration) error {
	return funcs.Retry(ctx, timeout, 2*time.Second, "ExternalProvider "+name+" Ready", func(ctx context.Context) error {
		var ep inferencev1alpha1.ExternalProvider
		if err := c.Client().Resources().Get(ctx, name, tenantNamespace, &ep); err != nil {
			return err
		} else if ep.Status.Phase != "Ready" {
			return fmt.Errorf("phase = %q", ep.Status.Phase)
		}
		return nil
	})
}

func setTenantTranslation(ctx context.Context, c *envconf.Config, enabled bool) error {
	r := c.Client().Resources()
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		mtc := &unstructured.Unstructured{}
		mtc.SetGroupVersionKind(maasTenantConfigGVKTest)
		if err := r.Get(ctx, tenantConfigName, tenantNamespace, mtc); err != nil {
			return err
		}
		if err := unstructured.SetNestedField(mtc.Object, enabled, "spec", "apiTranslation", "enabled"); err != nil {
			return err
		}
		return r.Update(ctx, mtc)
	})
}

func setTranslationRefs(ctx context.Context, c *envconf.Config) error {
	return updateDemoModelRefs(ctx, c, []inferencev1alpha1.ExternalProviderRef{
		translationRef(openaiTranslationProvider, "mock-openai-model", "openai-chat", "/v1/chat/completions", 1),
		translationRef(anthropicTranslationProvider, "mock-anthropic-model", "messages", "/v1/messages", 1),
	})
}

func restoreDemoModelBaseline(ctx context.Context, c *envconf.Config) error {
	return updateDemoModelRefs(ctx, c, []inferencev1alpha1.ExternalProviderRef{
		translationRef("provider-a", "demo", "openai-chat", "/v1/chat/completions", 1),
		translationRef("provider-b", "demo", "openai-chat", "/v1/chat/completions", 0),
	})
}

func translationRef(provider, targetModel, apiFormat, path string, weight int) inferencev1alpha1.ExternalProviderRef {
	w := weight
	return inferencev1alpha1.ExternalProviderRef{
		Ref:         inferencev1alpha1.ExternalProviderReference{Name: provider},
		TargetModel: targetModel,
		APIFormat:   apiFormat,
		Path:        path,
		Weight:      &w,
	}
}

func updateDemoModelRefs(ctx context.Context, c *envconf.Config, refs []inferencev1alpha1.ExternalProviderRef) error {
	r := c.Client().Resources()
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var em inferencev1alpha1.ExternalModel
		if err := r.Get(ctx, externalModelName, tenantNamespace, &em); err != nil {
			return err
		}
		em.Spec.ExternalProviderRefs = refs
		return r.Update(ctx, &em)
	})
}

// --- overlay inspection ---

// overlayProfiles returns cluster → {api_format, target_model} from the mounted overlay.
func overlayProfiles(ctx context.Context, c *envconf.Config) (map[string][2]string, error) {
	raw, err := funcs.ExecInDeployment(ctx, c, tenantNamespace, extDeployment, "cat", overlayMountPath)
	if err != nil {
		return nil, err
	}
	var doc struct {
		Overlay struct {
			Candidates []struct {
				Cluster     string `json:"cluster"`
				APIFormat   string `json:"api_format"`
				TargetModel string `json:"target_model"`
			} `json:"candidates"`
		} `json:"overlay"`
	}
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return nil, err
	}
	out := map[string][2]string{}
	for _, cand := range doc.Overlay.Candidates {
		out[cand.Cluster] = [2]string{cand.APIFormat, cand.TargetModel}
	}
	return out, nil
}

// waitOverlayCandidates waits until the mounted overlay's candidate clusters exactly match
// want (converged + stable).
func waitOverlayCandidates(ctx context.Context, c *envconf.Config, want []string, timeout time.Duration) error {
	wantSet := map[string]bool{}
	for _, w := range want {
		wantSet[w] = true
	}
	stable := 0
	lastDigest := ""
	return funcs.Retry(ctx, timeout, 2*time.Second, fmt.Sprintf("overlay candidates %v", want), func(ctx context.Context) error {
		var model inferencev1alpha1.ExternalModel
		if err := c.Client().Resources().Get(ctx, externalModelName, tenantNamespace, &model); err != nil {
			return err
		}
		if model.Status.ObservedGeneration != model.Generation {
			return fmt.Errorf("model has not observed the current provider bindings")
		}
		// A healthy sibling can remain in this tenant's overlay while the
		// primary is deliberately withdrawn with all weights zero.
		for _, ref := range model.Spec.ExternalProviderRefs {
			if ref.Weight == nil || *ref.Weight > 0 {
				if err := modelCandidateRoutesReady(ctx, c, externalModelName, wantSet); err != nil {
					return err
				}
				break
			}
		}
		state, err := readOverlayState(ctx, c)
		if err != nil {
			return err
		}
		if state.declared == "" || state.declared != state.recomputed || state.declared != state.mounted || state.declared != state.accepted || state.declared != state.serving {
			stable = 0
			return fmt.Errorf("overlay not serving published revision: %+v", state)
		}
		profiles, err := overlayProfiles(ctx, c)
		if err != nil {
			return err
		}
		if len(profiles) == len(wantSet) {
			ok := true
			for cluster := range profiles {
				if !wantSet[cluster] {
					ok = false
					break
				}
			}
			if ok {
				if lastDigest == state.declared {
					stable++
				} else {
					stable = 1
				}
				lastDigest = state.declared
				if stable >= 2 {
					return nil
				}
				return fmt.Errorf("waiting for stable serving revision")
			}
		}
		stable = 0
		have := make([]string, 0, len(profiles))
		for cluster := range profiles {
			have = append(have, cluster)
		}
		return fmt.Errorf("have %v", have)
	})
}

// waitDeploymentRolledOut blocks until a Deployment has fully rolled onto its current
// template (controller observed the latest generation and every replica is updated+ready).
func deploymentObj(ns, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("apps/v1")
	u.SetKind("Deployment")
	u.SetNamespace(ns)
	u.SetName(name)
	return u
}

func serviceObj(ns, name string) *unstructured.Unstructured {
	u := &unstructured.Unstructured{}
	u.SetAPIVersion("v1")
	u.SetKind("Service")
	u.SetNamespace(ns)
	u.SetName(name)
	return u
}
