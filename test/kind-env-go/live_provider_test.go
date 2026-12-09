//go:build e2e

package kindenv

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	inferencev1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/inference/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

var liveProviderSelection = flag.String("live-provider", "", "opt in to paid gateway probes: openai, anthropic, bedrock, openai-anthropic or all")

// Credentials are read only after explicit opt-in, from the exact file provided.
// Responses and credential values are never included in test output.
func TestLiveProviderTranslation(t *testing.T) {
	if *liveProviderSelection == "" {
		t.Skip("paid provider probes require --live-provider and explicit credential/model settings")
	}
	selected := map[string][]string{"openai": {"openai"}, "anthropic": {"anthropic"}, "bedrock": {"bedrock"}, "openai-anthropic": {"openai", "anthropic"}, "all": {"openai", "anthropic", "bedrock"}}[*liveProviderSelection]
	if len(selected) == 0 {
		t.Fatal("invalid --live-provider selection")
	}
	testenv.Test(t, features.New("optional live provider translation").Assess("JSON and SSE through inherited gateway authentication", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		for _, provider := range selected {
			t.Run(provider, func(t *testing.T) {
				prefix := "LIVE_" + strings.ToUpper(provider)
				keyPath, model := os.Getenv(prefix+"_KEY_FILE"), os.Getenv(prefix+"_MODEL")
				if keyPath == "" || model == "" {
					t.Fatalf("%s_KEY_FILE and %s_MODEL are required for an explicitly selected provider", prefix, prefix)
				}
				key, err := os.ReadFile(keyPath)
				if err != nil {
					t.Fatal("cannot read explicitly configured provider credential file")
				}
				credential := strings.TrimSpace(string(key))
				if credential == "" || strings.ContainsAny(credential, "\r\n") {
					t.Fatal("credential file must contain one nonempty key")
				}
				endpoint, format, path, providerType := "api.openai.com", "openai-chat", "/v1/chat/completions", provider
				if provider == "anthropic" {
					endpoint, format, path = "api.anthropic.com", "messages", "/v1/messages"
				}
				if provider == "bedrock" {
					region := os.Getenv("BEDROCK_MANTLE_REGION")
					if !regexp.MustCompile(`^[a-z0-9-]+$`).MatchString(region) {
						t.Fatal("BEDROCK_MANTLE_REGION must be explicitly configured")
					}
					endpoint, providerType = "bedrock-mantle."+region+".api.aws", "bedrock-openai"
				}
				name := "dockyard-live-" + provider
				r := c.Client().Resources()
				secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: tenantNamespace}, StringData: map[string]string{"api-key": credential}}
				if err := r.Create(ctx, secret); err != nil {
					t.Fatal("cannot create isolated live credential Secret (existing resources are not overwritten)")
				}
				t.Cleanup(func() {
					cleanup, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
					defer cancel()
					if err := restoreDemoModelBaseline(cleanup, c); err != nil {
						t.Errorf("restore model: %v", err)
						return
					}
					if err := waitOverlay(cleanup, c, "a", 3*time.Minute); err != nil {
						t.Errorf("restore serving overlay: %v", err)
						return
					}
					if err := waitRuntimeProviderAbsent(cleanup, c, name, name); err != nil {
						t.Errorf("drain live credential: %v", err)
						return
					}
					if err := deleteExternalProvider(cleanup, c, name); err != nil {
						t.Errorf("finalize live provider: %v", err)
					}
					if err := r.Delete(cleanup, secret); err != nil {
						t.Errorf("remove live credential: %v", err)
					}
					if err := waitTranslationPermission(cleanup, c, false); err != nil {
						t.Errorf("restore translation permission: %v", err)
					}
				})
				ep := &inferencev1alpha1.ExternalProvider{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: tenantNamespace}, Spec: inferencev1alpha1.ExternalProviderSpec{Provider: providerType, Endpoint: endpoint, Auth: inferencev1alpha1.AuthConfig{Type: "apikey", SecretRef: inferencev1alpha1.NameReference{Name: name}}}}
				if err := r.Create(ctx, ep); err != nil {
					t.Fatal("cannot create isolated live ExternalProvider")
				}
				if err := waitExternalProviderReady(ctx, c, name, 3*time.Minute); err != nil {
					t.Fatal(err)
				}
				if err := setTenantTranslation(ctx, c, true); err != nil {
					t.Fatal(err)
				}
				trace := gatewayTraceFixture(ctx, t, c)
				p := newTranslationProbe(ctx, t, c)
				p.selectProvider(t, name, model, format, path)
				if err := waitInheritedRouteAuth(ctx, c, "external-model-demo-model", "/models-as-a-service/demo"); err != nil {
					t.Fatal(err)
				}
				body := chatBody("Reply with the word blue.")
				if provider == "bedrock" {
					body["max_completion_tokens"] = 256
				} else {
					body["max_tokens"] = 16
				}
				resp, unauthID := p.request(t, demoChatPath, body, false)
				_ = resp.Body.Close()
				if resp.StatusCode != 401 {
					t.Fatalf("unauthenticated request status=%d, want 401", resp.StatusCode)
				}
				unauthTrace := trace(t, unauthID)
				if unauthTrace.Status != "401" || (unauthTrace.UpstreamHost != "" && unauthTrace.UpstreamHost != "-") {
					t.Fatal("unauthenticated live request reached an upstream cluster")
				}
				resp, jsonID := p.request(t, demoChatPath, body, true)
				if resp.StatusCode != 200 {
					_ = resp.Body.Close()
					t.Fatalf("live JSON request status=%d", resp.StatusCode)
				}
				var out struct {
					Model   string            `json:"model"`
					Choices []json.RawMessage `json:"choices"`
				}
				if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&out); err != nil {
					t.Fatal("live JSON response is invalid")
				}
				_ = resp.Body.Close()
				matches := func(got string) bool {
					return got == model || strings.HasPrefix(got, model+"-") || (provider == "anthropic" && got == "demo")
				}
				if !matches(out.Model) || len(out.Choices) == 0 {
					t.Fatal("live response model/choices do not match the selected profile")
				}
				assertTrace := func(id string) {
					event := trace(t, id)
					if event.Status != "200" || !strings.Contains(event.Cluster, "provider-"+name) || !strings.Contains(event.Route, "external-model-demo-model") {
						t.Fatal("live request trace differs from selected provider route")
					}
				}
				assertTrace(jsonID)
				body["stream"] = true
				resp, streamID := p.request(t, demoChatPath, body, true)
				if resp.StatusCode != 200 {
					_ = resp.Body.Close()
					t.Fatalf("live SSE request status=%d", resp.StatusCode)
				}
				stream := collectSSE(t, resp, nil)
				chunks := 0
				for _, line := range strings.Split(stream.data, "\n") {
					line = strings.TrimSpace(strings.TrimPrefix(line, "data:"))
					if line == "" || line == "[DONE]" {
						continue
					}
					var event struct {
						Model   string            `json:"model"`
						Choices []json.RawMessage `json:"choices"`
					}
					if err := json.Unmarshal([]byte(line), &event); err != nil {
						t.Fatal("invalid live SSE event")
					}
					if event.Model != "" && !matches(event.Model) {
						t.Fatal("live SSE model differs from selected profile")
					}
					if len(event.Choices) > 0 {
						chunks++
					}
				}
				if chunks < 2 || !strings.Contains(stream.data, "[DONE]") {
					t.Fatal("live SSE response incomplete")
				}
				assertTrace(streamID)
				t.Log(fmt.Sprintf("%s JSON and SSE passed through gateway, endpoint=%s model=%s", provider, endpoint, model))
			})
		}
		return ctx
	}).Feature())
}
