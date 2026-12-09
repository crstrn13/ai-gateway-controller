//go:build e2e

package kindenv

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/praxis-proxy/dockyard/funcs"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

func TestSharedAPITranslation(t *testing.T) {
	testenv.Test(t, features.New("shared Anthropic client translation").Assess("permission off/on, auth, JSON and SSE", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
			defer cancel()
			if err := setTenantTranslation(cleanup, c, false); err != nil {
				t.Errorf("restore translation permission: %v", err)
			}
			for _, item := range []struct{ api, kind, name string }{
				{"gateway.networking.k8s.io/v1", "HTTPRoute", "api-translation-messages"},
				{"gateway.networking.k8s.io/v1", "HTTPRoute", "api-translation-openai"},
				{"kuadrant.io/v1alpha1", "TokenRateLimitPolicy", "api-translation-messages-rate-limit"},
				{"kuadrant.io/v1alpha1", "TokenRateLimitPolicy", "api-translation-openai-rate-limit"},
				{"apps/v1", "Deployment", "api-translation-openai-mock"}, {"v1", "Service", "translation-openai-mock"},
			} {
				u := &unstructured.Unstructured{}
				u.SetAPIVersion(item.api)
				u.SetKind(item.kind)
				u.SetNamespace(tenantNamespace)
				u.SetName(item.name)
				if err := c.Client().Resources().Delete(cleanup, u); err != nil && !apierrors.IsNotFound(err) {
					t.Errorf("delete %s: %v", item.name, err)
				}
			}
		})
		if _, err := recorderManifest("shared-translation-backend.yaml")(ctx, c); err != nil {
			t.Fatal(err)
		}
		if _, err := funcs.Manifest("manifests/shared-translation-routes.yaml")(ctx, c); err != nil {
			t.Fatal(err)
		}
		if err := waitDeploymentRolledOut(ctx, c, tenantNamespace, "api-translation-openai-mock", 2*time.Minute); err != nil {
			t.Fatal(err)
		}
		verifyRuntimeImage(ctx, t, c, tenantNamespace, "api-translation-openai-mock", platformImagesFromEnv().providerRecorder)
		p := newTranslationProbe(ctx, t, c)
		for route, path := range map[string]string{"api-translation-messages": "/v1/messages", "api-translation-openai": "/v1/chat/completions"} {
			if err := waitInheritedRouteAuth(ctx, c, route, path); err != nil {
				t.Fatal(err)
			}
		}
		backend, err := funcs.PortForwardService(ctx, c, tenantNamespace, "translation-openai-mock", 8080)
		if err != nil {
			t.Fatal(err)
		}
		defer backend.Close()
		observations := func(t *testing.T, id string, want int) []recorderObservation {
			t.Helper()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, backend.URL("http")+"/__test/observations", nil)
			if err != nil {
				t.Fatal(err)
			}
			resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			raw, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			var found []recorderObservation
			for _, line := range strings.Split(string(raw), "\n") {
				if strings.TrimSpace(line) == "" {
					continue
				}
				var o recorderObservation
				if err := json.Unmarshal([]byte(line), &o); err != nil {
					t.Fatal(err)
				}
				if o.DiagnosticID == id {
					found = append(found, o)
				}
			}
			if len(found) != want {
				t.Fatalf("shared recorder receipts=%d want=%d", len(found), want)
			}
			return found
		}
		for _, enabled := range []bool{false, true} {
			t.Run(fmt.Sprintf("enabled-%v", enabled), func(t *testing.T) {
				if err := setTenantTranslation(ctx, c, enabled); err != nil {
					t.Fatal(err)
				}
				if err := waitSharedTranslation(ctx, c, enabled); err != nil {
					t.Fatal(err)
				}
				body := map[string]any{"model": "demo", "max_tokens": 32, "messages": []any{map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": "shared-translation"}}}}}
				send := p.request
				if !enabled {
					// The permission-off baseline sends only the MaaS bearer; the
					// enabled case additionally proves caller x-api-key removal.
					send = func(t *testing.T, path string, body any, auth bool) (*http.Response, string) {
						return p.requestWithHeaders(t, path, body, auth, nil)
					}
				}
				t.Run("unauthenticated", func(t *testing.T) {
					resp, id := send(t, "/v1/messages", body, false)
					readResponse(t, resp, 401)
					observations(t, id, 0)
				})
				t.Run("json", func(t *testing.T) {
					resp, id := send(t, "/v1/messages", body, true)
					raw := readResponse(t, resp, 200)
					o := observations(t, id, 1)[0]
					path := "/v1/messages"
					if enabled {
						path = "/v1/chat/completions"
					}
					if o.Path != path || o.Model != "demo" || o.XAPIKeyPresent || o.AuthorizationPresent {
						t.Fatalf("shared request path/model/credentials mismatch: path=%s model=%s x-api-key=%v auth=%v", o.Path, o.Model, o.XAPIKeyPresent, o.AuthorizationPresent)
					}
					if enabled {
						if !strings.Contains(string(raw), `"type":"message"`) || !strings.Contains(string(raw), "translated reply") {
							t.Fatal("Anthropic response translation missing")
						}
					} else if !strings.Contains(string(raw), `"choices"`) {
						t.Fatal("disabled translation changed OpenAI response")
					}
				})
				if enabled {
					t.Run("sse", func(t *testing.T) {
						body["stream"] = true
						resp, id := p.request(t, "/v1/messages", body, true)
						s := collectSSE(t, resp, nil)
						if !strings.Contains(s.data, "message_start") || !strings.Contains(s.data, "message_stop") || !strings.Contains(s.data, "translated stream reply") || s.duration < 500*time.Millisecond {
							t.Fatal("Anthropic SSE incomplete or buffered")
						}
						if observations(t, id, 1)[0].Path != "/v1/chat/completions" {
							t.Fatal("shared stream path not translated")
						}
					})
				}
				t.Run("unrelated-openai-stream", func(t *testing.T) {
					b := chatBody("unrelated-openai-stream")
					b["stream"] = true
					resp, id := p.request(t, "/v1/chat/completions", b, true)
					s := collectSSE(t, resp, nil)
					if !strings.Contains(s.data, "[DONE]") || !strings.Contains(s.data, "choices") || (enabled && s.duration < 500*time.Millisecond) {
						t.Fatalf("OpenAI SSE passthrough incomplete or buffered: enabled=%v duration=%v", enabled, s.duration)
					}
					o := observations(t, id, 1)[0]
					if o.Path != "/v1/chat/completions" || o.XAPIKeyPresent || o.AuthorizationPresent {
						t.Fatal("unrelated OpenAI path changed or caller credentials reached upstream")
					}
				})
			})
		}
		return ctx
	}).Feature())
}

func waitSharedTranslation(ctx context.Context, c *envconf.Config, enabled bool) error {
	return funcs.Retry(ctx, 3*time.Minute, 2*time.Second, "shared translation mounted", func(ctx context.Context) error {
		var cm corev1.ConfigMap
		if err := c.Client().Resources().Get(ctx, "payload-processing-plugins", apiNamespace, &cm); err != nil {
			return err
		}
		config := cm.Data["extproc.yaml"]
		names := []string{"anthropic_messages_request", "anthropic_messages_to_chat_completions", "anthropic_messages_to_chat_completions_stream", "headers", "path_rewrite"}
		if enabled {
			last := -1
			for _, name := range names {
				pos := strings.Index(config[last+1:], name)
				if pos < 0 {
					return fmt.Errorf("filter %s missing or out of order", name)
				}
				last += 1 + pos
			}
		} else {
			for _, name := range names[:3] {
				if strings.Contains(config, name) {
					return fmt.Errorf("disabled filter %s still present", name)
				}
			}
		}
		if err := waitDeploymentRolledOut(ctx, c, apiNamespace, "payload-processing", 10*time.Second); err != nil {
			return err
		}
		mounted, err := funcs.ExecInDeployment(ctx, c, apiNamespace, "payload-processing", "cat", "/etc/praxis/extproc.yaml")
		if err != nil {
			return err
		}
		if mounted != config {
			return fmt.Errorf("shared mounted config differs from published")
		}
		return nil
	})
}
