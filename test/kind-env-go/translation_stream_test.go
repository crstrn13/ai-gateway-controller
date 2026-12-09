//go:build e2e

package kindenv

import (
	"bufio"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/praxis-proxy/dockyard/funcs"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

func TestTranslationStreamLifecycle(t *testing.T) {
	testenv.Test(t, features.New("selected provider remains request scoped").Assess("reload and cancellation", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
			defer cancel()
			teardownTranslationStack(cleanup, t, c)
		})
		if err := provisionTranslationStack(ctx, t, c); err != nil {
			t.Fatal(err)
		}
		p := newTranslationProbe(ctx, t, c)
		for _, tc := range []struct{ name, provider, model, format, path, marker string }{
			{"anthropic", anthropicTranslationProvider, "mock-anthropic-model", "messages", "/v1/messages", "externalmodel-overlay-reload-active-anthropic-stream"},
			{"bedrock", bedrockTranslationProvider, "openai.gpt-oss-20b", "openai-chat", "/v1/chat/completions", "externalmodel-overlay-reload-active-bedrock-stream"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p.selectProvider(t, tc.provider, tc.model, tc.format, tc.path)
				before, err := extProcIdentity(ctx, c)
				if err != nil {
					t.Fatal(err)
				}
				body := chatBody(tc.marker)
				body["stream"] = true
				body["stream_options"] = map[string]any{"include_usage": true}
				resp, id := p.request(t, demoChatPath, body, true)
				// Change the overlay only after the client receives a stream event. The
				// response remains open while we wait for a new request to serve the new profile.
				var switchedAt time.Time
				result := collectSSE(t, resp, func() {
					p.selectProvider(t, openaiTranslationProvider, "mock-openai-model", "openai-chat", "/v1/chat/completions")
					next, nextID := p.request(t, demoChatPath, chatBody("new-profile-during-stream"), true)
					readResponse(t, next, 200)
					checkWire(t, p.receipts(t, nextID, 1)[0], "/v1/chat/completions", "mock-openai-model")
					switchedAt = time.Now()
				})
				if !strings.Contains(result.data, "[DONE]") {
					t.Fatal("inflight stream lost termination")
				}
				expectedModel := tc.model
				if tc.name == "anthropic" {
					expectedModel = "demo"
				}
				if !strings.Contains(result.data, fmt.Sprintf(`"model":%q`, expectedModel)) || strings.Contains(result.data, `"model":"mock-openai-model"`) {
					t.Fatal("inflight stream switched to another provider profile")
				}
				if time.Since(switchedAt) < time.Second {
					t.Fatal("stream did not remain open after the new revision began serving")
				}
				checkWire(t, p.receipts(t, id, 1)[0], tc.path, tc.model)
				after, err := extProcIdentity(ctx, c)
				if err != nil {
					t.Fatal(err)
				}
				if before != after {
					t.Fatalf("provider reload restarted ExtProc: before=%+v after=%+v", before, after)
				}
			})
		}
		t.Run("cancel-is-request-scoped", func(t *testing.T) {
			p.selectProvider(t, anthropicTranslationProvider, "mock-anthropic-model", "messages", "/v1/messages")
			body := chatBody("cancel-active-stream")
			body["stream"] = true
			cancelCtx, cancel := context.WithCancel(ctx)
			cp := *p
			cp.ctx = cancelCtx
			resp, id := cp.request(t, demoChatPath, body, true)
			scanner := bufio.NewScanner(resp.Body)
			got := false
			for scanner.Scan() {
				if strings.HasPrefix(scanner.Text(), "data:") {
					got = true
					break
				}
			}
			cancel()
			_ = resp.Body.Close()
			if !got {
				t.Fatal("stream ended before cancellation")
			}
			p.receipts(t, id, 1)
			p.selectProvider(t, openaiTranslationProvider, "mock-openai-model", "openai-chat", "/v1/chat/completions")
			next, nextID := p.request(t, demoChatPath, chatBody("after-cancel"), true)
			readResponse(t, next, 200)
			checkWire(t, p.receipts(t, nextID, 1)[0], "/v1/chat/completions", "mock-openai-model")
		})
		return ctx
	}).Feature())
}

// Wait for the actual mounted config, not just a CR update or an old Ready pod.
func waitTranslationPermission(ctx context.Context, c *envconf.Config, enabled bool) error {
	if err := setTenantTranslation(ctx, c, enabled); err != nil {
		return err
	}
	return funcs.Retry(ctx, 3*time.Minute, time.Second, "translation permission mounted", func(ctx context.Context) error {
		if err := waitDeploymentRolledOut(ctx, c, tenantNamespace, extDeployment, 10*time.Second); err != nil {
			return err
		}
		raw, err := funcs.ExecInDeployment(ctx, c, tenantNamespace, extDeployment, "cat", "/etc/praxis/extproc.yaml")
		if err != nil {
			return err
		}
		if strings.Contains(raw, "openai_chat_completions_to_anthropic") != enabled {
			return fmt.Errorf("mounted permission not yet %v", enabled)
		}
		profiles, err := overlayProfiles(ctx, c)
		if err != nil {
			return err
		}
		for _, profile := range profiles {
			if (profile[0] != "" || profile[1] != "") != enabled {
				return fmt.Errorf("overlay profiles do not reflect permission %v", enabled)
			}
		}
		state, err := readOverlayState(ctx, c)
		if err != nil {
			return err
		}
		if state.declared == "" || state.declared != state.recomputed || state.declared != state.mounted || state.declared != state.accepted || state.declared != state.serving {
			return fmt.Errorf("permission overlay has not converged")
		}
		return nil
	})
}
