//go:build e2e

package kindenv

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	inferencev1alpha1 "github.com/opendatahub-io/ai-gateway-controller/api/inference/v1alpha1"
	"github.com/opendatahub-io/ai-gateway-controller/test/kind-env-go/contract"
	"github.com/praxis-proxy/dockyard/funcs"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/e2e-framework/pkg/envconf"
	"sigs.k8s.io/e2e-framework/pkg/features"
)

// translationProbe keeps request IDs and provider receipts coupled. A successful
// HTTP response alone cannot prove which provider, credentials or wire format won.
type translationProbe struct {
	ctx          context.Context
	c            *envconf.Config
	url, key     string
	ca           []byte
	metricsToken string
	serial       int
	trace        func(*testing.T, string) gatewayTrace
}

func newTranslationProbe(ctx context.Context, t *testing.T, c *envconf.Config) *translationProbe {
	t.Helper()
	api, ca, key := translationClientSetup(ctx, t, c)
	t.Cleanup(api.Close)
	gw, err := funcs.PortForwardService(ctx, c, apiNamespace, gatewayService, gatewayHTTPPort)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(gw.Close)
	return &translationProbe{ctx: ctx, c: c, url: gw.URL("http"), key: key, ca: ca}
}

func chatBody(marker string) map[string]any {
	return map[string]any{"model": "demo", "messages": []map[string]any{{"role": "user", "content": marker}}}
}

func (p *translationProbe) request(t *testing.T, path string, body any, auth bool) (*http.Response, string) {
	return p.requestWithHeaders(t, path, body, auth, http.Header{
		"X-Provider-Format": {"openai-chat"}, "X-Api-Key": {"client-spoof"},
	})
}

func (p *translationProbe) requestWithHeaders(t *testing.T, path string, body any, auth bool, headers http.Header) (*http.Response, string) {
	t.Helper()
	var raw []byte
	var err error
	if b, ok := body.([]byte); ok {
		raw = b
	} else {
		raw, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	p.serial++
	id := fmt.Sprintf("translation-go-%d-%d", time.Now().UnixNano(), p.serial)
	req, err := http.NewRequestWithContext(p.ctx, http.MethodPost, p.url+path, bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-ipp-diagnostic-id", id)
	for name, values := range headers {
		for _, value := range values {
			req.Header.Add(name, value)
		}
	}
	if auth {
		req.Header.Set("Authorization", "Bearer "+p.key)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Minute}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	return resp, id
}

func readResponse(t *testing.T, resp *http.Response, status int) []byte {
	t.Helper()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 12<<20))
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != status {
		t.Fatalf("status=%d want=%d body=%s", resp.StatusCode, status, truncate(string(raw), 300))
	}
	return raw
}

func (p *translationProbe) receipts(t *testing.T, id string, count int) []recorderObservation {
	t.Helper()
	obs, err := fetchTranslationObservations(p.ctx, t, p.c, p.ca)
	if err != nil {
		t.Fatal(err)
	}
	var found []recorderObservation
	for _, o := range obs {
		if o.DiagnosticID == id {
			found = append(found, o)
		}
	}
	if len(found) != count {
		t.Fatalf("request %s: %d upstream receipts, want %d", id, len(found), count)
	}
	return found
}

func checkWire(t *testing.T, o recorderObservation, path, model string) {
	t.Helper()
	if o.Path != path || o.Model != model || !o.CredentialOK || !o.TLS || !o.SNI || !o.AuthorityOK {
		t.Fatalf("wire mismatch: path=%q model=%q credential=%v TLS=%v SNI=%v authority=%v", o.Path, o.Model, o.CredentialOK, o.TLS, o.SNI, o.AuthorityOK)
	}
	messages := path == "/v1/messages"
	if o.XAPIKeyPresent != messages || o.AuthorizationPresent == messages {
		t.Fatal("wrong provider credential header scheme")
	}
}

const demoChatPath = "/models-as-a-service/demo/v1/chat/completions"

func (p *translationProbe) selectProvider(t *testing.T, name, model, format, path string) {
	t.Helper()
	if err := updateDemoModelRefs(p.ctx, p.c, []inferencev1alpha1.ExternalProviderRef{translationRef(name, model, format, path, 1)}); err != nil {
		t.Fatal(err)
	}
	if err := waitOverlayCandidates(p.ctx, p.c, []string{"provider-" + name}, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
	profiles, err := overlayProfiles(p.ctx, p.c)
	if err != nil {
		t.Fatal(err)
	}
	if profiles["provider-"+name] != [2]string{format, model} {
		t.Fatalf("published profile differs from selected format/model: %v", profiles["provider-"+name])
	}
	if err := waitDeploymentRolledOut(p.ctx, p.c, tenantNamespace, extDeployment, 3*time.Minute); err != nil {
		t.Fatal(err)
	}
}

// A gateway success is meaningful only if the fixture independently rejects
// absent and incorrect provider credentials. Preserve the legacy direct control.
func (p *translationProbe) checkDirectProviderAuth(t *testing.T, name, model, path string) {
	t.Helper()
	host := ""
	for _, provider := range translationProviders {
		if provider.name == name {
			host = provider.endpoint
		}
	}
	if host == "" {
		t.Fatal("provider fixture endpoint is absent")
	}
	fwd, err := funcs.PortForwardService(p.ctx, p.c, apiNamespace, strings.Split(host, ".")[0], 8443)
	if err != nil {
		t.Fatal(err)
	}
	defer fwd.Close()
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(p.ca) {
		t.Fatal("invalid fixture CA")
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: pool, ServerName: host}}
	defer transport.CloseIdleConnections()
	client := &http.Client{Timeout: 15 * time.Second, Transport: transport}
	body := chatBody("direct-credential-control")
	body["model"] = model
	raw, err := json.Marshal(body)
	if err != nil {
		t.Fatal(err)
	}
	for _, wrong := range []bool{false, true} {
		id := fmt.Sprintf("direct-auth-%d", time.Now().UnixNano())
		req, err := http.NewRequestWithContext(p.ctx, http.MethodPost, fwd.URL("https")+path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Host = host
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-ipp-diagnostic-id", id)
		if wrong {
			if path == "/v1/messages" {
				req.Header.Set("x-api-key", "fixture-wrong")
			} else {
				req.Header.Set("Authorization", "Bearer fixture-wrong")
			}
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		readResponse(t, resp, http.StatusUnauthorized)
		o := p.receipts(t, id, 1)[0]
		if o.CredentialOK || !o.TLS || !o.SNI || !o.AuthorityOK {
			t.Fatal("direct rejection did not isolate credential enforcement from TLS/authority")
		}
	}
}

func TestProviderTranslationMatrix(t *testing.T) {
	testenv.Test(t, features.New("complete provider translation contract").Assess("wire, boundaries, responses and streams", func(ctx context.Context, t *testing.T, c *envconf.Config) context.Context {
		t.Cleanup(func() {
			cleanup, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
			defer cancel()
			teardownTranslationStack(cleanup, t, c)
		})
		if err := provisionTranslationStack(ctx, t, c); err != nil {
			t.Fatal(err)
		}
		p := newTranslationProbe(ctx, t, c)
		p.metricsToken = metricsReaderToken(ctx, t, c)
		t.Run("mounted-limits", func(t *testing.T) {
			raw, err := funcs.ExecInDeployment(ctx, c, tenantNamespace, extDeployment, "cat", "/etc/praxis/extproc.yaml")
			if err != nil {
				t.Fatal(err)
			}
			got := contract.ExtProcTranslationLimits(raw)
			if got.ServerMaxBodyBytes == nil || *got.ServerMaxBodyBytes != 10*1024*1024+64*1024 || got.TranslatorMaxRequestBodyBytes == nil || *got.TranslatorMaxRequestBodyBytes != 10*1024*1024 || got.TranslatorMaxResponseBodyBytes == nil || *got.TranslatorMaxResponseBodyBytes != 1<<20 || !got.TranslatorFilterPresent {
				t.Fatalf("unexpected mounted limits: %+v", got)
			}
		})
		for _, tc := range []struct{ name, provider, model, format, path string }{
			{"openai", openaiTranslationProvider, "mock-openai-model", "openai-chat", "/v1/chat/completions"},
			{"anthropic", anthropicTranslationProvider, "mock-anthropic-model", "messages", "/v1/messages"},
			{"bedrock", bedrockTranslationProvider, "openai.gpt-oss-20b", "openai-chat", "/v1/chat/completions"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				p.selectProvider(t, tc.provider, tc.model, tc.format, tc.path)
				t.Run("direct-provider-credential-enforcement", func(t *testing.T) {
					p.checkDirectProviderAuth(t, tc.provider, tc.model, tc.path)
				})
				t.Run("unauthenticated-never-reaches-provider", func(t *testing.T) {
					resp, id := p.request(t, demoChatPath, chatBody("unauthenticated"), false)
					readResponse(t, resp, 401)
					p.receipts(t, id, 0)
				})
				t.Run("json-and-transport", func(t *testing.T) {
					resp, id := p.request(t, demoChatPath, chatBody("normal"), true)
					raw := readResponse(t, resp, 200)
					checkWire(t, p.receipts(t, id, 1)[0], tc.path, tc.model)
					var out map[string]any
					if err := json.Unmarshal(raw, &out); err != nil {
						t.Fatal(err)
					}
					if _, ok := out["choices"].([]any); !ok {
						t.Fatal("missing OpenAI choices")
					}
				})
				t.Run("provider-error", func(t *testing.T) {
					resp, id := p.request(t, demoChatPath, chatBody("provider-error"), true)
					raw := readResponse(t, resp, 429)
					if !bytes.Contains(raw, []byte(`"rate_limit_error"`)) {
						t.Fatal("missing provider error type")
					}
					checkWire(t, p.receipts(t, id, 1)[0], tc.path, tc.model)
				})
				t.Run("progressive-sse", func(t *testing.T) {
					body := chatBody("stream-tools")
					body["stream"] = true
					body["stream_options"] = map[string]any{"include_usage": true}
					if tc.format == "messages" {
						body["tools"] = lookupTools()
					}
					resp, id := p.request(t, demoChatPath, body, true)
					stream := collectSSE(t, resp, nil)
					if !strings.Contains(stream.data, "[DONE]") || !strings.Contains(stream.data, "choices") || stream.duration < 500*time.Millisecond {
						t.Fatalf("stream incomplete or buffered: duration=%v", stream.duration)
					}
					if tc.format == "messages" && (!strings.Contains(stream.data, "lookup") || !strings.Contains(stream.data, `"total_tokens":10`)) {
						t.Fatal("stream lost tools or usage")
					}
					checkWire(t, p.receipts(t, id, 1)[0], tc.path, tc.model)
				})
				if tc.name == "bedrock" {
					return
				}
				for _, size := range []int{1536 * 1024, 10*1024*1024 - 1, 10 * 1024 * 1024, 10*1024*1024 + 1} {
					t.Run(fmt.Sprintf("request-bytes-%d", size), func(t *testing.T) {
						_, raw, err := contract.ChatRequestJSONWithExactSize(size, 0, contract.ExactSizeOptions{CompatibilityFields: tc.name == "anthropic"})
						if err != nil {
							t.Fatal(err)
						}
						before := translationRejections(t, p)
						resp, id := p.request(t, demoChatPath, []byte(raw), true)
						expected := 200
						if size > 10*1024*1024 {
							expected = 413
						}
						readResponse(t, resp, expected)
						after := translationRejections(t, p)
						if before.identity != after.identity {
							t.Fatal("ExtProc restarted during rejection-counter measurement")
						}
						delta := after.count - before.count
						if expected == 413 {
							t.Logf("body rejection deltas: pre-auth=%v post-auth=%v", after.pre-before.pre, after.post-before.post)
							if delta != 1 {
								t.Fatalf("413 not attributed to ExtProc: counter delta=%v", delta)
							}
							p.receipts(t, id, 0)
							return
						}
						if delta != 0 {
							t.Fatalf("accepted request incremented rejection counter by %v", delta)
						}
						o := p.receipts(t, id, 1)[0]
						checkWire(t, o, tc.path, tc.model)
						if len(o.MessageText) != 0 {
							t.Fatal("recorder persisted oversized prompt")
						}
						if tc.name == "openai" && o.RequestBodyBytes != size+13 {
							t.Fatalf("model rewrite size=%d want=%d", o.RequestBodyBytes, size+13)
						}
						if tc.name == "anthropic" && (!o.AnthropicRequestOK || o.AnthropicMaxTokens != 4096 || !o.LegacyOptionsAbsent) {
							t.Fatal("large compatibility request lost translation semantics")
						}
					})
				}
			})
		}
		t.Run("anthropic-details", func(t *testing.T) {
			p.selectProvider(t, anthropicTranslationProvider, "mock-anthropic-model", "messages", "/v1/messages")
			for _, tc := range []struct {
				name   string
				fields map[string]any
				tokens int
			}{
				{"default", nil, 4096}, {"max-tokens", map[string]any{"max_tokens": 256}, 256},
				{"max-completion-tokens", map[string]any{"max_completion_tokens": 128}, 128},
				{"token-precedence", map[string]any{"max_tokens": 256, "max_completion_tokens": 128}, 128},
				{"user", map[string]any{"user": "compat-user"}, 4096}, {"n", map[string]any{"n": 2}, 4096},
				{"seed", map[string]any{"seed": 17}, 4096}, {"parallel-tool-calls", map[string]any{"parallel_tool_calls": true}, 4096},
			} {
				t.Run(tc.name, func(t *testing.T) {
					body := chatBody(tc.name)
					for k, v := range tc.fields {
						body[k] = v
					}
					resp, id := p.request(t, demoChatPath, body, true)
					readResponse(t, resp, 200)
					o := p.receipts(t, id, 1)[0]
					checkWire(t, o, "/v1/messages", "mock-anthropic-model")
					if !o.AnthropicRequestOK || o.AnthropicMaxTokens != tc.tokens || !o.LegacyOptionsAbsent {
						t.Fatalf("translation: valid=%v max_tokens=%d legacy_absent=%v", o.AnthropicRequestOK, o.AnthropicMaxTokens, o.LegacyOptionsAbsent)
					}
				})
			}
			t.Run("unsupported-field-before-upstream", func(t *testing.T) {
				body := chatBody("unsupported")
				body["logprobs"] = true
				resp, id := p.request(t, demoChatPath, body, true)
				readResponse(t, resp, 400)
				p.receipts(t, id, 0)
			})
			t.Run("image-order", func(t *testing.T) {
				body := map[string]any{"model": "demo", "messages": []any{map[string]any{"role": "user", "content": []any{
					map[string]any{"type": "text", "text": "before-image"}, map[string]any{"type": "image_url", "image_url": map[string]any{"url": "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADUlEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC", "detail": "high"}},
					map[string]any{"type": "text", "text": "after-image"}, map[string]any{"type": "image_url", "image_url": map[string]any{"url": "https://images.example.test/photo.png"}},
				}}}}
				resp, id := p.request(t, demoChatPath, body, true)
				readResponse(t, resp, 200)
				o := p.receipts(t, id, 1)[0]
				if !reflect.DeepEqual(o.AnthropicBlockTypes, []string{"text", "image", "text", "image"}) || !reflect.DeepEqual(o.AnthropicImageSource, []string{"base64", "url"}) || !reflect.DeepEqual(o.MessageText, []string{"before-image", "after-image"}) {
					t.Fatal("image block/source/text order changed")
				}
			})
			t.Run("tools-and-usage", func(t *testing.T) {
				body := chatBody("tools")
				body["tools"] = lookupTools()
				resp, id := p.request(t, demoChatPath, body, true)
				raw := readResponse(t, resp, 200)
				for _, want := range []string{`"tool_calls"`, `"lookup"`, `"total_tokens":10`} {
					if !bytes.Contains(raw, []byte(want)) {
						t.Errorf("response missing %s", want)
					}
				}
				o := p.receipts(t, id, 1)[0]
				checkWire(t, o, "/v1/messages", "mock-anthropic-model")
				if !reflect.DeepEqual(o.ToolNames, []string{"lookup"}) {
					t.Fatal("tool name not translated")
				}
			})
			for _, tc := range []struct {
				marker string
				status int
				want   string
			}{
				{"externalmodel-anthropic-split-json-response", 200, "anthropic split response"},
				{"externalmodel-anthropic-json-response-trailer", 200, "anthropic trailer response"},
				{"externalmodel-anthropic-oversized-json-response", 502, "provider_response_too_large"},
				{"externalmodel-anthropic-invalid-json-response", 502, "server_error"},
			} {
				t.Run(tc.marker, func(t *testing.T) {
					resp, id := p.request(t, demoChatPath, chatBody(tc.marker), true)
					raw := readResponse(t, resp, tc.status)
					if !bytes.Contains(raw, []byte(tc.want)) {
						t.Fatalf("missing response contract %q", tc.want)
					}
					checkWire(t, p.receipts(t, id, 1)[0], "/v1/messages", "mock-anthropic-model")
					if tc.status == 502 && len(raw) > 4096 {
						t.Fatal("gateway error exposed oversized provider payload")
					}
				})
			}
		})
		t.Run("permission-off-passthrough", func(t *testing.T) {
			p.selectProvider(t, openaiTranslationProvider, "mock-openai-model", "openai-chat", "/v1/chat/completions")
			t.Cleanup(func() {
				if err := waitTranslationPermission(ctx, c, true); err != nil {
					t.Errorf("restore translation permission: %v", err)
				}
			})
			if err := waitTranslationPermission(ctx, c, false); err != nil {
				t.Fatal(err)
			}
			for _, size := range []int{512, 1536 * 1024} {
				body, err := contract.ChatRequestWithExactJSONSize(size, contract.ExactSizeOptions{})
				if err != nil {
					t.Fatal(err)
				}
				resp, id := p.request(t, demoChatPath, body, true)
				readResponse(t, resp, 200)
				o := p.receipts(t, id, 1)[0]
				checkWire(t, o, "/v1/chat/completions", "demo")
				if o.RequestBodyBytes != size {
					t.Fatalf("disabled translation changed request bytes: %d want %d", o.RequestBodyBytes, size)
				}
			}
		})
		t.Run("mixed-selections", func(t *testing.T) {
			for _, other := range []struct{ name, model, format, path string }{{anthropicTranslationProvider, "mock-anthropic-model", "messages", "/v1/messages"}, {bedrockTranslationProvider, "openai.gpt-oss-20b", "openai-chat", "/v1/chat/completions"}} {
				t.Run(other.name, func(t *testing.T) {
					refs := []inferencev1alpha1.ExternalProviderRef{translationRef(openaiTranslationProvider, "mock-openai-model", "openai-chat", "/v1/chat/completions", 1), translationRef(other.name, other.model, other.format, other.path, 1)}
					if err := updateDemoModelRefs(ctx, c, refs); err != nil {
						t.Fatal(err)
					}
					if err := waitOverlayCandidates(ctx, c, []string{"provider-" + openaiTranslationProvider, "provider-" + other.name}, 3*time.Minute); err != nil {
						t.Fatal(err)
					}
					before, err := extProcIdentity(ctx, c)
					if err != nil {
						t.Fatal(err)
					}
					seen := map[string]int{}
					last := ""
					changes := 0
					for i := 0; i < 24; i++ {
						resp, id := p.request(t, demoChatPath, chatBody("mixed-selection"), true)
						readResponse(t, resp, 200)
						o := p.receipts(t, id, 1)[0]
						path := "/v1/chat/completions"
						if o.Model == other.model {
							path = other.path
						} else if o.Model != "mock-openai-model" {
							t.Fatal("unexpected selected model")
						}
						checkWire(t, o, path, o.Model)
						seen[o.Model]++
						if last != "" && last != o.Model {
							changes++
						}
						last = o.Model
					}
					if len(seen) != 2 || changes == 0 {
						t.Fatalf("did not exercise consecutive opposite selections: %v", seen)
					}
					after, err := extProcIdentity(ctx, c)
					if err != nil {
						t.Fatal(err)
					}
					if before != after {
						t.Fatal("mixed provider selection restarted ExtProc")
					}
				})
			}
		})
		t.Run("openai-large-response", func(t *testing.T) {
			p.selectProvider(t, openaiTranslationProvider, "mock-openai-model", "openai-chat", "/v1/chat/completions")
			for _, marker := range []string{"externalmodel-openai-under-limit-json-response", "externalmodel-openai-large-json-response"} {
				t.Run(marker, func(t *testing.T) {
					resp, id := p.request(t, demoChatPath, chatBody(marker), true)
					raw := readResponse(t, resp, 200)
					var out struct {
						Model   string `json:"model"`
						Choices []struct {
							Message struct {
								Content string `json:"content"`
							} `json:"message"`
						} `json:"choices"`
					}
					if err := json.Unmarshal(raw, &out); err != nil {
						t.Fatal(err)
					}
					want := "openai large response:" + strings.Repeat("x", (1<<20)*3/4)
					if marker == "externalmodel-openai-large-json-response" {
						want = "openai large response:" + strings.Repeat("x", (1<<20)+128) + "::OPENAI_RESPONSE_COMPLETE::"
					}
					if out.Model != "mock-openai-model" || len(out.Choices) != 1 || out.Choices[0].Message.Content != want {
						t.Fatal("passthrough response truncated or changed")
					}
					checkWire(t, p.receipts(t, id, 1)[0], "/v1/chat/completions", "mock-openai-model")
				})
			}
		})
		return ctx
	}).Feature())
}

func lookupTools() []any {
	return []any{map[string]any{"type": "function", "function": map[string]any{"name": "lookup", "parameters": map[string]any{"type": "object"}}}}
}

type sseResult struct {
	data     string
	duration time.Duration
}

func collectSSE(t *testing.T, resp *http.Response, onFirst func()) sseResult {
	t.Helper()
	defer resp.Body.Close()
	if resp.StatusCode != 200 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatalf("stream status=%d content-type=%q", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 4096), 2<<20)
	var first time.Time
	var data strings.Builder
	for scanner.Scan() {
		line := scanner.Text()
		data.WriteString(line)
		data.WriteByte('\n')
		if first.IsZero() && strings.HasPrefix(line, "data:") {
			first = time.Now()
			if onFirst != nil {
				onFirst()
			}
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatal(err)
	}
	if first.IsZero() {
		t.Fatal("empty stream")
	}
	return sseResult{data: data.String(), duration: time.Since(first)}
}

type rejectionSnapshot struct {
	identity  string
	count     float64
	pre, post float64
}

func translationRejections(t *testing.T, p *translationProbe) rejectionSnapshot {
	t.Helper()
	pre := processorRejections(t, p, apiNamespace, preAuthDeploy)
	post := processorRejections(t, p, tenantNamespace, extDeployment)
	return rejectionSnapshot{identity: pre.identity + ";" + post.identity, count: pre.count + post.count, pre: pre.count, post: post.count}
}

func processorRejections(t *testing.T, p *translationProbe, namespace, deployment string) rejectionSnapshot {
	t.Helper()
	client, err := kubernetes.NewForConfig(p.c.Client().RESTConfig())
	if err != nil {
		t.Fatal(err)
	}
	dep, err := client.AppsV1().Deployments(namespace).Get(p.ctx, deployment, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	selector := labels.Set{}
	for key, value := range dep.Spec.Selector.MatchLabels {
		selector[key] = value
	}
	if instance := dep.Spec.Template.Labels["maas.opendatahub.io/tenant-instance"]; instance != "" {
		selector["maas.opendatahub.io/tenant-instance"] = instance
	}
	pods, err := client.CoreV1().Pods(namespace).List(p.ctx, metav1.ListOptions{LabelSelector: selector.String()})
	if err != nil {
		t.Fatal(err)
	}
	var ready []corev1.Pod
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp != nil {
			continue
		}
		for _, cond := range pod.Status.Conditions {
			if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
				ready = append(ready, pod)
			}
		}
	}
	if len(ready) != 1 {
		t.Fatalf("expected one ready ExtProc pod, got %d", len(ready))
	}
	pod := ready[0]
	fwd, err := funcs.PortForwardService(p.ctx, p.c, namespace, deployment, 9090)
	if err != nil {
		t.Fatal(err)
	}
	defer fwd.Close()
	req, err := http.NewRequestWithContext(p.ctx, http.MethodGet, fwd.URL("http")+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+p.metricsToken)
	resp, err := (&http.Client{Timeout: 15 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	raw := readResponse(t, resp, 200)
	identity := string(pod.UID)
	for _, s := range pod.Status.ContainerStatuses {
		identity += fmt.Sprintf("/%s/%d", s.ContainerID, s.RestartCount)
	}
	return rejectionSnapshot{identity: identity, count: contract.PrometheusCounterTotalOrZero(string(raw), "praxis_extproc_body_size_rejections_total")}
}
