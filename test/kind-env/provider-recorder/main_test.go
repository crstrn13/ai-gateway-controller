package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestSafeRoutingDiagnosticAcceptsOnlyBoundedHarnessIDs(t *testing.T) {
	t.Parallel()

	if got := safeRoutingDiagnostic("ipp-route-trace-mixed-23"); got != "ipp-route-trace-mixed-23" {
		t.Fatalf("safe diagnostic ID changed: %q", got)
	}
	for _, value := range []string{"", "contains space", "secret=value", string(make([]byte, 97))} {
		if got := safeRoutingDiagnostic(value); got != "" {
			t.Errorf("unsafe diagnostic ID was retained: %q", got)
		}
	}
}

func TestSafeRoutingCandidateAllowsOnlyProviderAwareFixtureCandidates(t *testing.T) {
	t.Parallel()

	for input, want := range map[string]string{
		"demo-model/provider-api-translation-openai":         "demo-model/provider-api-translation-openai",
		"demo-model/provider-api-translation-anthropic":      "demo-model/provider-api-translation-anthropic",
		"demo-model/provider-api-translation-bedrock-mantle": "demo-model/provider-api-translation-bedrock-mantle",
		"spoofed-candidate": "",
	} {
		if got := safeRoutingCandidate(input); got != want {
			t.Errorf("safeRoutingCandidate(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestProviderAwareRecorderSelectsBedrockCredentialByTargetModel(t *testing.T) {
	t.Parallel()

	config := recorderConfig{
		responseMode:       "provider-aware",
		openAICredential:   "openai-test-key",
		bedrockCredential:  "bedrock-test-key",
		credentialRequired: true,
	}
	request := httptest.NewRequestWithContext(context.Background(), "POST", "/v1/chat/completions", nil)
	request.Header.Set("Authorization", "Bearer bedrock-test-key")

	if !config.validCredential(request, map[string]any{"model": "openai.gpt-oss-20b"}) {
		t.Fatal("Bedrock target model should validate against its bearer fixture key")
	}
	if config.validCredential(request, map[string]any{"model": "mock-openai-model"}) {
		t.Fatal("Bedrock key must not validate for ordinary OpenAI target model")
	}
	request.Header.Del("Authorization")
	request.Header.Set("X-Api-Key", "bedrock-test-key")
	if config.validCredential(request, map[string]any{"model": "openai.gpt-oss-20b"}) {
		t.Fatal("Bedrock Mantle fixture must require a Bearer credential")
	}
}

func TestSafeRoutingRevisionAndRequestID(t *testing.T) {
	t.Parallel()

	revision := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	if got := safeRoutingRevision(revision); got != revision {
		t.Fatalf("safe revision changed: %q", got)
	}
	if got := safeRoutingRevision("not-a-revision"); got != "" {
		t.Errorf("invalid revision was retained: %q", got)
	}
	requestID := "01234567-89ab-cdef-0123-456789abcdef"
	if got := safeRoutingRequestID(requestID); got != requestID {
		t.Fatalf("safe routing request ID changed: %q", got)
	}
	if got := safeRoutingRequestID("not-a-request-id"); got != "" {
		t.Errorf("invalid request ID was retained: %q", got)
	}
}

func TestAnthropicOverlayReloadStreamUsesDedicatedDelay(t *testing.T) {
	t.Parallel()

	config := recorderConfig{
		streamEventDelay:   400 * time.Millisecond,
		overlayReloadDelay: 12 * time.Second,
	}
	reloadRequest := map[string]any{
		"messages": []any{map[string]any{
			"role": "user", "content": "externalmodel-overlay-reload-active-anthropic-stream",
		}},
	}
	ordinaryRequest := map[string]any{
		"messages": []any{map[string]any{"role": "user", "content": "regular stream"}},
	}

	if got := config.anthropicStreamDelay(reloadRequest); got != 12*time.Second {
		t.Errorf("overlay reload stream delay = %s, want 12s", got)
	}
	if got := config.anthropicStreamDelay(ordinaryRequest); got != 400*time.Millisecond {
		t.Errorf("ordinary stream delay = %s, want 400ms", got)
	}
	config.overlayReloadDelay = 0
	if got := config.anthropicStreamDelay(reloadRequest); got != 400*time.Millisecond {
		t.Errorf("overlay reload stream without dedicated delay = %s, want 400ms", got)
	}
}

func TestBedrockOverlayReloadStreamUsesDedicatedDelay(t *testing.T) {
	t.Setenv("BEDROCK_OVERLAY_RELOAD_STREAM_EVENT_DELAY", "40s")

	requestBody := map[string]any{
		"messages": []any{map[string]any{
			"role": "user", "content": "externalmodel-overlay-reload-active-bedrock-stream",
		}},
	}
	if got := bedrockOverlayReloadDelay(requestBody); got != 40*time.Second {
		t.Errorf("Bedrock overlay reload stream delay = %s, want 40s", got)
	}
}

func TestOpenAILargeJSONFixtureExceedsTranslationResponseLimit(t *testing.T) {
	t.Parallel()

	requestBody := map[string]any{
		"model": "mock-openai-model",
		"messages": []any{map[string]any{
			"role": "user", "content": "externalmodel-openai-large-json-response",
		}},
	}
	response := httptest.NewRecorder()
	writeOpenAIResponse(response, requestBody)

	var decoded openAIResponse
	if err := json.Unmarshal(response.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("large OpenAI fixture response is invalid JSON: %v", err)
	}
	expectedContent := "openai large response:" + strings.Repeat("x", externalModelResponseLimitBytes+128) + openAILargeResponseTerminal
	if len(decoded.Choices) != 1 || decoded.Choices[0].Message.Content != expectedContent {
		t.Fatalf("large OpenAI response content was not generated: choices=%d", len(decoded.Choices))
	}
	if decoded.ID != "chatcmpl-kind" || decoded.Model != "mock-openai-model" ||
		decoded.Choices[0].FinishReason != "stop" || decoded.Usage.TotalTokens != 3 {
		t.Fatalf("large OpenAI response metadata changed: %#v", decoded)
	}
}

func TestOpenAIUnderLimitJSONFixtureRemainsLargeButBounded(t *testing.T) {
	t.Parallel()

	requestBody := map[string]any{
		"model": "mock-openai-model",
		"messages": []any{map[string]any{
			"role": "user", "content": "externalmodel-openai-under-limit-json-response",
		}},
	}
	response := httptest.NewRecorder()
	writeOpenAIResponse(response, requestBody)

	var decoded openAIResponse
	if err := json.Unmarshal(response.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("under-limit OpenAI fixture response is invalid JSON: %v", err)
	}
	if got := len(response.Body.Bytes()); got <= 700*1024 || got >= externalModelResponseLimitBytes {
		t.Fatalf("under-limit OpenAI fixture response is %d bytes, want 700 KiB < size < %d", got, externalModelResponseLimitBytes)
	}
	if len(decoded.Choices) != 1 || len(decoded.Choices[0].Message.Content) <= 700*1024 {
		t.Fatalf("under-limit OpenAI response content was not generated: choices=%d", len(decoded.Choices))
	}
}

func TestInspectAnthropicRequestReportsOnlyStructuralCompatibilityData(t *testing.T) {
	t.Parallel()

	request := map[string]any{
		"model":      "provider-model",
		"max_tokens": float64(4096),
		"messages": []any{map[string]any{
			"role": "user",
			"content": []any{
				map[string]any{"type": "text", "text": "before"},
				map[string]any{"type": "image", "source": map[string]any{
					"type": "base64", "media_type": "image/png",
					"data": "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAIAAACQd1PeAAAADUlEQVR4nGP4z8AAAAMBAQDJ/pLvAAAAAElFTkSuQmCC",
				}},
				map[string]any{"type": "text", "text": "after"},
				map[string]any{"type": "image", "source": map[string]any{
					"type": "url", "url": "https://images.example.test/p.png",
				}},
			},
		}},
	}
	inspection := inspectAnthropicRequest(request)
	if !inspection.Valid || inspection.MaxTokens != 4096 || !inspection.LegacyOptionsAbsent {
		t.Fatalf("Anthropic request metadata = valid %t max_tokens %d legacy_absent %t", inspection.Valid, inspection.MaxTokens, inspection.LegacyOptionsAbsent)
	}
	if got, want := inspection.BlockTypes, []string{"text", "image", "text", "image"}; !equalStrings(got, want) {
		t.Fatalf("content block types = %v, want %v", got, want)
	}
	if got, want := inspection.ImageSources, []string{"base64", "url"}; !equalStrings(got, want) {
		t.Fatalf("image source types = %v, want %v", got, want)
	}
	for field, value := range map[string]any{
		"user":                "must-not-reach-anthropic",
		"n":                   float64(2),
		"seed":                float64(17),
		"parallel_tool_calls": true,
	} {
		requestWithLegacyOption := map[string]any{}
		for key, item := range request {
			requestWithLegacyOption[key] = item
		}
		requestWithLegacyOption[field] = value
		inspection = inspectAnthropicRequest(requestWithLegacyOption)
		if inspection.Valid || inspection.LegacyOptionsAbsent {
			t.Errorf("unexpected compatibility option %q accepted: valid=%t legacy_absent=%t", field, inspection.Valid, inspection.LegacyOptionsAbsent)
		}
	}
}

func TestObserveDoesNotPersistLargeRequestText(t *testing.T) {
	t.Parallel()

	prompt := strings.Repeat("x", 1536*1024)
	r := httptest.NewRequestWithContext(t.Context(), "POST", "/v1/messages", nil)
	body := map[string]any{"messages": []any{map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": prompt}}}}}
	observation := observe(r, "provider-aware", body, "", true, true, true)
	if len(observation.MessageText) != 0 {
		t.Fatalf("large prompt text was persisted in observation: %d strings", len(observation.MessageText))
	}
}

func TestProviderAwareRecorderRejectsInvalidAnthropicPayload(t *testing.T) {
	t.Parallel()

	config := recorderConfig{
		provider:           "translation",
		responseMode:       "provider-aware",
		tlsRequired:        false,
		credentialRequired: false,
		requestIDPattern:   regexp.MustCompile(`^[A-Za-z0-9._-]{1,80}$`),
	}
	request := httptest.NewRequestWithContext(t.Context(), "POST", "http://provider.test/v1/messages", strings.NewReader(
		`{"model":"provider-model","max_tokens":8,"messages":[{"role":"user","content":[]}]} `))
	response := httptest.NewRecorder()
	config.handleInference(response, request)
	if response.Code != 400 {
		t.Fatalf("invalid Anthropic payload status = %d, want 400", response.Code)
	}
}

func equalStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for index := range got {
		if got[index] != want[index] {
			return false
		}
	}
	return true
}

func TestRecorderRejectsOversizedJSONWithTrailingWhitespace(t *testing.T) {
	t.Parallel()
	body := `{}` + strings.Repeat(" ", (12<<20)-1)
	request := httptest.NewRequestWithContext(t.Context(), "POST", "/v1/messages", strings.NewReader(body))
	response := httptest.NewRecorder()
	recorderConfig{}.handleInference(response, request)
	if response.Code != 413 {
		t.Fatalf("oversized valid JSON status = %d, want 413", response.Code)
	}
}

func TestAnthropicStreamMustBeBoolean(t *testing.T) {
	t.Parallel()
	for _, value := range []any{"true", float64(1), nil} {
		if anthropicTopLevelFieldsAreValid(map[string]any{"stream": value}) {
			t.Errorf("accepted non-boolean stream: %T", value)
		}
	}
	for _, value := range []bool{true, false} {
		if !anthropicTopLevelFieldsAreValid(map[string]any{"stream": value}) {
			t.Errorf("rejected stream %t", value)
		}
	}
	if !anthropicTopLevelFieldsAreValid(map[string]any{}) {
		t.Fatal("stream may be omitted")
	}
}

func TestStreamFailureFixturesExposeLifecycleAndNeverCompleteSuccessfully(t *testing.T) {
	for _, protocol := range []string{"openai", "anthropic"} {
		for _, mode := range []string{"error", "truncate", "cancel"} {
			t.Run(protocol+"-"+mode, func(t *testing.T) {
				id := "fixture-" + protocol + "-" + mode
				path := "/v1/chat/completions"
				if protocol == "anthropic" {
					path = "/v1/messages"
				}
				body := map[string]any{"model": "demo", "stream": true, "messages": []any{
					map[string]any{"role": "user", "content": "translation-contract-stream-" + mode},
				}}
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.URL.Path == "/__test/stream-lifecycle" {
						handleStreamLifecycle(w, r)
						return
					}
					if !writeStreamFailureFixture(w, r, body) {
						t.Error("fixture was not selected")
					}
				}))
				defer server.Close()
				request, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+path, nil)
				if err != nil {
					t.Fatal(err)
				}
				request.Header.Set("X-Ipp-Diagnostic-Id", id)
				response, err := server.Client().Do(request)
				if err != nil {
					t.Fatal(err)
				}
				defer response.Body.Close()
				if response.StatusCode != http.StatusOK || response.Header.Get("Content-Type") != "text/event-stream" {
					t.Fatalf("expected successful stream headers: %v", response.Status)
				}
				var payload []byte
				var readErr error
				if mode == "cancel" {
					reader := bufio.NewReader(response.Body)
					for lineIndex := 0; lineIndex < 20; lineIndex++ {
						line, err := reader.ReadString('\n')
						if err != nil {
							t.Fatal(err)
						}
						payload = append(payload, []byte(line)...)
						if line == "\n" {
							break
						}
					}
					state := readLifecycleForTest(t, server, id)
					if !state.Active || state.State != "started" {
						t.Fatalf("stream was not active: %+v", state)
					}
					response.Body.Close()
				} else {
					payload, readErr = io.ReadAll(response.Body)
				}
				if strings.Contains(string(payload), "[DONE]") || strings.Contains(string(payload), "event: message_stop") {
					t.Fatal("failure fixture emitted normal terminal")
				}
				if mode != "cancel" && !strings.Contains(string(payload), "partial reply") {
					t.Fatal("no partial content")
				}
				if mode == "error" && (readErr != nil || !strings.Contains(string(payload), "synthetic stream failure")) {
					t.Fatalf("missing protocol error: %v %s", readErr, payload)
				}
				if mode == "truncate" && readErr == nil {
					t.Fatal("truncated HTTP response completed cleanly")
				}
				expected := map[string]string{"error": "error", "truncate": "truncated", "cancel": "cancelled"}[mode]
				deadline := time.Now().Add(3 * time.Second)
				for time.Now().Before(deadline) {
					state := readLifecycleForTest(t, server, id)
					if !state.Active {
						if state.State != expected {
							t.Fatalf("state=%s, want %s", state.State, expected)
						}
						return
					}
					time.Sleep(time.Millisecond)
				}
				t.Fatal("backend did not observe termination")
			})
		}
	}
}

func readLifecycleForTest(t *testing.T, server *httptest.Server, id string) streamLifecycle {
	t.Helper()
	request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL+"/__test/stream-lifecycle?id="+id, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := server.Client().Do(request)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("lifecycle HTTP %d", response.StatusCode)
	}
	var state streamLifecycle
	if err := json.NewDecoder(response.Body).Decode(&state); err != nil {
		t.Fatal(err)
	}
	return state
}

func TestFailureFixtureRequiresStreamAndSafeCorrelationID(t *testing.T) {
	body := map[string]any{"stream": false, "messages": []any{map[string]any{"content": "translation-contract-stream-error"}}}
	request := httptest.NewRequestWithContext(t.Context(), "POST", "/v1/messages", nil)
	response := httptest.NewRecorder()
	if writeStreamFailureFixture(response, request, body) {
		t.Fatal("non-streaming control intercepted")
	}
	body["stream"] = true
	request.Header.Set("X-Ipp-Diagnostic-Id", "secret=value")
	if !writeStreamFailureFixture(response, request, body) || response.Code != http.StatusBadRequest {
		t.Fatal("unsafe correlation ID accepted")
	}
}

func TestOpenAIStreamUsageIsEmittedOnlyWhenRequested(t *testing.T) {
	for _, includeUsage := range []bool{false, true} {
		body := map[string]any{"model": "demo", "stream": true, "stream_options": map[string]any{"include_usage": includeUsage}}
		response := httptest.NewRecorder()
		writeOpenAIResponse(response, body)
		if got := strings.Contains(response.Body.String(), `"total_tokens":3`); got != includeUsage {
			t.Fatalf("usage presence %t, requested %t", got, includeUsage)
		}
	}
}

func TestAzureCredentialUsesAPIKeyRatherThanBearerOrXAPIKey(t *testing.T) {
	t.Parallel()
	config := recorderConfig{responseMode: "provider-aware", credentialRequired: true, openAICredential: "synthetic-azure-key"}
	request := httptest.NewRequestWithContext(t.Context(), "POST", "/openai/deployments/mock-azure-model/chat/completions", nil)
	request.Header.Set("Authorization", "Bearer synthetic-azure-key")
	request.Header.Set("X-Api-Key", "synthetic-azure-key")
	if config.validCredential(request, nil) {
		t.Fatal("Azure accepted another provider's credential header")
	}
	request.Header.Set("Api-Key", "wrong-key")
	if config.validCredential(request, nil) {
		t.Fatal("Azure accepted the wrong credential")
	}
	request.Header.Set("Api-Key", "synthetic-azure-key")
	if !config.validCredential(request, nil) {
		t.Fatal("Azure rejected its configured api-key")
	}
	observation := observe(request, "provider-aware", nil, "", true, true, true)
	if !observation.APIKeyPresent {
		t.Fatal("Azure header presence not observed")
	}
	encoded, err := json.Marshal(observation)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(encoded), "synthetic-azure-key") {
		t.Fatal("observation exposed credential value")
	}
}

func TestConcurrentStreamLifecyclesRemainRequestScoped(t *testing.T) {
	t.Parallel()
	for _, id := range []string{"parallel-stream-a", "parallel-stream-b", "parallel-stream-c"} {
		t.Run(id, func(t *testing.T) {
			t.Parallel()
			setStreamLifecycle(id, "started", true)
			response := httptest.NewRecorder()
			handleStreamLifecycle(response, httptest.NewRequestWithContext(t.Context(), "GET", "/__test/stream-lifecycle?id="+id, nil))
			var state streamLifecycle
			if err := json.Unmarshal(response.Body.Bytes(), &state); err != nil {
				t.Fatal(err)
			}
			if state.DiagnosticID != id || !state.Active || state.ActiveCalls < 1 {
				t.Fatalf("wrong lifecycle: %+v", state)
			}
			setStreamLifecycle(id, "cancelled", false)
		})
	}
}

func TestAnthropicStreamClosesBlocksAndFragmentsToolArguments(t *testing.T) {
	t.Parallel()
	response := httptest.NewRecorder()
	writeAnthropicStream(response, map[string]any{"tools": []any{map[string]any{"name": "lookup"}}}, 0)
	open := map[int]bool{}
	arguments := ""
	fragments := 0
	for _, frame := range strings.Split(response.Body.String(), "\n\n") {
		for _, line := range strings.Split(frame, "\n") {
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var event struct {
				Type  string `json:"type"`
				Index int    `json:"index"`
				Delta struct {
					PartialJSON string `json:"partial_json"`
				} `json:"delta"`
			}
			if err := json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &event); err != nil {
				t.Fatal(err)
			}
			switch event.Type {
			case "content_block_start":
				if open[event.Index] {
					t.Fatal("block started twice")
				}
				open[event.Index] = true
			case "content_block_stop":
				if !open[event.Index] {
					t.Fatal("inactive block stopped")
				}
				open[event.Index] = false
			case "content_block_delta":
				if !open[event.Index] {
					t.Fatal("delta for inactive block")
				}
				if event.Delta.PartialJSON != "" {
					arguments += event.Delta.PartialJSON
					fragments++
				}
			case "message_delta":
				for _, active := range open {
					if active {
						t.Fatal("stop reason preceded block stop")
					}
				}
			}
		}
	}
	if len(open) != 2 || fragments != 2 || arguments != `{"ok":true}` {
		t.Fatalf("fixture contract changed: blocks=%v fragments=%d arguments=%s", open, fragments, arguments)
	}
}
