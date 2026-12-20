package executor

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/logging"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/util"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	cliproxyexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/session"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/usage"
	sdktranslator "github.com/router-for-me/CLIProxyAPI/v8/sdk/translator"
)

func TestCodexExecutorCacheHelper_OpenAIChatCompletions_StablePromptCacheKeyFromAPIKey(t *testing.T) {
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Set("userApiKey", "test-api-key")

	ctx := context.WithValue(context.Background(), "gin", ginCtx)
	executor := &CodexExecutor{}
	rawJSON := []byte(`{"model":"gpt-5.3-codex","stream":true}`)
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.3-codex",
		Payload: []byte(`{"model":"gpt-5.3-codex"}`),
	}
	url := "https://example.com/responses"

	httpReq, _, err := executor.cacheHelper(ctx, sdktranslator.FromString("openai"), url, req, rawJSON, nil)
	if err != nil {
		t.Fatalf("cacheHelper error: %v", err)
	}

	body, errRead := io.ReadAll(httpReq.Body)
	if errRead != nil {
		t.Fatalf("read request body: %v", errRead)
	}

	expectedKey := uuid.NewSHA1(uuid.NameSpaceOID, []byte("cli-proxy-api:codex:prompt-cache:test-api-key")).String()
	gotKey := ojson.GetBytes(body, "prompt_cache_key").String()
	if gotKey != expectedKey {
		t.Fatalf("prompt_cache_key = %q, want %q", gotKey, expectedKey)
	}
	if gotConversation := httpReq.Header.Get("Conversation_id"); gotConversation != "" {
		t.Fatalf("Conversation_id = %q, want empty", gotConversation)
	}
	if gotSession := httpReq.Header["Session-Id"]; len(gotSession) != 1 || gotSession[0] != expectedKey {
		t.Fatalf("Session-Id = %#v, want [%q]", gotSession, expectedKey)
	}
	if gotLegacySession := httpReq.Header.Get("Session_id"); gotLegacySession != "" {
		t.Fatalf("Session_id = %q, want empty", gotLegacySession)
	}

	httpReq2, _, err := executor.cacheHelper(ctx, sdktranslator.FromString("openai"), url, req, rawJSON, nil)
	if err != nil {
		t.Fatalf("cacheHelper error (second call): %v", err)
	}
	body2, errRead2 := io.ReadAll(httpReq2.Body)
	if errRead2 != nil {
		t.Fatalf("read request body (second call): %v", errRead2)
	}
	gotKey2 := ojson.GetBytes(body2, "prompt_cache_key").String()
	if gotKey2 != expectedKey {
		t.Fatalf("prompt_cache_key (second call) = %q, want %q", gotKey2, expectedKey)
	}
}

func TestCodexExecutorCacheHelper_UsesDerivedSessionUUID(t *testing.T) {
	t.Parallel()

	executor := &CodexExecutor{}
	req := cliproxyexecutor.Request{
		Model:    "gpt-5.4",
		Payload:  []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":"hello"}]}`),
		Metadata: map[string]any{cliproxyexecutor.DerivedSessionIDMetadataKey: "ctx:v1:derived-root"},
	}
	expectedKey := helps.DerivedSessionUUID("codex", req.Metadata)

	httpReq, body, err := executor.cacheHelper(context.Background(), sdktranslator.FormatOpenAI, "https://example.com/responses", req, []byte(`{"model":"gpt-5.4","stream":true}`), nil)
	if err != nil {
		t.Fatalf("cacheHelper error: %v", err)
	}
	if got := ojson.GetBytes(body, "prompt_cache_key").String(); got != expectedKey {
		t.Fatalf("prompt_cache_key = %q, want %q", got, expectedKey)
	}
	if got := httpReq.Header.Get("Session-Id"); got != expectedKey {
		t.Fatalf("Session-Id = %q, want %q", got, expectedKey)
	}
	if _, errParse := uuid.Parse(expectedKey); errParse != nil {
		t.Fatalf("derived prompt cache key %q is not a UUID: %v", expectedKey, errParse)
	}
}

func TestCodexPromptCacheHeaderSessions(t *testing.T) {
	for _, from := range []sdktranslator.Format{sdktranslator.FormatOpenAI, sdktranslator.FormatClaude} {
		for _, header := range []string{"X-Session-Id", "X-Session-Affinity"} {
			t.Run(from.String()+"/"+header, func(t *testing.T) {
				cacheKey := func(ctx context.Context, id string) string {
					t.Helper()
					req, opts := session.Enrich(cliproxyexecutor.Request{
						Model:   "gpt-6.3-astra",
						Payload: []byte(`{"messages":[{"role":"user","content":"hello"}]}`),
					}, cliproxyexecutor.Options{SourceFormat: from, Headers: http.Header{header: {id}}})
					raw := []byte(`{"model":"gpt-6.3-astra","stream":true}`)
					httpReq, body, err := (&CodexExecutor{}).cacheHelper(ctx, from, "https://example.com/responses", req, raw, nil, opts.Headers)
					if err != nil {
						t.Fatal(err)
					}
					key := ojson.GetBytes(body, "prompt_cache_key").String()
					if _, errParse := uuid.Parse(key); errParse != nil || httpReq.Header.Get("Session-Id") != key {
						t.Fatalf("want matching cache UUID, got prompt_cache_key=%q Session-Id=%q", key, httpReq.Header.Get("Session-Id"))
					}
					wsBody, wsHeaders, errWS := applyCodexPromptCacheHeadersWithContext(ctx, from, req, raw, opts.Headers)
					if errWS != nil {
						t.Fatal(errWS)
					}
					if ojson.GetBytes(wsBody, "prompt_cache_key").String() != key || headerValueCaseInsensitive(wsHeaders, "session_id") != key {
						t.Fatalf("WebSocket body and session_id must match HTTP cache key %q", key)
					}
					return key
				}
				ctx := t.Context()
				first := cacheKey(ctx, "ses_one")
				if first != cacheKey(ctx, "ses_one") || first == cacheKey(ctx, "ses_two") {
					t.Fatal("keyless requests must have stable, distinct per-session cache keys")
				}
				caller := usage.WithAPIKey(ctx, "caller-a")
				key := cacheKey(caller, "ses_one")
				if key == cacheKey(caller, "ses_two") || key == cacheKey(usage.WithAPIKey(ctx, "caller-b"), "ses_one") {
					t.Fatal("cache keys must isolate both sessions and callers")
				}
			})
		}
	}
}

func TestCodexPromptCacheWorkBuddyConversation(t *testing.T) {
	ctx := logging.WithEndpoint(t.Context(), "POST /v1/chat/completions")
	cacheKey := func(caller, conversation, agent, turn string) string {
		t.Helper()
		headers := http.Header{
			"X-Client-Product": {"WorkBuddy"}, "X-Conversation-Id": {conversation},
			"X-Agent-Id": {agent}, "X-Conversation-Message-Id": {turn},
		}
		req, opts := session.Enrich(cliproxyexecutor.Request{
			Model: "gpt-6.3-astra", Payload: []byte(`{"messages":[{"role":"user","content":"hello"}]}`),
		}, cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI, Headers: headers})
		execCtx := helps.EnsureSessionContext(usage.WithAPIKey(ctx, caller), opts, req.Payload)
		raw := []byte(`{"model":"gpt-6.3-astra","stream":true}`)
		httpReq, body, err := (&CodexExecutor{}).cacheHelper(execCtx, opts.SourceFormat, "https://example.com/responses", req, raw, nil, headers)
		if err != nil {
			t.Fatal(err)
		}
		key := ojson.GetBytes(body, "prompt_cache_key").String()
		if _, errParse := uuid.Parse(key); errParse != nil || key == conversation || httpReq.Header.Get("Session-Id") != key {
			t.Fatal("expected an opaque, matching prompt cache and session UUID")
		}
		wsBody, wsHeaders, errWS := applyCodexPromptCacheHeadersWithContext(execCtx, opts.SourceFormat, req, raw, headers)
		if errWS != nil || ojson.GetBytes(wsBody, "prompt_cache_key").String() != key || headerValueCaseInsensitive(wsHeaders, "session_id") != key {
			t.Fatal("HTTP and converted WebSocket cache keys differ")
		}
		return key
	}
	const first = "d35f88b0-4314-4459-a07b-0f53cfcb540c"
	const second = "24722016-675f-4a15-9067-a35181af4322"
	key := cacheKey("caller-a", first, "", "turn-1")
	if key != cacheKey("caller-a", first, "", "turn-2") {
		t.Fatal("a new turn changed the conversation cache key")
	}
	if key == cacheKey("caller-a", second, "", "turn-1") ||
		key == cacheKey("caller-b", first, "", "turn-1") ||
		key == cacheKey("caller-a", first, "agent-b", "turn-1") {
		t.Fatal("conversation, caller or subagent cache keys overlap")
	}
}

func TestCodexPromptCacheWorkBuddyPrecedence(t *testing.T) {
	const conversation = "d35f88b0-4314-4459-a07b-0f53cfcb540c"
	ctx := logging.WithEndpoint(usage.WithAPIKey(t.Context(), "caller-a"), "POST /v1/chat/completions")
	headers := http.Header{"X-Client-Product": {"WorkBuddy"}, "X-Conversation-Id": {conversation}}
	req := cliproxyexecutor.Request{Metadata: map[string]any{cliproxyexecutor.CanonicalSessionIDMetadataKey: "conv:" + conversation}}
	key := func(ctx context.Context, from sdktranslator.Format, h http.Header) string {
		t.Helper()
		got, err := codexPromptCacheID(ctx, from, req, nil, h)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	chat := sdktranslator.FormatOpenAI
	fallback := key(ctx, chat, nil)
	if fallback == "" || key(ctx, chat, headers) == fallback {
		t.Fatal("valid conversation did not take precedence over caller fallback")
	}
	for _, invalid := range []http.Header{
		{"X-Client-Product": {"Other"}, "X-Conversation-Id": {conversation}},
		{"X-Client-Product": {"WorkBuddy"}, "X-Request-Id": {conversation}},
		{"X-Client-Product": {"WorkBuddy"}, "X-Conversation-Id": {conversation, conversation}},
		{"X-Client-Product": {"WorkBuddy"}, "X-Conversation-Id": {" "}},
	} {
		if key(ctx, chat, invalid) != fallback {
			t.Fatal("ineligible headers changed the fallback")
		}
	}
	for _, invalid := range []string{"", "conv:other", "lcp:route"} {
		if key(util.WithSessionID(ctx, invalid), chat, headers) != fallback {
			t.Fatal("cleared or replaced session identity ignored")
		}
	}
	for _, invalid := range []string{"not-a-uuid", "00000000-0000-0000-0000-000000000000", "xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"} {
		h := headers.Clone()
		h.Set("X-Conversation-Id", invalid)
		if key(util.WithSessionID(ctx, "conv:"+invalid), chat, h) != fallback {
			t.Fatal("invalid conversation UUID changed the fallback")
		}
	}
	if key(logging.WithEndpoint(t.Context(), "POST /v1/chat/completions"), chat, headers) != "" {
		t.Fatal("unscoped caller unexpectedly got a conversation cache key")
	}
	if key(logging.WithEndpoint(ctx, "POST /v1/completions"), chat, headers) != fallback ||
		key(ctx, sdktranslator.FormatOpenAIResponse, headers) != "" ||
		key(ctx, sdktranslator.FormatClaude, headers) != "" {
		t.Fatal("unexpected cache key outside Chat Completions")
	}
	generic := util.WithSessionID(ctx, "header:generic")
	if key(generic, chat, headers) != helps.CodexHeaderSessionUUID(generic, req.Metadata) {
		t.Fatal("generic header session lost precedence")
	}
	req.Metadata[cliproxyexecutor.ExecutionSessionMetadataKey] = "execution"
	if key(ctx, chat, headers) != helps.ProviderSessionUUID("codex", req.Metadata) {
		t.Fatal("execution session lost precedence")
	}
	req.Payload = []byte(`{"prompt_cache_key":"explicit"}`)
	if key(ctx, chat, headers) != "explicit" {
		t.Fatal("explicit cache key lost precedence")
	}
}

func TestCodexPromptCacheWorkBuddyPayloadFilter(t *testing.T) {
	headers := http.Header{"X-Client-Product": {"WorkBuddy"}, "X-Conversation-Id": {"d35f88b0-4314-4459-a07b-0f53cfcb540c"}}
	ctx := logging.WithEndpoint(t.Context(), "POST /v1/chat/completions")
	req, _ := session.Enrich(cliproxyexecutor.Request{}, cliproxyexecutor.Options{Headers: headers})
	req.Metadata[cliproxyexecutor.CallerScopeMetadataKey] = session.CallerScope("caller-a")
	calls := 0
	ctx = helps.WithPayloadFinalizer(ctx, func(raw []byte) []byte {
		calls++
		doc := ojson.NewDoc(raw)
		if doc.Get("prompt_cache_key").String() == "" {
			t.Fatal("missing conversation key before finalization")
		}
		_ = doc.Delete("prompt_cache_key")
		return doc.Bytes()
	})
	_, body, err := (&CodexExecutor{}).cacheHelper(ctx, sdktranslator.FormatOpenAI, "https://example.com/responses", req, []byte(`{"model":"gpt-6.3-astra"}`), nil, headers)
	if err != nil || calls != 1 || ojson.GetBytes(body, "prompt_cache_key").Exists() {
		t.Fatal("conversation cache key bypassed final payload filtering")
	}
}

func TestCodexPromptCacheHeaderSessionPrecedence(t *testing.T) {
	ctx := t.Context()
	headers := http.Header{"X-Session-Id": {"ses_one"}}
	req, _ := session.Enrich(cliproxyexecutor.Request{Model: "gpt-6.3-astra", Payload: []byte(`{"prompt_cache_key":"explicit"}`)}, cliproxyexecutor.Options{Headers: headers})
	for _, from := range []sdktranslator.Format{sdktranslator.FormatOpenAI, sdktranslator.FormatClaude} {
		if got, err := codexPromptCacheID(ctx, from, req, nil, headers); err != nil || got != "explicit" {
			t.Fatalf("%s explicit cache key lost: key=%q err=%v", from, got, err)
		}
	}
	req.Payload = nil
	claudeHeaders := http.Header{helps.ClaudeCodeSessionHeader: {"claude-session"}}
	want, errClaude := codexPromptCacheID(ctx, sdktranslator.FormatClaude, cliproxyexecutor.Request{Model: req.Model}, nil, claudeHeaders)
	if errClaude != nil || want == "" {
		t.Fatalf("missing Claude Code cache key: %v", errClaude)
	}
	claudeHeaders.Set("X-Session-Id", "ses_one")
	if got, err := codexPromptCacheID(ctx, sdktranslator.FormatClaude, req, nil, claudeHeaders); err != nil || got != want {
		t.Fatalf("Claude Code identity lost: key=%q err=%v", got, err)
	}
	for _, id := range []string{"", "lcp:v1:route", "user:shared", "clientreq:turn"} {
		if got, err := codexPromptCacheID(util.WithSessionID(ctx, id), sdktranslator.FormatOpenAI, req, nil, nil); err != nil || got != "" {
			t.Fatalf("cleared or non-session identity %q must not generate a cache key: key=%q err=%v", id, got, err)
		}
	}
	if got, err := codexPromptCacheID(ctx, sdktranslator.FormatOpenAIResponse, req, nil, headers); err != nil || got != "" {
		t.Fatalf("unexpected Responses cache key: key=%q err=%v", got, err)
	}
}

func TestCodexPromptCacheHeaderSessionBeforePayloadRules(t *testing.T) {
	req := cliproxyexecutor.Request{Model: "gpt-6.3-astra"}
	opts := cliproxyexecutor.Options{SourceFormat: sdktranslator.FormatOpenAI, Headers: http.Header{"X-Session-Id": {"ses_example"}}}
	ctx := helps.EnsureSessionContext(t.Context(), opts, req.Payload)
	calls := 0
	ctx = helps.WithPayloadFinalizer(ctx, func(raw []byte) []byte {
		calls++
		doc := ojson.NewDoc(raw)
		if doc.Get("prompt_cache_key").String() == "" {
			t.Fatal("payload rules did not see the generated cache key")
		}
		_ = doc.Delete("prompt_cache_key")
		return doc.Bytes()
	})
	_, body, err := (&CodexExecutor{}).cacheHelper(ctx, opts.SourceFormat, "https://example.com/responses", req, []byte(`{"model":"gpt-6.3-astra"}`), nil, opts.Headers)
	if err != nil || calls != 1 || ojson.GetBytes(body, "prompt_cache_key").Exists() {
		t.Fatalf("payload filter must run once and remain final: calls=%d body=%s err=%v", calls, body, err)
	}
}

func TestCodexExecutorCacheHelper_ClaudeUsesClaudeCodeSessionID(t *testing.T) {
	executor := &CodexExecutor{}
	ctx := context.Background()
	url := "https://example.com/responses"
	rawJSON := []byte(`{"model":"gpt-5.4","stream":true}`)
	firstReq := cliproxyexecutor.Request{
		Model: "gpt-5.4-claude-cache-session",
		Payload: []byte(`{
			"model":"gpt-5.4",
			"metadata":{"user_id":"{\"device_id\":\"device-a\",\"account_uuid\":\"\",\"session_id\":\"cache-session-1\"}"},
			"messages":[{"role":"user","content":[{"type":"text","text":"first"}]}]
		}`),
	}
	secondReq := cliproxyexecutor.Request{
		Model: "gpt-5.4-claude-cache-session",
		Payload: []byte(`{
			"model":"gpt-5.4",
			"metadata":{"user_id":"{\"device_id\":\"device-b\",\"account_uuid\":\"\",\"session_id\":\"cache-session-1\"}"},
			"messages":[{"role":"user","content":[{"type":"text","text":"next"}]}]
		}`),
	}

	firstHTTPReq, _, err := executor.cacheHelper(ctx, sdktranslator.FromString("claude"), url, firstReq, rawJSON, nil)
	if err != nil {
		t.Fatalf("cacheHelper first error: %v", err)
	}
	secondHTTPReq, _, err := executor.cacheHelper(ctx, sdktranslator.FromString("claude"), url, secondReq, rawJSON, nil)
	if err != nil {
		t.Fatalf("cacheHelper second error: %v", err)
	}

	firstBody, errRead := io.ReadAll(firstHTTPReq.Body)
	if errRead != nil {
		t.Fatalf("read first request body: %v", errRead)
	}
	secondBody, errRead := io.ReadAll(secondHTTPReq.Body)
	if errRead != nil {
		t.Fatalf("read second request body: %v", errRead)
	}
	firstKey := ojson.GetBytes(firstBody, "prompt_cache_key").String()
	secondKey := ojson.GetBytes(secondBody, "prompt_cache_key").String()
	if firstKey == "" {
		t.Fatalf("first prompt_cache_key is empty; body=%s", string(firstBody))
	}
	if secondKey != firstKey {
		t.Fatalf("same Claude Code session_id produced different prompt_cache_key: first=%q second=%q", firstKey, secondKey)
	}
	if gotSession := firstHTTPReq.Header["Session-Id"]; len(gotSession) != 1 || gotSession[0] != firstKey {
		t.Fatalf("first Session-Id = %#v, want [%q]", gotSession, firstKey)
	}
	if gotSession := secondHTTPReq.Header["Session-Id"]; len(gotSession) != 1 || gotSession[0] != firstKey {
		t.Fatalf("second Session-Id = %#v, want [%q]", gotSession, firstKey)
	}
}

func TestCodexExecutorCacheHelper_ClaudeRejectsBareUserID(t *testing.T) {
	executor := &CodexExecutor{}
	req := cliproxyexecutor.Request{
		Model:   "gpt-5.4-claude-cache-bare-user",
		Payload: []byte(`{"model":"gpt-5.4","metadata":{"user_id":"same-user-across-chats"},"messages":[{"role":"user","content":[{"type":"text","text":"first"}]}]}`),
	}

	httpReq, _, err := executor.cacheHelper(context.Background(), sdktranslator.FromString("claude"), "https://example.com/responses", req, []byte(`{"model":"gpt-5.4","stream":true}`), nil)
	if err != nil {
		t.Fatalf("cacheHelper error: %v", err)
	}

	body, errRead := io.ReadAll(httpReq.Body)
	if errRead != nil {
		t.Fatalf("read request body: %v", errRead)
	}
	if got := ojson.GetBytes(body, "prompt_cache_key").String(); got != "" {
		t.Fatalf("bare metadata.user_id must not create prompt_cache_key, got %q; body=%s", got, string(body))
	}
	if got := httpReq.Header["Session-Id"]; len(got) != 0 {
		t.Fatalf("bare metadata.user_id must not create Session-Id, got %#v", got)
	}
	if got := httpReq.Header.Get("Session_id"); got != "" {
		t.Fatalf("bare metadata.user_id must not create Session_id, got %q", got)
	}
}

func TestApplyCodexHeadersUsesAccountHeaderForOAuth(t *testing.T) {
	httpReq := httptest.NewRequest("POST", "https://example.com/responses", nil)
	auth := &cliproxyauth.Auth{
		Provider: "codex",
		Metadata: map[string]any{"account_id": "acct-1"},
	}

	applyCodexHeaders(httpReq, auth, "oauth-token", true, nil)

	if got := httpReq.Header.Get("Chatgpt-Account-Id"); got != "acct-1" {
		t.Fatalf("Chatgpt-Account-Id = %q, want acct-1", got)
	}
}

func TestCodexExecutorCacheHelper_ClaudeUsesSessionHeader(t *testing.T) {
	executor := &CodexExecutor{}
	recorder := httptest.NewRecorder()
	ginCtx, _ := gin.CreateTestContext(recorder)
	ginCtx.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	ginCtx.Request.Header.Set(helps.ClaudeCodeSessionHeader, "cache-session-header")
	ctx := context.WithValue(context.Background(), "gin", ginCtx)

	firstReq := cliproxyexecutor.Request{
		Model:   "gpt-5.4-claude-cache-header",
		Payload: []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":[{"type":"text","text":"first"}]}]}`),
	}
	secondReq := cliproxyexecutor.Request{
		Model:   "gpt-5.4-claude-cache-header",
		Payload: []byte(`{"model":"gpt-5.4","messages":[{"role":"user","content":[{"type":"text","text":"next"}]}]}`),
	}
	rawJSON := []byte(`{"model":"gpt-5.4","stream":true}`)
	url := "https://example.com/responses"

	firstHTTPReq, _, err := executor.cacheHelper(ctx, sdktranslator.FromString("claude"), url, firstReq, rawJSON, nil)
	if err != nil {
		t.Fatalf("cacheHelper first error: %v", err)
	}
	secondHTTPReq, _, err := executor.cacheHelper(ctx, sdktranslator.FromString("claude"), url, secondReq, rawJSON, nil)
	if err != nil {
		t.Fatalf("cacheHelper second error: %v", err)
	}

	firstBody, errRead := io.ReadAll(firstHTTPReq.Body)
	if errRead != nil {
		t.Fatalf("read first request body: %v", errRead)
	}
	secondBody, errRead := io.ReadAll(secondHTTPReq.Body)
	if errRead != nil {
		t.Fatalf("read second request body: %v", errRead)
	}
	firstKey := ojson.GetBytes(firstBody, "prompt_cache_key").String()
	secondKey := ojson.GetBytes(secondBody, "prompt_cache_key").String()
	if firstKey == "" {
		t.Fatalf("first prompt_cache_key is empty; body=%s", string(firstBody))
	}
	if secondKey != firstKey {
		t.Fatalf("same Claude Code session header produced different prompt_cache_key: first=%q second=%q", firstKey, secondKey)
	}
}

func TestCodexExecutorCacheHelper_ClaudeAgentScopeUsesResolvedModelAcrossHTTPAndWebsocket(t *testing.T) {
	executor := &CodexExecutor{}
	url := "https://example.com/responses"
	req := cliproxyexecutor.Request{
		Model:   "requested-alias-high",
		Payload: []byte(`{"model":"requested-alias","messages":[{"role":"user","content":"hello"}]}`),
	}
	rootHeaders := http.Header{}
	rootHeaders.Set(helps.ClaudeCodeSessionHeader, "resolved-model-session")
	childHeaders := rootHeaders.Clone()
	childHeaders.Set(helps.ClaudeCodeAgentHeader, "agent-a")
	rawJSON := []byte(`{"model":"gpt-5.4","stream":true}`)

	rootRequest, _, errRoot := executor.cacheHelper(context.Background(), sdktranslator.FromString("claude"), url, req, rawJSON, nil, rootHeaders)
	if errRoot != nil {
		t.Fatalf("root cacheHelper error: %v", errRoot)
	}
	rootBody, errReadRoot := io.ReadAll(rootRequest.Body)
	if errReadRoot != nil {
		t.Fatalf("read root body: %v", errReadRoot)
	}
	rootKey := ojson.GetBytes(rootBody, "prompt_cache_key").String()

	childRequest, _, errChild := executor.cacheHelper(context.Background(), sdktranslator.FromString("claude"), url, req, rawJSON, nil, childHeaders)
	if errChild != nil {
		t.Fatalf("child cacheHelper error: %v", errChild)
	}
	childBody, errReadChild := io.ReadAll(childRequest.Body)
	if errReadChild != nil {
		t.Fatalf("read child body: %v", errReadChild)
	}
	childKey := ojson.GetBytes(childBody, "prompt_cache_key").String()
	if rootKey == "" || childKey == "" || rootKey == childKey {
		t.Fatalf("agent prompt keys are not isolated: root=%q child=%q", rootKey, childKey)
	}

	aliasReq := req
	aliasReq.Model = "another-local-alias-low"
	aliasRequest, _, errAlias := executor.cacheHelper(context.Background(), sdktranslator.FromString("claude"), url, aliasReq, rawJSON, nil, childHeaders)
	if errAlias != nil {
		t.Fatalf("alias cacheHelper error: %v", errAlias)
	}
	aliasBody, errReadAlias := io.ReadAll(aliasRequest.Body)
	if errReadAlias != nil {
		t.Fatalf("read alias body: %v", errReadAlias)
	}
	if aliasKey := ojson.GetBytes(aliasBody, "prompt_cache_key").String(); aliasKey != childKey {
		t.Fatalf("resolved model key fragmented by request alias: first=%q alias=%q", childKey, aliasKey)
	}

	websocketBody, _, errWebsocket := applyCodexPromptCacheHeadersWithContext(context.Background(), sdktranslator.FromString("claude"), aliasReq, rawJSON, childHeaders)
	if errWebsocket != nil {
		t.Fatalf("websocket prompt cache error: %v", errWebsocket)
	}
	if websocketKey := ojson.GetBytes(websocketBody, "prompt_cache_key").String(); websocketKey != childKey {
		t.Fatalf("HTTP/WebSocket prompt keys differ: http=%q websocket=%q", childKey, websocketKey)
	}
}
