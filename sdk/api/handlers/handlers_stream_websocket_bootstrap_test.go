package handlers

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"testing"

	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/pluginapi"
)

// The manager has accepted a stream, but the handler has not sent a byte:
// its interceptor consumed the first chunk. A 502 after a WebSocket write
// must not start another generation in the handler's bootstrap retry loop.
func TestStreamBootstrapWebsocketTurnReplay(t *testing.T) {
	for _, tc := range []struct {
		name       string
		turn       *coreexecutor.UpstreamWebsocketTurnError
		wantCalls  int
		wantStatus int
	}{
		{"outcome_unknown", &coreexecutor.UpstreamWebsocketTurnError{Cause: errors.New("connection lost")}, 1, http.StatusBadGateway},
		{"full_context_required", &coreexecutor.UpstreamWebsocketTurnError{FullContextRequired: true}, 1, http.StatusConflict},
		{"explicitly_not_sent", &coreexecutor.UpstreamWebsocketTurnError{NotSent: true}, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := &bootstrapStreamExecutor{stream: func(_ context.Context, call int) (*coreexecutor.StreamResult, error) {
				chunks := make(chan coreexecutor.StreamChunk, 2)
				if call == 1 {
					chunks <- coreexecutor.StreamChunk{Payload: []byte("hidden")}
					chunks <- coreexecutor.StreamChunk{Err: fmt.Errorf("stream: %w", tc.turn)}
				} else {
					chunks <- coreexecutor.StreamChunk{Payload: []byte("retried")}
				}
				close(chunks)
				return &coreexecutor.StreamResult{Chunks: chunks}, nil
			}}
			handler, _ := registerBootstrapExecutor(t, executor)
			handler.SetPluginHost(&handlerInterceptorTestHost{interceptStreamChunk: func(_ context.Context, req pluginapi.StreamChunkInterceptRequest) pluginapi.StreamChunkInterceptResponse {
				return pluginapi.StreamChunkInterceptResponse{DropChunk: string(req.Body) == "hidden"}
			}})
			data, _, errs := handler.ExecuteStreamWithAuthManager(t.Context(), "openai", "bootstrap-model", []byte(`{"model":"bootstrap-model"}`), "")
			var got string
			for payload := range data {
				got += string(payload)
			}
			var status int
			for msg := range errs {
				if msg != nil {
					status = msg.StatusCode
				}
			}
			if executor.Calls() != tc.wantCalls || status != tc.wantStatus ||
				(tc.wantCalls == 1 && got != "") || (tc.wantCalls == 2 && got != "retried") {
				t.Fatalf("got %d attempts, HTTP error %d and payload %q; want %d attempts and error %d", executor.Calls(), status, got, tc.wantCalls, tc.wantStatus)
			}
		})
	}
}
