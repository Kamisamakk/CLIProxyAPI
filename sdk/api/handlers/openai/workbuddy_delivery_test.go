package openai

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/kvstore"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/registry"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
	coreauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	coreexecutor "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/executor"
	sdkconfig "github.com/router-for-me/CLIProxyAPI/v8/sdk/config"
)

const wbDeliveryModel = "gpt-delivery-test"
const wbDeliveryBody = `{"model":"gpt-delivery-test","stream":true,"stream_options":{"include_usage":true},"messages":[{"role":"user","content":"test"}]}`

func wbIsolateDelivery(t *testing.T) {
	t.Helper()
	previous := kvstore.RegisterHomeProvider(nil)
	t.Cleanup(func() { kvstore.RegisterHomeProvider(previous) })
	if err := kvstore.ConfigureLocal(true, filepath.Join(t.TempDir(), "delivery.db")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := kvstore.ShutdownLocal(); err != nil {
			t.Error(err)
		}
	})
}

func wbDeliveryRequest(ctx context.Context, key string) *http.Request {
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", strings.NewReader(wbDeliveryBody))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Client-Product", "WorkBuddy")
	req.Header.Set("X-Conversation-Id", "6f6d36e2-e13f-4137-a221-0b60b541d9a0")
	req.Header.Set("X-Request-Id", key)
	return req
}

// Capture application writes independently from the ResponseRecorder's
// concatenated bytes. A final flush failure can follow a fully accepted Write.
type wbDeliveryWriter struct {
	gin.ResponseWriter
	writes  [][]byte
	flushes int
	fault   string
}

func (w *wbDeliveryWriter) Write(b []byte) (int, error) {
	w.writes = append(w.writes, bytes.Clone(b))
	switch w.fault {
	case "write":
		return 0, io.ErrClosedPipe
	case "short":
		return w.ResponseWriter.Write(b[:len(b)/2])
	}
	return w.ResponseWriter.Write(b)
}

func (w *wbDeliveryWriter) WriteString(s string) (int, error) { return w.Write([]byte(s)) }

func (w *wbDeliveryWriter) FlushError() error {
	w.flushes++
	if w.fault == "flush" {
		return io.ErrClosedPipe
	}
	w.ResponseWriter.Flush()
	return nil
}

type wbDeliveryExecutor struct {
	mockStreamExecutor
	attempts atomic.Int32
}

func (e *wbDeliveryExecutor) ExecuteStream(ctx context.Context, auth *coreauth.Auth, req coreexecutor.Request, opts coreexecutor.Options) (*coreexecutor.StreamResult, error) {
	e.attempts.Add(1)
	return e.mockStreamExecutor.ExecuteStream(ctx, auth, req, opts)
}

func TestWorkBuddyDeliveryChatEntry(t *testing.T) {
	wbIsolateDelivery(t)
	e := &wbDeliveryExecutor{}
	e.chunks = []string{wbChatText, wbChatStart, wbChatSecond, wbChatNext, wbChatEnd, wbChatUsage}
	manager := coreauth.NewManager(nil, nil, nil)
	manager.RegisterExecutor(e)
	auth := &coreauth.Auth{ID: "wb-delivery-test", Provider: e.Identifier(), Status: coreauth.StatusActive}
	if _, err := manager.Register(t.Context(), auth); err != nil {
		t.Fatal(err)
	}
	registry.GetGlobalRegistry().RegisterClient(auth.ID, auth.Provider, []*registry.ModelInfo{{ID: wbDeliveryModel}})
	t.Cleanup(func() { registry.GetGlobalRegistry().UnregisterClient(auth.ID) })
	h := NewOpenAIAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, manager))
	router := gin.New()
	var writer *wbDeliveryWriter
	router.POST("/v1/chat/completions", func(c *gin.Context) {
		writer = &wbDeliveryWriter{ResponseWriter: c.Writer}
		c.Writer = writer
		c.Set("userApiKey", "fixture-caller")
		h.ChatCompletions(c)
	})
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, wbDeliveryRequest(t.Context(), t.Name()))
	if rec.Code != http.StatusOK || len(writer.writes) != 2 || writer.flushes != 2 ||
		string(writer.writes[0]) != "data: "+wbChatText+"\n\n" ||
		!bytes.Equal(rec.Body.Bytes(), bytes.Join(writer.writes, nil)) {
		t.Fatalf("unexpected status %d, writes %d, flushes %d", rec.Code, len(writer.writes), writer.flushes)
	}
	last := string(writer.writes[1])
	frames := strings.Split(strings.TrimSuffix(last, "\n\n"), "\n\n")
	if len(frames) != 4 || frames[1] != "data: "+wbChatEnd || frames[2] != "data: "+wbChatUsage ||
		frames[3] != "data: [DONE]" || strings.Count(last, "[DONE]") != 1 || !strings.HasPrefix(frames[0], "data: ") {
		t.Fatal("tool, finish, usage and DONE were not delivered as one write")
	}
	tools := ojson.Get(strings.TrimPrefix(frames[0], "data: "), "choices.0.delta.tool_calls").Array()
	if len(tools) != 2 || tools[0].Get("id").Str != "call_a" || tools[0].Get("function.arguments").Str != `{"a":1}` ||
		tools[1].Get("id").Str != "call_b" || tools[1].Get("function.arguments").Str != `{"k":"a\nb"}` {
		t.Fatal("first event did not contain both complete calls")
	}
	retry := httptest.NewRecorder()
	router.ServeHTTP(retry, wbDeliveryRequest(t.Context(), t.Name()))
	if retry.Code != http.StatusConflict || e.attempts.Load() != 1 || strings.Contains(retry.Body.String(), "call_a") {
		t.Fatal("duplicate request reached the executor or repeated a tool")
	}
}

func wbDeliveryContext(ctx context.Context, key, fault string) (*gin.Context, *httptest.ResponseRecorder, *wbDeliveryWriter) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = wbDeliveryRequest(ctx, key)
	c.Set("userApiKey", "fixture-caller")
	writer := &wbDeliveryWriter{ResponseWriter: c.Writer, fault: fault}
	c.Writer = writer
	return c, rec, writer
}

func TestWorkBuddyDeliveryFailures(t *testing.T) {
	wbIsolateDelivery(t)
	complete := []string{wbChatStart, wbChatNext, wbChatEnd, wbChatUsage}
	for _, tc := range []struct {
		fault   string
		chunks  []string
		wantErr error
		marked  bool
	}{
		{"empty", nil, errWBChatStream, false},
		{"truncated", []string{wbChatStart, wbChatNext}, errWBChatStream, false},
		{"truncated_after_text", []string{wbChatText, wbChatStart}, errWBChatStream, false},
		{"late_error", complete, io.ErrUnexpectedEOF, false},
		{"cancel", complete, context.Canceled, false},
		{"write", complete, io.ErrClosedPipe, true},
		{"short", complete, io.ErrShortWrite, true},
		{"flush", complete, io.ErrClosedPipe, true},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			ctx, stop := context.WithCancel(t.Context())
			defer stop()
			c, rec, writer := wbDeliveryContext(ctx, t.Name(), tc.fault)
			lease, ok := wbEnter(c, []byte(wbDeliveryBody), wbDeliveryModel)
			if !ok || lease == nil {
				t.Fatal("eligible request was not admitted")
			}
			data := make(chan []byte)
			errs := make(chan *interfaces.ErrorMessage, 1)
			sent := make(chan struct{})
			go func() {
				defer close(sent)
				for _, chunk := range tc.chunks {
					select {
					case data <- []byte(chunk):
					case <-ctx.Done():
						return
					}
				}
				// Cancel only after the terminal is consumed, while data is still open.
				if tc.fault == "cancel" {
					stop()
					return
				}
				if tc.fault == "late_error" {
					errs <- &interfaces.ErrorMessage{StatusCode: http.StatusBadGateway, Error: io.ErrUnexpectedEOF}
				}
				close(errs)
				close(data)
			}()
			h := NewOpenAIAPIHandler(handlers.NewBaseAPIHandlers(&sdkconfig.SDKConfig{}, nil))
			var committed bool
			var got error
			canceled := 0
			h.serveWorkBuddyStream(c, writer, lease, func() { committed = true }, &committed, func(err error) { got = err; canceled++; stop() }, data, errs)
			stop()
			<-sent
			lease.release()
			if canceled != 1 || !errors.Is(got, tc.wantErr) {
				t.Fatalf("unexpected completion count=%d error=%v", canceled, got)
			}
			if !tc.marked && (strings.Contains(rec.Body.String(), "call_a") || strings.Contains(rec.Body.String(), "[DONE]")) {
				t.Fatal("stream emitted tool data before clean close")
			}
			if tc.marked && (len(writer.writes) != 1 || !bytes.Contains(writer.writes[0], []byte("call_a"))) {
				t.Fatal("failed handoff was not a single tool write")
			}
			if tc.fault != "flush" && strings.Contains(rec.Body.String(), "[DONE]") {
				t.Fatal("failed write included a success marker")
			}
			retry, again, _ := wbDeliveryContext(t.Context(), t.Name(), "")
			second, proceed := wbEnter(retry, []byte(wbDeliveryBody), wbDeliveryModel)
			if second != nil {
				second.release()
			}
			if tc.marked {
				if proceed || second != nil || again.Code != http.StatusConflict || strings.Contains(again.Body.String(), "call_a") {
					t.Fatal("uncertain write allowed a repeated delivery")
				}
			} else if !proceed || second == nil {
				t.Fatal("failure before tool write blocked a safe fresh request")
			}
		})
	}
}
