package openai

import (
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/interfaces"
	"github.com/router-for-me/CLIProxyAPI/v8/sdk/api/handlers"
)

func wbStatus(err error) (int, string) {
	switch {
	case errors.Is(err, wbDuplicate):
		return http.StatusConflict, "workbuddy_tool_turn_already_released"
	case errors.Is(err, wbBadResults):
		return http.StatusUnprocessableEntity, "workbuddy_tool_results_invalid"
	case errors.Is(err, wbBusy):
		return http.StatusTooManyRequests, "workbuddy_queue_full"
	case errors.Is(err, wbReceiptUnavailable):
		return http.StatusServiceUnavailable, "workbuddy_delivery_store_unavailable"
	default:
		return http.StatusBadGateway, "workbuddy_stream_incomplete"
	}
}

func wbFailure(err error) *interfaces.ErrorMessage {
	status, _ := wbStatus(err)
	return &interfaces.ErrorMessage{StatusCode: status, Error: err}
}

func wbEnter(c *gin.Context, raw []byte, model string) (*wbLease, bool) {
	id, eligible := wbIdentify(c, raw, model)
	if !eligible {
		return nil, true
	}
	reject := func(err error) (*wbLease, bool) {
		if c.Request.Context().Err() == nil {
			status, code := wbStatus(err)
			c.AbortWithStatusJSON(status, handlers.ErrorResponse{Error: handlers.ErrorDetail{Type: "workbuddy_delivery_error", Message: err.Error(), Code: code}})
		}
		return nil, false
	}
	if err := wbCheckTail(raw); err != nil {
		return reject(err)
	}
	kv, err := wbLocalStore()
	if err != nil {
		return reject(err)
	}
	lease, err := wbTurns.acquire(c.Request.Context(), id, len(raw), kv)
	if err != nil {
		return reject(err)
	}
	return lease, true
}

// This is the final handoff, after interception and translation. Upstream
// completion alone does not authorize a client-visible partial tool batch.
func (h *OpenAIAPIHandler) serveWorkBuddyStream(c *gin.Context, flusher http.Flusher, lease *wbLease, commit func(), committed *bool, cancel func(error), data <-chan []byte, errs <-chan *interfaces.ErrorMessage) {
	var batch workBuddyToolStream
	var tail []byte
	var terminal *interfaces.ErrorMessage
	var transportErr error
	dirty := false
	write := func(b []byte) {
		if transportErr != nil || len(b) == 0 {
			return
		}
		if err := c.Request.Context().Err(); err != nil {
			transportErr = err
			return
		}
		commit()
		n, err := c.Writer.Write(b)
		dirty = true
		if err != nil {
			transportErr = err
		} else if n != len(b) {
			transportErr = io.ErrShortWrite
		}
	}
	fail := func(msg *interfaces.ErrorMessage) {
		if terminal != nil || transportErr != nil {
			return
		}
		if msg == nil || msg.Error == nil {
			msg = wbFailure(errWBChatStream)
		}
		terminal = msg
		if !*committed {
			h.WriteErrorResponse(c, msg)
			return
		}
		h.LoggingAPIResponseError(c, msg)
		status, _ := h.ResolveCooldownStatusCode(msg.StatusCode, msg.Error)
		b := handlers.BuildErrorResponseBody(status, msg.Error.Error())
		write(append(append([]byte("data: "), b...), '\n', '\n'))
	}
	h.ForwardStream(c, flusher, cancel, data, errs, handlers.StreamForwardOptions{
		Flush: func() error {
			if transportErr != nil {
				return transportErr
			}
			if dirty {
				dirty = false
				if err := http.NewResponseController(c.Writer).Flush(); err != nil {
					return err
				}
			}
			return c.Request.Context().Err()
		},
		WriteKeepAlive: func() { write([]byte(": keep-alive\n\n")) },
		WriteChunk: func(chunk []byte) {
			if msg := chunkTerminalError(chunk); msg != nil {
				fail(msg)
				return
			}
			immediate, err := batch.Push(chunk)
			if err != nil {
				fail(wbFailure(err))
				return
			}
			if len(immediate) != 0 {
				line := make([]byte, 0, len(immediate)+8)
				line = append(line, "data: "...)
				line = append(line, immediate...)
				write(append(line, '\n', '\n'))
			}
		},
		ChunkError:         func() *interfaces.ErrorMessage { return terminal },
		WriteTerminalError: fail,
		CloseError: func() *interfaces.ErrorMessage {
			var err error
			tail, err = batch.Finish()
			if err != nil {
				return wbFailure(err)
			}
			if batch.HasTools() {
				if err = lease.markTools(c.Request.Context()); err != nil {
					return wbFailure(err)
				}
			}
			return nil
		},
		WriteDone: func() { write(append(tail, "data: [DONE]\n\n"...)) },
	})
}
