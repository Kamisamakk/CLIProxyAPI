package executor

import (
	"context"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
)

// Timings are per attempt. No token text, tool arguments or identities are kept.
// An upstream event may just be a handshake; report useful deltas separately.
type wbTurnStats struct {
	batch                        bool
	started, sent                time.Time
	prepare, setup, frame, write time.Duration
	event, output, text, tool    time.Time
	mode                         string
	reused                       bool
	inlineTools                  bool
	payloadSize, frameSize       int
}

func (s *wbTurnStats) observe(b []byte) {
	if s == nil {
		return
	}
	if s.event.IsZero() {
		s.event = time.Now()
	}
	if !s.text.IsZero() && !s.tool.IsZero() {
		return
	}
	kind := ojson.GetBytesNoCopy(b, "type").String()
	if s.batch && wbHiddenBatchFrame(b, kind) {
		return
	}
	if kind == "response.function_call_arguments.delta" && s.tool.IsZero() && helps.HasMeaningfulCodexOutputDelta(b) {
		s.tool = time.Now()
	}
	if kind == "response.output_item.done" && s.tool.IsZero() && ojson.GetBytesNoCopy(b, "item.type").String() == "function_call" {
		s.tool = time.Now()
	}
	if kind == "response.output_text.delta" && s.text.IsZero() && helps.HasMeaningfulCodexOutputDelta(b) {
		s.text = time.Now()
	}
	if s.output.IsZero() && (!s.tool.IsZero() || !s.text.IsZero() || helps.HasMeaningfulCodexOutputDelta(b)) {
		s.output = time.Now()
	}
}

func (s *wbTurnStats) batchReady() {
	if s == nil || !s.tool.IsZero() {
		return
	}
	s.tool = time.Now()
	if s.output.IsZero() {
		s.output = s.tool
	}
}

func wbElapsed(start, end time.Time) int64 {
	if start.IsZero() || end.IsZero() {
		return -1
	}
	return end.Sub(start).Milliseconds()
}

func (s *wbTurnStats) report(ctx context.Context, completed bool) {
	if s == nil || s.sent.IsZero() {
		return
	}
	helps.LogWithRequestID(ctx).Infof("workbuddy-ws-timing: mode=%s reused=%t completed=%t inline_tools=%t batch=%t prepare_ms=%d setup_ms=%d frame_ms=%d write_ms=%d event_ms=%d output_ms=%d text_ms=%d tool_ms=%d total_ms=%d full_bytes=%d frame_bytes=%d",
		s.mode, s.reused, completed, s.inlineTools, s.batch, s.prepare.Milliseconds(), s.setup.Milliseconds(), s.frame.Milliseconds(), s.write.Milliseconds(),
		wbElapsed(s.sent, s.event), wbElapsed(s.sent, s.output), wbElapsed(s.sent, s.text), wbElapsed(s.sent, s.tool), time.Since(s.started).Milliseconds(), s.payloadSize, s.frameSize)
}
