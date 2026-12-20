package executor

import (
	"errors"
	"net/http"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/runtime/executor/helps"
)

// A turn is one stream, even if the upstream first sent metadata that the
// Chat translator omitted. A failed turn never rolls forward to another key.
type wbStreamStop struct{ error }

func (e wbStreamStop) StatusCode() int       { return http.StatusBadGateway }
func (e wbStreamStop) IsRequestStop() bool   { return true }
func (e wbStreamStop) IsRequestScoped() bool { return true }
func (e wbStreamStop) Unwrap() error         { return e.error }

type wbFrameGuard struct {
	events                helps.WorkBuddyEvents
	parent                string
	identified, generated bool
}

func (g *wbFrameGuard) observe(payload []byte) error {
	if g == nil {
		return nil
	}
	if err := g.events.Observe(payload); err != nil {
		return wbStreamStop{err}
	}
	kind := ojson.GetBytesNoCopy(payload, "type").Str
	switch kind {
	case "error", "response.failed":
		if g.generated {
			return wbStreamStop{errors.New("upstream stopped after generation started; no automatic replay")}
		}
		return nil
	case "response.cancelled", "response.canceled":
		return wbStreamStop{errors.New("upstream canceled this turn")}
	}
	if !strings.HasPrefix(kind, "response.") {
		return nil
	}
	if !g.identified {
		id := ojson.GetBytesNoCopy(payload, "response.id").Str
		if id == "" {
			id = ojson.GetBytesNoCopy(payload, "response_id").Str
		}
		if id != "" {
			g.identified = true
		} else if g.events.PreviousResponseID != "" {
			// Without a current response identity an unlabelled delta may belong to
			// the last turn. Never expose it to the new HTTP request.
			return wbStreamStop{errors.New("missing response identity on reused connection")}
		}
	}
	if g.parent != "" && (kind == "response.created" || kind == "response.completed" || kind == "response.done") {
		if parent := ojson.GetBytesNoCopy(payload, "response.previous_response_id").Str; parent != "" && parent != g.parent {
			return wbStreamStop{errors.New("unexpected upstream continuation parent")}
		}
	}
	if !g.generated {
		if kind == "response.output_item.added" {
			t := ojson.GetBytesNoCopy(payload, "item.type").Str
			g.generated = t != "" && t != "reasoning" && t != "message"
		} else {
			g.generated = kind == "response.output_item.done" || helps.HasMeaningfulCodexOutputDelta(payload)
		}
	}
	return nil
}
