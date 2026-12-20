package helps

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/router-for-me/CLIProxyAPI/v8/internal/config"
)

func timelineSnapshot(c *gin.Context) []byte {
	value, _ := c.Get(apiWebsocketTimelineKey)
	data, _ := value.([]byte)
	return data
}

func TestAPIWebsocketTimelineSnapshot(t *testing.T) {
	c := &gin.Context{}
	appendAPIWebsocketTimeline(c, []byte("  \n"))
	if timelineSnapshot(c) != nil {
		t.Fatal("blank event created a timeline")
	}
	input := []byte("  request\n")
	appendAPIWebsocketTimeline(c, input)
	clear(input)
	prefix := timelineSnapshot(c)
	if string(prefix) != "request" || len(prefix) != cap(prefix) {
		t.Fatal("timeline must own its input and hide spare capacity")
	}
	appendAPIWebsocketTimeline(c, []byte("\nreply\n"))
	// A consumer extending an earlier snapshot must not overwrite newer events.
	_ = append(prefix, "overwritten"...)
	if got := string(timelineSnapshot(c)); got != "request\n\nreply" || string(prefix) != "request" {
		t.Fatalf("unexpected timeline %q or stale snapshot %q", got, prefix)
	}

	// A preexisting entry may belong to a custom logger. Preserve its separator
	// and don't use any spare capacity it owns.
	seed := []byte("seed\nuntouched")
	c.Set(apiWebsocketTimelineKey, seed[:5])
	appendAPIWebsocketTimeline(c, []byte("tail"))
	if string(timelineSnapshot(c)) != "seed\n\ntail" || string(seed) != "seed\nuntouched" {
		t.Fatal("overwrote an externally supplied timeline")
	}
}

func TestAPIWebsocketTimelineCopiedContext(t *testing.T) {
	c := &gin.Context{}
	first := strings.Repeat("x", 1024)
	appendAPIWebsocketTimeline(c, []byte(first))
	branch := c.Copy()
	appendAPIWebsocketTimeline(c, []byte("left"))
	appendAPIWebsocketTimeline(branch, []byte("right"))
	appendAPIWebsocketTimeline(c, []byte("end"))
	if string(timelineSnapshot(c)) != first+"\n\nleft\n\nend" ||
		string(timelineSnapshot(branch)) != first+"\n\nright" {
		t.Fatal("copied Gin contexts mixed their events")
	}
}

func TestAPIWebsocketTimelineConcurrent(t *testing.T) {
	const workers, perWorker = 8, 64
	c := &gin.Context{}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for worker := 0; worker < workers; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			for event := 0; event < perWorker; event++ {
				appendAPIWebsocketTimeline(c, []byte(fmt.Sprintf("%d/%d", worker, event)))
				snapshot := timelineSnapshot(c)
				if len(snapshot) == 0 || cap(snapshot) != len(snapshot) {
					t.Error("invalid published snapshot")
					return
				}
				// Exercise readers concurrently with growth and reallocation.
				if bytes.Contains(snapshot, []byte{0}) {
					t.Error("partially written snapshot")
					return
				}
			}
		}()
	}
	close(start)
	wg.Wait()
	events := strings.Split(string(timelineSnapshot(c)), "\n\n")
	seen := make(map[string]bool)
	for _, e := range events {
		seen[e] = true
	}
	if len(events) != workers*perWorker {
		t.Fatalf("wrong number of events: %d", len(events))
	}
	for i := 0; i < workers; i++ {
		for j := 0; j < perWorker; j++ {
			if !seen[fmt.Sprintf("%d/%d", i, j)] {
				t.Fatalf("missing event %d/%d", i, j)
			}
		}
	}
}

// HTTP clients translated to upstream WebSockets use the in-memory timeline.
// The request and all subsequent events are synthetic. No network or disk I/O.
func BenchmarkAPIWebsocketTimeline(b *testing.B) {
	const events = 500
	body := bytes.Repeat([]byte("x"), 2<<20)
	payload := []byte(`{"type":"response.output_text.delta","delta":"` + strings.Repeat("t", 256) + `"}`)
	cfg := &config.Config{}
	cfg.RequestLog = true
	info := UpstreamRequestLog{Method: "WEBSOCKET", URL: "wss://example.invalid/responses", Body: body}
	b.ReportAllocs()
	b.SetBytes(int64(len(body) + events*len(payload)))
	for b.Loop() {
		c := &gin.Context{}
		ctx := context.WithValue(b.Context(), "gin", c)
		RecordAPIWebsocketRequest(ctx, cfg, info)
		for i := 0; i < events; i++ {
			AppendCodexAPIWebsocketResponse(ctx, cfg, payload)
		}
		if len(timelineSnapshot(c)) < len(body)+events*len(payload) {
			b.Fatal("timeline truncated")
		}
	}
}
