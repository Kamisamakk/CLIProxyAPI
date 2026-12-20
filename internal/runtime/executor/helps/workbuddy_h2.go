package helps

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"sync"
	"time"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"golang.org/x/net/http2"
)

// WorkBuddyH2Context is used only for WorkBuddy Chat Completions streams.
// It does not mark other consumers of NewUtlsHTTPClient, including token refresh.
type workBuddyH2Key struct{}

func WorkBuddyH2Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, workBuddyH2Key{}, true)
}

type wbConnKey [sha256.Size]byte
type wbPool struct {
	sync.Mutex
	slots map[wbConnKey]*http2.ClientConn
}

var workBuddyConnections = &wbPool{slots: make(map[wbConnKey]*http2.ClientConn)}

// A client is request-local. Only HTTP/2 connections outlive the request.
type wbTransport struct {
	base  *utlsRoundTripper
	pool  *wbPool
	route wbConnKey
}

func workBuddyTransport(ctx context.Context, proxyURL string, auth *cliproxyauth.Auth) http.RoundTripper {
	base := newUtlsRoundTripper(proxyURL)
	if ctx == nil || ctx.Value(workBuddyH2Key{}) != true || auth == nil || auth.ID == "" || auth.Provider != "codex" {
		return base
	}
	return &wbTransport{base: base, pool: workBuddyConnections,
		route: sha256.Sum256([]byte(proxyURL + "\x00" + auth.ID))}
}

func (t *wbTransport) scope(r *http.Request) (wbConnKey, bool) {
	if r.Method != http.MethodPost || r.URL.Scheme != "https" || r.URL.Host != "chatgpt.com" ||
		r.URL.Path != "/backend-api/codex/responses" || (r.Host != "" && r.Host != r.URL.Host) ||
		r.Close || r.Header.Get("Authorization") == "" {
		return wbConnKey{}, false
	}
	h := sha256.New()
	h.Write(t.route[:])
	fmt.Fprintf(h, "\x00%s\x00%s", r.Header.Get("Chatgpt-Account-Id"), r.Header.Get("Authorization"))
	var k wbConnKey
	copy(k[:], h.Sum(nil))
	return k, true
}

func (p *wbPool) reserve(k wbConnKey) *http2.ClientConn {
	p.Lock()
	cc := p.slots[k]
	p.Unlock()
	if cc != nil && cc.ReserveNewRequest() {
		return cc
	}
	return nil
}
func (p *wbPool) add(k wbConnKey, cc *http2.ClientConn) {
	p.Lock()
	defer p.Unlock()
	// Drop only references on eviction. A superseded connection drains existing
	// streams and then closes on its idle timer. No I/O under the map lock.
	if p.slots[k] == nil && len(p.slots) >= 8 {
		for key := range p.slots {
			delete(p.slots, key)
			break
		}
	}
	p.slots[k] = cc
}
func (p *wbPool) forget(k wbConnKey, cc *http2.ClientConn) {
	p.Lock()
	if p.slots[k] == cc {
		delete(p.slots, k)
	}
	p.Unlock()
}

func (t *wbTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	k, ok := t.scope(r)
	if !ok {
		return t.base.RoundTrip(r)
	}
	start := time.Now()
	cc := t.pool.reserve(k)
	reused := cc != nil
	if !reused {
		conn, err := t.base.createConnection(r.Context(), "chatgpt.com", "chatgpt.com:443")
		if err != nil {
			if r.Body != nil {
				_ = r.Body.Close()
			}
			return nil, err
		}
		if conn.ConnectionState().NegotiatedProtocol != "h2" {
			return roundTripUtlsConnection(r, conn)
		}
		tr := &http2.Transport{IdleConnTimeout: 35 * time.Second}
		cc, err = tr.NewClientConn(conn)
		if err != nil {
			_ = conn.Close()
			if r.Body != nil {
				_ = r.Body.Close()
			}
			return nil, err
		}
	}
	setup := time.Since(start)
	// One attempt only. Keep the original stream/bootstrap retry policy in charge.
	resp, err := cc.RoundTrip(r)
	if err != nil {
		if r.Context().Err() == nil {
			t.pool.forget(k, cc)
		}
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		t.pool.forget(k, cc)
	} else if !reused {
		t.pool.add(k, cc)
	}
	log.Infof("workbuddy-h2: reused=%t setup_ms=%d headers_ms=%d status=%d", reused, setup.Milliseconds(), time.Since(start).Milliseconds(), resp.StatusCode)
	return resp, nil
}
