package helps

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"sync"
	"time"

	tls "github.com/refraction-networking/utls"
	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	log "github.com/sirupsen/logrus"
	"golang.org/x/net/http2"
)

type workBuddyH2Key struct{}

// WorkBuddyH2Context opts Chat Completions streams into per-credential reuse.
// Other consumers of NewUtlsHTTPClient, including token refresh, stay unmarked.
func WorkBuddyH2Context(ctx context.Context) context.Context {
	return context.WithValue(ctx, workBuddyH2Key{}, true)
}

type wbConnKey [sha256.Size]byte

type wbPool struct {
	sync.Mutex
	slots map[wbConnKey]*http2.ClientConn
	dials map[wbConnKey]chan struct{}
}

const wbMaxRoutes = 8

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
	return &wbTransport{
		base:  base,
		pool:  workBuddyConnections,
		route: sha256.Sum256([]byte(proxyURL + "\x00" + auth.ID)),
	}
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
	if p.slots[k] == nil && len(p.slots) >= wbMaxRoutes {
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

// acquire shares just the TLS/ALPN handshake, never a request, response or
// request context. A canceled waiter cannot cancel another client's dial.
// A nil connection with no error means the caller negotiated HTTP/1.1.
func (p *wbPool) acquire(ctx context.Context, k wbConnKey, dial func() (*http2.ClientConn, error)) (*http2.ClientConn, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if cc := p.reserve(k); cc != nil {
		return cc, true, nil
	}
	p.Lock()
	if p.dials == nil {
		p.dials = make(map[wbConnKey]chan struct{})
	}
	done := p.dials[k]
	leader := done == nil && len(p.dials) < wbMaxRoutes
	if leader {
		done = make(chan struct{})
		p.dials[k] = done
	}
	p.Unlock()
	if leader {
		defer func() {
			p.Lock()
			delete(p.dials, k)
			close(done)
			p.Unlock()
		}()
	} else if done != nil {
		select {
		case <-done:
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}
	// Recheck after the miss-to-leader race and after another dial completes.
	// A failure, HTTP/1.1 or stream-capacity limit permits an independent dial.
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	if cc := p.reserve(k); cc != nil {
		return cc, true, nil
	}
	cc, err := dial()
	if err != nil || cc == nil {
		return nil, false, err
	}
	// Reserve a stream for this request before waking other callers. Never
	// wait for model output or response headers to let another stream proceed.
	if !cc.ReserveNewRequest() {
		_ = cc.Close()
		return nil, false, fmt.Errorf("workbuddy-h2: upstream connection unavailable before sending request")
	}
	p.add(k, cc)
	return cc, false, nil
}

func (t *wbTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	k, ok := t.scope(r)
	if !ok {
		return t.base.RoundTrip(r)
	}
	start := time.Now()
	var legacy *tls.UConn
	cc, reused, err := t.pool.acquire(r.Context(), k, func() (*http2.ClientConn, error) {
		conn, errDial := t.base.createConnection(r.Context(), "chatgpt.com", "chatgpt.com:443")
		if errDial != nil {
			return nil, errDial
		}
		if conn.ConnectionState().NegotiatedProtocol != "h2" {
			legacy = conn
			return nil, nil
		}
		tr := &http2.Transport{IdleConnTimeout: 35 * time.Second}
		fresh, errInit := tr.NewClientConn(conn)
		if errInit != nil {
			_ = conn.Close()
			return nil, errInit
		}
		return fresh, nil
	})
	if err != nil {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, err
	}
	if legacy != nil {
		return roundTripUtlsConnection(r, legacy)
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
	}
	log.Infof("workbuddy-h2: reused=%t setup_ms=%d headers_ms=%d status=%d", reused, setup.Milliseconds(), time.Since(start).Milliseconds(), resp.StatusCode)
	return resp, nil
}
