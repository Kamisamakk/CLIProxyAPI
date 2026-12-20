package helps

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cliproxyauth "github.com/router-for-me/CLIProxyAPI/v8/sdk/cliproxy/auth"
	"golang.org/x/net/http2"
)

func wbTestRT(id, proxy string) *wbTransport {
	a := &cliproxyauth.Auth{Provider: "codex", ID: id}
	rt := workBuddyTransport(WorkBuddyH2Context(context.Background()), proxy, a).(*wbTransport)
	rt.base = &utlsRoundTripper{} // Fail closed on a pool miss. No external dials in tests.
	rt.pool = &wbPool{slots: make(map[wbConnKey]*http2.ClientConn)}
	return rt
}
func wbReq() *http.Request {
	r, _ := http.NewRequest("POST", "https://chatgpt.com/backend-api/codex/responses", strings.NewReader("test"))
	r.Header.Set("Authorization", "Bearer test")
	r.Header.Set("Chatgpt-Account-Id", "test")
	return r
}

func TestWorkBuddyIsolation(t *testing.T) {
	rt := wbTestRT("a", "")
	ref, ok := rt.scope(wbReq())
	if !ok {
		t.Fatal("eligible request skipped")
	}
	for _, other := range []*wbTransport{wbTestRT("b", ""), wbTestRT("a", "http://127.0.0.1:9999")} {
		if k, _ := other.scope(wbReq()); k == ref {
			t.Fatal("cross-route reuse")
		}
	}
	for _, hdr := range []string{"Authorization", "Chatgpt-Account-Id"} {
		r := wbReq()
		r.Header.Set(hdr, "rotated")
		if k, _ := rt.scope(r); k == ref {
			t.Fatal("cross-identity reuse")
		}
	}
	for _, alter := range []func(*http.Request){
		func(r *http.Request) { r.URL.Host = "elsewhere.invalid" },
		func(r *http.Request) { r.URL.Path = "/backend-api/other" },
		func(r *http.Request) { r.Header.Del("Authorization") },
		func(r *http.Request) { r.Method = "GET" },
	} {
		r := wbReq()
		alter(r)
		if _, ok := rt.scope(r); ok {
			t.Fatal("unexpected reuse")
		}
	}
	a := &cliproxyauth.Auth{Provider: "codex", ID: "a"}
	if _, ok := workBuddyTransport(context.Background(), "", a).(*utlsRoundTripper); !ok {
		t.Fatal("non WorkBuddy client changed")
	}
}

func TestWorkBuddyConcurrent(t *testing.T) {
	rt := wbTestRT("a", "")
	var count atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		count.Add(1)
		b, _ := io.ReadAll(r.Body)
		if r.Header.Get("X-Test-Status") == "401" {
			w.WriteHeader(401)
			return
		}
		_, _ = w.Write(b)
	})
	a, b := net.Pipe()
	go (&http2.Server{}).ServeConn(a, &http2.ServeConnOpts{Handler: handler})
	cc, err := (&http2.Transport{IdleConnTimeout: time.Second * 10}).NewClientConn(b)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	key, _ := rt.scope(wbReq())
	rt.pool.add(key, cc)
	var group sync.WaitGroup
	for n := 0; n < 12; n++ {
		group.Add(1)
		go func() {
			defer group.Done()
			resp, err := rt.RoundTrip(wbReq())
			if err != nil {
				t.Error(err)
				return
			}
			defer resp.Body.Close()
			data, err := io.ReadAll(resp.Body)
			if err != nil || string(data) != "test" {
				t.Error(fmt.Sprint("body mismatch ", err))
			}
		}()
	}
	group.Wait()
	if count.Load() != 12 {
		t.Fatal("lost or duplicated request")
	}
	if !cc.CanTakeNewRequest() {
		t.Fatal("connection not reusable")
	}
	failed := wbReq()
	failed.Header.Set("X-Test-Status", "401")
	resp, err := rt.RoundTrip(failed)
	if err != nil || resp.StatusCode != 401 {
		t.Fatalf("unexpected response %v", err)
	}
	_ = resp.Body.Close()
	if rt.pool.reserve(key) != nil {
		t.Fatal("failed connection reused")
	}
}

func TestWorkBuddyCancel(t *testing.T) {
	rt := wbTestRT("a", "")
	entered := make(chan struct{}, 2)
	hold := make(chan struct{})
	var n atomic.Int32
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		if n.Add(1) <= 2 {
			entered <- struct{}{}
			select {
			case <-r.Context().Done():
				return
			case <-hold:
			}
		}
		_, _ = w.Write([]byte("ok"))
	})
	a, b := net.Pipe()
	go (&http2.Server{}).ServeConn(a, &http2.ServeConnOpts{Handler: handler})
	cc, err := (&http2.Transport{}).NewClientConn(b)
	if err != nil {
		t.Fatal(err)
	}
	defer cc.Close()
	k, _ := rt.scope(wbReq())
	rt.pool.add(k, cc)
	run := func(ctx context.Context) error {
		resp, err := rt.RoundTrip(wbReq().WithContext(ctx))
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		out, err := io.ReadAll(resp.Body)
		if err != nil || string(out) != "ok" {
			return fmt.Errorf("unexpected response: %v", err)
		}
		return nil
	}
	live := make(chan error, 1)
	stopped := make(chan error, 1)
	go func() { live <- run(context.Background()) }()
	select {
	case <-entered:
	case err := <-live:
		t.Fatalf("live request: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	go func() { stopped <- run(ctx) }()
	select {
	case <-entered:
	case err := <-stopped:
		t.Fatalf("second request: %v", err)
	}
	cancel()
	if <-stopped == nil {
		t.Fatal("cancellation not propagated")
	}
	close(hold)
	if err := <-live; err != nil {
		t.Fatal(err)
	}
	if err := run(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n.Load() != 3 {
		t.Fatal("unexpected retry")
	}
}
