package helps

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"

	"golang.org/x/net/http2"
)

// Signal precisely when the waiter starts selecting on cancellation.
type wbWaitingContext struct {
	context.Context
	waiting chan struct{}
}

func (c wbWaitingContext) Done() <-chan struct{} {
	select {
	case <-c.waiting:
	default:
		close(c.waiting)
	}
	return c.Context.Done()
}

func TestWorkBuddyColdBurst(t *testing.T) {
	rt := wbTestRT("a", "")
	key, _ := rt.scope(wbReq())
	var dials, calls atomic.Int32
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()
	go (&http2.Server{}).ServeConn(server, &http2.ServeConnOpts{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusNoContent)
	})})
	started, release := make(chan struct{}), make(chan struct{})
	dial := func() (*http2.ClientConn, error) {
		if dials.Add(1) != 1 {
			return nil, fmt.Errorf("duplicate dial")
		}
		close(started)
		<-release
		return (&http2.Transport{}).NewClientConn(client)
	}
	const burst = 12
	results := make(chan error, burst)
	run := func(ctx context.Context) {
		cc, _, err := rt.pool.acquire(ctx, key, dial)
		if err != nil {
			results <- err
			return
		}
		resp, err := cc.RoundTrip(wbReq())
		if err == nil {
			_ = resp.Body.Close()
		}
		results <- err
	}
	go run(context.Background())
	<-started
	for i := 1; i < burst; i++ {
		waiter := wbWaitingContext{Context: context.Background(), waiting: make(chan struct{})}
		go run(waiter)
		select {
		case <-waiter.waiting:
		case err := <-results:
			t.Fatalf("unexpected early result %v", err)
		}
	}
	close(release)
	for i := 0; i < burst; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != burst || dials.Load() != 1 {
		t.Fatalf("calls=%d dials=%d", calls.Load(), dials.Load())
	}
}

func TestWorkBuddyWaiterCancellationAndRouteIndependence(t *testing.T) {
	rt := wbTestRT("a", "")
	key, _ := rt.scope(wbReq())
	started, release := make(chan struct{}), make(chan struct{})
	leader := make(chan error, 1)
	dialFailure := errors.New("dial failed")
	go func() {
		_, _, err := rt.pool.acquire(context.Background(), key, func() (*http2.ClientConn, error) {
			close(started)
			<-release
			return nil, dialFailure
		})
		leader <- err
	}()
	<-started
	waiterResult := make(chan error, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	waiter := wbWaitingContext{Context: ctx, waiting: make(chan struct{})}
	go func() {
		_, _, err := rt.pool.acquire(waiter, key, func() (*http2.ClientConn, error) {
			return nil, errors.New("canceled request dialed")
		})
		waiterResult <- err
	}()
	<-waiter.waiting
	cancel()
	if err := <-waiterResult; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled waiter: %v", err)
	}
	other, _ := wbTestRT("b", "").scope(wbReq())
	http1 := func() (*http2.ClientConn, error) { return nil, nil }
	if cc, shared, err := rt.pool.acquire(context.Background(), other, http1); cc != nil || shared || err != nil {
		t.Fatal("unrelated route did not negotiate independently")
	}
	close(release)
	if err := <-leader; !errors.Is(err, dialFailure) {
		t.Fatalf("leader: %v", err)
	}
	if cc, shared, err := rt.pool.acquire(context.Background(), key, http1); cc != nil || shared || err != nil {
		t.Fatal("failed dial stuck in pool")
	}
	if len(rt.pool.dials) != 0 || len(rt.pool.slots) != 0 {
		t.Fatal("leaked state")
	}
}
