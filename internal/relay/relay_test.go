package relay

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func noSleep(context.Context, time.Duration) error { return nil }

func TestRetriesUntilSuccess(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if r.Header.Get("X-Webhook-Provider") != "stripe" {
			t.Errorf("missing forwarded header")
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer ts.Close()

	c := &Client{Target: ts.URL, sleep: noSleep}
	h := http.Header{}
	h.Set("X-Webhook-Provider", "stripe")
	n, err := c.Deliver(context.Background(), []byte(`{}`), h)
	if err != nil || n != 3 {
		t.Fatalf("attempts=%d err=%v", n, err)
	}
}

func TestPermanentErrorStopsRetrying(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer ts.Close()

	c := &Client{Target: ts.URL, sleep: noSleep}
	_, err := c.Deliver(context.Background(), []byte(`{}`), nil)
	var perm PermanentError
	if !errors.As(err, &perm) || perm.Status != 400 || calls.Load() != 1 {
		t.Fatalf("err=%v calls=%d", err, calls.Load())
	}
}

func TestGivesUpAfterMaxAttempts(t *testing.T) {
	var calls atomic.Int32
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer ts.Close()

	c := &Client{Target: ts.URL, MaxAttempts: 4, sleep: noSleep}
	n, err := c.Deliver(context.Background(), []byte(`{}`), nil)
	if err == nil || n != 4 || calls.Load() != 4 {
		t.Fatalf("attempts=%d calls=%d err=%v", n, calls.Load(), err)
	}
}

func TestContextCancelStops(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	ctx, cancel := context.WithCancel(context.Background())
	c := &Client{Target: ts.URL, sleep: func(context.Context, time.Duration) error { cancel(); return context.Canceled }}
	if _, err := c.Deliver(ctx, []byte(`{}`), nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("err=%v", err)
	}
}
