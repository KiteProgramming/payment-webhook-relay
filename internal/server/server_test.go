package server

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/KiteProgramming/payment-webhook-relay/internal/idempotency"
	"github.com/KiteProgramming/payment-webhook-relay/internal/relay"
	"github.com/KiteProgramming/payment-webhook-relay/internal/verify"
)

type fakeRelay struct {
	calls atomic.Int32
	err   error
}

func (f *fakeRelay) Deliver(context.Context, []byte, http.Header) (int, error) {
	f.calls.Add(1)
	return 1, f.err
}

const secret = "whsec_test"

func signed(body string, ts time.Time) *http.Request {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.%s", ts.Unix(), body)
	r := httptest.NewRequest(http.MethodPost, "/webhooks/stripe", strings.NewReader(body))
	r.Header.Set("Stripe-Signature", fmt.Sprintf("t=%d,v1=%s", ts.Unix(), hex.EncodeToString(mac.Sum(nil))))
	return r
}

func newServer(rl Deliverer, now time.Time) *Server {
	return &Server{
		Providers: []Provider{{
			Name: "stripe", SignatureHeader: "Stripe-Signature",
			Verifier: verify.Stripe{Secret: []byte(secret)}, EventID: StripeEventID,
		}},
		Store: idempotency.New(time.Hour),
		Relay: rl,
		Log:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:   func() time.Time { return now },
	}
}

func TestRelaysOnceAndDeduplicates(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	rl := &fakeRelay{}
	h := newServer(rl, now).Handler()
	body := `{"id":"evt_42","type":"charge.succeeded"}`

	for i, want := range []string{"relayed", "duplicate"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, signed(body, now))
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), want) {
			t.Fatalf("call %d: %d %s", i, w.Code, w.Body)
		}
	}
	if rl.calls.Load() != 1 {
		t.Fatalf("downstream called %d times", rl.calls.Load())
	}
}

func TestRejectsBadSignature(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	rl := &fakeRelay{}
	h := newServer(rl, now).Handler()
	r := signed(`{"id":"evt_1"}`, now)
	r.Header.Set("Stripe-Signature", "t=1800000000,v1=deadbeef")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusBadRequest || rl.calls.Load() != 0 {
		t.Fatalf("code=%d calls=%d", w.Code, rl.calls.Load())
	}
}

func TestFailedDeliveryCanBeRetried(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	rl := &fakeRelay{err: fmt.Errorf("down")}
	h := newServer(rl, now).Handler()
	body := `{"id":"evt_7"}`

	w := httptest.NewRecorder()
	h.ServeHTTP(w, signed(body, now))
	if w.Code != http.StatusBadGateway {
		t.Fatalf("first: %d", w.Code)
	}
	rl.err = nil
	w = httptest.NewRecorder()
	h.ServeHTTP(w, signed(body, now))
	if w.Code != http.StatusOK || rl.calls.Load() != 2 {
		t.Fatalf("retry: code=%d calls=%d", w.Code, rl.calls.Load())
	}
}

func TestPermanentDownstreamErrorIs422(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	h := newServer(&fakeRelay{err: relay.PermanentError{Status: 400}}, now).Handler()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, signed(`{"id":"evt_9"}`, now))
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("code=%d", w.Code)
	}
}

func TestBodyLimitAndHealth(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	s := newServer(&fakeRelay{}, now)
	s.MaxBody = 16
	h := s.Handler()

	w := httptest.NewRecorder()
	h.ServeHTTP(w, signed(`{"id":"evt_long_body_here"}`, now))
	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("limit: %d", w.Code)
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"ok"`) {
		t.Fatalf("health: %d %s", w.Code, w.Body)
	}
}
