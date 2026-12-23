// Package server wires verification, idempotency and relaying into HTTP handlers.
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/KiteProgramming/payment-webhook-relay/internal/idempotency"
	"github.com/KiteProgramming/payment-webhook-relay/internal/relay"
	"github.com/KiteProgramming/payment-webhook-relay/internal/verify"
)

// Deliverer is the relay dependency (an interface so handlers are testable).
type Deliverer interface {
	Deliver(ctx context.Context, payload []byte, headers http.Header) (int, error)
}

// Provider describes one inbound webhook source.
type Provider struct {
	Name            string
	SignatureHeader string
	Verifier        verify.Verifier
	// EventID extracts the provider's event ID; empty falls back to a body hash.
	EventID func(body []byte, r *http.Request) string
}

// Server holds the shared dependencies.
type Server struct {
	Providers []Provider
	Store     *idempotency.Store
	Relay     Deliverer
	Log       *slog.Logger
	MaxBody   int64
	Now       func() time.Time
}

// Handler returns the HTTP routes: POST /webhooks/{provider} and GET /healthz.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "remembered_events": s.Store.Len()})
	})
	for _, p := range s.Providers {
		mux.Handle("POST /webhooks/"+p.Name, s.webhook(p))
	}
	return mux
}

func (s *Server) webhook(p Provider) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		log := s.Log.With("provider", p.Name)
		maxBody := s.MaxBody
		if maxBody <= 0 {
			maxBody = 1 << 20
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
		if err != nil {
			log.Warn("body rejected", "err", err)
			writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "body too large"})
			return
		}
		now := time.Now
		if s.Now != nil {
			now = s.Now
		}
		if err := p.Verifier.Verify(body, r.Header.Get(p.SignatureHeader), now()); err != nil {
			log.Warn("signature rejected", "err", err)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid signature"})
			return
		}

		id := ""
		if p.EventID != nil {
			id = p.EventID(body, r)
		}
		if id == "" {
			sum := sha256.Sum256(body)
			id = "sha256:" + hex.EncodeToString(sum[:])
		}
		key := p.Name + ":" + id
		log = log.With("event_id", id)

		switch s.Store.Begin(key) {
		case idempotency.Delivered:
			log.Info("duplicate ignored")
			writeJSON(w, http.StatusOK, map[string]string{"status": "duplicate"})
			return
		case idempotency.InFlight:
			// The first delivery may still fail. A 200 here would end the
			// provider's retries and the event could be lost, so ask it to retry.
			log.Info("delivery already in progress")
			writeJSON(w, http.StatusConflict, map[string]string{"error": "delivery in progress"})
			return
		}
		hdr := http.Header{}
		hdr.Set("Content-Type", "application/json")
		hdr.Set("X-Webhook-Provider", p.Name)
		hdr.Set("X-Webhook-Event-Id", id)

		attempts, err := s.Relay.Deliver(r.Context(), body, hdr)
		if jerr := s.Store.Done(key, err == nil); jerr != nil {
			log.Error("delivered, but not saved to the journal; a restart would forget it", "err", jerr)
		}
		if err != nil {
			status := http.StatusBadGateway
			var perm relay.PermanentError
			if errors.As(err, &perm) {
				status = http.StatusUnprocessableEntity
			}
			log.Error("relay failed", "attempts", attempts, "err", err, "ms", time.Since(start).Milliseconds())
			writeJSON(w, status, map[string]string{"error": "delivery failed"})
			return
		}
		log.Info("relayed", "attempts", attempts, "ms", time.Since(start).Milliseconds())
		writeJSON(w, http.StatusOK, map[string]string{"status": "relayed"})
	})
}

// StripeEventID reads the top-level "id" of a Stripe event body.
func StripeEventID(body []byte, _ *http.Request) string {
	var ev struct {
		ID string `json:"id"`
	}
	if json.Unmarshal(body, &ev) != nil {
		return ""
	}
	return ev.ID
}

// HeaderEventID reads the event ID from the X-Event-Id header.
func HeaderEventID(_ []byte, r *http.Request) string { return r.Header.Get("X-Event-Id") }

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
