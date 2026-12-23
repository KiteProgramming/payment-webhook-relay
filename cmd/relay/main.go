// Command relay receives payment-provider webhooks, verifies their signatures,
// drops events it has already delivered and forwards the rest to a downstream
// service.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/KiteProgramming/payment-webhook-relay/internal/idempotency"
	"github.com/KiteProgramming/payment-webhook-relay/internal/relay"
	"github.com/KiteProgramming/payment-webhook-relay/internal/server"
	"github.com/KiteProgramming/payment-webhook-relay/internal/verify"
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	target := os.Getenv("TARGET_URL")
	if target == "" {
		return errors.New("TARGET_URL is required")
	}
	var providers []server.Provider
	if s := os.Getenv("STRIPE_WEBHOOK_SECRET"); s != "" {
		providers = append(providers, server.Provider{
			Name: "stripe", SignatureHeader: "Stripe-Signature",
			Verifier: verify.Stripe{Secret: []byte(s)}, EventID: server.StripeEventID,
		})
	}
	if s := os.Getenv("HMAC_WEBHOOK_SECRET"); s != "" {
		providers = append(providers, server.Provider{
			Name: "hmac", SignatureHeader: "X-Signature",
			Verifier: verify.HMAC{Secret: []byte(s)}, EventID: server.HeaderEventID,
		})
	}
	if len(providers) == 0 {
		return errors.New("set STRIPE_WEBHOOK_SECRET and/or HMAC_WEBHOOK_SECRET")
	}

	store, err := openStore(log)
	if err != nil {
		return err
	}
	defer store.Close()
	srv := &server.Server{
		Providers: providers,
		Store:     store,
		Relay:     &relay.Client{Target: target, MaxAttempts: envInt("RELAY_MAX_ATTEMPTS", 5)},
		Log:       log,
		MaxBody:   int64(envInt("MAX_BODY_BYTES", 1<<20)),
	}

	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = ":8080"
	}
	hs := &http.Server{
		Addr:              addr,
		Handler:           srv.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      60 * time.Second,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		t := time.NewTicker(10 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if _, err := store.Sweep(); err != nil {
					log.Error("journal cleanup failed", "err", err)
				}
			}
		}
	}()
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := hs.Shutdown(sctx); err != nil {
			log.Warn("stopped before every delivery finished", "err", err)
		}
	}()

	log.Info("listening", "addr", addr, "providers", len(providers))
	if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	// ListenAndServe returns as soon as Shutdown starts. Wait for the deliveries
	// still in progress, so that their outcome is recorded.
	<-drained
	return nil
}

// openStore keeps delivered event IDs in DEDUP_FILE, or in memory without it.
func openStore(log *slog.Logger) (*idempotency.Store, error) {
	ttl := envDuration("DEDUP_TTL", 72*time.Hour)
	path := os.Getenv("DEDUP_FILE")
	if path == "" {
		log.Warn("DEDUP_FILE is not set, so a restart forgets which events were delivered")
		return idempotency.New(ttl), nil
	}
	store, skipped, err := idempotency.Open(path, ttl)
	if err != nil {
		return nil, fmt.Errorf("open DEDUP_FILE: %w", err)
	}
	if skipped > 0 {
		log.Warn("skipped unreadable journal lines", "lines", skipped)
	}
	log.Info("journal loaded", "path", path, "events", store.Len())
	return store, nil
}

func envInt(k string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(k)); err == nil && v > 0 {
		return v
	}
	return def
}

func envDuration(k string, def time.Duration) time.Duration {
	if v, err := time.ParseDuration(os.Getenv(k)); err == nil && v > 0 {
		return v
	}
	return def
}
