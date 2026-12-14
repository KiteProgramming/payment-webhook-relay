// Command relay receives payment-provider webhooks, verifies their signatures,
// drops duplicates and forwards each event once to a downstream service.
package main

import (
	"context"
	"errors"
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

	store := idempotency.New(envDuration("DEDUP_TTL", 72*time.Hour))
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
				store.Sweep()
			}
		}
	}()
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		_ = hs.Shutdown(sctx)
	}()

	log.Info("listening", "addr", addr, "providers", len(providers))
	if err := hs.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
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
