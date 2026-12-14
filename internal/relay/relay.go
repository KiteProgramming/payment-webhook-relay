// Package relay forwards a verified webhook to the downstream service with
// bounded retries and exponential backoff.
package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"time"
)

// Client delivers payloads to a single target URL.
type Client struct {
	Target      string
	HTTP        *http.Client
	MaxAttempts int           // total attempts, default 5
	BaseDelay   time.Duration // first backoff, default 200ms
	MaxDelay    time.Duration // backoff cap, default 5s
	sleep       func(context.Context, time.Duration) error
}

// PermanentError is a downstream answer that retrying will not fix (4xx).
type PermanentError struct{ Status int }

func (e PermanentError) Error() string { return fmt.Sprintf("downstream rejected with %d", e.Status) }

// Deliver posts the payload and returns the number of attempts made.
func (c *Client) Deliver(ctx context.Context, payload []byte, headers http.Header) (int, error) {
	attempts := c.MaxAttempts
	if attempts <= 0 {
		attempts = 5
	}
	base, maxD := c.BaseDelay, c.MaxDelay
	if base <= 0 {
		base = 200 * time.Millisecond
	}
	if maxD <= 0 {
		maxD = 5 * time.Second
	}
	hc := c.HTTP
	if hc == nil {
		hc = &http.Client{Timeout: 10 * time.Second}
	}
	sleep := c.sleep
	if sleep == nil {
		sleep = sleepCtx
	}

	var lastErr error
	for i := 1; i <= attempts; i++ {
		lastErr = c.once(ctx, hc, payload, headers)
		if lastErr == nil {
			return i, nil
		}
		var perm PermanentError
		if errors.As(lastErr, &perm) || ctx.Err() != nil || i == attempts {
			return i, lastErr
		}
		d := base << (i - 1)
		if d > maxD || d <= 0 {
			d = maxD
		}
		d = d/2 + time.Duration(rand.Int64N(int64(d/2)+1)) // jitter
		if err := sleep(ctx, d); err != nil {
			return i, err
		}
	}
	return attempts, lastErr
}

func (c *Client) once(ctx context.Context, hc *http.Client, payload []byte, headers http.Header) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.Target, bytes.NewReader(payload))
	if err != nil {
		return PermanentError{Status: 0}
	}
	for k, vs := range headers {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := hc.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusRequestTimeout:
		return fmt.Errorf("downstream busy: %d", resp.StatusCode)
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return PermanentError{Status: resp.StatusCode}
	default:
		return fmt.Errorf("downstream error: %d", resp.StatusCode)
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
