// Package verify checks that an incoming webhook really comes from the payment
// provider that claims to have sent it.
package verify

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrMissingSignature means the request carried no usable signature header.
	ErrMissingSignature = errors.New("missing signature")
	// ErrBadSignature means no signature in the header matched the payload.
	ErrBadSignature = errors.New("signature mismatch")
	// ErrStale means the signed timestamp is outside the allowed tolerance.
	ErrStale = errors.New("timestamp outside tolerance")
)

// Verifier checks a raw request body against the provider's signature header.
type Verifier interface {
	Verify(payload []byte, header string, now time.Time) error
}

// Stripe verifies the Stripe-Signature header: "t=<unix>,v1=<hex>[,v1=<hex>]".
// The signed message is "<t>.<raw body>" with HMAC-SHA256 and the endpoint secret.
type Stripe struct {
	Secret    []byte
	Tolerance time.Duration // 0 means the Stripe default of 5 minutes
}

func (s Stripe) Verify(payload []byte, header string, now time.Time) error {
	if header == "" {
		return ErrMissingSignature
	}
	var ts string
	var sigs [][]byte
	for _, part := range strings.Split(header, ",") {
		k, v, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			continue
		}
		switch k {
		case "t":
			ts = v
		case "v1":
			if b, err := hex.DecodeString(v); err == nil {
				sigs = append(sigs, b)
			}
		}
	}
	if ts == "" || len(sigs) == 0 {
		return ErrMissingSignature
	}
	unix, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return ErrMissingSignature
	}
	tol := s.Tolerance
	if tol == 0 {
		tol = 5 * time.Minute
	}
	if d := now.Sub(time.Unix(unix, 0)); d > tol || d < -tol {
		return ErrStale
	}
	mac := hmac.New(sha256.New, s.Secret)
	mac.Write([]byte(ts))
	mac.Write([]byte("."))
	mac.Write(payload)
	want := mac.Sum(nil)
	for _, sig := range sigs {
		if hmac.Equal(sig, want) {
			return nil
		}
	}
	return ErrBadSignature
}

// HMAC verifies a plain hex HMAC-SHA256 of the raw body, optionally prefixed
// with "sha256=" (the form used by many providers and internal services).
type HMAC struct {
	Secret []byte
}

func (h HMAC) Verify(payload []byte, header string, _ time.Time) error {
	header = strings.TrimPrefix(strings.TrimSpace(header), "sha256=")
	if header == "" {
		return ErrMissingSignature
	}
	sig, err := hex.DecodeString(header)
	if err != nil {
		return ErrBadSignature
	}
	mac := hmac.New(sha256.New, h.Secret)
	mac.Write(payload)
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return ErrBadSignature
	}
	return nil
}
