package verify

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"testing"
	"time"
)

func stripeHeader(secret, body string, ts int64) string {
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%d.%s", ts, body)
	return fmt.Sprintf("t=%d,v1=%s", ts, hex.EncodeToString(mac.Sum(nil)))
}

func TestStripe(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	body := `{"id":"evt_1","type":"payment_intent.succeeded"}`
	v := Stripe{Secret: []byte("whsec_test")}

	cases := []struct {
		name   string
		header string
		body   string
		want   error
	}{
		{"valid", stripeHeader("whsec_test", body, now.Unix()), body, nil},
		{"valid among rotated secrets", stripeHeader("old", body, now.Unix()) + ",v1=" + stripeHeader("whsec_test", body, now.Unix())[len("t=1800000000,v1="):], body, nil},
		{"wrong secret", stripeHeader("other", body, now.Unix()), body, ErrBadSignature},
		{"tampered body", stripeHeader("whsec_test", body, now.Unix()), body + " ", ErrBadSignature},
		{"stale", stripeHeader("whsec_test", body, now.Add(-10*time.Minute).Unix()), body, ErrStale},
		{"future", stripeHeader("whsec_test", body, now.Add(10*time.Minute).Unix()), body, ErrStale},
		{"empty", "", body, ErrMissingSignature},
		{"no v1", "t=1800000000", body, ErrMissingSignature},
		{"bad timestamp", "t=abc,v1=00", body, ErrMissingSignature},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if err := v.Verify([]byte(c.body), c.header, now); !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
}

func TestHMAC(t *testing.T) {
	body := []byte(`{"order":42}`)
	mac := hmac.New(sha256.New, []byte("s3cret"))
	mac.Write(body)
	sig := hex.EncodeToString(mac.Sum(nil))
	v := HMAC{Secret: []byte("s3cret")}

	if err := v.Verify(body, sig, time.Now()); err != nil {
		t.Fatalf("plain hex: %v", err)
	}
	if err := v.Verify(body, "sha256="+sig, time.Now()); err != nil {
		t.Fatalf("prefixed: %v", err)
	}
	if err := v.Verify(body, "zz", time.Now()); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("non-hex: %v", err)
	}
	if err := v.Verify(append(body, '!'), sig, time.Now()); !errors.Is(err, ErrBadSignature) {
		t.Fatalf("tampered: %v", err)
	}
	if err := v.Verify(body, "", time.Now()); !errors.Is(err, ErrMissingSignature) {
		t.Fatalf("missing: %v", err)
	}
}
