# payment-webhook-relay

A small Go service that sits between payment providers and your application. It receives webhooks, verifies they are genuine, drops duplicate deliveries and forwards each event **exactly once** to your backend, retrying when the backend is briefly down.

Payment providers retry webhooks aggressively and can send the same event more than once. Without a layer like this, a slow backend can see the same payment twice, and a forged request can look like a real one. This service handles both in one place, with no external dependencies.

## What it does

- **Signature verification**
  - Stripe (`Stripe-Signature`: `t=…,v1=…`, HMAC-SHA256 over `timestamp.body`, 5-minute replay window, several `v1` values accepted for secret rotation)
  - Generic HMAC-SHA256 (`X-Signature`, plain hex or `sha256=` prefix) for providers and internal services that sign the raw body
  - Constant-time comparison everywhere
- **Idempotency:** every event ID is claimed before delivery. Concurrent duplicates and later retries get `200 {"status":"duplicate"}` and never reach the backend. A failed delivery is released so the provider's own retry can try again.
- **Reliable relay**
  - Exponential backoff with jitter, a cap and a bounded number of attempts
  - 5xx, 408, 429 and network errors are retried; other 4xx answers are treated as permanent and returned as 422
  - Forwards `X-Webhook-Provider` and `X-Webhook-Event-Id` headers
- **Operational basics**
  - Structured JSON logs (`log/slog`)
  - Request-size limit and HTTP timeouts
  - `GET /healthz`
  - Graceful shutdown on SIGTERM
  - Periodic cleanup of expired event IDs
- **Standard library only**, Go 1.24.

## Run it

```bash
export TARGET_URL=https://api.example.com/internal/payments/webhook
export STRIPE_WEBHOOK_SECRET=whsec_...        # enables POST /webhooks/stripe
export HMAC_WEBHOOK_SECRET=...                # enables POST /webhooks/hmac (optional)
go run ./cmd/relay
```

| Variable | Default | Meaning |
|---|---|---|
| `TARGET_URL` | required | Where verified events are forwarded |
| `STRIPE_WEBHOOK_SECRET` | — | Stripe endpoint signing secret |
| `HMAC_WEBHOOK_SECRET` | — | Shared secret for `/webhooks/hmac` |
| `LISTEN_ADDR` | `:8080` | Listen address |
| `RELAY_MAX_ATTEMPTS` | `5` | Delivery attempts per event |
| `DEDUP_TTL` | `72h` | How long a delivered event ID is remembered |
| `MAX_BODY_BYTES` | `1048576` | Largest accepted webhook body |

At least one of the two secrets must be set.

### Docker

```bash
docker build -t payment-webhook-relay .
docker run -p 8080:8080 -e TARGET_URL=... -e STRIPE_WEBHOOK_SECRET=... payment-webhook-relay
```

## Endpoints

| Route | Responses |
|---|---|
| `POST /webhooks/stripe` | `200 relayed` · `200 duplicate` · `400 invalid signature` · `413` · `422` downstream rejected · `502` downstream unavailable |
| `POST /webhooks/hmac` | same; the event ID comes from `X-Event-Id`, or from a SHA-256 of the body |
| `GET /healthz` | `200 {"status":"ok","remembered_events":N}` |

## Layout

```
cmd/relay              entry point, configuration, graceful shutdown
internal/verify        Stripe and HMAC signature verification
internal/idempotency   in-memory claim/commit store with TTL
internal/relay         HTTP delivery with backoff and retry classification
internal/server        handlers that tie it together
```

## Tests

```bash
go test -race ./...
```

The tests cover these cases:
- valid, rotated, tampered, stale and future signatures
- concurrent duplicate claims
- retry-then-succeed, permanent 4xx, giving up after the maximum attempts, and context cancellation
- end-to-end deduplication, and a failed delivery that is then retried
- the body limit and the health check

## Limits and next steps

- The idempotency store is in memory, so it is per instance and is lost on restart. For more than one replica, put the `Store` behind an interface backed by Redis or a database table with a unique constraint on the event ID.
- It relays synchronously, so the provider waits for the backend. For very slow backends, acknowledge immediately and deliver from a durable queue instead.

## License

MIT
