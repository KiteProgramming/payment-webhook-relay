# payment-webhook-relay

A small Go service that sits between payment providers and your application. It receives webhooks, verifies they are genuine, drops events it has already delivered and forwards the rest to your backend, retrying when the backend is briefly down.

Payment providers retry webhooks aggressively and can send the same event more than once. Without a layer like this, a slow backend can see the same payment twice, and a forged request can look like a real one. This service handles both in one place, with no external dependencies.

## What it does

- **Signature verification**
  - Stripe (`Stripe-Signature`: `t=…,v1=…`, HMAC-SHA256 over `timestamp.body`, 5-minute replay window, several `v1` values accepted for secret rotation)
  - Generic HMAC-SHA256 (`X-Signature`, plain hex or `sha256=` prefix) for providers and internal services that sign the raw body
  - Constant-time comparison everywhere
- **Idempotency:** every event ID is claimed before delivery
  - An event that was already delivered gets `200 {"status":"duplicate"}` and is not forwarded again
  - A retry that arrives while the first delivery is still running gets `409`, so the provider keeps retrying until the outcome is known
  - A failed delivery is released so the provider's next retry can try again
  - With `DEDUP_FILE` set, delivered event IDs are saved to disk and survive a restart
- **Reliable relay**
  - Exponential backoff with jitter, a cap and a bounded number of attempts
  - 5xx, 408, 429 and network errors are retried; other 4xx answers are treated as permanent and returned as 422
  - Forwards `X-Webhook-Provider` and `X-Webhook-Event-Id` headers
- **Operational basics**
  - Structured JSON logs (`log/slog`)
  - Request-size limit and HTTP timeouts
  - `GET /healthz`
  - Graceful shutdown on SIGTERM: waits up to 20 seconds for deliveries in progress
  - Periodic cleanup of expired event IDs
- **Standard library only**, Go 1.24.

## Delivery guarantee

**At least once, with duplicates filtered out.** The provider gets a success answer only after your backend has accepted the event, or when the event was already delivered. Until then, the provider's own retries keep it alive.

Even with `DEDUP_FILE` set, your backend can still see an event twice in two rare cases:

- it processed the event, but its answer never arrived, for example because of a timeout
- the relay was killed after the backend answered and before the event ID was saved

No relay can rule these out on its own, so make the final step in your backend idempotent. `X-Webhook-Event-Id` is the same on every attempt: store it under a unique constraint, in the same transaction as the payment.

## Run it

```bash
export TARGET_URL=https://api.example.com/internal/payments/webhook
export STRIPE_WEBHOOK_SECRET=whsec_...        # enables POST /webhooks/stripe
export HMAC_WEBHOOK_SECRET=...                # enables POST /webhooks/hmac (optional)
export DEDUP_FILE=./delivered.jsonl           # remembers delivered events across restarts
go run ./cmd/relay
```

| Variable | Default | Meaning |
|---|---|---|
| `TARGET_URL` | required | Where verified events are forwarded |
| `STRIPE_WEBHOOK_SECRET` | — | Stripe endpoint signing secret |
| `HMAC_WEBHOOK_SECRET` | — | Shared secret for `/webhooks/hmac` |
| `LISTEN_ADDR` | `:8080` | Listen address |
| `RELAY_MAX_ATTEMPTS` | `5` | Delivery attempts per event |
| `DEDUP_FILE` | — | Journal of delivered event IDs. Without it they are kept in memory and lost on restart |
| `DEDUP_TTL` | `72h` | How long a delivered event ID is remembered |
| `MAX_BODY_BYTES` | `1048576` | Largest accepted webhook body |

At least one of the two secrets must be set.

### Docker

```bash
docker build -t payment-webhook-relay .
docker run -p 8080:8080 -v relay-data:/data -e DEDUP_FILE=/data/delivered.jsonl \
  -e TARGET_URL=... -e STRIPE_WEBHOOK_SECRET=... payment-webhook-relay
```

## Endpoints

| Route | Responses |
|---|---|
| `POST /webhooks/stripe` | `200 relayed` · `200 duplicate` · `400 invalid signature` · `409` delivery in progress · `413` · `422` downstream rejected · `502` downstream unavailable |
| `POST /webhooks/hmac` | same; the event ID comes from `X-Event-Id`, or from a SHA-256 of the body |
| `GET /healthz` | `200 {"status":"ok","remembered_events":N}` |

## Layout

```
cmd/relay              entry point, configuration, graceful shutdown
internal/verify        Stripe and HMAC signature verification
internal/idempotency   claim/commit store with TTL and an optional journal on disk
internal/relay         HTTP delivery with backoff and retry classification
internal/server        handlers that tie it together
```

## Tests

```bash
go test -race ./...
```

The tests cover these cases:
- valid, rotated, tampered, stale and future signatures
- concurrent duplicate claims, and a retry that arrives during a delivery that then fails
- the journal after a restart, after a write that was cut short, and after expired events are removed
- retry-then-succeed, permanent 4xx, giving up after the maximum attempts, and context cancellation
- end-to-end deduplication, and a failed delivery that is then retried
- the body limit and the health check

## Limits and next steps

- The journal belongs to one process, so run a single instance per file and stop the old one before starting the new one. For more than one replica, put the `Store` behind an interface backed by Redis or a database table with a unique constraint on the event ID.
- Each delivered event is synced to disk before the provider gets its answer. That is the safe choice for payment volumes; at much higher rates, group the writes.
- It relays synchronously, so the provider waits for the backend. For very slow backends, acknowledge immediately and deliver from a durable queue instead.

## License

MIT
