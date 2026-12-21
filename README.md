# hookrelay

Receives webhooks, checks their signature, stores them, and forwards each one
to a list of destinations with retries. Useful when the thing sending webhooks
gives up after one failed attempt and the services receiving them are
sometimes down.

Two processes share one SQLite file:

- **the API** (FastAPI) accepts `POST /in/{source}`, verifies the HMAC-SHA256
  signature, writes the event plus one delivery row per destination, and
  returns `202` straight away.
- **the worker** picks up due deliveries, POSTs them, and either marks them
  delivered or schedules a retry with exponential backoff.

## Running it

```sh
pip install -e ".[dev]"
cp relay.example.toml relay.toml

uvicorn --factory hookrelay.app:from_env    # API on :8000
hookrelay-worker                            # in another terminal
```

`HOOKRELAY_CONFIG` and `HOOKRELAY_DB` override the config and database paths.

Sending a test event:

```sh
body='{"order": 42}'
sig=$(printf '%s' "$body" | openssl dgst -sha256 -hmac change-me-too | cut -d' ' -f2)
curl -X POST localhost:8000/in/shop -H "X-Signature: sha256=$sig" \
  -H 'content-type: application/json' -d "$body"

curl 'localhost:8000/deliveries?status=failed'
curl -X POST localhost:8000/deliveries/3/retry
```

## Config

```toml
[sources.github]
secret = "..."
signature_header = "X-Hub-Signature-256"   # default: X-Signature
destinations = ["http://localhost:9000/github"]
```

The signature is `sha256=` plus the hex HMAC of the raw body, which is the
format GitHub uses.

## How delivery works

- Delivery is **at least once**. Destinations get `X-Hookrelay-Event` and
  `X-Hookrelay-Attempt` headers so they can drop duplicates.
- Any non-2xx response or network error counts as a failure. Retries back off
  10s, 20s, 40s... up to an hour, with ±20% jitter, and give up after 8
  attempts. Failed deliveries can be requeued through the API.
- Workers claim a batch by pushing `next_attempt_at` 60 seconds into the
  future in one `UPDATE ... RETURNING`. There's no separate "in progress"
  state, so if a worker crashes, its deliveries become due again on their own
  once the lease runs out. Running several workers against the same file works
  because SQLite serialises the claim.

## Limitations

- SQLite means one machine. Moving to Postgres would mean swapping the claim
  query for `SELECT ... FOR UPDATE SKIP LOCKED`.
- The worker sends one request at a time. Fine for low volume; a slow
  destination holds up the batch.
- No replay protection on incoming webhooks (no timestamp in the signature).
