# Integration Tests

End-to-end tests that verify NATS messages flow through a Cloudflare Worker (using `cf-nats-ws`) to a real NATS server.

## Prerequisites

- Docker (for the NATS server)
- Node.js
- Rust + `wasm32-unknown-unknown` target (`rustup target add wasm32-unknown-unknown`)

## Architecture

Tests use two independent NATS connections to verify real message flow:

```
┌───────────────────────┐         ┌──────────────┐
│  Vitest test runner   │◄─TCP───►│              │
│  (nats.js :4222)      │         │  NATS Server │
│                       │         │  (Docker)    │
│  Miniflare            │         │              │
│  └─ test-worker       │◄─WS────►│              │
│     (cf-nats-ws)      │◄─TCP───►│              │
│                       │         └──────────────┘
└───────────────────────┘
```

- **Test-side** connects via TCP (port 4222) using `nats.js` to subscribe, publish, and verify messages
- **Test worker** connects via WebSocket (port 8443) or TCP (port 4222) using `cf-nats-ws` through Miniflare
- Both hit the same NATS server, proving messages flow end-to-end
- Every suite runs once per transport, as the Vitest projects `ws` and `tcp`. Run one with `npm test -- --project tcp`

## Quick start

```bash
cd integration-tests
npm install
npm run docker:up    # start NATS
npm run test         # build worker + run tests
npm run docker:down  # tear down
```

## Scripts

| Script                        | Description                             |
| ----------------------------- | --------------------------------------- |
| `npm run docker:up`           | Start NATS server (waits until healthy) |
| `npm run docker:down`         | Stop and remove NATS container          |
| `npm run test`                | Build test worker, then run all tests   |
| `npm run test:no-build`       | Run tests without rebuilding the worker |
| `npm run test:watch`          | Build + watch mode                      |
| `npm run test:no-build:watch` | Watch mode without rebuild              |
| `npm run bench`               | Build worker, then compare transports   |

## Test worker

The test worker (`test-worker/`) is a minimal Cloudflare Worker that exposes HTTP endpoints exercising `cf-nats-ws`:

| Endpoint                          | Method | Description                                                              |
| --------------------------------- | ------ | ------------------------------------------------------------------------ |
| `/health`                         | GET    | Health check                                                             |
| `/connect`                        | POST   | Connect to a given URL (`{ url, tls_first? }`)                           |
| `/bench/:scenario`                | POST   | Time one benchmark batch (see `test-worker/src/bench.rs`)                |
| `/publish`                        | POST   | Publish a message (`{ subject, data }`)                                  |
| `/publish-burst`                  | POST   | Publish without flushing (`{ subject, count, size }`)                    |
| `/publish-with-reply`             | POST   | Publish with explicit reply subject (`{ subject, reply, data }`)         |
| `/publish-with-headers`           | POST   | Publish with headers (`{ subject, data, headers }`)                      |
| `/request`                        | POST   | Request/reply (`{ subject, data, timeout_ms? }`)                         |
| `/subscribe-and-collect`          | POST   | Subscribe, collect N messages (`{ subject, count, timeout_ms, queue? }`) |
| `/subscribe-auto-unsub`           | POST   | Subscribe with auto-unsubscribe (`{ subject, max_msgs, timeout_ms }`)    |
| `/server-info`                    | GET    | Return NATS server info                                                  |
| `/flush`                          | POST   | Flush pending messages                                                   |
| `/jetstream/publish`              | POST   | Publish to JetStream (`{ subject, data }`)                               |
| `/jetstream/publish-with-headers` | POST   | Publish to JetStream with headers (`{ subject, data, headers }`)         |
| `/jetstream/stream/create`        | POST   | Create a stream (`{ name, subjects }`)                                   |
| `/jetstream/stream/info`          | POST   | Get stream info (`{ name }`)                                             |
| `/jetstream/stream/delete`        | POST   | Delete a stream (`{ name }`)                                             |
| `/kv/get`                         | POST   | Get a KV entry (`{ bucket, key }`)                                       |
| `/kv/put`                         | POST   | Put a KV entry (`{ bucket, key, value }`)                                |
| `/kv/delete`                      | POST   | Delete a KV entry (`{ bucket, key }`)                                    |
| `/kv/purge`                       | POST   | Purge a KV entry (`{ bucket, key }`)                                     |
| `/kv/keys`                        | POST   | List all keys in a bucket (`{ bucket }`)                                 |

## Test suites

| File                        | Coverage                                                                  |
| --------------------------- | ------------------------------------------------------------------------- |
| `smoke.test.ts`             | NATS connectivity, worker health                                          |
| `connection.test.ts`        | Server info, flush                                                        |
| `tcp.test.ts`               | TLS negotiation and connection failures over TCP, against a fake server   |
| `pubsub.test.ts`            | Worker publishes, test-side subscribes and verifies                       |
| `publish-reply.test.ts`     | Publish with explicit reply subject                                       |
| `headers.test.ts`           | Publish/receive with NATS headers (HPUB/HMSG)                             |
| `subscribe.test.ts`         | Subscribe & collect, wildcards (`*`, `>`), queue groups, auto-unsubscribe |
| `request-reply.test.ts`     | Request/reply, no-responder handling                                      |
| `jetstream.test.ts`         | JetStream publish with ack, KV get/put                                    |
| `jetstream-streams.test.ts` | Stream create/info/delete, publish with headers, sequence numbers         |
| `kv-advanced.test.ts`       | KV revisions, metadata, delete, purge, keys listing                       |

## Environment variables

| Variable       | Default                | Description                             |
| -------------- | ---------------------- | --------------------------------------- |
| `NATS_URL`     | `localhost:4222`       | NATS TCP address (for test-side client) |
| `NATS_WS_URL`  | `ws://localhost:8443`  | NATS WebSocket address (for worker)     |
| `NATS_TCP_URL` | `tcp://localhost:4222` | NATS TCP address (for worker)           |
| `NATS_TOKEN`   | `dev-nats-token`       | Auth token                              |

## NATS server

Docker Compose runs a single NATS 2.11 node with:

- **TCP** on port 4222 (client connections)
- **WebSocket** on port 8443 (no TLS)
- **HTTP monitoring** on port 8222
- **JetStream** enabled (persistent storage)
- **Token auth** (`dev-nats-token` by default)

## Benchmark

`npm run bench` compares the transports by running batches of each operation inside the test worker. Set `WORKER_URL` to use a deployed test worker instead of Miniflare (see `bench.ts`).

Medians of 9 rounds on an M3 Pro, with a native NATS 2.14 server on loopback using TLS for both transports:

| Operation                     | `wss://`     | `tcp+tls://` | TCP vs WS |
| ----------------------------- | ------------ | ------------ | --------- |
| Connect                       | 700 µs       | 625 µs       | 1.1x      |
| Ping round trip               | 41 µs        | 48 µs        | 0.8x      |
| Request, 16B                  | 82 µs        | 88 µs        | 0.9x      |
| Request, 16B, 50 in flight    | 51,000/s     | 208,000/s    | 4.1x      |
| Publish 16B                   | 285,000/s    | 4,170,000/s  | 14.6x     |
| Publish 1KB                   | 225,000/s    | 1,790,000/s  | 7.9x      |
| Publish 64KB                  | 18,000/s     | 36,000/s     | 2.0x      |
| Subscribe 16B                 | 2,670,000/s  | 2,740,000/s  | 1.0x      |
| Subscribe 1KB                 | 746,000/s    | 909,000/s    | 1.2x      |
| Subscribe 64KB                | 35,000/s     | 26,000/s     | 0.7x      |

- Loopback has almost no latency, so this measures CPU cost. Over a 40 ms round trip, connecting took about 3 round trips in plaintext and 4 with TLS on both transports.
- When bandwidth is the limit, the transports perform the same. This includes Docker Desktop, whose port proxy hides most of the difference from 1KB up. Point `NATS_URL`, `NATS_WS_URL` and `NATS_TCP_URL` at a native `nats-server` to avoid it.
- Most of the gain on small publishes comes from batching, which only the TCP transport does. A WebSocket transport patched to batch the same way came within 15% on 16B publishes, but stayed about 2x slower at 1KB and 64KB.
- The subscribe rows used a faster publisher than `bench.ts` does. At 16B its publisher tops out near 3.4M messages/s, close to what the worker can receive.
