# cf-nats-ws

A Wasm-compatible NATS client built specifically for Cloudflare Workers environments, over WebSocket or TCP.

## Features

- **Wasm-first design** — Built for Cloudflare Workers, no tokio or OS dependencies
- **WebSocket transport** — Connects to NATS servers via WebSocket protocol
- **TCP transport** — Connects to the standard NATS port with [Workers TCP sockets](https://developers.cloudflare.com/workers/runtime-apis/tcp-sockets/), including TLS
- **Core NATS protocol** — PUB, SUB, request/reply patterns
- **Headers support** — NATS 2.2+ message headers (HPUB/HMSG)
- **Request timeouts** — Wasm-compatible timeout implementation
- **JetStream support** — Basic JetStream client and Key-Value store

## Installation

Add to your `Cargo.toml`:

```toml
[dependencies]
cf-nats-ws = "0.5"
```

## Usage

### Basic Connection

```rust
use cf_nats_ws::NatsClient;

let client = NatsClient::connect("wss://demo.nats.io:8443").await?;
```

### Connecting over TCP

The URL scheme picks the transport. Everything after `connect` works the same.

```rust
// Always TLS: fails if the server doesn't offer it
let client = NatsClient::connect("tcp+tls://nats.example.com:4222").await?;

// Plaintext, upgraded to TLS if the server requires it
let client = NatsClient::connect("tcp://nats.example.com:4222").await?;
```

TCP suits servers without a WebSocket listener. It also takes about half the CPU to publish payloads of 1KB and up, since WebSocket messages have to be masked. Connecting takes the same number of network round trips either way, and small publishes and receiving perform about the same. See the [benchmark](integration-tests/README.md#benchmark).

For servers with `handshake_first` enabled, open the socket with `secureTransport: "on"` and pass it to `NatsClient::from_socket`.

### Connecting through Workers VPC

To reach a NATS server on a private network, create a [VPC Service](https://developers.cloudflare.com/workers-vpc/configuration/vpc-services/) for it and bind it to your Worker:

```sh
wrangler vpc service create nats --type tcp --tcp-port 4222 --hostname nats.internal --tunnel-id <TUNNEL_ID>
```

```toml
[[vpc_services]]
binding = "NATS"
service_id = "<SERVICE_ID>"
remote = true # Use the binding in `wrangler dev`
```

Then open a socket through the binding and pass it to `NatsClient::from_socket`:

```rust
use cf_nats_ws::{ClientOptions, NatsClient};
use worker::wasm_bindgen::{self, prelude::*};
use worker::{Env, Error, Result, js_sys, worker_sys::Socket};

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(extends = js_sys::Object)]
    type VpcService;

    #[wasm_bindgen(method, catch)]
    fn connect(this: &VpcService, address: &str) -> std::result::Result<Socket, JsValue>;
}

async fn connect_nats(env: &Env) -> Result<NatsClient> {
    let service: VpcService = env.service("NATS")?.into_rpc();
    // The address is required, but the VPC Service decides where this connects
    let socket = service.connect("nats.internal:4222")?;

    let options = ClientOptions {
        auth_token: Some(env.secret("NATS_TOKEN")?.to_string()),
        lazy_handshake: true, // See "Lazy handshake" below
        ..Default::default()
    };
    NatsClient::from_socket(socket, options)
        .await
        .map_err(|e| Error::RustError(e.to_string()))
}
```

The NATS server must not require TLS, because VPC sockets can't be upgraded to TLS after connecting. Credentials and messages are unencrypted between `cloudflared` and the server, so run them on the same trusted network.

### Publishing

```rust
// Simple publish
client.publish("subject", b"Hello NATS")?;

// Publish with reply subject
client.publish_with_reply("subject", "reply.inbox", b"Request")?;

// Publish with headers
use cf_nats_ws::Headers;
let mut headers = Headers::new();
headers.set("Content-Type", "application/json");
client.publish_with_headers("subject", &headers, b"{}")?;

// Wait until the server has received everything published so far
client.flush().await?;
```

Publishing queues the message, and everything queued between awaits is sent together. `publish` returning `Ok` doesn't mean the message was sent, so use `flush` when you need to know.

### Subscribing

```rust
let mut sub = client.subscribe("subject.*").await?;

while let Some(msg) = sub.next().await {
    println!("Received: {}", String::from_utf8_lossy(&msg.data));
    if let Some(reply) = &msg.reply {
        client.publish(reply, b"ACK")?;
    }
}
```

### Request/Reply

```rust
// With default 5s timeout
let response = client.request("service.endpoint", b"request data").await?;

// With custom timeout
let response = client.request_with_timeout("service.endpoint", b"data", 10000).await?;
```

### Queue Groups

```rust
let sub = client.subscribe_with_queue("work.queue", Some("workers")).await?;
```

### Auto-unsubscribe

```rust
let mut sub = client.subscribe("subject").await?;
sub.unsubscribe_after(10)?; // Unsubscribe after 10 messages
```

## Connection Options

```rust
use cf_nats_ws::{NatsClient, ClientOptions};

let options = ClientOptions {
    name: Some("my-worker".to_string()),
    verbose: false,
    pedantic: false,
    echo: true,
    headers: true,
    auth_token: Some("my-token".to_string()),
    ..Default::default()
};

let client = NatsClient::connect_with_options("wss://nats.example.com", options).await?;
```

### Lazy handshake

By default, `connect` waits for the server to accept the connection. Workers that connect on every request can skip that wait and save a network round trip:

```rust
let options = ClientOptions {
    lazy_handshake: true,
    ..Default::default()
};
let client = NatsClient::connect_with_options("wss://nats.example.com", options).await?;
client.publish("events", b"data")?;
client.flush().await?; // Fails if the server rejected the connection
```

If the server rejects the connection, because of a bad token for example, `connect` still succeeds and the first `flush` or `request` returns the error. Messages published without a later `flush` can be lost without an error.

## JetStream

```rust
use cf_nats_ws::JetStreamClient;
use std::rc::Rc;

let client = Rc::new(NatsClient::connect("wss://nats.example.com").await?);
let js = JetStreamClient::new(client);

// Publish to stream
js.publish("ORDERS.new", b"order data").await?;

// Key-Value store
let kv = js.kv("my-kv");
kv.put("key", b"value").await?;
let entry = kv.get("key").await?;
```

## Architecture Notes

### Wasm Compatibility

This client is designed for single-threaded Wasm environments:

- Uses `Rc<RefCell<>>` instead of `Arc<Mutex<>>`
- Uses `worker::wasm_bindgen_futures::spawn_local` for async tasks
- Timeouts use `web_sys::WorkerGlobalScope::set_timeout`
- Random IDs use `crypto.getRandomValues` via `web_sys::Crypto`

### Protocol Implementation

Implements the [NATS client protocol](https://docs.nats.io/reference/reference-protocols/nats-protocol):

- INFO, CONNECT, PUB, SUB, UNSUB, MSG, PING, PONG, +OK, -ERR
- HPUB, HMSG (headers support)
- Protocol v1 with headers and no_responders
- Automatic PING/PONG handling
- Streaming parser for partial WebSocket frames and TCP segments

### Memory Management

- Automatic subscription cleanup on unsubscribe
- Auto-cleanup for `unsubscribe_after()` requests
- Proper cleanup of timeout handlers

## URL Formats

Automatically converts between URL schemes:

- `nats://host:port` → `wss://host:port`
- `tls://host:port` → `wss://host:port`
- `nats+tls://host:port` → `wss://host:port`
- `host:port` (no scheme) → `wss://host:port`
- `ws://host:port` → used as-is
- `wss://host:port` → used as-is
- `tcp://host:port` → TCP, upgraded to TLS if the server requires it
- `tcp+tls://host:port` → TCP, always TLS

The port defaults to 4222 for the TCP schemes. Every scheme that maps to a WebSocket uses TLS (`wss://`); plaintext requires an explicit `ws://` or `tcp://` URL.

## Example: Cloudflare Worker

```rust
use worker::*;
use cf_nats_ws::NatsClient;

#[event(fetch)]
async fn main(req: Request, env: Env, _ctx: Context) -> Result<Response> {
    let nats_url = env.var("NATS_URL")?.to_string();
    let client = NatsClient::connect(&nats_url).await
        .map_err(|e| Error::RustError(format!("NATS connection failed: {}", e)))?;

    client.publish("worker.requests", b"Hello from Worker")?;

    let response = client.request("service.hello", b"ping").await
        .map_err(|e| Error::RustError(format!("Request failed: {}", e)))?;

    Response::ok(String::from_utf8_lossy(&response.data))
}
```

## Error Handling

```rust
use cf_nats_ws::NatsError;

match client.request("subject", b"data").await {
    Ok(msg) => println!("Got response: {:?}", msg),
    Err(NatsError::Timeout) => println!("Request timed out"),
    Err(NatsError::Connection(e)) => println!("Connection error: {}", e),
    Err(e) => println!("Other error: {}", e),
}
```

## Limitations

- No TLS certificate validation (relies on Workers runtime)
- No reconnection logic (designed for serverless, stateless workers)
- No cluster failover (single connection only)
- No NKey signature generation (auth_token, JWT, or user/pass only)
- NATS sends a WebSocket client everything it has pending as one message, and Workers closes the connection if a message is over 32 MiB. A subscriber that can fall that far behind should use TCP
- Deployed Workers can't open TCP sockets to Cloudflare IP ranges, `localhost`, or private IPs, so a server proxied by Cloudflare needs the WebSocket transport

## License

MIT

## References

Based on implementations from:

- [nats.deno](https://github.com/nats-io/nats.deno)
- [nats.ws](https://github.com/nats-io/nats.ws)

Protocol specification:

- [NATS Protocol](https://docs.nats.io/reference/reference-protocols/nats-protocol)
