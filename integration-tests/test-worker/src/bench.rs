//! Transport benchmarks, driven by `integration-tests/bench.ts`.
//!
//! Each request times one batch of operations. In production the clock only
//! advances on I/O, so every batch ends by waiting for the server.

use crate::{connect_nats_url, nats_err};
use futures::StreamExt;
use futures::stream;
use serde::{Deserialize, Serialize};
use worker::*;

#[derive(Deserialize)]
struct BenchRequest {
    url: String,
    count: usize,
    #[serde(default)]
    size: usize,
    #[serde(default = "one")]
    concurrency: usize,
    /// Isolates this batch's messages from other batches.
    subject: String,
}

fn one() -> usize {
    1
}

/// Asks the runner to publish `count` messages of `size` bytes to the reply subject.
#[derive(Serialize)]
struct Feed {
    count: usize,
    size: usize,
}

pub async fn run(mut req: Request, ctx: RouteContext<()>) -> Result<Response> {
    let bench: BenchRequest = req.json().await?;
    let scenario = ctx
        .param("scenario")
        .map(String::as_str)
        .unwrap_or_default();

    if scenario == "connect" {
        let start = js_sys::Date::now();
        for _ in 0..bench.count {
            connect_nats_url(&ctx.env, &bench.url).await?;
        }
        return Response::from_json(&(js_sys::Date::now() - start));
    }

    let client = connect_nats_url(&ctx.env, &bench.url).await?;
    let payload = vec![b'x'; bench.size];
    let start;
    match scenario {
        "ping" => {
            start = js_sys::Date::now();
            for _ in 0..bench.count {
                client.flush().await.map_err(nats_err)?;
            }
        }
        "request" => {
            start = js_sys::Date::now();
            let mut replies = stream::iter(0..bench.count)
                .map(|_| client.request("bench.echo", &payload))
                .buffer_unordered(bench.concurrency);
            while let Some(reply) = replies.next().await {
                reply.map_err(nats_err)?;
            }
        }
        "publish" => {
            start = js_sys::Date::now();
            for _ in 0..bench.count {
                client.publish(&bench.subject, &payload).map_err(nats_err)?;
            }
            client.flush().await.map_err(nats_err)?;
        }
        "subscribe" => {
            let mut sub = client.subscribe(&bench.subject).await.map_err(nats_err)?;
            client.flush().await.map_err(nats_err)?;
            let feed = serde_json::to_vec(&Feed {
                count: bench.count,
                size: bench.size,
            })?;
            start = js_sys::Date::now();
            client
                .publish_with_reply("bench.feed", &bench.subject, &feed)
                .map_err(nats_err)?;
            for _ in 0..bench.count {
                sub.next()
                    .await
                    .ok_or_else(|| Error::RustError("connection closed".into()))?;
            }
        }
        _ => return Response::error("unknown scenario", 404),
    }
    Response::from_json(&(js_sys::Date::now() - start))
}
