/**
 * Compares the WebSocket and TCP transports: `npm run bench`.
 *
 * Runs the test worker in Miniflare against a local NATS server by default. Set
 * WORKER_URL to benchmark a deployed test worker instead, along with
 * NATS_WS_URL and NATS_TCP_URL (as reached by the worker) and NATS_URL (as
 * reached from here, to answer requests and feed subscriptions).
 */
import { connect } from "nats";

const urls = {
  ws: process.env.NATS_WS_URL ?? "ws://localhost:8443",
  tcp: process.env.NATS_TCP_URL ?? "tcp://localhost:4222",
};
type Transport = keyof typeof urls;

const rounds = Number(process.env.BENCH_ROUNDS ?? 9);

// Counts keep each batch well above the clock's 1ms resolution. Subscriptions
// stay below 32MB: NATS sends a WebSocket client everything it has pending as one
// message, and Workers closes the connection if a message is larger than that.
const scenarios = [
  { name: "connect", path: "connect", count: 200 },
  { name: "ping", path: "ping", count: 2000 },
  { name: "request 16B", path: "request", count: 1000, size: 16 },
  { name: "request 16B, 50 in flight", path: "request", count: 10_000, size: 16, concurrency: 50 },
  { name: "publish 16B", path: "publish", count: 200_000, size: 16 },
  { name: "publish 1KB", path: "publish", count: 50_000, size: 1024 },
  { name: "publish 64KB", path: "publish", count: 800, size: 65_536 },
  { name: "subscribe 16B", path: "subscribe", count: 200_000, size: 16 },
  { name: "subscribe 1KB", path: "subscribe", count: 50_000, size: 1024 },
  { name: "subscribe 64KB", path: "subscribe", count: 400, size: 65_536 },
];

const nc = await connect({
  servers: process.env.NATS_URL ?? "localhost:4222",
  token: process.env.NATS_TOKEN ?? "dev-nats-token",
});
nc.subscribe("bench.echo", { callback: (_, msg) => void msg.respond(msg.data) });
nc.subscribe("bench.feed", {
  callback: (_, msg) => {
    const { count, size } = msg.json<{ count: number; size: number }>();
    const payload = new Uint8Array(size).fill(120);
    for (let i = 0; i < count; i++) nc.publish(msg.reply!, payload);
  },
});

const local = process.env.WORKER_URL ? undefined : await import("./tests/mf.ts");

/** Run one batch and return how many milliseconds the worker spent on it. */
async function run(transport: Transport, { path, ...params }: (typeof scenarios)[number]) {
  const url = new URL(`bench/${path}`, process.env.WORKER_URL ?? local!.mfUrl).href;
  const init = {
    method: "POST",
    body: JSON.stringify({ ...params, url: urls[transport], subject: `bench.${crypto.randomUUID()}` }),
  };
  const res = local ? await local.mf.dispatchFetch(url, init) : await fetch(url, init);
  if (!res.ok) throw new Error(`${path} over ${transport}: ${res.status} ${await res.text()}`);
  return (await res.json()) as number;
}

const median = (values: number[]) => values.sort((a, b) => a - b)[values.length >> 1];

function format(ms: number, count: number, latency: boolean) {
  if (latency) return `${((ms / count) * 1000).toFixed(0)} µs`;
  return `${Math.round((count / ms) * 1000).toLocaleString("en-US")}/s`;
}

const rows: Record<string, Record<string, string>> = {};
for (const scenario of scenarios) {
  const times: Record<Transport, number[]> = { ws: [], tcp: [] };
  // Alternate transports so drift affects both, and discard the first round.
  for (let round = 0; round <= rounds; round++) {
    const order: Transport[] = round % 2 ? ["ws", "tcp"] : ["tcp", "ws"];
    for (const transport of order) {
      const ms = await run(transport, scenario);
      if (round > 0) times[transport].push(ms);
    }
  }

  const { name, count } = scenario;
  const latency = scenario.path === "connect" || scenario.path === "ping" || name === "request 16B";
  const ws = median(times.ws);
  const tcp = median(times.tcp);
  const cell = (ms: number, all: number[]) =>
    `${format(ms, count, latency)} (${format(all[0], count, latency)} – ${format(all.at(-1)!, count, latency)})`;
  rows[name] = {
    "ws median (range)": cell(ws, times.ws),
    "tcp median (range)": cell(tcp, times.tcp),
    "tcp speedup": `${(ws / tcp).toFixed(2)}x`,
  };
  console.error(`${name}: done`);
}
console.table(rows);

await nc.close();
await local?.mf.dispose();
