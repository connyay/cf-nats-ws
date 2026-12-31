// Must come first: Miniflare reads NODE_EXTRA_CA_CERTS when it is imported.
import "./certs.ts";
import { Miniflare } from "miniflare";
import { readdirSync, readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import { dirname, resolve } from "node:path";

const __dirname = dirname(fileURLToPath(import.meta.url));
const buildDir = resolve(__dirname, "../test-worker/build");

const NATS_WS_URL = process.env.NATS_WS_URL ?? "ws://localhost:8443";
const NATS_TCP_URL = process.env.NATS_TCP_URL ?? "tcp://localhost:4222";
const NATS_TOKEN = process.env.NATS_TOKEN ?? "dev-nats-token";

// worker-build emits an unbundled module graph, and the snippet directories have
// hashed names, so collect the JS modules rather than listing them.
const jsModules = Object.fromEntries(
  readdirSync(buildDir, { recursive: true, encoding: "utf8" })
    .filter((path) => path.endsWith(".js"))
    .map((path) => [
      path,
      { type: "esm" as const, contents: readFileSync(resolve(buildDir, path), "utf8") },
    ]),
);

const mf_instance = new Miniflare({
  // The client logs every connection, which would bury benchmark results.
  handleStructuredLogs: process.env.BENCH ? () => {} : undefined,
  workers: [
    {
      config: {
        name: "test-worker",
        compatibilityDate: "2024-08-31",
        manifest: {
          mainModule: "index.js",
          modules: {
            ...jsModules,
            "index_bg.wasm": {
              type: "wasm",
              contents: new Uint8Array(readFileSync(resolve(buildDir, "index_bg.wasm"))),
            },
          },
        },
        env: {
          NATS_URL: {
            type: "text",
            value: process.env.NATS_TRANSPORT === "tcp" ? NATS_TCP_URL : NATS_WS_URL,
          },
          NATS_WS_URL: { type: "text", value: NATS_WS_URL },
          NATS_TOKEN: { type: "text", value: NATS_TOKEN },
        },
      },
    },
  ],
});

export const mfUrl = await mf_instance.ready;
export const mf = mf_instance;
