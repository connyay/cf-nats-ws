import { defineConfig } from "vitest/config";

export default defineConfig({
  test: {
    testTimeout: 30000,
    globalSetup: "./globalSetup.ts",
    pool: "forks",
    fileParallelism: false,
    isolate: false,
    // Run every suite once per transport.
    projects: ["ws", "tcp"].map((transport) => ({
      extends: true,
      test: { name: transport, env: { NATS_TRANSPORT: transport } },
    })),
  },
});
