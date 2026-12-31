import { createHash } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { describe, it, expect } from "vitest";
import { workerFetch } from "./helpers";

describe("connection", () => {
  it("server info returns valid NATS server details", async () => {
    const res = await workerFetch("server-info");
    expect(res.status).toBe(200);

    const info = await res.json();
    expect(info.server_id).toBeDefined();
    expect(info.server_id.length).toBeGreaterThan(0);
    expect(info.version).toBeDefined();
    expect(info.port).toBe(process.env.NATS_TRANSPORT === "tcp" ? 4222 : 8443);
    expect(info.max_payload).toBeGreaterThan(0);
    expect(info.proto).toBeGreaterThanOrEqual(1);
    expect(info.headers).toBe(true);
    expect(info.jetstream).toBe(true);
  });

  it("flush completes successfully", async () => {
    const res = await workerFetch("flush", { method: "POST" });
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("flushed");
  });
});

describe("handshake", () => {
  const connect = async (body: Record<string, unknown>) => {
    const res = await workerFetch("connect", { method: "POST", body });
    return { status: res.status, text: await res.text() };
  };
  const rejected = {
    status: 502,
    text: expect.stringContaining("Server error: 'Authorization Violation'"),
  };

  it("rejects a bad token from connect()", async () => {
    expect(await connect({ token: "wrong" })).toEqual(rejected);
  });

  it("from_websocket() times out when the server never sends INFO", async () => {
    const server = createServer();
    const closed = new Promise<void>((resolve) => {
      server.on("upgrade", (req, socket) => {
        const accept = createHash("sha1")
          .update(`${req.headers["sec-websocket-key"]}258EAFA5-E914-47DA-95CA-C5AB0DC85B11`)
          .digest("base64");
        socket.write(
          "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n" +
            `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
        );
        socket.on("error", () => {});
        // The first thing the client sends is its close frame.
        socket.on("data", () => {
          socket.destroy();
          resolve();
        });
      });
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      const { port } = server.address() as AddressInfo;
      const result = await connect({ url: `ws://localhost:${port}`, supply_socket: true });
      expect(result).toEqual({
        status: 502,
        text: expect.stringContaining("timed out waiting for INFO"),
      });
      await closed;
    } finally {
      server.close();
    }
  });

  it("lazy handshake works with a good token", async () => {
    expect(await connect({ lazy_handshake: true, then: "flush" })).toMatchObject({ status: 200 });
  });

  it("lazy handshake defers a bad token to the first operation", async () => {
    const lazy = { token: "wrong", lazy_handshake: true };
    expect(await connect(lazy)).toMatchObject({ status: 200 });
    expect(await connect({ ...lazy, then: "flush" })).toEqual(rejected);
    expect(await connect({ ...lazy, then: "request" })).toEqual(rejected);
  });
});
