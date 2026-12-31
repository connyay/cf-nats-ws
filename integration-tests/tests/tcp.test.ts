import { createServer, type AddressInfo, type Socket } from "node:net";
import { TLSSocket } from "node:tls";
import { afterEach, describe, expect, it } from "vitest";
import { cert, key } from "./certs.ts";
import { workerFetch } from "./helpers";

const cleanups: (() => void)[] = [];
afterEach(() => cleanups.splice(0).forEach((cleanup) => cleanup()));

type FakeServerOptions = {
  /** Fields merged into INFO. */
  info?: Record<string, unknown>;
  /** When to start TLS: after a plaintext INFO, or before sending anything. */
  tls?: "after-info" | "first";
  /** Override how INFO is written. */
  writeInfo?: (socket: Socket, info: string) => void;
  /** What to do with data from the client instead of answering its PINGs. */
  onData?: "ignore" | "close";
};

/**
 * Just enough of a NATS server to complete the handshake, so tests can control
 * how TLS is negotiated and see exactly what the client sent, and over what.
 */
async function fakeNats({ info, tls, writeInfo, onData }: FakeServerOptions = {}) {
  const received = { plaintext: "", tls: "" };
  const line = `INFO ${JSON.stringify({
    server_id: "fake",
    version: "2.14.0",
    host: "0.0.0.0",
    port: 4222,
    max_payload: 1048576,
    proto: 1,
    ...info,
  })}\r\n`;

  let onClosed: () => void;
  const closed = new Promise<void>((resolve) => (onClosed = resolve));
  const server = createServer((raw) => {
    raw.on("close", () => onClosed());
    cleanups.push(() => raw.destroy());
    raw.on("error", () => {});

    const serve = (socket: Socket, channel: keyof typeof received) =>
      socket.on("data", (data) => {
        received[channel] += data;
        if (onData === "close") raw.destroy();
        if (onData) return;
        for (const _ of data.toString().matchAll(/^PING\r\n/gm)) socket.write("PONG\r\n");
      });
    const secure = () => {
      const socket = new TLSSocket(raw, { isServer: true, key, cert });
      socket.on("error", () => {});
      serve(socket, "tls");
      return socket;
    };
    const send = writeInfo ?? ((socket, info) => socket.write(info));

    if (tls === "first") {
      send(secure(), line);
    } else {
      send(raw, line);
      if (tls) secure();
      else serve(raw, "plaintext");
    }
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  cleanups.push(() => server.close());
  return { port: (server.address() as AddressInfo).port, received, closed };
}

async function writeSlowly(socket: Socket, info: string) {
  socket.setNoDelay(true);
  for (const part of info.match(/[^]{1,8}/g)!) {
    socket.write(part);
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

async function connect(url: string, options: Record<string, unknown> = {}) {
  const res = await workerFetch("connect", { method: "POST", body: { url, ...options } });
  return { ok: res.ok, text: await res.text() };
}

describe.runIf(process.env.NATS_TRANSPORT === "tcp")("tcp transport", () => {
  it("tcp+tls:// upgrades before sending CONNECT", async () => {
    const { port, received } = await fakeNats({ info: { tls_available: true }, tls: "after-info" });
    expect(await connect(`tcp+tls://localhost:${port}`)).toEqual({ ok: true, text: "fake" });
    expect(received.tls).toContain("CONNECT {");
    expect(received.plaintext).toBe("");
  });

  it("tcp:// upgrades when the server requires TLS", async () => {
    const { port, received } = await fakeNats({ info: { tls_required: true }, tls: "after-info" });
    expect(await connect(`tcp://localhost:${port}`)).toEqual({ ok: true, text: "fake" });
    expect(received.tls).toContain("CONNECT {");
  });

  it("tcp+tls:// sends nothing to a server without TLS", async () => {
    const { port, received } = await fakeNats();
    const { ok, text } = await connect(`tcp+tls://localhost:${port}`);
    expect(ok).toBe(false);
    expect(text).toContain("server does not offer TLS");
    expect(received.plaintext).toBe("");
  });

  it("rejects a certificate for another host", async () => {
    const { port, received } = await fakeNats({ info: { tls_required: true }, tls: "after-info" });
    const { ok, text } = await connect(`tcp+tls://127.0.0.1:${port}`);
    expect(ok).toBe(false);
    expect(text).toContain("TLS handshake failed");
    expect(received.tls).toBe("");
  });

  it("ignores plaintext injected between INFO and the TLS upgrade", async () => {
    const { port } = await fakeNats({
      info: { tls_required: true },
      tls: "after-info",
      writeInfo: (socket, info) => socket.write(`${info}-ERR 'injected'\r\n`),
    });
    expect(await connect(`tcp+tls://localhost:${port}`)).toEqual({ ok: true, text: "fake" });
  });

  it("from_socket() supports TLS-first servers", async () => {
    const { port, received } = await fakeNats({ info: { tls_required: true }, tls: "first" });
    const result = await connect(`tcp://localhost:${port}`, {
      supply_socket: true,
      tls_first: true,
    });
    expect(result).toEqual({ ok: true, text: "fake" });
    expect(received.tls).toContain("CONNECT {");
  });

  it("reassembles INFO split across segments", async () => {
    const { port } = await fakeNats({ writeInfo: writeSlowly });
    expect(await connect(`tcp://localhost:${port}`)).toEqual({ ok: true, text: "fake" });
  });

  it("times out when the server never sends INFO", async () => {
    const { port } = await fakeNats({ writeInfo: () => {} });
    const { ok, text } = await connect(`tcp://localhost:${port}`);
    expect(ok).toBe(false);
    expect(text).toContain("timed out");
  });

  it("from_socket() times out when the server never sends INFO", async () => {
    const { port, closed } = await fakeNats({ writeInfo: () => {} });
    const { ok, text } = await connect(`tcp://localhost:${port}`, { supply_socket: true });
    expect(ok).toBe(false);
    expect(text).toContain("timed out waiting for INFO");
    await closed;
  });

  it("from_socket() reassembles INFO split across many segments", async () => {
    const { port } = await fakeNats({ writeInfo: writeSlowly });
    const result = await connect(`tcp://localhost:${port}`, { supply_socket: true });
    expect(result).toEqual({ ok: true, text: "fake" });
  });

  it("lazy handshake doesn't wait for the server", async () => {
    const { port, received } = await fakeNats({ onData: "ignore" });
    const result = await connect(`tcp://localhost:${port}`, { lazy_handshake: true });
    expect(result).toEqual({ ok: true, text: "fake" });
    await expect.poll(() => received.plaintext).toContain("CONNECT {");
    expect(received.plaintext).not.toContain("PING");
  });

  it("lazy handshake explains a rejection when the server's error is lost", async () => {
    const { port } = await fakeNats({ onData: "close" });
    const result = await connect(`tcp://localhost:${port}`, { lazy_handshake: true, then: "flush" });
    expect(result.ok).toBe(false);
    expect(result.text).toContain("before the server accepted it; check the credentials");
  });

  it("reports a refused connection", async () => {
    const { ok, text } = await connect("tcp://localhost:1");
    expect(ok).toBe(false);
    expect(text).toContain("Connection error");
  });
});
