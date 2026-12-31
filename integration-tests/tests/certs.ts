import { execFileSync } from "node:child_process";
import { mkdtempSync, readFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";

/** A throwaway self-signed certificate for `localhost` that workerd trusts. */
const dir = mkdtempSync(join(tmpdir(), "cf-nats-ws-certs-"));
const keyPath = join(dir, "key.pem");
const certPath = join(dir, "cert.pem");

execFileSync(
  "openssl",
  [
    ...["req", "-x509", "-nodes", "-days", "1"],
    ...["-newkey", "ec", "-pkeyopt", "ec_paramgen_curve:prime256v1"],
    ...["-subj", "/CN=localhost", "-addext", "subjectAltName=DNS:localhost"],
    ...["-addext", "extendedKeyUsage=serverAuth"],
    ...["-keyout", keyPath, "-out", certPath],
  ],
  { stdio: "pipe" },
);

process.env.NODE_EXTRA_CA_CERTS ??= certPath;

export const key = readFileSync(keyPath, "utf8");
export const cert = readFileSync(certPath, "utf8");
