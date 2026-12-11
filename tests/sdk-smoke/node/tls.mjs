// End-to-end test of TLS: starts its own emulator with a TLS port, then runs itself again as
// a client that trusts the generated certificate (NODE_EXTRA_CA_CERTS) and connects without
// UseDevelopmentEmulator: AMQPS, the admin API over HTTPS, and AMQP over WSS.
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const plainPort = 5695;
const tlsPort = 5696;

if (!process.env.TLS_CLIENT) {
  const exe = process.platform === "win32" ? "busrider-emulator.exe" : "busrider-emulator";
  const bin = process.env.EMULATOR_BIN ?? path.resolve(import.meta.dirname, "../../../target/release", exe);
  const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "busrider-emulator-tls-"));
  const emulator = spawn(bin, [], {
    env: {
      ...process.env,
      BUSRIDER_EMULATOR_PORT: String(plainPort),
      BUSRIDER_EMULATOR_TLS_PORT: String(tlsPort),
      BUSRIDER_EMULATOR_DATA_DIR: dataDir,
    },
    stdio: "ignore",
  });
  for (let i = 0; i < 100; i++) {
    try {
      if ((await fetch(`http://127.0.0.1:${plainPort}/health`)).ok) break;
    } catch {
      // not listening yet
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  const certificate = path.join(dataDir, "tls-cert.pem");
  const client = spawn(process.execPath, [fileURLToPath(import.meta.url)], {
    env: { ...process.env, TLS_CLIENT: "1", NODE_EXTRA_CA_CERTS: certificate },
    stdio: "inherit",
  });
  const code = await new Promise((r) => client.once("exit", r));
  emulator.kill("SIGKILL");
  await new Promise((r) => emulator.once("exit", r));
  fs.rmSync(dataDir, { recursive: true, force: true });
  process.exit(code ?? 1);
}

const { ServiceBusAdministrationClient, ServiceBusClient } = await import("@azure/service-bus");
const { default: WebSocket } = await import("ws");
const connection = `Endpoint=sb://localhost:${tlsPort};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE`;
const results = [];

async function step(name, fn) {
  try {
    const detail = await fn();
    if (detail === false) throw new Error("check failed");
    results.push({ ok: true, line: `PASS ${name}${typeof detail === "string" ? " " + detail : ""}` });
  } catch (e) {
    results.push({ ok: false, line: `FAIL ${name}: ${e?.code ?? ""} ${String(e?.message ?? e).slice(0, 300)}` });
  }
}

const quick = { retryOptions: { timeoutInMs: 10_000, maxRetries: 0 } };

await step("the admin API over HTTPS", async () => {
  const admin = new ServiceBusAdministrationClient(connection);
  await admin.createQueue("over-tls");
  return (await admin.getQueue("over-tls")).name === "over-tls";
});

await step("send and receive over AMQPS", async () => {
  const client = new ServiceBusClient(connection, quick);
  const sender = client.createSender("over-tls");
  await sender.sendMessages({ body: "encrypted" });
  await sender.close();
  const receiver = client.createReceiver("over-tls");
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.completeMessage(m);
  await receiver.close();
  await client.close();
  return m?.body === "encrypted";
});

await step("send and receive over WSS", async () => {
  const client = new ServiceBusClient(connection, { ...quick, webSocketOptions: { webSocket: WebSocket } });
  const sender = client.createSender("over-tls");
  await sender.sendMessages({ body: "wss" });
  await sender.close();
  const receiver = client.createReceiver("over-tls");
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.completeMessage(m);
  await receiver.close();
  await client.close();
  return m?.body === "wss";
});

for (const r of results) console.log(r.line);
const failed = results.filter((r) => !r.ok).length;
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed);
