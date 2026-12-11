// End-to-end test of shared access signatures: starts its own emulator with a Send-only and a
// Listen-only policy, then checks what each key may do with the official SDK. EMULATOR_BIN
// points at another build of the binary.
import { spawn } from "node:child_process";
import path from "node:path";
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";

const exe = process.platform === "win32" ? "busrider-emulator.exe" : "busrider-emulator";
const bin = process.env.EMULATOR_BIN ?? path.resolve(import.meta.dirname, "../../../target/release", exe);
const port = 5694;
const conn = (name, key) =>
  `Endpoint=sb://127.0.0.1:${port};SharedAccessKeyName=${name};SharedAccessKey=${key};UseDevelopmentEmulator=true`;
const root = conn("RootManageSharedAccessKey", "SAS_KEY_VALUE");
const results = [];

const child = spawn(bin, [], {
  env: {
    ...process.env,
    BUSRIDER_EMULATOR_PORT: String(port),
    BUSRIDER_EMULATOR_POLICIES: "Sender=s3nd:Send;Reader=r3ad:Listen",
  },
  stdio: "ignore",
});
for (let i = 0; i < 100; i++) {
  try {
    if ((await fetch(`http://127.0.0.1:${port}/health`)).ok) break;
  } catch {
    // not listening yet
  }
  await new Promise((r) => setTimeout(r, 100));
}

function admin(connection) {
  const a = new ServiceBusAdministrationClient(connection);
  a.pipeline.addPolicy({
    name: "emulatorPlainHttp",
    sendRequest: (request, next) => {
      request.url = request.url.replace(/^https:/i, "http:");
      request.allowInsecureConnection = true;
      return next(request);
    },
  });
  return a;
}

async function outcome(fn) {
  try {
    await fn();
    return "ok";
  } catch (e) {
    return e.code ?? e.name ?? "error";
  }
}

async function step(name, expected, fn) {
  const got = await outcome(fn);
  const ok = expected === "ok" ? got === "ok" : got !== "ok";
  results.push({ ok, line: `${ok ? "PASS" : "FAIL"} ${name}: ${got}` });
}

const quick = { retryOptions: { timeoutInMs: 5_000, maxRetries: 0 } };
const send = (connection, q) => async () => {
  const c = new ServiceBusClient(connection, quick);
  try {
    const s = c.createSender(q);
    await s.sendMessages({ body: "hello" });
    await s.close();
  } finally {
    await c.close();
  }
};
const receive = (connection, q) => async () => {
  const c = new ServiceBusClient(connection, quick);
  try {
    const r = c.createReceiver(q, { receiveMode: "receiveAndDelete" });
    await r.receiveMessages(1, { maxWaitTimeInMs: 1_000 });
    await r.close();
  } finally {
    await c.close();
  }
};

try {
  await step("the root key manages entities", "ok", () => admin(root).createQueue("guarded"));
  await step("the root key sends", "ok", send(root, "guarded"));
  await step("a wrong key can't send", "refused", send(conn("RootManageSharedAccessKey", "guess"), "guarded"));
  await step("an unknown policy can't send", "refused", send(conn("Nobody", "x"), "guarded"));
  await step("a Send key sends", "ok", send(conn("Sender", "s3nd"), "guarded"));
  await step("a Send key can't receive", "refused", receive(conn("Sender", "s3nd"), "guarded"));
  await step("a Listen key receives", "ok", receive(conn("Reader", "r3ad"), "guarded"));
  await step("a Listen key can't send", "refused", send(conn("Reader", "r3ad"), "guarded"));
  await step("a Listen key can't use the admin API", "refused", () => admin(conn("Reader", "r3ad")).getQueue("guarded"));
  await step("a wrong key can't use the admin API", "refused", () => admin(conn("RootManageSharedAccessKey", "guess")).getQueue("guarded"));
} finally {
  child.kill("SIGKILL");
}

for (const r of results) console.log(r.line);
const failed = results.filter((r) => !r.ok).length;
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed);
