// End-to-end test of persistence: starts the emulator with a data folder, fills it through
// the SDK, kills it (no clean shutdown, as when a parent process stops it), starts it again
// and checks that everything came back. EMULATOR_BIN points at another build of the binary.
import { spawn } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";
import Long from "long";

const exe = process.platform === "win32" ? "busrider-emulator.exe" : "busrider-emulator";
const bin = process.env.EMULATOR_BIN ?? path.resolve(import.meta.dirname, "../../../target/release", exe);
const port = 5693;
const connection = `Endpoint=sb://127.0.0.1:${port};SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true`;
const dataDir = fs.mkdtempSync(path.join(os.tmpdir(), "busrider-emulator-"));
const results = [];

async function start() {
  const child = spawn(bin, [], {
    env: { ...process.env, BUSRIDER_EMULATOR_PORT: String(port), BUSRIDER_EMULATOR_DATA_DIR: dataDir },
    stdio: "ignore",
  });
  for (let i = 0; i < 100; i++) {
    try {
      if ((await fetch(`http://127.0.0.1:${port}/health`)).ok) return child;
    } catch {
      // not listening yet
    }
    await new Promise((r) => setTimeout(r, 100));
  }
  child.kill();
  throw new Error("the emulator did not start");
}

async function stop(child) {
  const exited = new Promise((r) => child.once("exit", r));
  child.kill("SIGKILL");
  await exited;
}

function clients() {
  const admin = new ServiceBusAdministrationClient(connection);
  admin.pipeline.addPolicy({
    name: "emulatorPlainHttp",
    sendRequest: (request, next) => {
      request.url = request.url.replace(/^https:/i, "http:");
      request.allowInsecureConnection = true;
      return next(request);
    },
  });
  return { admin, client: new ServiceBusClient(connection, { retryOptions: { timeoutInMs: 10_000, maxRetries: 0 } }) };
}

function check(name, ok, detail = "") {
  results.push({ ok, line: `${ok ? "PASS" : "FAIL"} ${name}${detail ? " " + detail : ""}` });
}

const fromStart = { fromSequenceNumber: Long.fromNumber(1) };
let child = await start();
let { admin, client } = clients();
await admin.createQueue("orders", { lockDuration: "PT30S", maxDeliveryCount: 4, userMetadata: "kept" });
await admin.createQueue("work", { requiresSession: true });
await admin.createTopic("events");
await admin.createSubscription("events", "shipments", {
  defaultRuleOptions: {
    name: "shipments",
    filter: { sqlExpression: "MessageType LIKE '%Shipment%'" },
    action: { sqlExpression: "SET seen = 1" },
  },
});
const orders = client.createSender("orders");
await orders.sendMessages(["a", "b", "c", "d"].map((body) => ({ body, applicationProperties: { n: 1 } })));
const [scheduledSeq] = await orders.scheduleMessages({ body: "later" }, new Date(Date.now() + 3_600_000));
await orders.close();
const receiver = client.createReceiver("orders");
const [first, second] = await receiver.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
await receiver.deadLetterMessage(first, { deadLetterReason: "Bad" });
await receiver.deferMessage(second);
await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 }); // left locked
await receiver.close();
const work = client.createSender("work");
await work.sendMessages({ body: "job", sessionId: "s" });
await work.close();
const session = await client.acceptSession("work", "s");
await session.setSessionState({ step: 3 });
await session.close();
const events = client.createSender("events");
await events.sendMessages({ body: "shipment", applicationProperties: { MessageType: "ShipmentCreated" } });
await events.close();
await new Promise((r) => setTimeout(r, 1_500)); // the state is saved within a second
await client.close();
await stop(child);

child = await start();
({ admin, client } = clients());
try {
  const q = await admin.getQueue("orders");
  check("queue settings", q.lockDuration === "PT30S" && q.maxDeliveryCount === 4 && q.userMetadata === "kept");
  const rt = await admin.getQueueRuntimeProperties("orders");
  check(
    "message counts",
    rt.activeMessageCount === 3 && rt.deadLetterMessageCount === 1 && rt.scheduledMessageCount === 1,
    `active=${rt.activeMessageCount} dead=${rt.deadLetterMessageCount} scheduled=${rt.scheduledMessageCount}`,
  );
  const r = client.createReceiver("orders");
  const peeked = await r.peekMessages(10, fromStart);
  const states = peeked.map((m) => `${m.body}:${m.state}`).join(",");
  check("messages and their states", states === "b:deferred,c:active,d:active,later:scheduled", states);
  check("scheduled sequence number", peeked.at(-1)?.sequenceNumber.equals(scheduledSeq) === true);
  const got = await r.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
  check("the lock did not survive", got.map((m) => m.body).join(",") === "c,d", got.map((m) => `${m.body}/${m.deliveryCount}`).join(","));
  for (const m of got) await r.completeMessage(m);
  const [deferred] = await r.receiveDeferredMessages(second.sequenceNumber);
  check("deferred message", deferred?.body === "b");
  await r.completeMessage(deferred);
  await r.close();
  const dlq = client.createReceiver("orders", { subQueueType: "deadLetter" });
  const [dead] = await dlq.peekMessages(1, fromStart);
  await dlq.close();
  check("dead letter", dead?.body === "a" && dead.deadLetterReason === "Bad");
  const sender = client.createSender("orders");
  await sender.sendMessages({ body: "e" });
  await sender.close();
  const r2 = client.createReceiver("orders");
  const [e] = await r2.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await r2.completeMessage(e);
  await r2.close();
  check("sequence numbers go on", e?.sequenceNumber.toNumber() === scheduledSeq.toNumber() + 1, `e=${e?.sequenceNumber}`);
  const s = await client.acceptSession("work", "s");
  const state = await s.getSessionState();
  const [job] = await s.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await s.close();
  check("session state and message", state?.step === 3 && job?.body === "job", JSON.stringify(state));
  const rule = await admin.getRule("events", "shipments", "shipments");
  check("rule and action", rule.filter.sqlExpression === "MessageType LIKE '%Shipment%'" && rule.action.sqlExpression === "SET seen = 1");
  const sub = client.createReceiver("events", "shipments");
  const [shipment] = await sub.peekMessages(1, fromStart);
  await sub.close();
  check("subscription message", shipment?.body === "shipment" && shipment.applicationProperties.seen === 1);
} catch (err) {
  check("after the restart", false, String(err?.message ?? err));
} finally {
  await client.close();
  await stop(child);
  fs.rmSync(dataDir, { recursive: true, force: true });
}

for (const r of results) console.log(r.line);
const failed = results.filter((r) => !r.ok).length;
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed);
