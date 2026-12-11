// End-to-end test: the official JavaScript SDK (@azure/service-bus, the one Busrider uses)
// against a running emulator. Every step prints PASS or FAIL; the exit code is the number of
// failures. Point it at another emulator with SMOKE_CONNECTION.
import { ServiceBusClient } from "@azure/service-bus";
import Long from "long";
import WebSocket from "ws";

const connection =
  process.env.SMOKE_CONNECTION ??
  "Endpoint=sb://127.0.0.1:5692;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true";

const client = new ServiceBusClient(connection, { retryOptions: { timeoutInMs: 10_000, maxRetries: 0 } });
const stamp = Date.now().toString(36);
const results = [];

async function step(name, fn) {
  const started = Date.now();
  try {
    const detail = await fn();
    if (detail === false) throw new Error("check failed");
    results.push({ ok: true, line: `PASS ${name} (${Date.now() - started} ms)${typeof detail === "string" ? " " + detail : ""}` });
  } catch (e) {
    results.push({ ok: false, line: `FAIL ${name}: ${String(e?.message ?? e).slice(0, 300)}` });
  }
}

const fromStart = { fromSequenceNumber: Long.fromNumber(1) };
const textOf = (m) => (Buffer.isBuffer(m.body) || m.body instanceof Uint8Array ? Buffer.from(m.body).toString("utf8") : m.body);

await step("send one message, then peek it", async () => {
  const q = `smoke-send-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages({ body: "hello", messageId: "m-1", subject: "Greeting", applicationProperties: { kind: "test", n: 42 } });
  await sender.close();
  const receiver = client.createReceiver(q);
  const [m] = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  if (!m) throw new Error("nothing peeked");
  const ok = m.body === "hello" && m.messageId === "m-1" && m.subject === "Greeting" && m.applicationProperties.n === 42 && m.sequenceNumber.toNumber() === 1;
  return ok ? `seq=${m.sequenceNumber} enqueued=${m.enqueuedTimeUtc?.toISOString()}` : false;
});

await step("send a batch of one and a batch of three", async () => {
  const q = `smoke-batch-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages([{ body: Buffer.from('{"k":1}'), contentType: "application/json" }]);
  await sender.sendMessages([{ body: "a" }, { body: "b" }, { body: "c" }]);
  await sender.close();
  const receiver = client.createReceiver(q, { skipParsingBodyAsJson: true });
  const peeked = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  const bodies = peeked.map(textOf);
  const idsSet = peeked.every((m) => typeof m.messageId === "string" && m.messageId.length > 0);
  // Raw bodies: the SDK sends a string as JSON in a data section, so "a" arrives quoted.
  if (bodies.join("|") !== '{"k":1}|"a"|"b"|"c"' || !idsSet) {
    throw new Error(`got ${JSON.stringify(peeked.map((m) => ({ body: textOf(m), id: m.messageId, seq: m.sequenceNumber?.toNumber() })))}`);
  }
  return bodies.join(" | ");
});

await step("receive and complete", async () => {
  const q = `smoke-complete-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages({ body: "work" });
  await sender.close();
  const receiver = client.createReceiver(q);
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  if (!m || m.body !== "work" || !m.lockToken || m.deliveryCount !== 0 && m.deliveryCount !== 1) throw new Error(`unexpected ${JSON.stringify(m && { body: m.body, lockToken: m.lockToken, deliveryCount: m.deliveryCount })}`);
  await receiver.completeMessage(m);
  const left = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  return left.length === 0 ? `lockToken=${m.lockToken}` : false;
});

await step("abandon gives the message back with one more delivery", async () => {
  const q = `smoke-abandon-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages({ body: "retry me" });
  await sender.close();
  const receiver = client.createReceiver(q);
  const [first] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.abandonMessage(first);
  const [second] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.completeMessage(second);
  await receiver.close();
  return second && second.deliveryCount === first.deliveryCount + 1 ? `deliveryCount ${first.deliveryCount} then ${second.deliveryCount}` : false;
});

await step("dead-letter keeps the reason, the dead-letter queue serves it", async () => {
  const q = `smoke-dlq-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages({ body: "poison" });
  await sender.close();
  const receiver = client.createReceiver(q);
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.deadLetterMessage(m, { deadLetterReason: "BadInput", deadLetterErrorDescription: "currency is lower case" });
  await receiver.close();
  const dlq = client.createReceiver(q, { subQueueType: "deadLetter" });
  const [dead] = await dlq.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await dlq.completeMessage(dead);
  await dlq.close();
  return dead && dead.deadLetterReason === "BadInput" && dead.deadLetterErrorDescription === "currency is lower case"
    ? `reason=${dead.deadLetterReason}`
    : false;
});

await step("receive and delete", async () => {
  const q = `smoke-rad-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages([{ body: "x" }, { body: "y" }]);
  await sender.close();
  const receiver = client.createReceiver(q, { receiveMode: "receiveAndDelete" });
  const got = await receiver.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
  const left = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  return got.length === 2 && left.length === 0;
});

await step("an empty queue answers a timed receive (drain)", async () => {
  const receiver = client.createReceiver(`smoke-empty-${stamp}`);
  const started = Date.now();
  const got = await receiver.receiveMessages(5, { maxWaitTimeInMs: 1_000 });
  await receiver.close();
  const elapsed = Date.now() - started;
  return got.length === 0 && elapsed < 5_000 ? `${elapsed} ms` : false;
});

await step("renew a lock", async () => {
  const q = `smoke-renew-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages({ body: "hold" });
  await sender.close();
  const receiver = client.createReceiver(q, { maxAutoLockRenewalDurationInMs: 0 });
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  const before = m.lockedUntilUtc.getTime();
  await new Promise((r) => setTimeout(r, 1_100));
  const after = (await receiver.renewMessageLock(m)).getTime();
  await receiver.completeMessage(m);
  await receiver.close();
  return after > before ? `+${after - before} ms` : false;
});

await step("a 200 KB message crosses several frames both ways", async () => {
  const q = `smoke-large-${stamp}`;
  const big = Buffer.alloc(200 * 1024, 0x61);
  const sender = client.createSender(q);
  await sender.sendMessages({ body: big });
  await sender.close();
  const receiver = client.createReceiver(q, { skipParsingBodyAsJson: true });
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.completeMessage(m);
  await receiver.close();
  return m && Buffer.from(m.body).equals(big);
});

await step("schedule a message: peeked as scheduled, received once due, another cancelled", async () => {
  const q = `smoke-schedule-${stamp}`;
  const sender = client.createSender(q);
  const at = new Date(Date.now() + 1_500);
  const [seq] = await sender.scheduleMessages({ body: "later" }, at);
  const [cancelled] = await sender.scheduleMessages({ body: "never" }, at);
  await sender.cancelScheduledMessages(cancelled);
  await sender.close();
  const receiver = client.createReceiver(q);
  const peeked = await receiver.peekMessages(10, fromStart);
  if (peeked.length !== 1 || peeked[0].state !== "scheduled" || !peeked[0].sequenceNumber.equals(seq)) return false;
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  const late = Date.now() - at.getTime();
  await receiver.completeMessage(m);
  await receiver.close();
  return m?.body === "later" && m.state === "active" && late >= -50 ? `seq=${seq}, received ${late} ms after its time` : false;
});

await step("a message sent with a scheduled enqueue time waits for it", async () => {
  const q = `smoke-schedule-send-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages({ body: "timed", scheduledEnqueueTimeUtc: new Date(Date.now() + 800) });
  await sender.close();
  const receiver = client.createReceiver(q);
  const none = await receiver.receiveMessages(1, { maxWaitTimeInMs: 300 });
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 3_000 });
  await receiver.completeMessage(m);
  await receiver.close();
  return none.length === 0 && m?.body === "timed";
});

await step("defer a message, then receive it by sequence number and settle it", async () => {
  const q = `smoke-defer-${stamp}`;
  const sender = client.createSender(q);
  await sender.sendMessages([{ body: "set aside" }, { body: "next" }]);
  await sender.close();
  const receiver = client.createReceiver(q);
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.deferMessage(m, { reason: "later" });
  const [next] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.completeMessage(next);
  const nothing = await receiver.receiveMessages(1, { maxWaitTimeInMs: 300 });
  const [peeked] = await receiver.peekMessages(1, fromStart);
  const [again] = await receiver.receiveDeferredMessages(m.sequenceNumber);
  await receiver.abandonMessage(again);
  const [third] = await receiver.receiveDeferredMessages(m.sequenceNumber);
  await receiver.completeMessage(third);
  const left = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  const ok =
    next.body === "next" &&
    nothing.length === 0 &&
    peeked.state === "deferred" &&
    peeked.applicationProperties.reason === "later" &&
    again.body === "set aside" &&
    again.state === "deferred" &&
    third.deliveryCount === 2 &&
    left.length === 0;
  return ok ? `seq=${m.sequenceNumber}, deliveries=${third.deliveryCount}` : false;
});

await step("AMQP over WebSockets: send, receive, settle", async () => {
  // The SDK always builds wss:// URLs; the emulator speaks plain ws://.
  class PlainWebSocket extends WebSocket {
    constructor(url, protocols, options) {
      super(String(url).replace(/^wss:/i, "ws:"), protocols, options);
    }
  }
  const ws = new ServiceBusClient(connection, {
    webSocketOptions: { webSocket: PlainWebSocket },
    retryOptions: { timeoutInMs: 10_000, maxRetries: 0 },
  });
  const q = `smoke-ws-${stamp}`;
  const sender = ws.createSender(q);
  const big = "x".repeat(100_000);
  await sender.sendMessages([{ body: "over websockets" }, { body: big }]);
  await sender.close();
  const receiver = ws.createReceiver(q);
  const got = await receiver.receiveMessages(2, { maxWaitTimeInMs: 5_000 });
  for (const m of got) await receiver.completeMessage(m);
  const left = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  await ws.close();
  return got.length === 2 && got[0].body === "over websockets" && got[1].body === big && left.length === 0;
});

await step("close the client", async () => {
  await client.close();
});

for (const r of results) console.log(r.line);
const failed = results.filter((r) => !r.ok).length;
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed);
