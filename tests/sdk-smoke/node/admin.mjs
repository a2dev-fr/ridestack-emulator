// End-to-end test of the management API with the JavaScript SDK's
// ServiceBusAdministrationClient (the one Busrider uses), plus topics and subscriptions over
// AMQP. The client always builds https:// URLs; like Busrider, a pipeline policy turns them
// into plain http:// for the emulator. Exit code = number of failures.
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";
import Long from "long";

const connection =
  process.env.SMOKE_CONNECTION ??
  "Endpoint=sb://127.0.0.1:5692;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true";

const admin = new ServiceBusAdministrationClient(connection);
admin.pipeline.addPolicy({
  name: "emulatorPlainHttp",
  sendRequest: (request, next) => {
    request.url = request.url.replace(/^https:/i, "http:");
    request.allowInsecureConnection = true;
    return next(request);
  },
});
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
    results.push({ ok: false, line: `FAIL ${name}: ${String(e?.code ?? "")} ${String(e?.message ?? e).slice(0, 300)}` });
  }
}

function check(condition, what) {
  if (!condition) throw new Error(what);
}

async function rejects(promise, code) {
  try {
    await promise;
  } catch (e) {
    check(e.code === code, `expected ${code}, got ${e.code}: ${e.message}`);
    return;
  }
  throw new Error(`expected ${code}, got success`);
}

async function all(iterator) {
  const out = [];
  for await (const item of iterator) out.push(item);
  return out;
}

const fromStart = { fromSequenceNumber: Long.fromNumber(1) };
const q = `adm-q-${stamp}`;
const t = `adm-t-${stamp}`;

await step("namespace properties", async () => {
  const ns = await admin.getNamespaceProperties();
  check(ns.messagingSku === "Standard", `sku ${ns.messagingSku}`);
  return ns.name;
});

await step("create a queue with settings, read it back", async () => {
  const created = await admin.createQueue(q, { lockDuration: "PT30S", maxDeliveryCount: 5, userMetadata: "smoke" });
  check(created.name === q, `name ${created.name}`);
  const got = await admin.getQueue(q);
  check(got.lockDuration === "PT30S" && got.maxDeliveryCount === 5 && got.userMetadata === "smoke", JSON.stringify(got));
  check(got.defaultMessageTimeToLive === "P10675199DT2H48M5.4775807S", got.defaultMessageTimeToLive);
  check((await admin.queueExists(q)) && !(await admin.queueExists(`${q}-none`)), "queueExists");
  return `status=${got.status} ttl=${got.defaultMessageTimeToLive}`;
});

await step("creating it twice is a conflict, a missing one is not found", async () => {
  await rejects(admin.createQueue(q), "MessageEntityAlreadyExistsError");
  await rejects(admin.getQueue(`${q}-none`), "MessageEntityNotFoundError");
  await rejects(admin.deleteQueue(`${q}-none`), "MessageEntityNotFoundError");
});

await step("runtime properties count messages, dead letters included", async () => {
  const sender = client.createSender(q);
  await sender.sendMessages([{ body: "a" }, { body: "b" }, { body: "c" }]);
  await sender.close();
  const receiver = client.createReceiver(q);
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.deadLetterMessage(m, { deadLetterReason: "Smoke" });
  await receiver.close();
  const rt = await admin.getQueueRuntimeProperties(q);
  check(rt.activeMessageCount === 2 && rt.deadLetterMessageCount === 1 && rt.totalMessageCount === 3, JSON.stringify(rt));
  check(rt.sizeInBytes > 0 && rt.createdAt instanceof Date && !isNaN(rt.accessedAt), "size and dates");
  const listed = (await all(admin.listQueuesRuntimeProperties())).find((r) => r.name === q);
  check(listed?.activeMessageCount === 2, "listQueuesRuntimeProperties");
  return `active=${rt.activeMessageCount} dead=${rt.deadLetterMessageCount} size=${rt.sizeInBytes}`;
});

await step("update a queue: send-disabled refuses messages", async () => {
  const got = await admin.getQueue(q);
  got.status = "SendDisabled";
  got.maxDeliveryCount = 7;
  const updated = await admin.updateQueue(got);
  check(updated.status === "SendDisabled" && updated.maxDeliveryCount === 7 && updated.lockDuration === "PT30S", JSON.stringify(updated));
  const sender = client.createSender(q);
  try {
    await rejects(sender.sendMessages({ body: "refused" }), "MessagingEntityDisabled");
  } finally {
    await sender.close();
  }
  got.status = "Active";
  await admin.updateQueue(got);
});

await step("sessions: one receiver per session, messages in order, state kept", async () => {
  const sq = `${q}-sessions`;
  await admin.createQueue(sq, { requiresSession: true });
  check((await admin.getQueue(sq)).requiresSession === true, "requiresSession not stored");
  const sender = client.createSender(sq);
  let refused = false;
  try {
    await sender.sendMessages({ body: "no session" });
  } catch {
    refused = true;
  }
  check(refused, "a message without a session id was accepted");
  await sender.sendMessages([
    { body: "a1", sessionId: "a" },
    { body: "b1", sessionId: "b" },
    { body: "a2", sessionId: "a" },
  ]);
  await sender.close();
  const a = await client.acceptSession(sq, "a");
  const next = await client.acceptNextSession(sq);
  check(next.sessionId === "b", `next session ${next.sessionId}`);
  await rejects(client.acceptSession(sq, "a"), "SessionCannotBeLocked");
  const got = await a.receiveMessages(5, { maxWaitTimeInMs: 1_000 });
  check(got.map((m) => m.body).join(",") === "a1,a2", `got ${got.map((m) => m.body).join(",")}`);
  for (const m of got) await a.completeMessage(m);
  check((await a.peekMessages(10, fromStart)).length === 0, "a session peek shows other sessions");
  await a.setSessionState({ step: 2 });
  const until = await a.renewSessionLock();
  check(until.getTime() > Date.now() && a.sessionLockedUntilUtc instanceof Date, "renewal");
  await a.close();
  const again = await client.acceptSession(sq, "a");
  const state = await again.getSessionState();
  check(state?.step === 2, `state ${JSON.stringify(state)}`);
  await again.close();
  const [b1] = await next.receiveMessages(1, { maxWaitTimeInMs: 1_000 });
  await next.completeMessage(b1);
  await next.close();
  const plain = client.createReceiver(sq);
  let plainRefused = false;
  try {
    await plain.receiveMessages(1, { maxWaitTimeInMs: 1_000 });
  } catch {
    plainRefused = true;
  }
  await plain.close();
  check(plainRefused, "a plain receiver read a session queue");
  return `a=${got.length} b=${b1?.body} state=${JSON.stringify(state)}`;
});

await step("sessions: a receiver waits for the next session, or times out", async () => {
  const sq = `${q}-sessions`;
  const waiting = client.acceptNextSession(sq);
  await new Promise((r) => setTimeout(r, 300));
  const sender = client.createSender(sq);
  await sender.sendMessages({ body: "c1", sessionId: "c" });
  await sender.close();
  const c = await waiting;
  check(c.sessionId === "c", `got ${c.sessionId}`);
  const [m] = await c.receiveMessages(1, { maxWaitTimeInMs: 1_000 });
  await c.completeMessage(m);
  await c.close();
  const quick = new ServiceBusClient(connection, { retryOptions: { timeoutInMs: 1_500, maxRetries: 0 } });
  const started = Date.now();
  let timedOut = false;
  try {
    await quick.acceptNextSession(sq);
  } catch {
    timedOut = true;
  }
  await quick.close();
  check(timedOut && Date.now() - started < 5_000, "no timeout");
  await admin.deleteQueue(sq);
  return `timed out after ${Date.now() - started} ms`;
});

await step("listing pages through every queue", async () => {
  const names = [];
  for (let i = 0; i < 5; i++) {
    names.push(`adm-page-${stamp}-${i}`);
    await admin.createQueue(names.at(-1));
  }
  let pages = 0;
  const seen = [];
  for await (const page of admin.listQueues().byPage({ maxPageSize: 2 })) {
    pages++;
    seen.push(...page.map((x) => x.name));
  }
  check(names.every((n) => seen.includes(n)), "a queue is missing from the listing");
  for (const n of names) await admin.deleteQueue(n);
  return `${seen.length} queues in ${pages} pages`;
});

await step("forwarding moves messages to the target", async () => {
  const target = `${q}-target`;
  await admin.createQueue(target);
  const source = await admin.createQueue(`${q}-source`, { forwardTo: target });
  check(source.forwardTo?.endsWith(`/${target}`), `forwardTo ${source.forwardTo}`);
  const sender = client.createSender(`${q}-source`);
  await sender.sendMessages({ body: "forwarded" });
  await sender.close();
  const receiver = client.createReceiver(target);
  const [m] = await receiver.peekMessages(1, fromStart);
  await receiver.close();
  check(m?.body === "forwarded", "not in the target");
  await rejects(admin.createQueue(`${q}-dangling`, { forwardTo: "no-such-entity" }), "ServiceError");
  // Busrider's edit: read, change, drop forwardTo, write back. A PUT replaces the whole
  // description, so the forwarding goes away and the other settings stay.
  const edited = await admin.getQueue(`${q}-source`);
  Object.assign(edited, { maxDeliveryCount: 4 }, { forwardTo: undefined });
  const saved = await admin.updateQueue(edited);
  check(saved.forwardTo === undefined && saved.maxDeliveryCount === 4, JSON.stringify(saved));
  await admin.deleteQueue(`${q}-source`);
  await admin.deleteQueue(target);
});

await step("dead letters go to the ForwardDeadLetteredMessagesTo entity", async () => {
  const target = `${q}-dlq-target`;
  const source = `${q}-dlq-source`;
  await admin.createQueue(target);
  const created = await admin.createQueue(source, { forwardDeadLetteredMessagesTo: target });
  check(created.forwardDeadLetteredMessagesTo?.endsWith(`/${target}`), `forwardDeadLetteredMessagesTo ${created.forwardDeadLetteredMessagesTo}`);
  const sender = client.createSender(source);
  await sender.sendMessages({ body: "rejected" });
  await sender.close();
  const receiver = client.createReceiver(source);
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.deadLetterMessage(m, { deadLetterReason: "Invalid", deadLetterErrorDescription: "no currency" });
  await receiver.close();
  const onTarget = client.createReceiver(target);
  const [forwarded] = await onTarget.receiveMessages(1, { maxWaitTimeInMs: 3_000 });
  await onTarget.completeMessage(forwarded);
  await onTarget.close();
  const rt = await admin.getQueueRuntimeProperties(source);
  await admin.deleteQueue(source);
  await admin.deleteQueue(target);
  check(forwarded?.body === "rejected", `got ${forwarded?.body}`);
  check(forwarded.deadLetterSource === source && forwarded.deadLetterReason === "Invalid", `source=${forwarded.deadLetterSource} reason=${forwarded.deadLetterReason}`);
  check(rt.deadLetterMessageCount === 0, `still ${rt.deadLetterMessageCount} dead-lettered`);
  return `DeadLetterSource=${forwarded.deadLetterSource}`;
});

await step("duplicate detection drops a message id sent again", async () => {
  const dq = `${q}-dedup`;
  await admin.createQueue(dq, { requiresDuplicateDetection: true, duplicateDetectionHistoryTimeWindow: "PT1M" });
  const sender = client.createSender(dq);
  await sender.sendMessages({ body: "first", messageId: "order-1" });
  await sender.sendMessages({ body: "again", messageId: "order-1" });
  await sender.sendMessages([{ body: "other", messageId: "order-2" }, { body: "batch twin", messageId: "order-2" }]);
  await sender.close();
  const receiver = client.createReceiver(dq);
  const peeked = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  await admin.deleteQueue(dq);
  const bodies = peeked.map((m) => m.body).join(",");
  check(bodies === "first,other", bodies);
  return bodies;
});

await step("auto-delete on idle removes a queue nobody uses", async () => {
  const idle = `${q}-idle`;
  const used = `${q}-used`;
  await admin.createQueue(idle, { autoDeleteOnIdle: "PT2S" });
  await admin.createQueue(used, { autoDeleteOnIdle: "PT2S" });
  const sender = client.createSender(used);
  for (let i = 0; i < 6; i++) {
    await sender.sendMessages({ body: `keep-alive ${i}` });
    await new Promise((r) => setTimeout(r, 500));
  }
  await sender.close();
  const idleGone = !(await admin.queueExists(idle));
  const usedKept = await admin.queueExists(used);
  check(idleGone && usedKept, `idle gone=${idleGone}, used kept=${usedKept}`);
  await admin.deleteQueue(used);
});

await step("size limits: a message too large, an entity full", async () => {
  const full = `${q}-full`;
  await admin.createQueue(full, { maxSizeInMegabytes: 1 });
  const sender = client.createSender(full);
  let tooLarge = "";
  try {
    await sender.sendMessages({ body: Buffer.alloc(300 * 1024, 1) });
  } catch (e) {
    tooLarge = e.code;
  }
  let quota = "";
  let sent = 0;
  for (let i = 0; i < 10 && !quota; i++) {
    try {
      await sender.sendMessages({ body: Buffer.alloc(200 * 1024, 2) });
      sent++;
    } catch (e) {
      quota = e.code;
    }
  }
  await sender.close();
  const rt = await admin.getQueueRuntimeProperties(full);
  await admin.deleteQueue(full);
  check(tooLarge === "MessageSizeExceeded", `too large: ${tooLarge}`);
  check(quota === "QuotaExceeded" && sent === 5 && rt.sizeInBytes <= 1024 * 1024, `quota: ${quota} after ${sent}, ${rt.sizeInBytes} bytes`);
  return `${sent} messages of 200 KB, then ${quota}`;
});

await step("partitioned entities: duplicates are per partition key", async () => {
  const pq = `${q}-partitioned`;
  await admin.createQueue(pq, { enablePartitioning: true, requiresDuplicateDetection: true });
  check((await admin.getQueue(pq)).enablePartitioning === true, "enablePartitioning not stored");
  const sender = client.createSender(pq);
  await sender.sendMessages({ body: "a1", messageId: "m-1", partitionKey: "a" });
  await sender.sendMessages({ body: "b1", messageId: "m-1", partitionKey: "b" });
  await sender.sendMessages({ body: "a1 again", messageId: "m-1", partitionKey: "a" });
  await sender.close();
  const receiver = client.createReceiver(pq);
  const peeked = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  await admin.deleteQueue(pq);
  const bodies = peeked.map((m) => `${m.body}@${m.partitionKey}`).join(",");
  check(bodies === "a1@a,b1@b", bodies);
  return bodies;
});

await step("create a topic and subscriptions with rules", async () => {
  const topic = await admin.createTopic(t, { defaultMessageTimeToLive: "P14D" });
  check(topic.name === t && topic.defaultMessageTimeToLive === "P14D", JSON.stringify(topic));
  await admin.createSubscription(t, "all");
  await admin.createSubscription(t, "shipments", {
    lockDuration: "PT45S",
    defaultRuleOptions: { name: "shipments-only", filter: { sqlExpression: "MessageType LIKE '%Shipment%'" } },
  });
  const sub = await admin.getSubscription(t, "shipments");
  check(sub.subscriptionName === "shipments" && sub.topicName === t && sub.lockDuration === "PT45S", JSON.stringify(sub));
  const subs = await all(admin.listSubscriptions(t));
  check(subs.map((s) => s.subscriptionName).join(",") === "all,shipments", subs.map((s) => s.subscriptionName).join(","));
  const rules = await all(admin.listRules(t, "all"));
  check(rules.length === 1 && rules[0].name === "$Default" && rules[0].filter.sqlExpression === "1=1", JSON.stringify(rules));
  check((await admin.getTopicRuntimeProperties(t)).subscriptionCount === 2, "subscriptionCount");
  return `topics=${(await all(admin.listTopics())).length}`;
});

await step("a topic fans out by rule; subscriptions receive", async () => {
  const sender = client.createSender(t);
  await sender.sendMessages([
    { body: "s1", applicationProperties: { MessageType: "Contoso.Messages.ShipmentDispatchedV2" } },
    { body: "h1", applicationProperties: { MessageType: "Contoso.Messages.Heartbeat" } },
  ]);
  await sender.close();
  const counts = Object.fromEntries(
    (await all(admin.listSubscriptionsRuntimeProperties(t))).map((s) => [s.subscriptionName, s.activeMessageCount]),
  );
  check(counts.all === 2 && counts.shipments === 1, JSON.stringify(counts));
  const receiver = client.createReceiver(t, "shipments");
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  check(m?.body === "s1", `got ${m?.body}`);
  await receiver.completeMessage(m);
  const peeked = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  check(peeked.length === 0, "completed message still there");
  const dlq = client.createReceiver(t, "all", { subQueueType: "deadLetter" });
  const none = await dlq.peekMessages(10, fromStart);
  await dlq.close();
  check(none.length === 0, "unexpected dead letter");
  return JSON.stringify(counts);
});

await step("rules: create, get, update, delete", async () => {
  await admin.createRule(t, "all", "orders", { subject: "order", applicationProperties: { region: "eu", n: 5 } });
  const rule = await admin.getRule(t, "all", "orders");
  check(rule.filter.subject === "order" && rule.filter.applicationProperties.region === "eu" && rule.filter.applicationProperties.n === 5, JSON.stringify(rule));
  rule.filter = { sqlExpression: "n > 3" };
  rule.action = { sqlExpression: "SET checked = 1" };
  const updated = await admin.updateRule(t, "all", rule);
  check(updated.filter.sqlExpression === "n > 3" && updated.action.sqlExpression === "SET checked = 1", JSON.stringify(updated));
  await rejects(admin.createRule(t, "all", "broken", { sqlExpression: "a = " }), "ServiceError");
  await admin.deleteRule(t, "all", "orders");
  check(!(await admin.ruleExists(t, "all", "orders")), "rule still there");
});

await step("scheduled messages: counted, then fanned out by the topic when due", async () => {
  const sender = client.createSender(t);
  await sender.scheduleMessages(
    { body: "s-later", applicationProperties: { MessageType: "Contoso.Messages.ShipmentCreated" } },
    new Date(Date.now() + 1_000),
  );
  await sender.close();
  const before = await admin.getTopicRuntimeProperties(t);
  const subsBefore = (await admin.getSubscriptionRuntimeProperties(t, "shipments")).activeMessageCount;
  check(before.scheduledMessageCount === 1, `topic scheduled ${before.scheduledMessageCount}`);
  const receiver = client.createReceiver(t, "shipments");
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 4_000 });
  check(m?.body === "s-later", `got ${m?.body}`);
  await receiver.completeMessage(m);
  await receiver.close();
  check((await admin.getTopicRuntimeProperties(t)).scheduledMessageCount === 0, "still scheduled");
  return `shipments had ${subsBefore} active before`;
});

await step("rule actions change the copy they select", async () => {
  await admin.createSubscription(t, "tagged", {
    defaultRuleOptions: {
      name: "tag",
      filter: { sqlExpression: "MessageType = 'Order'" },
      action: { sqlExpression: "SET priority = 'high'; SET sys.Label = 'tagged'; REMOVE internal" },
    },
  });
  const sender = client.createSender(t);
  await sender.sendMessages({ body: "o1", applicationProperties: { MessageType: "Order", internal: "drop me" } });
  await sender.close();
  const receiver = client.createReceiver(t, "tagged", { receiveMode: "receiveAndDelete" });
  const [m] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
  await receiver.close();
  const p = m?.applicationProperties ?? {};
  check(p.priority === "high" && p.RuleName === "tag" && !("internal" in p) && m.subject === "tagged", JSON.stringify({ p, subject: m?.subject, body: m?.body }));
  await admin.deleteSubscription(t, "tagged");
  return `priority=${p.priority} RuleName=${p.RuleName}`;
});

await step("SQL parameters in a filter and an action", async () => {
  await admin.createSubscription(t, "params", {
    defaultRuleOptions: {
      name: "over-min",
      filter: { sqlExpression: "n > @min AND kind = @kind", sqlParameters: { "@min": 3, "@kind": "order" } },
      action: { sqlExpression: "SET floor = @min", sqlParameters: { "@min": 3 } },
    },
  });
  const rule = await admin.getRule(t, "params", "over-min");
  const sender = client.createSender(t);
  await sender.sendMessages([
    { body: "low", applicationProperties: { n: 1, kind: "order" } },
    { body: "high", applicationProperties: { n: 5, kind: "order" } },
  ]);
  await sender.close();
  const receiver = client.createReceiver(t, "params", { receiveMode: "receiveAndDelete" });
  const got = await receiver.receiveMessages(5, { maxWaitTimeInMs: 1_000 });
  await receiver.close();
  await admin.deleteSubscription(t, "params");
  check(rule.filter.sqlParameters?.["@min"] === 3 && rule.filter.sqlParameters?.["@kind"] === "order", JSON.stringify(rule.filter));
  check(rule.action.sqlParameters?.["@min"] === 3, JSON.stringify(rule.action));
  check(got.length === 1 && got[0].body === "high" && got[0].applicationProperties.floor === 3, got.map((m) => m.body).join(","));
  return `floor=${got[0].applicationProperties.floor}`;
});

await step("rule manager over AMQP: create, list, delete", async () => {
  const rm = client.createRuleManager(t, "all");
  await rm.createRule("am-sql", { sqlExpression: "n > 1" }, { sqlExpression: "SET big = 1" });
  await rm.createRule("am-corr", { subject: "order", applicationProperties: { region: "eu" } });
  let conflict = "";
  try {
    await rm.createRule("am-sql", { sqlExpression: "1=1" });
  } catch (e) {
    conflict = e.code;
  }
  const rules = await all(rm.listRules());
  const sqlRule = rules.find((r) => r.name === "am-sql");
  const corr = rules.find((r) => r.name === "am-corr");
  await rm.deleteRule("am-sql");
  await rm.deleteRule("am-corr");
  const after = (await all(rm.listRules())).map((r) => r.name);
  check(sqlRule?.filter.sqlExpression === "n > 1" && sqlRule.action.sqlExpression === "SET big = 1", JSON.stringify(sqlRule));
  check(corr?.filter.subject === "order" && corr.filter.applicationProperties?.region === "eu", JSON.stringify(corr));
  check(conflict === "MessagingEntityAlreadyExists", `conflict ${conflict}`);
  check(!after.includes("am-sql") && (await admin.ruleExists(t, "all", "$Default")), after.join(","));
  return rules.map((r) => r.name).join(",");
});

await step("update a subscription and a topic", async () => {
  const sub = await admin.getSubscription(t, "all");
  sub.maxDeliveryCount = 3;
  sub.deadLetteringOnMessageExpiration = true;
  const updated = await admin.updateSubscription(sub);
  check(updated.maxDeliveryCount === 3 && updated.deadLetteringOnMessageExpiration, JSON.stringify(updated));
  const topic = await admin.getTopic(t);
  topic.maxSizeInMegabytes = 2048;
  check((await admin.updateTopic(topic)).maxSizeInMegabytes === 2048, "topic size");
});

await step("a cached sender survives its queue being deleted and recreated", async () => {
  const name = `${q}-recreated`;
  await admin.createQueue(name);
  const sender = client.createSender(name);
  await sender.sendMessages({ body: "first" });
  await admin.deleteQueue(name);
  await admin.createQueue(name);
  await new Promise((r) => setTimeout(r, 300));
  let detail = "sent on the old link";
  try {
    await sender.sendMessages({ body: "second" });
  } catch {
    detail = "first send after the delete failed, retried";
    await sender.sendMessages({ body: "second" });
  }
  await sender.close();
  const receiver = client.createReceiver(name);
  const peeked = await receiver.peekMessages(10, fromStart);
  await receiver.close();
  check(peeked.map((m) => m.body).join(",") === "second", `got ${peeked.map((m) => m.body).join(",")}`);
  await admin.deleteQueue(name);
  return detail;
});

await step("delete subscription, topic and queue", async () => {
  await admin.deleteSubscription(t, "shipments");
  check(!(await admin.subscriptionExists(t, "shipments")), "subscription still there");
  await admin.deleteTopic(t);
  check(!(await admin.topicExists(t)), "topic still there");
  await admin.deleteQueue(q);
  await rejects(admin.getQueue(q), "MessageEntityNotFoundError");
});

await client.close();
for (const r of results) console.log(r.line);
const failed = results.filter((r) => !r.ok).length;
console.log(`${results.length - failed}/${results.length} passed`);
process.exit(failed);
