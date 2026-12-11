// Fills a running emulator with a small namespace to browse: queues with messages and a dead
// letter, a topic whose subscriptions filter by message type, and a forwarding queue.
import { ServiceBusAdministrationClient, ServiceBusClient } from "@azure/service-bus";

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
const client = new ServiceBusClient(connection);

async function ensureQueue(name, options) {
  if (!(await admin.queueExists(name))) await admin.createQueue(name, options);
}

await ensureQueue("orders", { lockDuration: "PT30S", maxDeliveryCount: 5 });
await ensureQueue("orders-archive");
await ensureQueue("orders-forward", { forwardTo: "orders-archive" });

if (!(await admin.topicExists("sites-topic"))) {
  await admin.createTopic("sites-topic", { defaultMessageTimeToLive: "P14D" });
  await admin.createSubscription("sites-topic", "all_but_health", {
    defaultRuleOptions: { name: "NotHealthCheck", filter: { sqlExpression: "MessageType NOT LIKE 'Contoso.Messages.%HealthCheck'" } },
  });
  await admin.createSubscription("sites-topic", "sites", {
    defaultRuleOptions: {
      name: "Sites",
      filter: { sqlExpression: "MessageType IN ('Contoso.Messages.SiteDeletedV2', 'Contoso.Messages.SiteCreated')" },
    },
  });
  await admin.createSubscription("sites-topic", "healthchecks", {
    defaultRuleOptions: { name: "HealthCheck", filter: { subject: "health" } },
  });
}

const orders = client.createSender("orders");
await orders.sendMessages(
  Array.from({ length: 12 }, (_, i) => ({
    body: { orderId: 1000 + i, amount: 19.9 + i, currency: "EUR" },
    contentType: "application/json",
    subject: "OrderPlaced",
    messageId: `order-${1000 + i}`,
    applicationProperties: { tenant: i % 2 ? "acme" : "globex", attempt: 1 },
  })),
);
await orders.close();

const receiver = client.createReceiver("orders");
const [bad] = await receiver.receiveMessages(1, { maxWaitTimeInMs: 5_000 });
if (bad) await receiver.deadLetterMessage(bad, { deadLetterReason: "InvalidCurrency", deadLetterErrorDescription: "EUR is not accepted here" });
await receiver.close();

const forward = client.createSender("orders-forward");
await forward.sendMessages({ body: "forwarded to the archive", subject: "Archive" });
await forward.close();

const edi = client.createSender("sites-topic");
const types = ["Contoso.Messages.SiteDeletedV2", "Contoso.Messages.SiteCreated", "Contoso.Messages.MigrationCancelled", "Contoso.Messages.SupportHealthCheck"];
await edi.sendMessages(
  types.flatMap((type, i) =>
    Array.from({ length: 3 }, (_, j) => ({
      body: `<Message><Type>${type}</Type><Id>${i * 10 + j}</Id></Message>`,
      contentType: "application/xml",
      subject: type.endsWith("HealthCheck") ? "health" : "business",
      applicationProperties: { MessageType: type },
    })),
  ),
);
await edi.close();

for await (const s of admin.listSubscriptionsRuntimeProperties("sites-topic")) {
  console.log(`sites-topic/${s.subscriptionName}: ${s.activeMessageCount} active`);
}
for await (const q of admin.listQueuesRuntimeProperties()) {
  console.log(`${q.name}: ${q.activeMessageCount} active, ${q.deadLetterMessageCount} dead-lettered`);
}
await client.close();
