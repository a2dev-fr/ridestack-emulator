// End-to-end test: the official .NET SDK (Azure.Messaging.ServiceBus) against a running
// emulator, the same steps as the Node.js smoke. Exit code = number of failures.
using System.Diagnostics;
using System.Reflection;
using Azure.Messaging.ServiceBus;
using Azure.Messaging.ServiceBus.Administration;

var connection = Environment.GetEnvironmentVariable("SMOKE_CONNECTION")
    ?? "Endpoint=sb://127.0.0.1:5692;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true";
await using var client = new ServiceBusClient(connection, new ServiceBusClientOptions
{
    RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
});
var stamp = DateTime.UtcNow.Ticks.ToString("x");
var results = new List<(bool Ok, string Line)>();

async Task Step(string name, Func<Task<string?>> run)
{
    var watch = Stopwatch.StartNew();
    try
    {
        var detail = await run();
        results.Add((true, $"PASS {name} ({watch.ElapsedMilliseconds} ms){(detail is null ? "" : " " + detail)}"));
    }
    catch (Exception e)
    {
        results.Add((false, $"FAIL {name}: {e.GetType().Name}: {e.Message.Split('\n')[0]}"));
    }
}

void Check(bool condition, string what)
{
    if (!condition) throw new InvalidOperationException(what);
}

await Step("send one message, then peek it", async () =>
{
    var q = $"dn-send-{stamp}";
    await using var sender = client.CreateSender(q);
    var sent = new ServiceBusMessage("hello") { MessageId = "m-1", Subject = "Greeting" };
    sent.ApplicationProperties["n"] = 42;
    await sender.SendMessageAsync(sent);
    await using var receiver = client.CreateReceiver(q);
    var m = await receiver.PeekMessageAsync(fromSequenceNumber: 1);
    Check(m is not null, "nothing peeked");
    Check(m!.Body.ToString() == "hello" && m.MessageId == "m-1" && m.Subject == "Greeting" && (int)m.ApplicationProperties["n"] == 42, "content differs");
    return $"seq={m.SequenceNumber} enqueued={m.EnqueuedTime:O}";
});

await Step("send a batch of three", async () =>
{
    var q = $"dn-batch-{stamp}";
    await using var sender = client.CreateSender(q);
    using var batch = await sender.CreateMessageBatchAsync();
    foreach (var body in new[] { "a", "b", "c" }) Check(batch.TryAddMessage(new ServiceBusMessage(body)), "batch full");
    await sender.SendMessagesAsync(batch);
    await using var receiver = client.CreateReceiver(q);
    var peeked = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    var bodies = string.Join("|", peeked.Select(p => p.Body.ToString()));
    Check(bodies == "a|b|c", $"got {bodies}");
    return bodies;
});

await Step("receive and complete", async () =>
{
    var q = $"dn-complete-{stamp}";
    await using var sender = client.CreateSender(q);
    await sender.SendMessageAsync(new ServiceBusMessage("work"));
    await using var receiver = client.CreateReceiver(q);
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    Check(m is not null && m.Body.ToString() == "work", "nothing received");
    await receiver.CompleteMessageAsync(m!);
    var left = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(left.Count == 0, "message still there");
    return $"lockToken={m!.LockToken} deliveryCount={m.DeliveryCount}";
});

await Step("abandon gives the message back with one more delivery", async () =>
{
    var q = $"dn-abandon-{stamp}";
    await using var sender = client.CreateSender(q);
    await sender.SendMessageAsync(new ServiceBusMessage("retry"));
    await using var receiver = client.CreateReceiver(q);
    var first = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    await receiver.AbandonMessageAsync(first!);
    var second = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    await receiver.CompleteMessageAsync(second!);
    Check(second!.DeliveryCount == first!.DeliveryCount + 1, $"{first.DeliveryCount} then {second.DeliveryCount}");
    return $"deliveryCount {first.DeliveryCount} then {second.DeliveryCount}";
});

await Step("dead-letter keeps the reason, the dead-letter queue serves it", async () =>
{
    var q = $"dn-dlq-{stamp}";
    await using var sender = client.CreateSender(q);
    await sender.SendMessageAsync(new ServiceBusMessage("poison"));
    await using var receiver = client.CreateReceiver(q);
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    await receiver.DeadLetterMessageAsync(m!, "BadInput", "currency is lower case");
    await using var dlq = client.CreateReceiver(q, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
    var dead = await dlq.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    Check(dead is not null && dead.DeadLetterReason == "BadInput" && dead.DeadLetterErrorDescription == "currency is lower case", "reason lost");
    await dlq.CompleteMessageAsync(dead!);
    return $"reason={dead!.DeadLetterReason}";
});

await Step("receive and delete", async () =>
{
    var q = $"dn-rad-{stamp}";
    await using var sender = client.CreateSender(q);
    await sender.SendMessagesAsync(new[] { new ServiceBusMessage("x"), new ServiceBusMessage("y") });
    await using var receiver = client.CreateReceiver(q, new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
    var got = await receiver.ReceiveMessagesAsync(2, TimeSpan.FromSeconds(5));
    var left = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(got.Count == 2 && left.Count == 0, $"got {got.Count}, left {left.Count}");
    return null;
});

await Step("an empty queue answers a timed receive", async () =>
{
    await using var receiver = client.CreateReceiver($"dn-empty-{stamp}");
    var watch = Stopwatch.StartNew();
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(1));
    Check(m is null && watch.ElapsedMilliseconds < 5_000, "no timely answer");
    return $"{watch.ElapsedMilliseconds} ms";
});

await Step("renew a lock", async () =>
{
    var q = $"dn-renew-{stamp}";
    await using var sender = client.CreateSender(q);
    await sender.SendMessageAsync(new ServiceBusMessage("hold"));
    await using var receiver = client.CreateReceiver(q);
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    var before = m!.LockedUntil;
    await Task.Delay(1_100);
    await receiver.RenewMessageLockAsync(m);
    Check(m.LockedUntil > before, "lock not extended");
    await receiver.CompleteMessageAsync(m);
    return $"+{(m.LockedUntil - before).TotalMilliseconds:F0} ms";
});

await Step("a 200 KB message crosses several frames both ways", async () =>
{
    var q = $"dn-large-{stamp}";
    var big = new byte[200 * 1024];
    Array.Fill(big, (byte)'a');
    await using var sender = client.CreateSender(q);
    await sender.SendMessageAsync(new ServiceBusMessage(big));
    await using var receiver = client.CreateReceiver(q);
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    Check(m is not null && m.Body.ToArray().SequenceEqual(big), "body differs");
    await receiver.CompleteMessageAsync(m!);
    return null;
});

await Step("schedule a message: peeked as scheduled, received once due, another cancelled", async () =>
{
    var q = $"dn-schedule-{stamp}";
    await using var sender = client.CreateSender(q);
    var at = DateTimeOffset.UtcNow.AddMilliseconds(1_500);
    var seq = await sender.ScheduleMessageAsync(new ServiceBusMessage("later"), at);
    var cancelled = await sender.ScheduleMessageAsync(new ServiceBusMessage("never"), at);
    await sender.CancelScheduledMessageAsync(cancelled);
    await using var receiver = client.CreateReceiver(q);
    var peeked = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(peeked.Count == 1 && peeked[0].State == ServiceBusMessageState.Scheduled && peeked[0].SequenceNumber == seq, $"peeked {peeked.Count}");
    Check(peeked[0].ScheduledEnqueueTime > DateTimeOffset.UtcNow, "scheduled time lost");
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    var late = (DateTimeOffset.UtcNow - at).TotalMilliseconds;
    Check(m?.Body.ToString() == "later" && m.State == ServiceBusMessageState.Active && late >= -50, $"got {m?.Body}");
    await receiver.CompleteMessageAsync(m!);
    return $"seq={seq}, received {late:F0} ms after its time";
});

await Step("defer a message, then receive it by sequence number and settle it", async () =>
{
    var q = $"dn-defer-{stamp}";
    await using var sender = client.CreateSender(q);
    await sender.SendMessagesAsync(new[] { new ServiceBusMessage("set aside"), new ServiceBusMessage("next") });
    await using var receiver = client.CreateReceiver(q);
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    await receiver.DeferMessageAsync(m!, new Dictionary<string, object> { ["reason"] = "later" });
    var next = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    Check(next?.Body.ToString() == "next", "the deferred message came back on a plain receive");
    await receiver.CompleteMessageAsync(next!);
    var peeked = await receiver.PeekMessageAsync(fromSequenceNumber: 1);
    Check(peeked!.State == ServiceBusMessageState.Deferred && (string)peeked.ApplicationProperties["reason"] == "later", "not shown as deferred");
    var again = await receiver.ReceiveDeferredMessageAsync(m!.SequenceNumber);
    await receiver.AbandonMessageAsync(again);
    var third = await receiver.ReceiveDeferredMessageAsync(m.SequenceNumber);
    Check(third.Body.ToString() == "set aside" && third.State == ServiceBusMessageState.Deferred, "content differs");
    await receiver.CompleteMessageAsync(third);
    var left = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(left.Count == 0, $"{left.Count} left");
    try { await receiver.ReceiveDeferredMessageAsync(m.SequenceNumber); throw new InvalidOperationException("received twice"); }
    catch (ServiceBusException e) when (e.Reason == ServiceBusFailureReason.MessageNotFound) { }
    return $"seq={m.SequenceNumber}, deliveries={third.DeliveryCount}";
});

await Step("transactions: a send and a completion commit together, or not at all", async () =>
{
    var q = $"dn-txn-{stamp}";
    await using var sender = client.CreateSender(q);
    await sender.SendMessageAsync(new ServiceBusMessage("input"));
    await using var receiver = client.CreateReceiver(q);
    var input = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    using (var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled))
    {
        await sender.SendMessageAsync(new ServiceBusMessage("output"));
        await receiver.CompleteMessageAsync(input!);
        var during = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
        Check(string.Join(",", during.Select(m => m.Body.ToString())) == "input", "applied before the commit");
        scope.Complete();
    }
    var committed = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(string.Join(",", committed.Select(m => m.Body.ToString())) == "output", $"after commit: {committed.Count}");

    var output = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    using (var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled))
    {
        await sender.SendMessageAsync(new ServiceBusMessage("discarded"));
        await receiver.CompleteMessageAsync(output!);
    }
    var rolledBack = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(string.Join(",", rolledBack.Select(m => m.Body.ToString())) == "output", $"after rollback: {string.Join(",", rolledBack.Select(m => m.Body.ToString()))}");
    await receiver.CompleteMessageAsync(output!);
    var left = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(left.Count == 0, "the lock was lost in the rollback");
    return "commit and rollback";
});

await Step("transactions across entities: refused, or sent via the first entity", async () =>
{
    var input = $"dn-via-in-{stamp}";
    var output = $"dn-via-out-{stamp}";
    await using (var s = client.CreateSender(input)) await s.SendMessageAsync(new ServiceBusMessage("work"));
    await using var r = client.CreateReceiver(input);
    var m = await r.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    await using var outSender = client.CreateSender(output);
    var refused = "";
    try
    {
        using var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled);
        await r.CompleteMessageAsync(m!);
        await outSender.SendMessageAsync(new ServiceBusMessage("result"));
        scope.Complete();
    }
    catch (Exception e) when (e is ServiceBusException or InvalidOperationException or System.Transactions.TransactionException)
    {
        refused = e.GetType().Name;
    }
    Check(refused != "", "a transaction spanned two entities");
    await r.AbandonMessageAsync(m!);

    await using var via = new ServiceBusClient(connection, new ServiceBusClientOptions
    {
        EnableCrossEntityTransactions = true,
        RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
    });
    await using var viaReceiver = via.CreateReceiver(input);
    await using var viaSender = via.CreateSender(output);
    var work = await viaReceiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    using (var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled))
    {
        await viaReceiver.CompleteMessageAsync(work!);
        await viaSender.SendMessageAsync(new ServiceBusMessage("result"));
        scope.Complete();
    }
    await using var check = client.CreateReceiver(output);
    var results = await check.PeekMessagesAsync(10, fromSequenceNumber: 1);
    var left = await viaReceiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(results.Count == 1 && results[0].Body.ToString() == "result" && left.Count == 0, $"output {results.Count}, input {left.Count}");
    return $"refused with {refused}, then sent via {input}";
});

await Step("partitioned entities: a transaction keeps to one partition key", async () =>
{
    var pq = $"dn-partitioned-{stamp}";
    var partitionAdmin = new ServiceBusAdministrationClient(connection);
    await partitionAdmin.CreateQueueAsync(new CreateQueueOptions(pq) { EnablePartitioning = true });
    await using var sender = client.CreateSender(pq);
    var refused = "";
    try
    {
        using var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled);
        await sender.SendMessageAsync(new ServiceBusMessage("one") { PartitionKey = "a" });
        await sender.SendMessageAsync(new ServiceBusMessage("two") { PartitionKey = "b" });
        scope.Complete();
    }
    catch (Exception e) when (e is ServiceBusException or InvalidOperationException or System.Transactions.TransactionException)
    {
        refused = e.GetType().Name;
    }
    using (var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled))
    {
        await sender.SendMessageAsync(new ServiceBusMessage("three") { PartitionKey = "a" });
        await sender.SendMessageAsync(new ServiceBusMessage("four") { PartitionKey = "a" });
        scope.Complete();
    }
    await using var receiver = client.CreateReceiver(pq);
    var peeked = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    var bodies = string.Join(",", peeked.Select(m => m.Body.ToString()));
    await partitionAdmin.DeleteQueueAsync(pq);
    Check(refused != "" && bodies == "three,four", $"refused={refused} bodies={bodies}");
    return $"two keys refused ({refused}), one key committed";
});

await Step("AMQP over WebSockets: send, receive, settle", async () =>
{
    await using var ws = new ServiceBusClient(connection, new ServiceBusClientOptions
    {
        TransportType = ServiceBusTransportType.AmqpWebSockets,
        RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
    });
    var q = $"dn-ws-{stamp}";
    await using var sender = ws.CreateSender(q);
    await sender.SendMessageAsync(new ServiceBusMessage("over websockets"));
    await using var receiver = ws.CreateReceiver(q);
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    Check(m?.Body.ToString() == "over websockets", $"got {m?.Body}");
    await receiver.CompleteMessageAsync(m!);
    return null;
});

await Step("a wrong key is refused", async () =>
{
    var wrong = connection.Replace("SAS_KEY_VALUE", "not-the-key");
    await using var other = new ServiceBusClient(wrong, new ServiceBusClientOptions
    {
        RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(5) },
    });
    await using var sender = other.CreateSender($"dn-auth-{stamp}");
    try { await sender.SendMessageAsync(new ServiceBusMessage("x")); throw new InvalidOperationException("sent with a wrong key"); }
    catch (UnauthorizedAccessException) { }
    var admin2 = new ServiceBusAdministrationClient(wrong);
    try { await admin2.GetQueueAsync($"dn-auth-{stamp}"); throw new InvalidOperationException("admin with a wrong key"); }
    catch (UnauthorizedAccessException) { }
    return null;
});

await Step("TLS: AMQPS without UseDevelopmentEmulator, trusting the emulator's certificate", async () =>
{
    // Its own emulator, with a TLS port and a data folder for the generated certificate.
    var exe = Environment.GetEnvironmentVariable("EMULATOR_BIN")
        ?? Path.GetFullPath(Path.Combine("..", "..", "..", "target", "release", OperatingSystem.IsWindows() ? "busrider-emulator.exe" : "busrider-emulator"));
    var dir = Directory.CreateTempSubdirectory("busrider-tls-").FullName;
    var start = new ProcessStartInfo(exe) { UseShellExecute = false, RedirectStandardOutput = true, RedirectStandardError = true };
    start.Environment["BUSRIDER_EMULATOR_PORT"] = "5697";
    start.Environment["BUSRIDER_EMULATOR_TLS_PORT"] = "5698";
    start.Environment["BUSRIDER_EMULATOR_DATA_DIR"] = dir;
    using var emulator = Process.Start(start)!;
    try
    {
        using var http = new HttpClient();
        for (var i = 0; i < 100; i++)
        {
            try { if ((await http.GetAsync("http://127.0.0.1:5697/health")).IsSuccessStatusCode) break; } catch (HttpRequestException) { }
            await Task.Delay(100);
        }
        var pem = File.ReadAllText(Path.Combine(dir, "tls-cert.pem"));
        var der = Convert.FromBase64String(string.Concat(pem.Split('\n').Where(l => !l.StartsWith("-----")).Select(l => l.Trim())));
        var expected = System.Security.Cryptography.X509Certificates.X509CertificateLoader.LoadCertificate(der);
        await using var tls = new ServiceBusClient(
            "Endpoint=sb://localhost:5698;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE",
            new ServiceBusClientOptions
            {
                RetryOptions = new ServiceBusRetryOptions { MaxRetries = 0, TryTimeout = TimeSpan.FromSeconds(10) },
                // Without the emulator flag .NET dials 5671; the custom address names the port.
                CustomEndpointAddress = new Uri("sb://localhost:5698"),
                // Trust exactly this self-signed certificate.
                CertificateValidationCallback = (_, cert, _, errors) =>
                    errors == System.Net.Security.SslPolicyErrors.None || cert?.GetCertHashString() == expected.GetCertHashString(),
            });
        await using var sender = tls.CreateSender("over-tls");
        await sender.SendMessageAsync(new ServiceBusMessage("encrypted"));
        await using var receiver = tls.CreateReceiver("over-tls");
        var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
        Check(m?.Body.ToString() == "encrypted", $"got {m?.Body}");
        await receiver.CompleteMessageAsync(m!);
        return "port 5698";
    }
    finally
    {
        emulator.Kill();
        await emulator.WaitForExitAsync();
        Directory.Delete(dir, true);
    }
});

// --- Management API (ServiceBusAdministrationClient) ---

var admin = new ServiceBusAdministrationClient(connection);
var aq = $"dn-adm-{stamp}";
var at = $"dn-admt-{stamp}";

await Step("admin: create a queue with settings, read it back", async () =>
{
    var created = await admin.CreateQueueAsync(new CreateQueueOptions(aq) { LockDuration = TimeSpan.FromSeconds(30), MaxDeliveryCount = 5, UserMetadata = "smoke" });
    Check(created.Value.Name == aq, $"name {created.Value.Name}");
    QueueProperties q = await admin.GetQueueAsync(aq);
    Check(q.LockDuration == TimeSpan.FromSeconds(30) && q.MaxDeliveryCount == 5 && q.UserMetadata == "smoke", "settings differ");
    Check(q.DefaultMessageTimeToLive == TimeSpan.MaxValue, $"ttl {q.DefaultMessageTimeToLive}");
    Check(await admin.QueueExistsAsync(aq) && !(await admin.QueueExistsAsync(aq + "-none")), "QueueExists");
    return $"status={q.Status}";
});

await Step("admin: conflicts and missing entities", async () =>
{
    try { await admin.CreateQueueAsync(aq); throw new InvalidOperationException("no conflict"); }
    catch (ServiceBusException e) when (e.Reason == ServiceBusFailureReason.MessagingEntityAlreadyExists) { }
    try { await admin.GetQueueAsync(aq + "-none"); throw new InvalidOperationException("found a missing queue"); }
    catch (ServiceBusException e) when (e.Reason == ServiceBusFailureReason.MessagingEntityNotFound) { }
    return null;
});

await Step("admin: runtime properties and update", async () =>
{
    await using var sender = client.CreateSender(aq);
    await sender.SendMessagesAsync(new[] { new ServiceBusMessage("a"), new ServiceBusMessage("b") });
    QueueRuntimeProperties rt = await admin.GetQueueRuntimePropertiesAsync(aq);
    Check(rt.ActiveMessageCount == 2 && rt.TotalMessageCount == 2 && rt.SizeInBytes > 0, $"active={rt.ActiveMessageCount}");
    QueueProperties q = await admin.GetQueueAsync(aq);
    q.MaxDeliveryCount = 7;
    q.Status = EntityStatus.Disabled;
    QueueProperties updated = await admin.UpdateQueueAsync(q);
    Check(updated.MaxDeliveryCount == 7 && updated.Status == EntityStatus.Disabled, "update not applied");
    try { await sender.SendMessageAsync(new ServiceBusMessage("refused")); throw new InvalidOperationException("sent to a disabled queue"); }
    catch (ServiceBusException e) when (e.Reason == ServiceBusFailureReason.MessagingEntityDisabled) { }
    updated.Status = EntityStatus.Active;
    await admin.UpdateQueueAsync(updated);
    var listed = new List<string>();
    await foreach (var x in admin.GetQueuesRuntimePropertiesAsync()) listed.Add(x.Name);
    Check(listed.Contains(aq), "not listed");
    return $"active={rt.ActiveMessageCount} size={rt.SizeInBytes}";
});

await Step("duplicate detection drops a message id sent again", async () =>
{
    var dq = $"dn-dedup-{stamp}";
    await admin.CreateQueueAsync(new CreateQueueOptions(dq) { RequiresDuplicateDetection = true, DuplicateDetectionHistoryTimeWindow = TimeSpan.FromMinutes(1) });
    await using var sender = client.CreateSender(dq);
    await sender.SendMessageAsync(new ServiceBusMessage("first") { MessageId = "order-1" });
    await sender.SendMessageAsync(new ServiceBusMessage("again") { MessageId = "order-1" });
    await sender.SendMessageAsync(new ServiceBusMessage("other") { MessageId = "order-2" });
    await using var receiver = client.CreateReceiver(dq);
    var peeked = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    var bodies = string.Join(",", peeked.Select(m => m.Body.ToString()));
    Check(bodies == "first,other", bodies);
    await admin.DeleteQueueAsync(dq);
    return bodies;
});

await Step("size limits: a message too large, an entity full", async () =>
{
    var full = $"dn-full-{stamp}";
    await admin.CreateQueueAsync(new CreateQueueOptions(full) { MaxSizeInMegabytes = 1 });
    await using var sender = client.CreateSender(full);
    try { await sender.SendMessageAsync(new ServiceBusMessage(new byte[300 * 1024])); throw new InvalidOperationException("a 300 KB message was sent"); }
    catch (ServiceBusException e) when (e.Reason == ServiceBusFailureReason.MessageSizeExceeded) { }
    var sent = 0;
    try
    {
        for (; sent < 10; sent++) await sender.SendMessageAsync(new ServiceBusMessage(new byte[200 * 1024]));
        throw new InvalidOperationException("the queue never filled");
    }
    catch (ServiceBusException e) when (e.Reason == ServiceBusFailureReason.QuotaExceeded) { }
    await admin.DeleteQueueAsync(full);
    Check(sent == 5, $"{sent} sent");
    return $"{sent} messages of 200 KB, then QuotaExceeded";
});

await Step("admin: topic, subscriptions, rules and fan-out", async () =>
{
    await admin.CreateTopicAsync(at);
    await admin.CreateSubscriptionAsync(at, "all");
    await admin.CreateSubscriptionAsync(
        new CreateSubscriptionOptions(at, "orders") { LockDuration = TimeSpan.FromSeconds(45) },
        new CreateRuleOptions("eu-orders", new CorrelationRuleFilter { Subject = "order", ApplicationProperties = { ["region"] = "eu" } }));
    SubscriptionProperties sub = await admin.GetSubscriptionAsync(at, "orders");
    Check(sub.LockDuration == TimeSpan.FromSeconds(45) && sub.TopicName == at && sub.SubscriptionName == "orders", "subscription differs");
    var rules = new List<RuleProperties>();
    await foreach (var r in admin.GetRulesAsync(at, "orders")) rules.Add(r);
    Check(rules.Count == 1 && rules[0].Filter is CorrelationRuleFilter f && f.Subject == "order" && (string)f.ApplicationProperties["region"] == "eu", "rule differs");
    await admin.CreateRuleAsync(at, "all", new CreateRuleOptions("big", new SqlRuleFilter("n > 10")) { Action = new SqlRuleAction("SET seen = 1") });
    RuleProperties big = await admin.GetRuleAsync(at, "all", "big");
    Check(big.Filter is SqlRuleFilter sf && sf.SqlExpression == "n > 10" && big.Action is SqlRuleAction, "sql rule differs");

    await using var sender = client.CreateSender(at);
    var eu = new ServiceBusMessage("eu") { Subject = "order" };
    eu.ApplicationProperties["region"] = "eu";
    eu.ApplicationProperties["n"] = 1;
    var us = new ServiceBusMessage("us") { Subject = "order" };
    us.ApplicationProperties["region"] = "us";
    us.ApplicationProperties["n"] = 1;
    await sender.SendMessagesAsync(new[] { eu, us });
    var counts = new Dictionary<string, long>();
    await foreach (var s in admin.GetSubscriptionsRuntimePropertiesAsync(at)) counts[s.SubscriptionName] = s.ActiveMessageCount;
    Check(counts["all"] == 2 && counts["orders"] == 1, string.Join(",", counts));
    await using var receiver = client.CreateReceiver(at, "orders");
    var m = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    Check(m?.Body.ToString() == "eu", $"got {m?.Body}");
    await receiver.CompleteMessageAsync(m!);
    TopicRuntimeProperties trt = await admin.GetTopicRuntimePropertiesAsync(at);
    Check(trt.SubscriptionCount == 2, "subscription count");
    return string.Join(",", counts);
});

await Step("sessions: one receiver per session, messages in order, state kept", async () =>
{
    var sq = $"dn-sessions-{stamp}";
    await admin.CreateQueueAsync(new CreateQueueOptions(sq) { RequiresSession = true });
    await using var sender = client.CreateSender(sq);
    try { await sender.SendMessageAsync(new ServiceBusMessage("no session")); throw new InvalidOperationException("accepted without a session id"); }
    catch (ServiceBusException) { }
    catch (InvalidOperationException e) when (!e.Message.StartsWith("accepted")) { }
    await sender.SendMessagesAsync(new[]
    {
        new ServiceBusMessage("a1") { SessionId = "a" },
        new ServiceBusMessage("b1") { SessionId = "b" },
        new ServiceBusMessage("a2") { SessionId = "a" },
    });
    var a = await client.AcceptSessionAsync(sq, "a");
    var next = await client.AcceptNextSessionAsync(sq);
    Check(next.SessionId == "b", $"next session {next.SessionId}");
    Check(a.SessionLockedUntil > DateTimeOffset.UtcNow, $"locked until {a.SessionLockedUntil}");
    try { await client.AcceptSessionAsync(sq, "a"); throw new InvalidOperationException("locked twice"); }
    catch (ServiceBusException e) when (e.Reason == ServiceBusFailureReason.SessionCannotBeLocked) { }
    var got = await a.ReceiveMessagesAsync(5, TimeSpan.FromSeconds(1));
    Check(string.Join(",", got.Select(m => m.Body.ToString())) == "a1,a2", $"got {got.Count}");
    foreach (var m in got) await a.CompleteMessageAsync(m);
    await a.SetSessionStateAsync(BinaryData.FromString("step-2"));
    var before = a.SessionLockedUntil;
    await Task.Delay(50);
    await a.RenewSessionLockAsync();
    Check(a.SessionLockedUntil > before, "lock not renewed");
    await a.DisposeAsync();
    var again = await client.AcceptSessionAsync(sq, "a");
    var state = await again.GetSessionStateAsync();
    Check(state?.ToString() == "step-2", $"state {state}");
    await again.DisposeAsync();
    var b1 = await next.ReceiveMessageAsync(TimeSpan.FromSeconds(1));
    await next.CompleteMessageAsync(b1!);
    await next.DisposeAsync();
    await admin.DeleteQueueAsync(sq);
    return $"a={got.Count} b={b1!.Body} state={state}";
});

// DeleteMessagesAsync and PurgeMessagesAsync are internal in this SDK (public from 7.22):
// called by reflection, so the smoke checks the SDK's own request.
async Task<int> DeleteMessages(ServiceBusReceiver r, int count, DateTimeOffset? before = null) =>
    await (Task<int>)typeof(ServiceBusReceiver)
        .GetMethod("DeleteMessagesAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
        .Invoke(r, new object?[] { count, before, CancellationToken.None })!;
async Task<int> PurgeMessages(ServiceBusReceiver r, DateTimeOffset? before = null) =>
    await (Task<int>)typeof(ServiceBusReceiver)
        .GetMethod("PurgeMessagesAsync", BindingFlags.Instance | BindingFlags.NonPublic)!
        .Invoke(r, new object?[] { before, CancellationToken.None })!;

await Step("batch delete: the oldest messages before a time, locked ones stay; purge, dead letters, one session", async () =>
{
    var q = $"dn-delete-{stamp}";
    var start = DateTimeOffset.UtcNow;
    await using var sender = client.CreateSender(q);
    await sender.SendMessagesAsync(Enumerable.Range(1, 6).Select(i => new ServiceBusMessage($"m{i}")));
    await using var receiver = client.CreateReceiver(q);
    var locked = await receiver.ReceiveMessageAsync(TimeSpan.FromSeconds(5));
    Check(await DeleteMessages(receiver, 10, start) == 0, "deleted messages sent after the time given");
    Check(await DeleteMessages(receiver, 2) == 2, "not a batch of two");
    var bodies = string.Join(",", (await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1)).Select(m => m.Body.ToString()));
    Check(bodies == "m1,m4,m5,m6", $"left {bodies}");
    var purged = await PurgeMessages(receiver);
    var left = await receiver.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(purged == 3 && left.Count == 1 && left[0].SequenceNumber == locked!.SequenceNumber, $"purged {purged}, {left.Count} left");
    await receiver.DeadLetterMessageAsync(locked);
    // The time given has millisecond precision, and a message is deleted only when it entered
    // strictly before it: right after a send, "now" can be that same millisecond.
    var soon = DateTimeOffset.UtcNow.AddSeconds(1);
    await using var dlq = client.CreateReceiver(q, new ServiceBusReceiverOptions { SubQueue = SubQueue.DeadLetter });
    Check(await PurgeMessages(dlq, soon) == 1, "dead letter not purged");

    var sq = $"dn-delete-sessions-{stamp}";
    await admin.CreateQueueAsync(new CreateQueueOptions(sq) { RequiresSession = true });
    await using var sessionSender = client.CreateSender(sq);
    await sessionSender.SendMessagesAsync(new[]
    {
        new ServiceBusMessage("a1") { SessionId = "a" },
        new ServiceBusMessage("b1") { SessionId = "b" },
        new ServiceBusMessage("a2") { SessionId = "a" },
    });
    await using var a = await client.AcceptSessionAsync(sq, "a");
    var sessionPurged = await PurgeMessages(a, DateTimeOffset.UtcNow.AddSeconds(1));
    await using var b = await client.AcceptSessionAsync(sq, "b");
    var rest = await b.PeekMessagesAsync(10, fromSequenceNumber: 1);
    Check(sessionPurged == 2 && rest.Count == 1 && rest[0].Body.ToString() == "b1", $"session a purged {sessionPurged}, {rest.Count} left in b");
    await admin.DeleteQueueAsync(sq);

    var pq = $"dn-delete-partitioned-{stamp}";
    await admin.CreateQueueAsync(new CreateQueueOptions(pq) { EnablePartitioning = true });
    await using var partitioned = client.CreateReceiver(pq);
    var refused = "";
    try { await DeleteMessages(partitioned, 1); }
    catch (NotSupportedException e) { refused = e.GetType().Name; }
    await admin.DeleteQueueAsync(pq);
    Check(refused != "", "a partitioned entity took a batch delete");
    return $"deleted 2, purged {purged}, session a {sessionPurged}, partitioned refused";
});

await Step("SQL parameters in a filter and an action", async () =>
{
    var filter = new SqlRuleFilter("n > @min");
    filter.Parameters["@min"] = 3;
    var action = new SqlRuleAction("SET floor = @min");
    action.Parameters["@min"] = 3;
    await admin.CreateSubscriptionAsync(new CreateSubscriptionOptions(at, "params"), new CreateRuleOptions("over-min", filter) { Action = action });
    RuleProperties rule = await admin.GetRuleAsync(at, "params", "over-min");
    Check(rule.Filter is SqlRuleFilter f && Convert.ToInt32(f.Parameters["@min"]) == 3, "filter parameters lost");
    await using var sender = client.CreateSender(at);
    var low = new ServiceBusMessage("low");
    low.ApplicationProperties["n"] = 1;
    var high = new ServiceBusMessage("high");
    high.ApplicationProperties["n"] = 5;
    await sender.SendMessagesAsync(new[] { low, high });
    await using var receiver = client.CreateReceiver(at, "params", new ServiceBusReceiverOptions { ReceiveMode = ServiceBusReceiveMode.ReceiveAndDelete });
    var got = await receiver.ReceiveMessagesAsync(5, TimeSpan.FromSeconds(1));
    Check(got.Count == 1 && got[0].Body.ToString() == "high" && Convert.ToInt32(got[0].ApplicationProperties["floor"]) == 3, $"got {got.Count}");
    await admin.DeleteSubscriptionAsync(at, "params");
    return $"floor={got[0].ApplicationProperties["floor"]}";
});

await Step("rule manager over AMQP: create, list, delete", async () =>
{
    await using var rm = client.CreateRuleManager(at, "all");
    await rm.CreateRuleAsync(new CreateRuleOptions("am-sql", new SqlRuleFilter("n > 1")) { Action = new SqlRuleAction("SET big = 1") });
    await rm.CreateRuleAsync(new CreateRuleOptions("am-corr", new CorrelationRuleFilter { Subject = "order", ApplicationProperties = { ["region"] = "eu" } }));
    var rules = new List<RuleProperties>();
    await foreach (var r in rm.GetRulesAsync()) rules.Add(r);
    var sqlRule = rules.Single(r => r.Name == "am-sql");
    var corr = rules.Single(r => r.Name == "am-corr");
    Check(sqlRule.Filter is SqlRuleFilter f && f.SqlExpression == "n > 1" && sqlRule.Action is SqlRuleAction a && a.SqlExpression == "SET big = 1", "sql rule differs");
    Check(corr.Filter is CorrelationRuleFilter c && c.Subject == "order" && (string)c.ApplicationProperties["region"] == "eu", "correlation rule differs");
    await rm.DeleteRuleAsync("am-sql");
    await rm.DeleteRuleAsync("am-corr");
    var left = new List<string>();
    await foreach (var r in rm.GetRulesAsync()) left.Add(r.Name);
    Check(!left.Contains("am-sql") && !left.Contains("am-corr"), string.Join(",", left));
    return string.Join(",", rules.Select(r => r.Name));
});

await Step("admin: delete everything", async () =>
{
    await admin.DeleteRuleAsync(at, "all", "big");
    await admin.DeleteSubscriptionAsync(at, "orders");
    await admin.DeleteTopicAsync(at);
    await admin.DeleteQueueAsync(aq);
    Check(!(await admin.TopicExistsAsync(at)) && !(await admin.QueueExistsAsync(aq)), "still there");
    NamespaceProperties ns = await admin.GetNamespacePropertiesAsync();
    return $"namespace={ns.Name}";
});

foreach (var r in results) Console.WriteLine(r.Line);
var failed = results.Count(r => !r.Ok);
Console.WriteLine($"{results.Count - failed}/{results.Count} passed");
return failed;
