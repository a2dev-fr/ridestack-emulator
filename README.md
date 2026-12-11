# Ridestack emulator

**A local Azure Service Bus for development and tests.** One small binary written in Rust, or a 10 MB Docker image: no SQL database, no cloud subscription, no network access needed. The official .NET and JavaScript SDKs connect to it unmodified, with `UseDevelopmentEmulator=true` in the connection string.

It is the emulator behind the local brokers of [Ridestack](https://github.com/a2dev-fr/ridestack), and works just as well on its own: on a developer's PC, in a Docker Compose stack, or in CI.

- **Real Service Bus behaviour**: queues, topics, subscriptions with SQL and correlation filters and rule actions, sessions, scheduled and deferred messages, dead-lettering, duplicate detection, auto-forwarding, transactions and the management API.
- **Fast and light**: starts in a blink, keeps everything in memory, and saves it to disk only if you ask.
- **Safe by default**: listens on `127.0.0.1` only and checks shared access signatures as Azure does.

Version 0.4. Licensed under MIT or Apache-2.0, at your option.

## Quick start

With [Rust](https://rustup.rs) 1.85 or later:

```bash
git clone https://github.com/a2dev-fr/ridestack-emulator.git
cd ridestack-emulator
cargo run --release
```

It prints its connection string. The key is public, the same in every emulator:

```text
Endpoint=sb://127.0.0.1:5682;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true
```

Queues are created the first time a sender or a receiver names them, so this works at once:

```csharp
await using var client = new ServiceBusClient(connectionString);
await client.CreateSender("orders").SendMessageAsync(new ServiceBusMessage("Hello"));
var message = await client.CreateReceiver("orders").ReceiveMessageAsync();
```

```js
import { ServiceBusClient } from "@azure/service-bus";

const client = new ServiceBusClient(connectionString);
await client.createSender("orders").sendMessages({ body: "Hello" });
const [message] = await client.createReceiver("orders").receiveMessages(1);
```

To keep the broker between runs, set `BUSRIDER_EMULATOR_DATA_DIR` to a folder. Everything else is in [Run](#run) and [Docker](#docker).

## What works

Checked end to end with the official .NET (`Azure.Messaging.ServiceBus` 7.20.1) and JavaScript (`@azure/service-bus` 7.9.5) SDKs, see [Tests](#tests):

- **Management API** (`ServiceBusAdministrationClient`, ATOM over plain HTTP on the AMQP port): create, get, update, delete and list queues, topics, subscriptions and rules, with runtime properties (active, dead-letter and total counts, size, created/updated/accessed times) and namespace properties. Listings page with `$skip`/`$top`; errors come back as the SDKs expect (not found, already exists, bad request). Ridestack lists, browses, creates and edits entities through it.
- **Queues**, created on first use (or listed in `BUSRIDER_EMULATOR_QUEUES`), or through the management API with their own settings: lock duration, max delivery count, default time to live, dead-lettering on expiration, status (`Disabled`, `SendDisabled`, `ReceiveDisabled` are enforced), user metadata. Each has its dead-letter sub-queue (`<queue>/$DeadLetterQueue`).
- **Topics and subscriptions**: a message sent to a topic goes to every subscription with a rule that lets it through, with the topic's sequence number. Receivers attach to `<topic>/Subscriptions/<name>` (and its `/$DeadLetterQueue`). A new subscription gets the `$Default` rule (true filter) unless the create request carries a default rule.
- **Rule filters**: SQL filters (comparisons, `AND`/`OR`/`NOT` with SQL's unknown logic, `IN`, `LIKE` with `%`, `_` and `ESCAPE`, `IS [NOT] NULL`, `EXISTS`, arithmetic, `sys.*` system properties, `[quoted names]`, `@name` parameters with their values given with the rule), correlation filters (system and application properties), true and false filters.
- **Rule actions**: `SET name = expression` and `REMOVE name` statements separated by `;`, on application properties and `sys.*` properties, with the filter expression language. As on Azure, the matching rules without an action give one copy of the message, and each matching rule with an action gives its own copy, changed by the action and carrying a `RuleName` property.
- **Duplicate detection** (`RequiresDuplicateDetection`): a message id sent again to a queue or topic within the history window is accepted and dropped, as on Azure; the history is saved with the rest.
- **Auto-delete on idle** (`AutoDeleteOnIdle`): a queue, topic or subscription with nothing sent, received (a waiting receiver counts) or changed for that long is deleted; a topic counts its subscriptions' activity. Any duration is accepted (Azure requires at least 5 minutes).
- **Transactions** (`TransactionScope` in .NET; the JavaScript SDK has none): a coordinator link declares and discharges local transactions. Sends and settlements carrying a transaction id are checked, then held until the commit applies them together; a rollback drops them and the messages keep their locks, as on Azure. A transaction keeps to the top-level entity (queue or topic) of its first operation; other entities are reached through it, over the AMQP session of that first operation (what .NET does with `EnableCrossEntityTransactions`) or by a send-via link (`com.microsoft:transfer-destination-address`); anything else is refused, as on Azure.
- **Size limits**: a message larger than the entity's `MaxMessageSizeInKilobytes` (256 by default, as on Standard) is refused (`MessageSizeExceeded`), and sender links learn that limit on attach; a send that would take a queue or topic past its `MaxSizeInMegabytes` (scheduled, deferred and dead-lettered messages included) is refused (`QuotaExceeded`).
- **Partitioned entities** (`EnablePartitioning`): the rules Service Bus applies to them. A `PartitionKey` is at most 128 characters and equals the `SessionId` when both are set; duplicate detection is per partition key, so the same `MessageId` under two keys is two messages; a transaction's sends to partitioned entities share one partition key.
- **Rule manager** (`ServiceBusRuleManager`): `add-rule`, `remove-rule` and `enumerate-rules` on a subscription's `$management` node, with rules listed as the described lists Service Bus answers with.
- **Auto-forwarding** (`ForwardTo`) from queues and subscriptions, up to 4 hops; the target must exist, as on Azure. With `ForwardDeadLetteredMessagesTo`, dead letters go to that entity within a quarter of a second, with `DeadLetterSource` naming where they come from; one the target refuses stays in the dead-letter queue.
- **Send**: single messages and batches (including the JavaScript SDK's batch of one), any body kind, large messages split across frames. A message sent without a `MessageId` gets one, as on Azure.
- **Receive**: peek-lock and receive-and-delete; complete, abandon, dead-letter (reason and description kept); `MaxDeliveryCountExceeded` dead-lettering; expired locks given back; time to live.
- **Scheduled messages**: `scheduleMessages` and `cancelScheduledMessages` on queues and topics, and any message sent with a future `ScheduledEnqueueTime`. A scheduled message has its sequence number at once, shows in peeks as scheduled and in the scheduled count, and becomes active at its time (a topic hands it to its subscriptions then); its time to live starts there.
- **Deferred messages**: `deferMessage` (with properties to modify) sets a message aside; it shows in peeks as deferred, counts as active, and comes back only through `receiveDeferredMessages` by sequence number, locked or in receive-and-delete mode. What was received that way is settled through the `$management` node (`update-disposition`), and an abandon or an expired lock defers it again. Abandon also applies properties to modify.
- **Batch delete** (`com.microsoft:batch-delete-messages`: `DeleteMessagesAsync` and `PurgeMessagesAsync` in .NET, public from 7.22, and the coming `deleteMessages` and `purgeMessages` in JavaScript): up to 500 messages a request (the Standard limit), the oldest first among those enqueued before the time given, from a queue, a subscription or their dead-letter queue; a session receiver deletes its session's only. Locked, deferred and scheduled messages stay, as on Azure, and so do the messages of a session another receiver holds. The answer is the number deleted, 0 included. A partitioned entity refuses it (`NotSupportedException` in .NET), as the SDKs say Service Bus does for now.
- **Sessions** on queues and subscriptions that require them: a receiver accepts a named session or the next free one with messages (waiting for one up to its timeout), holds its lock alone, gets its messages in order, renews the lock, and gets and sets the session state, which outlives the lock. A session lock that runs out closes the receiver (`SessionLockLost`), a session held by another receiver is refused (`SessionCannotBeLocked`), and a message without a session id is refused by such a queue. Peeks and deferred receives can be limited to a session; `get-message-sessions` lists them.
- **Persistence** (with `BUSRIDER_EMULATOR_DATA_DIR`): entities with their settings and rules, messages in every state (active, deferred, scheduled, dead-lettered) with their delivery counts, sequence numbers and session states are saved within a second of a change, and on a clean stop, then loaded at start. A clean stop is Ctrl-C, SIGTERM on Unix, or a file `emulator.stop` written in the data folder: the emulator saves and exits within a tenth of a second or so (a stop file left from before is removed at start). A process killed otherwise loses the changes of its last second. Locks are not kept: a message locked when the emulator stopped is available again. The file is JSON (message bodies in base64), written next to the previous one then renamed over it, so a crash leaves the last complete save; fields added by later versions default when an older file lacks them; a file that can't be read is put aside, not overwritten.
- **AMQP over WebSockets** (`AmqpWebSockets` in .NET, `webSocketOptions` in JavaScript) on the same port: the HTTP upgrade with the `AMQPWSB10` or `amqp` subprotocol, then AMQP in binary frames. .NET uses `ws://` with the emulator by itself; the JavaScript SDK always builds a `wss://` URL, so give it a WebSocket class that turns it into `ws://` (see `tests/sdk-smoke/node/smoke.mjs`).
- **TLS** (with `BUSRIDER_EMULATOR_TLS_PORT`, 5671 being the Service Bus port): AMQPS, the admin API over HTTPS and AMQP over WSS on a second port, for clients connecting without `UseDevelopmentEmulator`. The certificate comes from `BUSRIDER_EMULATOR_TLS_CERT` and `BUSRIDER_EMULATOR_TLS_KEY` (PEM), or is generated once, self-signed for `localhost`, `127.0.0.1` and `::1` (plus `BUSRIDER_EMULATOR_TLS_NAMES`), and kept in the data folder as `tls-cert.pem`. Clients trust that file: `NODE_EXTRA_CA_CERTS` for Node.js, `CertificateValidationCallback` (or the system store) for .NET. The JavaScript SDK takes the port from the endpoint; .NET dials 5671 unless `CustomEndpointAddress` names another.
- **Peek** and **lock renewal** through the `$management` node.
- **Shared access signatures**, checked as Service Bus checks them: the token of a `$cbs` put-token or of the admin API's `Authorization` header must be signed with the key of its policy (HMAC-SHA256 of `sr` and `se`) and not expired, and grants the policy's rights on its resource and below. Senders need Send, receivers Listen, scheduling Send, rules and the admin API Manage; SASL PLAIN with a policy name and key works too. The default policy is `RootManageSharedAccessKey` with the key `SAS_KEY_VALUE` of every emulator connection string; `BUSRIDER_EMULATOR_POLICIES` adds others, `BUSRIDER_EMULATOR_AUTH=none` turns the checks off.
- **Deleting an entity** closes the links attached to it; the SDKs attach again on next use, so a sender Ridestack keeps open works on a queue deleted and created again.
- Broker annotations the SDKs read: sequence number, enqueued time, message state, locked-until, enqueued sequence number, dead-letter source; the header's delivery count.

## Limits

- **Express** (`EnableExpress`) is stored and returned only: on Azure it changes how messages are persisted, nothing a client can observe.
- **Partitions** are not simulated: a partitioned entity keeps its messages in one store, in one order, with plain sequence numbers; only the partitioning rules clients meet apply.
- **Batch delete** counts messages, not bytes: on Azure, large messages can make a request delete fewer than it asked for.

## Run

```bash
cargo run --release
```

| Variable | Default | Meaning |
| --- | --- | --- |
| `BUSRIDER_EMULATOR_HOST` | `127.0.0.1` | Listening address. Loopback only by default: nothing outside the computer can reach it. |
| `BUSRIDER_EMULATOR_PORT` | `5682` | Port for AMQP and the management API (5682 stays clear of the 5672 of RabbitMQ and Microsoft's emulator). |
| `BUSRIDER_EMULATOR_QUEUES` | | Comma-separated queues created at start. |
| `BUSRIDER_EMULATOR_TOPICS` | | Topics created at start with their subscriptions: `events:audit,billing;orders`. |
| `BUSRIDER_EMULATOR_AUTO_CREATE` | `true` | Create a queue the first time a link names it. |
| `BUSRIDER_EMULATOR_LOCK_SECONDS` | `60` | Peek-lock duration of entities created without a description. |
| `BUSRIDER_EMULATOR_MAX_DELIVERY_COUNT` | `10` | Deliveries before dead-lettering, for the same entities. |
| `BUSRIDER_EMULATOR_AUTH` | `sas` | `none` accepts every token. |
| `BUSRIDER_EMULATOR_POLICIES` | | Policies besides `RootManageSharedAccessKey`: `Sender=s3cret:Send;Reader=r3ad:Listen`. |
| `BUSRIDER_EMULATOR_TLS_PORT` | | Also serve AMQPS, HTTPS and WSS on this port. |
| `BUSRIDER_EMULATOR_TLS_CERT`, `BUSRIDER_EMULATOR_TLS_KEY` | | Certificate and key (PEM) for TLS; a self-signed one is generated otherwise. |
| `BUSRIDER_EMULATOR_TLS_NAMES` | | Host names a generated certificate also covers, comma-separated. |
| `BUSRIDER_EMULATOR_DATA_DIR` | | Folder where the broker is kept (`emulator-state.bin`). In memory only when unset. |
| `BUSRIDER_EMULATOR_LOG_FILE` | | Write the log to this file (appended, without colours) instead of the console. |
| `RUST_LOG` | `info` | Log level, e.g. `busrider_emulator=debug`. |

It prints its connection string on start. `GET /health` answers `OK` once it listens; `busrider-emulator --healthcheck` asks it (with the same variables) and exits with 0 when it answers.

`busrider-emulator --detach` starts it as a process of its own, with the same environment and folder, prints that process's id and exits at once. That process has no console (give it `BUSRIDER_EMULATOR_LOG_FILE`) and, on Windows, inherits no handle from the program that started it: Ridestack starts its local brokers this way, so one kept running after Ridestack closes holds none of Ridestack's sockets or files, and stops them by writing `emulator.stop` in their data folder (such a process has no console for Ctrl-C, and on Windows no signal it can catch).

### Management API from JavaScript

With `UseDevelopmentEmulator=true` the .NET `ServiceBusAdministrationClient` uses plain HTTP by itself. The JavaScript one always builds `https://` URLs; a pipeline policy points it at the emulator (Ridestack does this for emulator connection strings):

```js
admin.pipeline.addPolicy({
  name: "emulatorPlainHttp",
  sendRequest: (request, next) => {
    request.url = request.url.replace(/^https:/i, "http:");
    request.allowInsecureConnection = true;
    return next(request);
  },
});
```

## Docker

The image `ghcr.io/a2dev-fr/busrider-emulator` (linux/amd64 and linux/arm64, about 10 MB) runs the same binary, static, on a distroless base, as a non-root user. Unlike the binary, it listens on every interface of the container and keeps the broker in `/data`, a volume.

```bash
docker run -d --name busrider-emulator -p 127.0.0.1:5682:5682 -v busrider-data:/data ghcr.io/a2dev-fr/busrider-emulator:latest
```

- **Publish the port on `127.0.0.1`**, as above: `-p 5682:5682` opens it to the network, and the emulator's key is public.
- **Persistence**: `docker stop` (SIGTERM) saves the broker, the next start loads it. Without `-v`, Docker makes an anonymous volume, removed with the container by `docker rm -v` or `--rm`; `-e BUSRIDER_EMULATOR_DATA_DIR=` keeps the broker in memory only. A folder of the host (`-v ./data:/data`) must be writable by the image's user, 65532, on Linux.
- **Health**: the image's health check runs `busrider-emulator --healthcheck`, so Compose can wait for it.
- **TLS**: `-e BUSRIDER_EMULATOR_TLS_PORT=5671 -p 127.0.0.1:5671:5671`; the generated certificate is `/data/tls-cert.pem` (`docker cp busrider-emulator:/data/tls-cert.pem .`). For containers connecting by name, add the name with `BUSRIDER_EMULATOR_TLS_NAMES` before the certificate is first generated.

Other containers on the same network reach it by its name, with `UseDevelopmentEmulator=true` as on the host (checked with both SDKs):

```yaml
services:
  busrider-emulator:
    image: ghcr.io/a2dev-fr/busrider-emulator:latest
    ports: ["127.0.0.1:5682:5682"]
    volumes: [busrider-data:/data]
    environment:
      BUSRIDER_EMULATOR_QUEUES: orders
  app:
    build: .
    depends_on:
      busrider-emulator:
        condition: service_healthy
    environment:
      ConnectionStrings__ServiceBus: Endpoint=sb://busrider-emulator:5682;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true
volumes:
  busrider-data:
```

From the sources, [`compose.yaml`](compose.yaml) builds and runs it (`docker compose up -d --build`), and `docker buildx build --platform linux/amd64,linux/arm64 .` builds both platforms, cross-compiled without emulation.

**Publication**: [CI](.github/workflows/ci.yml) builds the image for both platforms on every push and runs the smokes against it. A tag `vX.Y.Z` equal to the version in `Cargo.toml` publishes `X.Y.Z`, `X.Y` and `latest` to GHCR, once the repository variable `PUBLISH_IMAGE` is `true` (Settings, Secrets and variables, Actions, Variables).

## Architecture

```text
src/
  server.rs          one port: tells AMQP from HTTP by the first bytes; lock and expiry sweeper
  websocket.rs       AMQP over WebSockets: the upgrade handshake and binary frames
  base64.rs          base64 for the state file and the handshake
  auth.rs            shared access signatures: policies, tokens, SHA-256 and HMAC
  tls.rs             the TLS port: certificate loading or generation (rustls, rcgen)
  broker.rs          queues, topics, subscriptions, rules, entity settings, peek-lock, dead-letter,
                     forwarding, time to live, schedules, deferral, sessions (protocol-agnostic)
    persist.rs       saving the broker to a file and loading it back
  filter.rs          SQL and correlation filters
  admin/
    http.rs          minimal HTTP/1.1 (length or chunked bodies, keep-alive, 100-continue)
    xml.rs           small XML reader for request bodies, escaping for responses
    atom.rs          entity descriptions in and out, ISO 8601 durations and dates
    mod.rs           routes of the management API
  amqp/
    frame.rs         protocol headers, 8-byte frame header, performatives (serde_amqp)
    connection.rs    one task per connection: SASL, open, sessions and windows, links and credit,
                     transfers (split and reassembled), dispositions, drain, heartbeats
    nodes.rs         $cbs and <entity>/$management (peek, locks, schedules, deferral, sessions,
                     batch delete)
    rules.rs         the rule operations of ServiceBusRuleManager
    transactions.rs  declare, discharge, transactional sends and settlements
    message.rs       batches, message ids, delivery annotations, explicit header encoding
    lenient.rs       decoding of what clients send loosely
  main.rs            configuration from the environment
```

The AMQP layer is written here on top of the [`fe2o3-amqp-types`](https://crates.io/crates/fe2o3-amqp-types) types and [`serde_amqp`](https://crates.io/crates/serde_amqp) encoding, without a ready-made link engine: Service Bus needs control a client-oriented library doesn't give (lock tokens as delivery tags, settlement outcomes, flow and drain). Each connection is a single task whose handlers append frames to an output buffer, written after every event.

### What the SDKs expect

Details found while testing against the real SDKs:

- **Lock tokens** travel as the 16-byte delivery tag in .NET GUID byte order (`Uuid::to_bytes_le`). The SDKs turn the tag into a GUID string and send that GUID back, in RFC order, to renew a lock.
- **`delivery-count`** must be written in the header even at 0: the generic encoder leaves default fields out, and the JavaScript SDK then reads `undefined`. .NET adds 1 to it (first receive shows 1), JavaScript doesn't (shows 0), like on Azure.
- **Dead-lettering** from the JavaScript SDK sends error info with string keys where AMQP wants symbols; `lenient.rs` accepts it. The settlement reply carries no error, or the SDKs report a failed settlement.
- **A batch of one** arrives as a batch envelope with a single data section.
- **A timed receive** on an empty queue ends with a drain: the credit has to be given back with a flow, or the receive hangs.
- **Management API, names**: the JavaScript SDK reads entity names from the entry `id` URL (`/<topic>/Subscriptions/<sub>/Rules/<rule>`, with that casing), .NET from `title`; both are set.
- **Not found** is a `200` with an empty feed for a GET, as on Azure, and a `404` for a delete. Creating an existing entity is a `409`, an update (`If-Match: *`) of a missing one a `404`.
- **A PUT replaces the whole description**: what it leaves out takes the default. Ridestack clears forwarding by leaving `ForwardTo` out.
- **Message counts** are `<d2p1:ActiveMessageCount>` and so on, in a `CountDetails` element that declares the prefix. Property values in correlation filters need a four-letter type prefix (`d6p1:string`): the JavaScript SDK cuts the first five characters.
- **A feed's next page** is a `<link rel="next">` with `$skip`. With a single `<link>` the JavaScript SDK sees none, so the `self` link is always there too.
- **Durations** round-trip as .NET ticks: `TimeSpan.MaxValue` is `P10675199DT2H48M5.4775807S`.
- **A disabled entity** refuses sends with `com.microsoft:entity-disabled`, which both SDKs report as `MessagingEntityDisabled`.

## Tests

```bash
cargo test                               # unit tests: broker, filters, HTTP, XML, ATOM, frames, messages
cargo run                                # then, in another terminal:
BUSRIDER_EMULATOR_PORT=5692 cargo run    # the smokes use port 5692 by default
cd tests/sdk-smoke/node && npm install && node smoke.mjs && node admin.mjs
node persistence.mjs                     # starts its own emulator (port 5693) with a data folder
node auth.mjs                            # starts its own emulator (port 5694) with extra policies
node tls.mjs                             # starts its own emulator with TLS (ports 5695 and 5696)
node seed.mjs                            # optional: a small namespace to browse in Ridestack
cd tests/sdk-smoke/dotnet && dotnet run
```

The smokes run the same steps with each SDK: send and peek, batches, receive and complete, abandon, dead-letter, receive-and-delete, timed receive on an empty queue, lock renewal, a 200 KB message; then the management API: entities with settings, conflicts and missing entities, runtime counts, updates and disabled entities, paged listings, forwarding (and clearing it as Ridestack does), topics fanning out to filtered subscriptions, rules, and a sender that outlives its queue; scheduled and deferred messages, rule actions, and sessions (named and next available, a locked session refused, state, renewal, waiting and timing out). The .NET smoke also deletes messages in batches, calling the SDK's internal methods by reflection until 7.22 makes them public. `persistence.mjs` fills an emulator, kills it, starts it again and checks what came back. `SMOKE_CONNECTION` points them at another emulator, `EMULATOR_BIN` the ones that start their own at another binary. [CI](.github/workflows/ci.yml) runs all of it on every push, then again against the Docker image.

## Contributing

Bug reports, ideas and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md). Every commit carries a `Signed-off-by` line (the [DCO](DCO)).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

Azure and Azure Service Bus are trademarks of Microsoft. This project is not affiliated with or endorsed by Microsoft.
