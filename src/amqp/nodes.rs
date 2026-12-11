//! Request/response nodes: `$cbs` (claims-based security) and `<entity>/$management`.

use std::sync::Arc;

use fe2o3_amqp_types::messaging::{AmqpValue, ApplicationProperties, Body, Message, MessageId, Properties};
use fe2o3_amqp_types::primitives::{Array, OrderedMap, SimpleValue, Timestamp};
use serde_amqp::Value;
use serde_bytes::ByteBuf;

use crate::auth::{Auth, Grant, Rights};
use crate::broker::{now_ms, AmqpMessage, Broker, Entity, Outcome, Queue, SendError, MAX_BATCH_DELETE};

use super::message;

fn operation(request: &AmqpMessage) -> Option<&str> {
    match request.application_properties.as_ref()?.0.get("operation")? {
        SimpleValue::String(s) => Some(s.as_str()),
        SimpleValue::Symbol(s) => Some(s.as_str()),
        _ => None,
    }
}

fn reply(request: &AmqpMessage, status: Vec<(&str, SimpleValue)>, body: Value) -> AmqpMessage {
    let correlation_id = request.properties.as_ref().and_then(|p| p.message_id.clone());
    let to = request.properties.as_ref().and_then(|p| p.reply_to.clone());
    let mut props = OrderedMap::new();
    for (k, v) in status {
        props.insert(k.to_string(), v);
    }
    Message {
        header: None,
        delivery_annotations: None,
        message_annotations: None,
        properties: Some(Properties {
            message_id: Some(MessageId::String(uuid::Uuid::new_v4().to_string())),
            correlation_id,
            to,
            ..Default::default()
        }),
        application_properties: Some(ApplicationProperties(props)),
        body: Body::Value(AmqpValue(body)),
        footer: None,
    }
}

/// Where a request's answer goes: the reply-to address it names.
pub fn reply_to(request: &AmqpMessage) -> Option<String> {
    request.properties.as_ref().and_then(|p| p.reply_to.clone())
}

/// `$cbs`: `put-token` checks a shared access signature for the audience named in the
/// request and, when it is valid, gives the grant to the connection.
pub fn cbs(auth: &Auth, request: &AmqpMessage) -> (AmqpMessage, Option<Grant>) {
    let audience = match request.application_properties.as_ref().and_then(|p| p.0.get("name")) {
        Some(SimpleValue::String(s)) => s.clone(),
        Some(SimpleValue::Symbol(s)) => s.as_str().to_string(),
        _ => String::new(),
    };
    let token = match &request.body {
        Body::Value(AmqpValue(Value::String(t))) => t.clone(),
        _ => String::new(),
    };
    let (code, description, grant) = match operation(request) {
        Some("put-token") => {
            let now_s = now_ms() / 1000;
            match auth.validate(&token, now_s).and_then(|g| g.for_audience(&audience)) {
                Ok(grant) => (202, "Accepted".to_string(), Some(grant)),
                Err(e) => (401, e, None),
            }
        }
        _ => (400, "Unknown operation".to_string(), None),
    };
    let response = reply(
        request,
        vec![
            ("status-code", SimpleValue::Int(code)),
            ("status-description", SimpleValue::String(description)),
        ],
        Value::Null,
    );
    (response, grant)
}

pub(super) fn management_status(request: &AmqpMessage, code: i32, description: &str, body: Value) -> AmqpMessage {
    reply(
        request,
        vec![
            ("statusCode", SimpleValue::Int(code)),
            ("statusDescription", SimpleValue::String(description.into())),
        ],
        body,
    )
}

fn request_map(request: &AmqpMessage) -> Option<&OrderedMap<Value, Value>> {
    match &request.body {
        Body::Value(AmqpValue(Value::Map(map))) => Some(map),
        _ => None,
    }
}

pub(super) fn get<'a>(map: &'a OrderedMap<Value, Value>, key: &str) -> Option<&'a Value> {
    map.get(&Value::String(key.into()))
        .or_else(|| map.get(&Value::Symbol(key.into())))
}

pub(super) fn as_i64(value: Option<&Value>) -> Option<i64> {
    match value? {
        Value::Long(v) => Some(*v),
        Value::Int(v) => Some(i64::from(*v)),
        Value::Uint(v) => Some(i64::from(*v)),
        Value::Ulong(v) => i64::try_from(*v).ok(),
        _ => None,
    }
}

fn lock_tokens(value: Option<&Value>) -> Vec<uuid::Uuid> {
    let items: Vec<&Value> = match value {
        Some(Value::Array(Array(items))) => items.iter().collect(),
        Some(Value::List(items)) => items.iter().collect(),
        _ => Vec::new(),
    };
    items
        .into_iter()
        .filter_map(|v| match v {
            Value::Uuid(u) => Some(uuid::Uuid::from_bytes(u.clone().into_inner())),
            _ => None,
        })
        .collect()
}

fn items(value: Option<&Value>) -> Vec<&Value> {
    match value {
        Some(Value::Array(Array(items))) => items.iter().collect(),
        Some(Value::List(items)) => items.iter().collect(),
        _ => Vec::new(),
    }
}

fn sequence_numbers(value: Option<&Value>) -> Vec<i64> {
    items(value).into_iter().filter_map(|v| as_i64(Some(v))).collect()
}

fn longs(values: Vec<i64>) -> Value {
    Value::Array(Array(values.into_iter().map(Value::Long).collect()))
}

pub(super) fn ok_with(request: &AmqpMessage, key: &str, value: Value) -> AmqpMessage {
    let mut body = OrderedMap::new();
    body.insert(Value::String(key.into()), value);
    management_status(request, 200, "OK", Value::Map(body))
}

/// An error the SDKs translate by its condition.
pub(super) fn failure(request: &AmqpMessage, code: i32, condition: &str, description: &str) -> AmqpMessage {
    reply(
        request,
        vec![
            ("statusCode", SimpleValue::Int(code)),
            ("statusDescription", SimpleValue::String(description.into())),
            ("errorCondition", SimpleValue::Symbol(condition.into())),
        ],
        Value::Null,
    )
}

fn send_failure(request: &AmqpMessage, error: SendError) -> AmqpMessage {
    match error {
        SendError::Disabled(text) => failure(request, 400, "com.microsoft:entity-disabled", &text),
        SendError::NotAllowed(text) => failure(request, 400, "amqp:not-allowed", &text),
        SendError::TooLarge(text) => failure(request, 400, "amqp:link:message-size-exceeded", &text),
        SendError::QuotaExceeded(text) => failure(request, 403, "amqp:resource-limit-exceeded", &text),
    }
}

/// `com.microsoft:schedule-message`: the messages carry their enqueue time.
fn schedule(broker: &Broker, entity: &Entity, request: &AmqpMessage, args: &OrderedMap<Value, Value>) -> AmqpMessage {
    let now = now_ms();
    let mut numbers = Vec::new();
    for entry in items(get(args, "messages")) {
        let Value::Map(entry) = entry else { continue };
        let Some(Value::Binary(bytes)) = get(entry, "message") else {
            return failure(request, 400, "amqp:invalid-field", "A scheduled message has no body.");
        };
        let mut m = match message::decode(bytes) {
            Ok(m) => m,
            Err(e) => return failure(request, 400, "amqp:decode-error", &e.to_string()),
        };
        message::ensure_message_id(&mut m);
        match broker.send(entity, m, now) {
            Ok(seq) => numbers.push(seq),
            Err(e) => return send_failure(request, e),
        }
    }
    ok_with(request, "sequence-numbers", longs(numbers))
}

/// The right a management operation needs: Send to schedule, Manage for rules, Listen else.
fn needed_rights(op: Option<&str>) -> Rights {
    match op {
        Some("com.microsoft:schedule-message" | "com.microsoft:cancel-scheduled-message") => Rights::SEND,
        Some("com.microsoft:add-rule" | "com.microsoft:remove-rule" | "com.microsoft:enumerate-rules") => {
            Rights::MANAGE
        }
        _ => Rights::LISTEN,
    }
}

/// `<entity>/$management` operations, within the `rights` the connection holds on the entity;
/// the rest answer 501 until they are written.
pub fn management(broker: &Broker, entity: &Entity, request: &AmqpMessage, rights: Rights) -> AmqpMessage {
    let empty = OrderedMap::new();
    let args = request_map(request).unwrap_or(&empty);
    let needed = needed_rights(operation(request));
    if !rights.includes(needed) {
        return failure(
            request,
            401,
            "amqp:unauthorized-access",
            &format!(
                "Unauthorized access. '{}' claim(s) are required to perform this operation.",
                needed.names()
            ),
        );
    }
    match operation(request) {
        Some("com.microsoft:schedule-message") => return schedule(broker, entity, request, args),
        Some(op @ ("com.microsoft:add-rule" | "com.microsoft:remove-rule" | "com.microsoft:enumerate-rules")) => {
            return super::rules::operation(broker, entity, request, op, args)
        }
        Some("com.microsoft:cancel-scheduled-message") => {
            entity.cancel_scheduled(&sequence_numbers(get(args, "sequence-numbers")));
            return management_status(request, 200, "OK", Value::Map(OrderedMap::new()));
        }
        _ => {}
    }
    match entity {
        Entity::Queue(queue) => queue_management(queue, request, args),
        Entity::Topic(topic) => failure(
            request,
            400,
            "amqp:not-allowed",
            &format!("This operation is not supported on the topic '{}'.", topic.name),
        ),
    }
}

pub(super) fn text(args: &OrderedMap<Value, Value>, key: &str) -> Option<String> {
    match get(args, key) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Symbol(s)) => Some(s.as_str().to_string()),
        _ => None,
    }
}

/// `com.microsoft:batch-delete-messages` (`DeleteMessagesAsync` and `PurgeMessagesAsync`):
/// up to `message-count` available messages enqueued before `enqueued-time-utc` are deleted,
/// and the answer is how many, 0 included (the SDKs refuse a 204).
fn batch_delete(
    queue: &Arc<Queue>,
    request: &AmqpMessage,
    args: &OrderedMap<Value, Value>,
    session: Option<&str>,
    now: i64,
) -> AmqpMessage {
    let count = as_i64(get(args, "message-count")).unwrap_or(0);
    if !(1..=MAX_BATCH_DELETE).contains(&count) {
        return failure(
            request,
            400,
            "com.microsoft:argument-out-of-range",
            &format!("The message count must be between 1 and {MAX_BATCH_DELETE}, it is {count}."),
        );
    }
    let properties = queue.meta.properties();
    if properties.enable_partitioning {
        return failure(
            request,
            501,
            "amqp:not-implemented",
            &format!(
                "Batch delete is not supported on the partitioned entity '{}'.",
                queue.name
            ),
        );
    }
    if !properties.status.can_receive() {
        return failure(
            request,
            400,
            "com.microsoft:entity-disabled",
            &format!("Messaging entity '{}' is currently disabled for receiving.", queue.name),
        );
    }
    let before = match get(args, "enqueued-time-utc") {
        Some(Value::Timestamp(t)) => t.milliseconds(),
        _ => now,
    };
    let deleted = queue.delete_available(count as usize, before, session, now);
    ok_with(request, "message-count", Value::Int(deleted as i32))
}

fn queue_management(queue: &Arc<Queue>, request: &AmqpMessage, args: &OrderedMap<Value, Value>) -> AmqpMessage {
    let now = now_ms();
    let session = text(args, "session-id");
    let session = session.as_deref();
    match operation(request) {
        Some("com.microsoft:renew-session-lock") => {
            let Some(id) = session else {
                return failure(request, 400, "amqp:invalid-field", "The session id is missing.");
            };
            match queue.renew_session_lock(id, now) {
                Some(until) => ok_with(
                    request,
                    "expiration",
                    Value::Timestamp(Timestamp::from_milliseconds(until)),
                ),
                None => failure(
                    request,
                    410,
                    "com.microsoft:session-lock-lost",
                    &format!("The session lock of '{id}' has expired or was released."),
                ),
            }
        }
        Some("com.microsoft:get-session-state") => {
            let Some(id) = session else {
                return failure(request, 400, "amqp:invalid-field", "The session id is missing.");
            };
            let state = match queue.session_state(id) {
                Some(bytes) => Value::Binary(ByteBuf::from(bytes)),
                None => Value::Null,
            };
            ok_with(request, "session-state", state)
        }
        Some("com.microsoft:set-session-state") => {
            let Some(id) = session else {
                return failure(request, 400, "amqp:invalid-field", "The session id is missing.");
            };
            let state = match get(args, "session-state") {
                Some(Value::Binary(bytes)) => Some(bytes.to_vec()),
                _ => None,
            };
            queue.set_session_state(id, state);
            management_status(request, 200, "OK", Value::Map(OrderedMap::new()))
        }
        Some("com.microsoft:get-message-sessions") => {
            let skip = as_i64(get(args, "skip")).unwrap_or(0).max(0) as usize;
            let top = as_i64(get(args, "top")).unwrap_or(i64::from(i32::MAX)).max(0) as usize;
            let ids: Vec<Value> = queue
                .session_ids()
                .into_iter()
                .skip(skip)
                .take(top)
                .map(Value::String)
                .collect();
            if ids.is_empty() {
                return management_status(request, 204, "No Content", Value::Map(OrderedMap::new()));
            }
            let mut body = OrderedMap::new();
            body.insert(Value::String("skip".into()), Value::Int((skip + ids.len()) as i32));
            body.insert(Value::String("sessions-ids".into()), Value::Array(Array(ids)));
            management_status(request, 200, "OK", Value::Map(body))
        }
        Some("com.microsoft:peek-message") => {
            let from = as_i64(get(args, "from-sequence-number")).unwrap_or(1);
            let count = as_i64(get(args, "message-count")).unwrap_or(1).max(1) as usize;
            let peeked = queue.peek_in(from, count, session, now);
            if peeked.is_empty() {
                return management_status(request, 204, "No Content", Value::Map(OrderedMap::new()));
            }
            let mut messages = Vec::with_capacity(peeked.len());
            for stored in &peeked {
                match message::encode_delivery(&message::for_delivery(stored, None)) {
                    Ok(bytes) => {
                        let mut entry = OrderedMap::new();
                        entry.insert(Value::String("message".into()), Value::Binary(ByteBuf::from(bytes)));
                        messages.push(Value::Map(entry));
                    }
                    Err(e) => return management_status(request, 500, &e.to_string(), Value::Null),
                }
            }
            let mut body = OrderedMap::new();
            body.insert(Value::String("messages".into()), Value::List(messages));
            management_status(request, 200, "OK", Value::Map(body))
        }
        Some("com.microsoft:renew-lock") => {
            let tokens = lock_tokens(get(args, "lock-tokens"));
            let renewed = queue.renew_locks(&tokens, now);
            if renewed.iter().any(Option::is_none) {
                return reply(
                    request,
                    vec![
                        ("statusCode", SimpleValue::Int(410)),
                        (
                            "statusDescription",
                            SimpleValue::String("The lock supplied is invalid.".into()),
                        ),
                        (
                            "errorCondition",
                            SimpleValue::Symbol("com.microsoft:message-lock-lost".into()),
                        ),
                    ],
                    Value::Null,
                );
            }
            let expirations = renewed
                .into_iter()
                .flatten()
                .map(|until| Value::Timestamp(Timestamp::from_milliseconds(until)))
                .collect();
            let mut body = OrderedMap::new();
            body.insert(Value::String("expirations".into()), Value::Array(Array(expirations)));
            management_status(request, 200, "OK", Value::Map(body))
        }
        Some("com.microsoft:receive-by-sequence-number") => {
            let numbers = sequence_numbers(get(args, "sequence-numbers"));
            // receiver-settle-mode: 0 receive-and-delete, 1 peek-lock.
            let lock = as_i64(get(args, "receiver-settle-mode")).unwrap_or(1) != 0;
            let received = match queue.receive_deferred(&numbers, lock, session, now) {
                Ok(r) => r,
                Err(missing) => {
                    return failure(
                        request,
                        410,
                        "com.microsoft:message-not-found",
                        &format!("No deferred message has the sequence number {missing}."),
                    )
                }
            };
            let mut messages = Vec::with_capacity(received.len());
            for locked in received {
                let until = lock.then_some(locked.locked_until_ms);
                match message::encode_delivery(&message::for_delivery(&locked.message, until)) {
                    Ok(bytes) => {
                        let mut entry = OrderedMap::new();
                        entry.insert(Value::String("message".into()), Value::Binary(ByteBuf::from(bytes)));
                        entry.insert(
                            Value::String("lock-token".into()),
                            Value::Uuid(locked.token.into_bytes().into()),
                        );
                        messages.push(Value::Map(entry));
                    }
                    Err(e) => return management_status(request, 500, &e.to_string(), Value::Null),
                }
            }
            ok_with(request, "messages", Value::List(messages))
        }
        Some("com.microsoft:update-disposition") => {
            let outcome = match text(args, "disposition-status").as_deref() {
                Some("completed") => Outcome::Complete,
                Some("abandoned") => Outcome::Abandon,
                Some("defered") | Some("deferred") => Outcome::Defer,
                Some("suspended") => Outcome::DeadLetter {
                    reason: text(args, "deadletter-reason"),
                    description: text(args, "deadletter-description"),
                },
                other => {
                    return failure(
                        request,
                        400,
                        "amqp:invalid-field",
                        &format!("Unknown disposition status {other:?}."),
                    )
                }
            };
            let changes = message::map_changes(get(args, "properties-to-modify"));
            let tokens = lock_tokens(get(args, "lock-tokens"));
            let settled: Vec<bool> = tokens
                .iter()
                .map(|t| queue.settle(t, outcome.clone(), &changes, now))
                .collect();
            if settled.contains(&false) {
                return failure(
                    request,
                    410,
                    "com.microsoft:message-lock-lost",
                    "The lock supplied is invalid. Either the lock expired, or the message has already been removed from the queue.",
                );
            }
            management_status(request, 200, "OK", Value::Map(OrderedMap::new()))
        }
        Some("com.microsoft:batch-delete-messages") => batch_delete(queue, request, args, session, now),
        Some(other) => management_status(
            request,
            501,
            &format!("{other} is not implemented in this emulator yet."),
            Value::Null,
        ),
        None => management_status(request, 400, "Missing operation.", Value::Null),
    }
}
