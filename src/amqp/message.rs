//! Message helpers: decoding transfer payloads, splitting batches, stamping the annotations
//! Service Bus adds to every delivery.

use anyhow::{Context, Result};
use fe2o3_amqp_types::definitions::Fields;
use fe2o3_amqp_types::messaging::message::DecodeIntoMessage;
use fe2o3_amqp_types::messaging::{annotations::OwnedKey, Body, Header, MessageAnnotations, MessageId, Properties};
use fe2o3_amqp_types::primitives::{SimpleValue, Symbol, Timestamp};
use serde_amqp::{read::SliceReader, Value};
use uuid::Uuid;

use crate::broker::{AmqpMessage, StoredMessage};

/// Message format of the envelope the SDKs use for `sendMessages([...])`.
pub const BATCH_FORMAT: u32 = 0x8001_3700;

pub fn decode(bytes: &[u8]) -> Result<AmqpMessage> {
    <Body<Value> as DecodeIntoMessage>::decode_message_from_reader(SliceReader::new(bytes))
        .context("decoding a message")
}

pub fn encode(message: &AmqpMessage) -> Result<Vec<u8>> {
    // Full path: rustfmt versions disagree on where a `__private` import sorts.
    serde_amqp::to_vec(&fe2o3_amqp_types::messaging::message::__private::Serializable(message))
        .context("encoding a message")
}

/// The header section with every field written out. The generic encoder leaves out fields at
/// their default, and a missing `delivery-count` reads as `undefined` in the JavaScript SDK.
fn encode_header(header: &Header) -> Vec<u8> {
    let mut items = vec![if header.durable { 0x41 } else { 0x42 }, 0x50, header.priority.0];
    match header.ttl {
        Some(ttl) => {
            items.push(0x70);
            items.extend_from_slice(&ttl.to_be_bytes());
        }
        None => items.push(0x40),
    }
    items.push(if header.first_acquirer { 0x41 } else { 0x42 });
    items.push(0x70);
    items.extend_from_slice(&header.delivery_count.to_be_bytes());
    let mut out = vec![0x00, 0x53, 0x70, 0xc0, (items.len() + 1) as u8, 5];
    out.extend_from_slice(&items);
    out
}

/// Encodes a message for a receiver: an explicit header, then the other sections.
pub fn encode_delivery(message: &AmqpMessage) -> Result<Vec<u8>> {
    let Some(header) = &message.header else {
        return encode(message);
    };
    let mut rest = message.clone();
    rest.header = None;
    let mut out = encode_header(header);
    out.extend_from_slice(&encode(&rest)?);
    Ok(out)
}

/// The messages a transfer carries: the inner messages of a batch envelope (one data section
/// per message, even when there is only one), or the message itself.
pub fn unpack(format: u32, payload: &[u8]) -> Result<Vec<AmqpMessage>> {
    let message = decode(payload)?;
    if format != BATCH_FORMAT {
        return Ok(vec![message]);
    }
    match message.body {
        Body::Data(sections) => sections.into_iter().map(|data| decode(&data.0)).collect(),
        _ => Ok(vec![message]),
    }
}

/// `propertiesToModify` of an abandon or a defer, sent as the annotations of a `modified`
/// outcome.
pub fn field_changes(fields: Option<&Fields>) -> Vec<(String, SimpleValue)> {
    fields
        .into_iter()
        .flat_map(|f| f.iter())
        .filter_map(|(k, v)| Some((k.as_str().to_string(), SimpleValue::try_from(v.clone()).ok()?)))
        .collect()
}

/// `properties-to-modify` of a management request: a map with string or symbol keys.
pub fn map_changes(value: Option<&Value>) -> Vec<(String, SimpleValue)> {
    let Some(Value::Map(map)) = value else {
        return Vec::new();
    };
    map.iter()
        .filter_map(|(k, v)| {
            let key = match k {
                Value::String(s) => s.clone(),
                Value::Symbol(s) => s.as_str().to_string(),
                _ => return None,
            };
            Some((key, SimpleValue::try_from(v.clone()).ok()?))
        })
        .collect()
}

/// Service Bus gives a message id to messages sent without one; the SDKs rely on it.
pub fn ensure_message_id(message: &mut AmqpMessage) {
    let properties = message.properties.get_or_insert_with(Properties::default);
    if properties.message_id.is_none() {
        properties.message_id = Some(MessageId::String(Uuid::new_v4().simple().to_string()));
    }
}

fn annotate(message: &mut AmqpMessage, key: &str, value: Value) {
    let annotations = message
        .message_annotations
        .get_or_insert_with(|| MessageAnnotations(Default::default()));
    annotations.0.insert(OwnedKey::Symbol(Symbol::from(key)), value);
}

/// The stored message as a receiver sees it: broker annotations and the delivery count of
/// previous attempts in the header.
pub fn for_delivery(stored: &StoredMessage, locked_until_ms: Option<i64>) -> AmqpMessage {
    let mut message = stored.message.clone();
    annotate(
        &mut message,
        "x-opt-sequence-number",
        Value::Long(stored.sequence_number),
    );
    annotate(
        &mut message,
        "x-opt-enqueue-sequence-number",
        Value::Long(stored.enqueued_sequence_number),
    );
    annotate(
        &mut message,
        "x-opt-enqueued-time",
        Value::Timestamp(Timestamp::from_milliseconds(stored.enqueued_at_ms)),
    );
    if let Some(until) = locked_until_ms {
        annotate(
            &mut message,
            "x-opt-locked-until",
            Value::Timestamp(Timestamp::from_milliseconds(until)),
        );
    }
    // An int: .NET unboxes it into its state enum.
    annotate(&mut message, "x-opt-message-state", Value::Int(stored.state as i32));
    if let Some(source) = &stored.dead_letter_source {
        annotate(&mut message, "x-opt-deadletter-source", Value::String(source.clone()));
    }
    let attempts_before = if locked_until_ms.is_some() {
        stored.delivery_count.saturating_sub(1)
    } else {
        stored.delivery_count
    };
    let header = message.header.get_or_insert_with(Header::default);
    header.delivery_count = attempts_before;
    message
}

#[cfg(test)]
mod tests {
    use super::*;
    use fe2o3_amqp_types::messaging::{AmqpValue, Data, Message};
    use serde_amqp::primitives::Binary;

    fn text(s: &str) -> AmqpMessage {
        Message {
            header: None,
            delivery_annotations: None,
            message_annotations: None,
            properties: None,
            application_properties: None,
            body: Body::Value(AmqpValue(Value::String(s.into()))),
            footer: None,
        }
    }

    fn envelope(inner: &[AmqpMessage]) -> Vec<u8> {
        let sections = inner.iter().map(|m| Data(Binary::from(encode(m).unwrap()))).collect();
        let mut env = text("");
        env.body = Body::Data(sections);
        encode(&env).unwrap()
    }

    fn body_text(m: &AmqpMessage) -> &str {
        match &m.body {
            Body::Value(AmqpValue(Value::String(s))) => s,
            _ => "",
        }
    }

    #[test]
    fn a_plain_message_is_one_message() {
        let bytes = encode(&text("hello")).unwrap();
        let out = unpack(0, &bytes).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(body_text(&out[0]), "hello");
    }

    #[test]
    fn a_batch_of_several_is_split() {
        let out = unpack(BATCH_FORMAT, &envelope(&[text("a"), text("b"), text("c")])).unwrap();
        assert_eq!(out.iter().map(body_text).collect::<Vec<_>>(), vec!["a", "b", "c"]);
    }

    #[test]
    fn a_batch_of_one_is_split_too() {
        let out = unpack(BATCH_FORMAT, &envelope(&[text("only")])).unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(body_text(&out[0]), "only");
    }

    #[test]
    fn a_missing_message_id_is_filled_and_an_existing_one_kept() {
        let mut m = text("a");
        ensure_message_id(&mut m);
        match &m.properties.as_ref().unwrap().message_id {
            Some(MessageId::String(id)) => assert_eq!(id.len(), 32),
            other => panic!("unexpected id {other:?}"),
        }
        let mut kept = text("b");
        kept.properties = Some(Properties {
            message_id: Some(MessageId::String("order-42".into())),
            ..Default::default()
        });
        ensure_message_id(&mut kept);
        assert!(matches!(&kept.properties.unwrap().message_id, Some(MessageId::String(s)) if s == "order-42"));
    }

    #[test]
    fn a_delivery_carries_the_broker_annotations() {
        let stored = StoredMessage {
            sequence_number: 5,
            enqueued_sequence_number: 5,
            enqueued_at_ms: 1_000,
            delivery_count: 1,
            expires_at_ms: None,
            dead_letter_source: None,
            size: 0,
            state: crate::broker::MessageState::Active,
            message: text("a"),
        };
        let m = for_delivery(&stored, Some(61_000));
        let annotations = &m.message_annotations.as_ref().unwrap().0;
        assert_eq!(
            annotations.get(&OwnedKey::Symbol(Symbol::from("x-opt-sequence-number"))),
            Some(&Value::Long(5))
        );
        assert_eq!(
            annotations.get(&OwnedKey::Symbol(Symbol::from("x-opt-locked-until"))),
            Some(&Value::Timestamp(Timestamp::from_milliseconds(61_000)))
        );
        assert_eq!(m.header.unwrap().delivery_count, 0);
    }
}
