//! Lenient decoding for what clients send loosely. The JavaScript SDK (rhea) dead-letters
//! with an error whose `info` map has string keys, where AMQP says symbols; Service Bus
//! accepts it, so the emulator does too.

use bytes::Bytes;
use fe2o3_amqp_types::definitions::{Error, ErrorCondition, Fields, Role};
use fe2o3_amqp_types::messaging::{Accepted, DeliveryState, Modified, Rejected, Released};
use fe2o3_amqp_types::performatives::{Disposition, Performative};
use fe2o3_amqp_types::primitives::{OrderedMap, Symbol};
use serde_amqp::descriptor::Descriptor;
use serde_amqp::Value;

fn described(value: &Value) -> Option<(u64, &Value)> {
    match value {
        Value::Described(d) => match &d.descriptor {
            Descriptor::Code(code) => Some((*code, &d.value)),
            Descriptor::Name(name) => {
                let code = match name.as_str() {
                    "amqp:disposition:list" => 0x15,
                    "amqp:error:list" => 0x1d,
                    "amqp:accepted:list" => 0x24,
                    "amqp:rejected:list" => 0x25,
                    "amqp:released:list" => 0x26,
                    "amqp:modified:list" => 0x27,
                    _ => return None,
                };
                Some((code, &d.value))
            }
        },
        _ => None,
    }
}

fn list(value: &Value) -> &[Value] {
    match value {
        Value::List(items) => items,
        _ => &[],
    }
}

fn as_u32(value: Option<&Value>) -> Option<u32> {
    match value? {
        Value::Uint(v) => Some(*v),
        Value::Ulong(v) => u32::try_from(*v).ok(),
        Value::Int(v) => u32::try_from(*v).ok(),
        Value::Long(v) => u32::try_from(*v).ok(),
        Value::Ushort(v) => Some(u32::from(*v)),
        Value::Ubyte(v) => Some(u32::from(*v)),
        _ => None,
    }
}

fn as_bool(value: Option<&Value>) -> Option<bool> {
    match value? {
        Value::Bool(b) => Some(*b),
        _ => None,
    }
}

fn as_text(value: Option<&Value>) -> Option<String> {
    match value? {
        Value::String(s) => Some(s.clone()),
        Value::Symbol(s) => Some(s.as_str().to_string()),
        _ => None,
    }
}

/// A map whose keys may be strings or symbols, as fields (symbol keys).
fn fields(value: Option<&Value>) -> Option<Fields> {
    let Value::Map(map) = value? else { return None };
    let mut out = OrderedMap::new();
    for (k, v) in map.iter() {
        if let Some(key) = as_text(Some(k)) {
            out.insert(Symbol::from(key), v.clone());
        }
    }
    Some(out)
}

fn error(value: Option<&Value>) -> Option<Error> {
    let (0x1d, body) = described(value?)? else { return None };
    let items = list(body);
    let condition = as_text(items.first())?;
    Some(Error {
        condition: ErrorCondition::Custom(Symbol::from(condition)),
        description: as_text(items.get(1)),
        info: fields(items.get(2)).map(Into::into),
    })
}

fn state(value: Option<&Value>) -> Option<DeliveryState> {
    let (code, body) = described(value?)?;
    let items = list(body);
    match code {
        0x24 => Some(DeliveryState::Accepted(Accepted {})),
        0x25 => Some(DeliveryState::Rejected(Rejected {
            error: error(items.first()),
        })),
        0x26 => Some(DeliveryState::Released(Released {})),
        0x27 => Some(DeliveryState::Modified(Modified {
            delivery_failed: as_bool(items.first()),
            undeliverable_here: as_bool(items.get(1)),
            message_annotations: fields(items.get(2)),
        })),
        _ => None,
    }
}

/// Decodes a frame body that the strict decoder refused, for the performatives clients are
/// known to send loosely.
pub fn performative(body: &Bytes) -> Option<Performative> {
    let value: Value = serde_amqp::from_slice(body).ok()?;
    let (0x15, fields) = described(&value)? else {
        return None;
    };
    let items = list(fields);
    Some(Performative::Disposition(Disposition {
        role: if as_bool(items.first()).unwrap_or(false) {
            Role::Receiver
        } else {
            Role::Sender
        },
        first: as_u32(items.get(1))?,
        last: as_u32(items.get(2)),
        settled: as_bool(items.get(3)).unwrap_or(false),
        state: state(items.get(4)),
        batchable: as_bool(items.get(5)).unwrap_or(false),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dead_letter_with_string_keys_decodes() {
        // What the JavaScript SDK sends to dead-letter delivery 0.
        let hex = "005315d0000000950000000541434342005325d0000000850000000100531dd00000007900000003a319636f6d2e6d6963726f736f66743a646561642d6c657474657240d10000005400000004a110446561644c6574746572526561736f6ea108426164496e707574a11a446561644c65747465724572726f724465736372697074696f6ea11563757272656e6379206973206c6f7765722063617365";
        let bytes: Vec<u8> = (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect();
        let Some(Performative::Disposition(d)) = performative(&Bytes::from(bytes)) else {
            panic!("not decoded")
        };
        assert_eq!(d.role, Role::Receiver);
        assert_eq!((d.first, d.last, d.settled), (0, Some(0), false));
        let Some(DeliveryState::Rejected(Rejected { error: Some(e) })) = d.state else {
            panic!("not rejected")
        };
        let info = e.info.unwrap();
        assert_eq!(
            info.get(&Symbol::from("DeadLetterReason")),
            Some(&Value::String("BadInput".into()))
        );
    }
}
