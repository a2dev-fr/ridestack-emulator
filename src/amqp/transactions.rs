//! Local transactions, as the .NET SDK uses them through `TransactionScope`: a coordinator
//! link declares and discharges transactions, and sends and settlements that carry a
//! transaction id wait in it. A commit applies them together; a rollback drops them (the
//! messages keep their locks, as on Azure).

use std::collections::HashMap;
use std::sync::Arc;

use fe2o3_amqp_types::messaging::{AmqpValue, Body};
use fe2o3_amqp_types::primitives::SimpleValue;
use serde_amqp::descriptor::Descriptor;
use serde_amqp::Value;
use uuid::Uuid;

use crate::broker::{AmqpMessage, Broker, Entity, Outcome, Queue};

const DECLARE: u64 = 0x31;
const DISCHARGE: u64 = 0x32;

/// What a client asks of the coordinator.
#[derive(Debug, PartialEq)]
pub enum Control {
    Declare,
    Discharge { txn_id: Vec<u8>, fail: bool },
}

fn is(descriptor: &Descriptor, code: u64, name: &str) -> bool {
    match descriptor {
        Descriptor::Code(c) => *c == code,
        Descriptor::Name(n) => n.as_str() == name,
    }
}

/// Reads a `declare` or `discharge` from a message sent to the coordinator.
pub fn control(message: &AmqpMessage) -> Result<Control, String> {
    let Body::Value(AmqpValue(Value::Described(described))) = &message.body else {
        return Err("The coordinator expects a declare or a discharge.".into());
    };
    if is(&described.descriptor, DECLARE, "amqp:declare:list") {
        return Ok(Control::Declare);
    }
    if !is(&described.descriptor, DISCHARGE, "amqp:discharge:list") {
        return Err("The coordinator expects a declare or a discharge.".into());
    }
    let Value::List(fields) = &described.value else {
        return Err("A discharge is a list.".into());
    };
    let txn_id = match fields.first() {
        Some(Value::Binary(id)) => id.to_vec(),
        _ => return Err("A discharge needs a transaction id.".into()),
    };
    let fail = matches!(fields.get(1), Some(Value::Bool(true)));
    Ok(Control::Discharge { txn_id, fail })
}

pub struct Settlement {
    pub queue: Arc<Queue>,
    pub token: Uuid,
    pub outcome: Outcome,
    pub changes: Vec<(String, SimpleValue)>,
}

#[derive(Default)]
struct Transaction {
    /// The top-level entity (queue or topic) the transaction works on, and the AMQP session
    /// its first operation came on.
    entity: Option<(String, u16)>,
    /// The partition key of its sends to partitioned entities, which they all share.
    partition: Option<String>,
    sends: Vec<(Entity, AmqpMessage)>,
    settlements: Vec<Settlement>,
}

impl Transaction {
    /// Service Bus keeps a transaction to one top-level entity. Other entities are reached
    /// through it (send-via): over the AMQP session of the first operation, as .NET does with
    /// `EnableCrossEntityTransactions`, or by a link naming it as its via entity.
    fn claim(&mut self, scope: &str, channel: u16) -> Result<(), StageError> {
        let scope = top_level(scope);
        match &self.entity {
            Some((entity, first)) if *entity != scope && *first != channel => {
                Err(StageError::CrossEntity(entity.clone()))
            }
            Some(_) => Ok(()),
            None => {
                self.entity = Some((scope, channel));
                Ok(())
            }
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum StageError {
    Unknown,
    /// The transaction already works on another entity.
    CrossEntity(String),
    /// Its sends to partitioned entities use another partition key.
    OtherPartition(String),
}

/// The queue or topic an entity path belongs to: a subscription to its topic, a dead-letter
/// queue to its queue.
pub fn top_level(path: &str) -> String {
    let lower = crate::broker::entity_path(path).to_ascii_lowercase();
    let lower = lower.strip_suffix("/$deadletterqueue").unwrap_or(&lower).to_string();
    match lower.find("/subscriptions/") {
        Some(at) => lower[..at].to_string(),
        None => lower,
    }
}

/// The open transactions of one connection.
#[derive(Default)]
pub struct Transactions {
    next: u64,
    open: HashMap<Vec<u8>, Transaction>,
}

impl Transactions {
    pub fn declare(&mut self) -> Vec<u8> {
        self.next += 1;
        let id = self.next.to_be_bytes().to_vec();
        self.open.insert(id.clone(), Transaction::default());
        id
    }

    pub fn is_open(&self, txn_id: &[u8]) -> bool {
        self.open.contains_key(txn_id)
    }

    /// False when the transaction is not open.
    /// Holds a send for the commit; `scope` is the entity the link sends through (the
    /// send-via entity, or the target itself).
    pub fn stage_send(
        &mut self,
        txn_id: &[u8],
        scope: &str,
        channel: u16,
        target: Entity,
        message: AmqpMessage,
    ) -> Result<(), StageError> {
        let t = self.open.get_mut(txn_id).ok_or(StageError::Unknown)?;
        let partition = crate::broker::transaction_partition(&target, &message);
        if let (Some(held), Some(key)) = (&t.partition, &partition) {
            if held != key {
                return Err(StageError::OtherPartition(held.clone()));
            }
        }
        t.claim(scope, channel)?;
        if t.partition.is_none() {
            t.partition = partition;
        }
        t.sends.push((target, message));
        Ok(())
    }

    /// Holds a settlement for the commit; gives it back when it can't be held.
    pub fn stage_settlement(
        &mut self,
        txn_id: &[u8],
        channel: u16,
        settlement: Settlement,
    ) -> Result<(), Box<(Settlement, StageError)>> {
        let Some(t) = self.open.get_mut(txn_id) else {
            return Err(Box::new((settlement, StageError::Unknown)));
        };
        if let Err(e) = t.claim(&settlement.queue.name, channel) {
            return Err(Box::new((settlement, e)));
        }
        t.settlements.push(settlement);
        Ok(())
    }

    /// Commits (`fail` false) or rolls back a transaction; false when it is not open. Sends
    /// were checked when they were staged, so a commit only fails on an entity changed since.
    pub fn discharge(&mut self, broker: &Broker, txn_id: &[u8], fail: bool, now: i64) -> bool {
        let Some(transaction) = self.open.remove(txn_id) else {
            return false;
        };
        if fail {
            return true;
        }
        for s in transaction.settlements {
            s.queue.settle(&s.token, s.outcome, &s.changes, now);
        }
        for (target, message) in transaction.sends {
            if let Err(e) = broker.send(&target, message, now) {
                tracing::warn!("a transactional send to {} failed at commit: {e:?}", target.name());
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::EntityProperties;
    use fe2o3_amqp_types::messaging::Message;
    use serde_amqp::described::Described;
    use serde_amqp::primitives::Binary;

    fn body(value: Value) -> AmqpMessage {
        Message {
            header: None,
            delivery_annotations: None,
            message_annotations: None,
            properties: None,
            application_properties: None,
            body: Body::Value(AmqpValue(value)),
            footer: None,
        }
    }

    fn described(code: u64, items: Vec<Value>) -> Value {
        Value::Described(Box::new(Described {
            descriptor: Descriptor::Code(code),
            value: Value::List(items),
        }))
    }

    #[test]
    fn a_transaction_keeps_to_one_top_level_entity() {
        assert_eq!(top_level("sb://h/Orders"), "orders");
        assert_eq!(top_level("events/Subscriptions/audit"), "events");
        assert_eq!(top_level("orders/$DeadLetterQueue"), "orders");
        let broker = Broker::new(EntityProperties::default(), false);
        let a = broker.create_queue("a", EntityProperties::default(), 0).unwrap();
        let b = broker.create_queue("b", EntityProperties::default(), 0).unwrap();
        let mut txns = Transactions::default();
        let t = txns.declare();
        let m = || body(Value::Null);
        txns.stage_send(&t, "a", 1, Entity::Queue(a.clone()), m()).unwrap();
        assert_eq!(
            txns.stage_send(&t, "b", 2, Entity::Queue(b.clone()), m()),
            Err(StageError::CrossEntity("a".into())),
            "another entity on another session"
        );
        // Through a: a send-via link, or the session of the first operation.
        txns.stage_send(&t, "a", 2, Entity::Queue(b.clone()), m()).unwrap();
        txns.stage_send(&t, "b", 1, Entity::Queue(b.clone()), m()).unwrap();
        assert_eq!(
            txns.stage_send(b"nope", "a", 1, Entity::Queue(a), m()),
            Err(StageError::Unknown)
        );
        assert!(txns.discharge(&broker, &t, false, 0));
        assert_eq!(b.active_count(), 2);
    }

    #[test]
    fn a_transaction_keeps_to_one_partition_key_on_partitioned_entities() {
        use fe2o3_amqp_types::messaging::annotations::OwnedKey;
        use fe2o3_amqp_types::messaging::MessageAnnotations;
        let broker = Broker::new(EntityProperties::default(), false);
        let props = EntityProperties {
            enable_partitioning: true,
            ..Default::default()
        };
        let q = broker.create_queue("p", props, 0).unwrap();
        let keyed = |key: &str| {
            let mut m = body(Value::Null);
            let mut a = MessageAnnotations(Default::default());
            a.0.insert(
                OwnedKey::Symbol(fe2o3_amqp_types::primitives::Symbol::from("x-opt-partition-key")),
                Value::String(key.into()),
            );
            m.message_annotations = Some(a);
            m
        };
        let mut txns = Transactions::default();
        let t = txns.declare();
        txns.stage_send(&t, "p", 0, Entity::Queue(q.clone()), keyed("k1"))
            .unwrap();
        txns.stage_send(&t, "p", 0, Entity::Queue(q.clone()), keyed("k1"))
            .unwrap();
        assert_eq!(
            txns.stage_send(&t, "p", 0, Entity::Queue(q.clone()), keyed("k2")),
            Err(StageError::OtherPartition("k1".into()))
        );
    }

    #[test]
    fn reads_declare_and_discharge() {
        assert_eq!(control(&body(described(DECLARE, vec![]))), Ok(Control::Declare));
        let discharge = described(
            DISCHARGE,
            vec![Value::Binary(Binary::from(vec![1, 2])), Value::Bool(true)],
        );
        assert_eq!(
            control(&body(discharge)),
            Ok(Control::Discharge {
                txn_id: vec![1, 2],
                fail: true
            })
        );
        assert!(control(&body(Value::String("x".into()))).is_err());
    }

    #[test]
    fn a_commit_applies_everything_and_a_rollback_nothing() {
        let broker = Broker::new(EntityProperties::default(), false);
        let q = broker.create_queue("q", EntityProperties::default(), 0).unwrap();
        q.enqueue(body(Value::String("in".into())), 0);
        let locked = q.lock_next(0).unwrap();
        let mut txns = Transactions::default();

        let rollback = txns.declare();
        assert!(txns
            .stage_send(
                &rollback,
                "q",
                0,
                Entity::Queue(q.clone()),
                body(Value::String("lost".into()))
            )
            .is_ok());
        let settlement = Settlement {
            queue: q.clone(),
            token: locked.token,
            outcome: Outcome::Complete,
            changes: Vec::new(),
        };
        assert!(txns.stage_settlement(&rollback, 0, settlement).is_ok());
        assert!(txns.discharge(&broker, &rollback, true, 0));
        assert_eq!(q.active_count(), 1, "nothing applied, the lock is still held");

        let commit = txns.declare();
        assert_ne!(commit, rollback);
        txns.stage_send(
            &commit,
            "q",
            0,
            Entity::Queue(q.clone()),
            body(Value::String("out".into())),
        )
        .unwrap();
        let settlement = Settlement {
            queue: q.clone(),
            token: locked.token,
            outcome: Outcome::Complete,
            changes: Vec::new(),
        };
        assert!(txns.stage_settlement(&commit, 0, settlement).is_ok());
        assert_eq!(q.active_count(), 1, "staged only");
        assert!(txns.discharge(&broker, &commit, false, 0));
        let left = q.peek(0, 10, 0);
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].sequence_number, 2);
        assert!(!txns.discharge(&broker, &commit, false, 0), "already discharged");
    }
}
