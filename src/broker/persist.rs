//! Saving the broker to a file and loading it back: queues, topics and subscriptions with
//! their settings and rules, messages (active, deferred, scheduled, dead-lettered), sequence
//! numbers and session states. Locks are not kept: a message locked when the broker was saved
//! is available again after a load, with its delivery count.
//!
//! The file is a `Snapshot` in JSON (message bodies in base64, as their AMQP encoding), written
//! to a temporary file then renamed over the previous one, so a crash leaves the last complete
//! save. Fields added later default when an older file lacks them.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};

use super::{
    Broker, EntityProperties, EntityStatus, MessageState, Queue, Rule, SessionInfo, StoredMessage, Subscription,
};
use crate::amqp::message;
use crate::filter::{CorrelationFilter, Filter, SqlAction, Val};

const FORMAT: u32 = 2;

#[derive(Serialize, Deserialize)]
struct Snapshot {
    format: u32,
    created_at_ms: i64,
    queues: Vec<QueueSnap>,
    topics: Vec<TopicSnap>,
}

#[derive(Serialize, Deserialize)]
struct MetaSnap {
    properties: PropertiesSnap,
    created_at_ms: i64,
    updated_at_ms: i64,
    accessed_at_ms: i64,
    /// Duplicate detection history: message id, sent at.
    #[serde(default)]
    recent_ids: Vec<(String, i64)>,
}

#[derive(Serialize, Deserialize)]
struct PropertiesSnap {
    lock_duration: i64,
    max_delivery_count: u32,
    default_message_time_to_live: i64,
    auto_delete_on_idle: i64,
    duplicate_detection_history_time_window: i64,
    max_size_in_megabytes: u64,
    max_message_size_in_kilobytes: u64,
    requires_duplicate_detection: bool,
    requires_session: bool,
    dead_lettering_on_message_expiration: bool,
    dead_lettering_on_filter_evaluation_exceptions: bool,
    enable_batched_operations: bool,
    enable_partitioning: bool,
    enable_express: bool,
    support_ordering: bool,
    status: String,
    forward_to: Option<String>,
    forward_dead_lettered_messages_to: Option<String>,
    user_metadata: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct StoreSnap {
    next_sequence: i64,
    messages: Vec<MessageSnap>,
    sessions: Vec<SessionSnap>,
}

#[derive(Serialize, Deserialize)]
struct MessageSnap {
    sequence_number: i64,
    enqueued_sequence_number: i64,
    enqueued_at_ms: i64,
    delivery_count: u32,
    expires_at_ms: Option<i64>,
    dead_letter_source: Option<String>,
    state: u8,
    #[serde(with = "crate::base64::bytes")]
    body: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct SessionSnap {
    id: String,
    #[serde(with = "crate::base64::bytes")]
    state: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct QueueSnap {
    name: String,
    meta: MetaSnap,
    store: StoreSnap,
    dead_letter: StoreSnap,
}

#[derive(Serialize, Deserialize)]
struct TopicSnap {
    name: String,
    meta: MetaSnap,
    next_sequence: i64,
    scheduled: Vec<ScheduledSnap>,
    subscriptions: Vec<SubscriptionSnap>,
}

#[derive(Serialize, Deserialize)]
struct ScheduledSnap {
    sequence_number: i64,
    at_ms: i64,
    #[serde(with = "crate::base64::bytes")]
    body: Vec<u8>,
}

#[derive(Serialize, Deserialize)]
struct SubscriptionSnap {
    name: String,
    meta: MetaSnap,
    store: StoreSnap,
    dead_letter: StoreSnap,
    rules: Vec<RuleSnap>,
}

/// `kind`: 0 true, 1 false, 2 SQL (`sql`), 3 correlation.
#[derive(Serialize, Deserialize)]
struct RuleSnap {
    name: String,
    kind: u8,
    sql: String,
    correlation: Option<CorrelationSnap>,
    action: Option<String>,
    created_at_ms: i64,
    /// Added after the first format: absent from older files.
    #[serde(default)]
    parameters: Vec<PropertySnap>,
    #[serde(default)]
    action_parameters: Vec<PropertySnap>,
}

#[derive(Serialize, Deserialize)]
struct CorrelationSnap {
    correlation_id: Option<String>,
    message_id: Option<String>,
    to: Option<String>,
    reply_to: Option<String>,
    label: Option<String>,
    session_id: Option<String>,
    reply_to_session_id: Option<String>,
    content_type: Option<String>,
    properties: Vec<PropertySnap>,
}

/// `kind`: 0 null, 1 boolean, 2 integer, 3 float, 4 string; the value as text.
#[derive(Serialize, Deserialize)]
struct PropertySnap {
    key: String,
    kind: u8,
    text: String,
}

// --- Saving ---

fn properties_snap(p: &EntityProperties) -> PropertiesSnap {
    PropertiesSnap {
        lock_duration: p.lock_duration,
        max_delivery_count: p.max_delivery_count,
        default_message_time_to_live: p.default_message_time_to_live,
        auto_delete_on_idle: p.auto_delete_on_idle,
        duplicate_detection_history_time_window: p.duplicate_detection_history_time_window,
        max_size_in_megabytes: p.max_size_in_megabytes,
        max_message_size_in_kilobytes: p.max_message_size_in_kilobytes,
        requires_duplicate_detection: p.requires_duplicate_detection,
        requires_session: p.requires_session,
        dead_lettering_on_message_expiration: p.dead_lettering_on_message_expiration,
        dead_lettering_on_filter_evaluation_exceptions: p.dead_lettering_on_filter_evaluation_exceptions,
        enable_batched_operations: p.enable_batched_operations,
        enable_partitioning: p.enable_partitioning,
        enable_express: p.enable_express,
        support_ordering: p.support_ordering,
        status: p.status.as_str().to_string(),
        forward_to: p.forward_to.clone(),
        forward_dead_lettered_messages_to: p.forward_dead_lettered_messages_to.clone(),
        user_metadata: p.user_metadata.clone(),
    }
}

fn meta_snap(meta: &super::EntityMeta) -> MetaSnap {
    MetaSnap {
        properties: properties_snap(&meta.properties()),
        created_at_ms: meta.created_at_ms,
        updated_at_ms: meta.updated_at_ms(),
        accessed_at_ms: meta.accessed_at_ms(),
        recent_ids: meta.recent_ids(),
    }
}

fn message_snap(m: &StoredMessage) -> Option<MessageSnap> {
    Some(MessageSnap {
        sequence_number: m.sequence_number,
        enqueued_sequence_number: m.enqueued_sequence_number,
        enqueued_at_ms: m.enqueued_at_ms,
        delivery_count: m.delivery_count,
        expires_at_ms: m.expires_at_ms,
        dead_letter_source: m.dead_letter_source.clone(),
        state: m.state as u8,
        body: message::encode(&m.message).ok()?,
    })
}

fn store_snap(queue: &Queue) -> StoreSnap {
    let store = queue.store.lock().unwrap();
    let mut messages: Vec<MessageSnap> = store
        .available
        .values()
        .chain(store.locked.values().map(|(_, m)| m))
        .chain(store.scheduled.values())
        .chain(store.deferred.values())
        .filter_map(message_snap)
        .collect();
    messages.sort_by_key(|m| m.sequence_number);
    let mut sessions: Vec<SessionSnap> = store
        .sessions
        .iter()
        .filter_map(|(id, info)| {
            Some(SessionSnap {
                id: id.clone(),
                state: info.state.clone()?,
            })
        })
        .collect();
    sessions.sort_by(|a, b| a.id.cmp(&b.id));
    StoreSnap {
        next_sequence: store.next_sequence,
        messages,
        sessions,
    }
}

fn dead_letter_snap(queue: &Queue) -> StoreSnap {
    match queue.dead_letter_queue() {
        Some(dlq) => store_snap(dlq),
        None => StoreSnap {
            next_sequence: 1,
            messages: Vec::new(),
            sessions: Vec::new(),
        },
    }
}

fn val_snap(key: &str, value: &Val) -> PropertySnap {
    let (kind, text) = match value {
        Val::Null => (0, String::new()),
        Val::Bool(b) => (1, b.to_string()),
        Val::Int(i) => (2, i.to_string()),
        Val::Float(f) => (3, f.to_string()),
        Val::Str(s) => (4, s.clone()),
    };
    PropertySnap {
        key: key.to_string(),
        kind,
        text,
    }
}

fn rule_snap(rule: &Rule) -> RuleSnap {
    let (kind, sql, correlation) = match &rule.filter {
        Filter::True => (0, String::new(), None),
        Filter::False => (1, String::new(), None),
        Filter::Sql(f) => (2, f.expression.clone(), None),
        Filter::Correlation(f) => (
            3,
            String::new(),
            Some(CorrelationSnap {
                correlation_id: f.correlation_id.clone(),
                message_id: f.message_id.clone(),
                to: f.to.clone(),
                reply_to: f.reply_to.clone(),
                label: f.label.clone(),
                session_id: f.session_id.clone(),
                reply_to_session_id: f.reply_to_session_id.clone(),
                content_type: f.content_type.clone(),
                properties: f.properties.iter().map(|(k, v)| val_snap(k, v)).collect(),
            }),
        ),
    };
    RuleSnap {
        name: rule.name.clone(),
        kind,
        sql,
        correlation,
        action: rule.action.as_ref().map(|a| a.expression.clone()),
        parameters: match &rule.filter {
            Filter::Sql(f) => f.parameters.iter().map(|(k, v)| val_snap(k, v)).collect(),
            _ => Vec::new(),
        },
        action_parameters: rule
            .action
            .iter()
            .flat_map(|a| a.parameters.iter().map(|(k, v)| val_snap(k, v)))
            .collect(),
        created_at_ms: rule.created_at_ms,
    }
}

fn subscription_snap(s: &Subscription) -> SubscriptionSnap {
    SubscriptionSnap {
        name: s.name.clone(),
        meta: meta_snap(s.meta()),
        store: store_snap(&s.queue),
        dead_letter: dead_letter_snap(&s.queue),
        rules: s.rules().iter().map(rule_snap).collect(),
    }
}

fn snapshot(broker: &Broker) -> Snapshot {
    Snapshot {
        format: FORMAT,
        created_at_ms: broker.created_at_ms,
        queues: broker
            .queues()
            .iter()
            .map(|q| QueueSnap {
                name: q.name.clone(),
                meta: meta_snap(&q.meta),
                store: store_snap(q),
                dead_letter: dead_letter_snap(q),
            })
            .collect(),
        topics: broker
            .topics()
            .iter()
            .map(|t| {
                let scheduled = t
                    .scheduled
                    .lock()
                    .unwrap()
                    .iter()
                    .filter_map(|(seq, (at, m))| {
                        Some(ScheduledSnap {
                            sequence_number: *seq,
                            at_ms: *at,
                            body: message::encode(m).ok()?,
                        })
                    })
                    .collect();
                TopicSnap {
                    name: t.name.clone(),
                    meta: meta_snap(&t.meta),
                    next_sequence: t.next_sequence.load(std::sync::atomic::Ordering::Relaxed),
                    scheduled,
                    subscriptions: t.subscriptions().iter().map(|s| subscription_snap(s)).collect(),
                }
            })
            .collect(),
    }
}

/// Writes the broker to `path`, through a temporary file next to it.
pub fn save(broker: &Broker, path: &Path) -> Result<()> {
    // The periodic save and the one at stop share the temporary file: one at a time.
    static SAVING: std::sync::Mutex<()> = std::sync::Mutex::new(());
    let _one_at_a_time = SAVING.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let bytes = serde_json::to_vec(&snapshot(broker)).context("encoding the broker state")?;
    let temporary = path.with_extension("tmp");
    std::fs::write(&temporary, &bytes).with_context(|| format!("writing {}", temporary.display()))?;
    std::fs::rename(&temporary, path).with_context(|| format!("replacing {}", path.display()))?;
    Ok(())
}

// --- Loading ---

fn properties_from(p: &PropertiesSnap) -> Result<EntityProperties> {
    Ok(EntityProperties {
        lock_duration: p.lock_duration,
        max_delivery_count: p.max_delivery_count,
        default_message_time_to_live: p.default_message_time_to_live,
        auto_delete_on_idle: p.auto_delete_on_idle,
        duplicate_detection_history_time_window: p.duplicate_detection_history_time_window,
        max_size_in_megabytes: p.max_size_in_megabytes,
        max_message_size_in_kilobytes: p.max_message_size_in_kilobytes,
        requires_duplicate_detection: p.requires_duplicate_detection,
        requires_session: p.requires_session,
        dead_lettering_on_message_expiration: p.dead_lettering_on_message_expiration,
        dead_lettering_on_filter_evaluation_exceptions: p.dead_lettering_on_filter_evaluation_exceptions,
        enable_batched_operations: p.enable_batched_operations,
        enable_partitioning: p.enable_partitioning,
        enable_express: p.enable_express,
        support_ordering: p.support_ordering,
        status: EntityStatus::parse(&p.status).with_context(|| format!("unknown status {}", p.status))?,
        forward_to: p.forward_to.clone(),
        forward_dead_lettered_messages_to: p.forward_dead_lettered_messages_to.clone(),
        user_metadata: p.user_metadata.clone(),
    })
}

fn restore_times(meta: &super::EntityMeta, snap: &MetaSnap) {
    use std::sync::atomic::Ordering::Relaxed;
    meta.updated_at_ms.store(snap.updated_at_ms, Relaxed);
    meta.accessed_at_ms.store(snap.accessed_at_ms, Relaxed);
    meta.recent_ids.lock().unwrap().extend(snap.recent_ids.iter().cloned());
}

fn restore_store(queue: &Queue, snap: StoreSnap) -> Result<()> {
    let mut store = queue.store.lock().unwrap();
    store.next_sequence = snap.next_sequence;
    for m in snap.messages {
        let state = match m.state {
            1 => MessageState::Deferred,
            2 => MessageState::Scheduled,
            _ => MessageState::Active,
        };
        let stored = StoredMessage {
            sequence_number: m.sequence_number,
            enqueued_sequence_number: m.enqueued_sequence_number,
            enqueued_at_ms: m.enqueued_at_ms,
            delivery_count: m.delivery_count,
            expires_at_ms: m.expires_at_ms,
            dead_letter_source: m.dead_letter_source,
            size: m.body.len(),
            state,
            message: message::decode(&m.body)?,
        };
        store.bytes += stored.size;
        let map = match state {
            MessageState::Active => &mut store.available,
            MessageState::Deferred => &mut store.deferred,
            MessageState::Scheduled => &mut store.scheduled,
        };
        map.insert(stored.sequence_number, stored);
    }
    for s in snap.sessions {
        store.sessions.insert(
            s.id,
            SessionInfo {
                state: Some(s.state),
                lock: None,
            },
        );
    }
    Ok(())
}

fn restore_queue_and_dead_letter(queue: &Queue, store: StoreSnap, dead_letter: StoreSnap) -> Result<()> {
    restore_store(queue, store)?;
    if let Some(dlq) = queue.dead_letter_queue() {
        restore_store(dlq, dead_letter)?;
    }
    Ok(())
}

fn val_from(p: &PropertySnap) -> Result<Val> {
    Ok(match p.kind {
        0 => Val::Null,
        1 => Val::Bool(p.text == "true"),
        2 => Val::Int(p.text.parse()?),
        3 => Val::Float(p.text.parse()?),
        _ => Val::Str(p.text.clone()),
    })
}

fn parameters_from(snaps: &[PropertySnap]) -> Result<crate::filter::Parameters> {
    snaps.iter().map(|p| Ok((p.key.clone(), val_from(p)?))).collect()
}

fn rule_from(r: RuleSnap) -> Result<Rule> {
    let filter = match r.kind {
        0 => Filter::True,
        1 => Filter::False,
        2 => Filter::sql_with(&r.sql, parameters_from(&r.parameters)?).map_err(anyhow::Error::msg)?,
        _ => {
            let c = r.correlation.context("a correlation rule without its filter")?;
            Filter::Correlation(CorrelationFilter {
                correlation_id: c.correlation_id,
                message_id: c.message_id,
                to: c.to,
                reply_to: c.reply_to,
                label: c.label,
                session_id: c.session_id,
                reply_to_session_id: c.reply_to_session_id,
                content_type: c.content_type,
                properties: c
                    .properties
                    .iter()
                    .map(|p| Ok((p.key.clone(), val_from(p)?)))
                    .collect::<Result<_>>()?,
            })
        }
    };
    Ok(Rule {
        name: r.name,
        filter,
        action: r
            .action
            .map(|a| -> Result<SqlAction> {
                SqlAction::parse_with(&a, parameters_from(&r.action_parameters)?).map_err(anyhow::Error::msg)
            })
            .transpose()
            .map_err(anyhow::Error::msg)?,
        created_at_ms: r.created_at_ms,
    })
}

/// Reads a broker written by `save`; `defaults` and `auto_create` are this run's.
pub fn load(path: &Path, defaults: EntityProperties, auto_create: bool) -> Result<Broker> {
    let bytes = std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    let snap: Snapshot = serde_json::from_slice(&bytes).context("decoding the broker state")?;
    if snap.format != FORMAT {
        bail!("unknown state format {}", snap.format);
    }
    let mut broker = Broker::new(defaults, auto_create);
    broker.created_at_ms = snap.created_at_ms;
    for q in snap.queues {
        let queue = broker
            .create_queue(&q.name, properties_from(&q.meta.properties)?, q.meta.created_at_ms)
            .map_err(|e| anyhow::anyhow!("queue {}: {e:?}", q.name))?;
        restore_times(&queue.meta, &q.meta);
        restore_queue_and_dead_letter(&queue, q.store, q.dead_letter)?;
    }
    for t in snap.topics {
        let topic = broker
            .create_topic(&t.name, properties_from(&t.meta.properties)?, t.meta.created_at_ms)
            .map_err(|e| anyhow::anyhow!("topic {}: {e:?}", t.name))?;
        restore_times(&topic.meta, &t.meta);
        topic
            .next_sequence
            .store(t.next_sequence, std::sync::atomic::Ordering::Relaxed);
        {
            let mut scheduled = topic.scheduled.lock().unwrap();
            for s in t.scheduled {
                scheduled.insert(s.sequence_number, (s.at_ms, message::decode(&s.body)?));
            }
        }
        for s in t.subscriptions {
            let subscription = topic
                .create_subscription(
                    &s.name,
                    properties_from(&s.meta.properties)?,
                    None,
                    s.meta.created_at_ms,
                )
                .map_err(|e| anyhow::anyhow!("subscription {}/{}: {e:?}", t.name, s.name))?;
            restore_times(subscription.meta(), &s.meta);
            restore_queue_and_dead_letter(&subscription.queue, s.store, s.dead_letter)?;
            let mut rules = subscription.rules.lock().unwrap();
            rules.clear();
            for r in s.rules {
                let rule = rule_from(r)?;
                rules.insert(rule.name.to_ascii_lowercase(), rule);
            }
        }
    }
    Ok(broker)
}

/// Saves the broker whenever it changed, at most once a second.
pub async fn keep_saved(broker: Arc<Broker>, path: PathBuf) {
    let mut saved = broker.version();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tick.tick().await;
        let version = broker.version();
        if version == saved {
            continue;
        }
        let (b, p) = (broker.clone(), path.clone());
        match tokio::task::spawn_blocking(move || save(&b, &p)).await {
            Ok(Ok(())) => saved = version,
            Ok(Err(e)) => tracing::warn!("could not save the broker state: {e:#}"),
            Err(e) => tracing::warn!("could not save the broker state: {e}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::{scheduled_time, Entity, Outcome, TICKS_PER_MS};
    use super::*;
    use fe2o3_amqp_types::messaging::annotations::OwnedKey;
    use fe2o3_amqp_types::messaging::{
        AmqpValue, ApplicationProperties, Body, Message, MessageAnnotations, Properties,
    };
    use fe2o3_amqp_types::primitives::{SimpleValue, Symbol, Timestamp};
    use serde_amqp::Value;

    fn message(text: &str, kind: &str, session: Option<&str>) -> crate::broker::AmqpMessage {
        let mut props = ApplicationProperties(Default::default());
        props.0.insert("MessageType".into(), SimpleValue::String(kind.into()));
        Message {
            header: None,
            delivery_annotations: None,
            message_annotations: None,
            properties: Some(Properties {
                group_id: session.map(Into::into),
                ..Default::default()
            }),
            application_properties: Some(props),
            body: Body::Value(AmqpValue(Value::String(text.into()))),
            footer: None,
        }
    }

    fn scheduled(text: &str, at: i64) -> crate::broker::AmqpMessage {
        let mut m = message(text, "Later", None);
        let mut a = MessageAnnotations(Default::default());
        a.0.insert(
            OwnedKey::Symbol(Symbol::from("x-opt-scheduled-enqueue-time")),
            Value::Timestamp(Timestamp::from_milliseconds(at)),
        );
        m.message_annotations = Some(a);
        m
    }

    fn body(m: &StoredMessage) -> String {
        match &m.message.body {
            Body::Value(AmqpValue(Value::String(s))) => s.clone(),
            _ => String::new(),
        }
    }

    #[test]
    fn a_saved_broker_loads_back_with_everything_but_locks() {
        let far = now_ms_plus(3_600_000);
        let b = Broker::new(EntityProperties::default(), false);
        let props = EntityProperties {
            lock_duration: 30_000 * TICKS_PER_MS,
            max_delivery_count: 4,
            user_metadata: Some("kept".into()),
            ..Default::default()
        };
        let q = b.create_queue("orders", props.clone(), 1_000).unwrap();
        for text in ["a", "b", "c", "d"] {
            b.send(&Entity::Queue(q.clone()), message(text, "Order", None), 2_000)
                .unwrap();
        }
        b.send(&Entity::Queue(q.clone()), scheduled("later", far), 2_000)
            .unwrap();
        let first = q.lock_next(3_000).unwrap();
        q.dead_letter(&first.token, Some("Bad".into()), None, 3_000);
        let second = q.lock_next(3_000).unwrap();
        q.settle(&second.token, Outcome::Defer, &[], 3_000);
        let _held = q.lock_next(3_000).unwrap();

        let sessions = b
            .create_queue(
                "work",
                EntityProperties {
                    requires_session: true,
                    ..Default::default()
                },
                1_000,
            )
            .unwrap();
        b.send(&Entity::Queue(sessions.clone()), message("s1", "Job", Some("s")), 2_000)
            .unwrap();
        sessions.set_session_state("s", Some(b"state".to_vec()));
        sessions.accept_session(Some("s"), uuid::Uuid::new_v4(), 2_000).unwrap();

        let topic = b.create_topic("events", EntityProperties::default(), 1_000).unwrap();
        let sub = topic
            .create_subscription("shipments", EntityProperties::default(), None, 1_000)
            .unwrap();
        sub.delete_rule("$Default").unwrap();
        sub.create_rule(Rule {
            name: "shipments".into(),
            filter: Filter::sql("MessageType LIKE '%Shipment%'").unwrap(),
            action: Some(SqlAction::parse("SET seen = 1").unwrap()),
            created_at_ms: 1_500,
        })
        .unwrap();
        let mut correlation = CorrelationFilter {
            label: Some("x".into()),
            ..Default::default()
        };
        correlation.properties.insert("n".into(), Val::Int(5));
        sub.create_rule(Rule {
            name: "corr".into(),
            filter: Filter::Correlation(correlation),
            action: None,
            created_at_ms: 1_600,
        })
        .unwrap();
        b.send(&Entity::Topic(topic.clone()), message("shipment", "ShipmentCreated", None), 2_000)
            .unwrap();
        b.send(&Entity::Topic(topic.clone()), scheduled("later", far), 2_000)
            .unwrap();

        let dir = std::env::temp_dir().join(format!("busrider-emulator-test-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("state.bin");
        save(&b, &path).unwrap();
        let loaded = load(&path, EntityProperties::default(), false).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();

        assert_eq!(loaded.created_at_ms, b.created_at_ms);
        let q2 = loaded.queue("orders").unwrap();
        assert_eq!(q2.meta.properties(), props);
        assert_eq!(q2.meta.created_at_ms, 1_000);
        let peeked = q2.peek(0, 10, 4_000);
        let summary: Vec<(i64, String, MessageState)> =
            peeked.iter().map(|m| (m.sequence_number, body(m), m.state)).collect();
        assert_eq!(
            summary,
            vec![
                (2, "b".into(), MessageState::Deferred),
                (3, "c".into(), MessageState::Active),
                (4, "d".into(), MessageState::Active),
                (5, "later".into(), MessageState::Scheduled),
            ]
        );
        assert!(scheduled_time(&peeked[3].message).is_some());
        let locked_again = q2.lock_next(4_000).unwrap();
        assert_eq!(
            (
                locked_again.message.sequence_number,
                locked_again.message.delivery_count
            ),
            (3, 2),
            "the lock was not kept"
        );
        assert_eq!(
            q2.enqueue(message("e", "Order", None), 4_000),
            6,
            "sequence numbers go on"
        );
        let dead = q2.dead_letter_queue().unwrap().peek(0, 10, 4_000);
        assert_eq!((dead.len(), dead[0].dead_letter_source.as_deref()), (1, Some("orders")));

        let s2 = loaded.queue("work").unwrap();
        assert_eq!(s2.session_state("s").as_deref(), Some(&b"state"[..]));
        assert!(
            s2.accept_session(Some("s"), uuid::Uuid::new_v4(), 2_001).is_ok(),
            "session locks are not kept"
        );

        let t2 = loaded.topic("events").unwrap();
        assert_eq!(t2.scheduled_count(), 1);
        let sub2 = t2.subscription("shipments").unwrap();
        let rules = sub2.rules();
        assert_eq!(rules.len(), 2);
        assert_eq!(
            rules[1].action.as_ref().map(|a| a.expression.as_str()),
            Some("SET seen = 1")
        );
        assert!(matches!(&rules[0].filter, Filter::Correlation(c) if c.properties.get("n") == Some(&Val::Int(5))));
        assert_eq!(sub2.queue.active_count(), 1);
        let next = loaded
            .send(&Entity::Topic(t2.clone()), message("shipment 2", "ShipmentCreated", None), 5_000)
            .unwrap();
        assert_eq!(next, 3, "the topic's sequence numbers go on");
    }

    #[test]
    fn rules_saved_before_parameters_existed_still_load() {
        #[derive(Serialize)]
        struct OldRuleSnap {
            name: String,
            kind: u8,
            sql: String,
            correlation: Option<CorrelationSnap>,
            action: Option<String>,
            created_at_ms: i64,
        }
        let old = OldRuleSnap {
            name: "r".into(),
            kind: 2,
            sql: "n > 1".into(),
            correlation: None,
            action: Some("SET a = 1".into()),
            created_at_ms: 5,
        };
        let bytes = serde_json::to_vec(&old).unwrap();
        let loaded: RuleSnap = serde_json::from_slice(&bytes).unwrap();
        assert!(loaded.parameters.is_empty() && loaded.action_parameters.is_empty());
        let rule = rule_from(loaded).unwrap();
        assert!(matches!(&rule.filter, Filter::Sql(f) if f.expression == "n > 1"));
    }

    #[test]
    fn rule_parameters_are_saved() {
        let params = crate::filter::Parameters::from([("@min".to_string(), Val::Int(3))]);
        let rule = Rule {
            name: "p".into(),
            filter: Filter::sql_with("n > @min", params.clone()).unwrap(),
            action: Some(SqlAction::parse_with("SET floor = @min", params.clone()).unwrap()),
            created_at_ms: 0,
        };
        let back = rule_from(serde_json::from_slice(&serde_json::to_vec(&rule_snap(&rule)).unwrap()).unwrap()).unwrap();
        assert!(matches!(&back.filter, Filter::Sql(f) if f.parameters == params));
        assert_eq!(back.action.unwrap().parameters, params);
    }

    fn now_ms_plus(ms: i64) -> i64 {
        super::super::now_ms() + ms
    }
}
