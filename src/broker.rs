//! The broker core: queues, topics with their subscriptions and rules, sequence numbers,
//! peek-lock, dead-lettering, forwarding. It knows nothing of connections or frames; callers
//! pass the current time so tests can drive the clock.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use fe2o3_amqp_types::messaging::annotations::OwnedKey;
use fe2o3_amqp_types::messaging::{ApplicationProperties, Body, Message, MessageAnnotations};
use fe2o3_amqp_types::primitives::{SimpleValue, Symbol};
use serde_amqp::Value;
use tokio::sync::watch;
use uuid::Uuid;

use crate::filter::{Filter, SqlAction};

pub mod persist;

/// An AMQP message as stored: any body kind, sections kept as received.
pub type AmqpMessage = Message<Body<Value>>;

/// Suffix of a dead-letter sub-queue, as Service Bus names it.
pub const DEAD_LETTER_SUFFIX: &str = "/$deadletterqueue";
/// Segment between a topic and its subscription in addresses and admin paths.
const SUBSCRIPTIONS_SEGMENT: &str = "/subscriptions/";
/// .NET ticks (100 ns) per millisecond: durations are kept in ticks so `TimeSpan` values
/// round-trip exactly through the admin API.
pub const TICKS_PER_MS: i64 = 10_000;
/// `TimeSpan.MaxValue`: no limit.
pub const MAX_TICKS: i64 = i64::MAX;
/// How many times a message may be forwarded before it stays where it is.
const MAX_FORWARD_HOPS: usize = 4;

pub fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn ticks_to_ms(ticks: i64) -> Option<i64> {
    (ticks != MAX_TICKS).then_some(ticks / TICKS_PER_MS)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EntityStatus {
    Active,
    Disabled,
    SendDisabled,
    ReceiveDisabled,
}

impl EntityStatus {
    pub fn as_str(self) -> &'static str {
        match self {
            EntityStatus::Active => "Active",
            EntityStatus::Disabled => "Disabled",
            EntityStatus::SendDisabled => "SendDisabled",
            EntityStatus::ReceiveDisabled => "ReceiveDisabled",
        }
    }

    pub fn parse(text: &str) -> Option<Self> {
        [
            EntityStatus::Active,
            EntityStatus::Disabled,
            EntityStatus::SendDisabled,
            EntityStatus::ReceiveDisabled,
        ]
        .into_iter()
        .find(|s| s.as_str().eq_ignore_ascii_case(text))
    }

    pub fn can_send(self) -> bool {
        matches!(self, EntityStatus::Active | EntityStatus::ReceiveDisabled)
    }

    pub fn can_receive(self) -> bool {
        matches!(self, EntityStatus::Active | EntityStatus::SendDisabled)
    }
}

/// What the admin API describes. Queues, topics and subscriptions each use their part;
/// durations are in ticks.
#[derive(Clone, Debug, PartialEq)]
pub struct EntityProperties {
    pub lock_duration: i64,
    pub max_delivery_count: u32,
    pub default_message_time_to_live: i64,
    pub auto_delete_on_idle: i64,
    pub duplicate_detection_history_time_window: i64,
    pub max_size_in_megabytes: u64,
    pub max_message_size_in_kilobytes: u64,
    pub requires_duplicate_detection: bool,
    pub requires_session: bool,
    pub dead_lettering_on_message_expiration: bool,
    pub dead_lettering_on_filter_evaluation_exceptions: bool,
    pub enable_batched_operations: bool,
    pub enable_partitioning: bool,
    pub enable_express: bool,
    pub support_ordering: bool,
    pub status: EntityStatus,
    pub forward_to: Option<String>,
    pub forward_dead_lettered_messages_to: Option<String>,
    pub user_metadata: Option<String>,
}

impl Default for EntityProperties {
    fn default() -> Self {
        Self {
            lock_duration: 60_000 * TICKS_PER_MS,
            max_delivery_count: 10,
            default_message_time_to_live: MAX_TICKS,
            auto_delete_on_idle: MAX_TICKS,
            duplicate_detection_history_time_window: 600_000 * TICKS_PER_MS,
            max_size_in_megabytes: 1024,
            max_message_size_in_kilobytes: 256,
            requires_duplicate_detection: false,
            requires_session: false,
            dead_lettering_on_message_expiration: false,
            dead_lettering_on_filter_evaluation_exceptions: true,
            enable_batched_operations: true,
            enable_partitioning: false,
            enable_express: false,
            support_ordering: true,
            status: EntityStatus::Active,
            forward_to: None,
            forward_dead_lettered_messages_to: None,
            user_metadata: None,
        }
    }
}

/// Properties and timestamps of an entity. A queue and its dead-letter sub-queue share one.
pub struct EntityMeta {
    properties: RwLock<EntityProperties>,
    pub created_at_ms: i64,
    updated_at_ms: AtomicI64,
    accessed_at_ms: AtomicI64,
    deleted: AtomicBool,
    /// Message ids sent lately, with when, for duplicate detection.
    recent_ids: Mutex<HashMap<String, i64>>,
    /// The broker's change counter, which persistence watches.
    version: Arc<AtomicU64>,
}

impl EntityMeta {
    fn new(properties: EntityProperties, now: i64, version: Arc<AtomicU64>) -> Arc<Self> {
        version.fetch_add(1, Ordering::Relaxed);
        Arc::new(Self {
            properties: RwLock::new(properties),
            created_at_ms: now,
            updated_at_ms: AtomicI64::new(now),
            accessed_at_ms: AtomicI64::new(now),
            deleted: AtomicBool::new(false),
            recent_ids: Mutex::new(HashMap::new()),
            version,
        })
    }

    /// Something persistent changed in this entity.
    fn dirty(&self) {
        self.version.fetch_add(1, Ordering::Relaxed);
    }

    pub fn properties(&self) -> EntityProperties {
        self.properties.read().unwrap().clone()
    }

    fn set_properties(&self, properties: EntityProperties, now: i64) {
        *self.properties.write().unwrap() = properties;
        self.updated_at_ms.store(now, Ordering::Relaxed);
        self.dirty();
    }

    fn read<T>(&self, f: impl FnOnce(&EntityProperties) -> T) -> T {
        f(&self.properties.read().unwrap())
    }

    pub fn updated_at_ms(&self) -> i64 {
        self.updated_at_ms.load(Ordering::Relaxed)
    }

    pub fn accessed_at_ms(&self) -> i64 {
        self.accessed_at_ms.load(Ordering::Relaxed)
    }

    fn touch(&self, now: i64) {
        self.accessed_at_ms.store(now, Ordering::Relaxed);
    }

    /// A receiver waiting on the entity keeps it from being idle.
    pub fn touch_by_receiver(&self, now: i64) {
        self.touch(now);
    }

    /// The last time anything happened to the entity: created, changed, sent to or read.
    fn last_activity_ms(&self) -> i64 {
        self.accessed_at_ms().max(self.updated_at_ms()).max(self.created_at_ms)
    }

    /// When an entity with `AutoDeleteOnIdle` has been idle for that long.
    fn idle_since(&self, last_activity_ms: i64, now: i64) -> bool {
        let idle = self.read(|p| ticks_to_ms(p.auto_delete_on_idle));
        idle.is_some_and(|idle| now - last_activity_ms >= idle)
    }

    pub fn is_deleted(&self) -> bool {
        self.deleted.load(Ordering::Relaxed)
    }

    /// True when duplicate detection is on and this message id was sent within the history
    /// window; the id is remembered otherwise.
    fn is_duplicate(&self, message: &AmqpMessage, now: i64) -> bool {
        let (on, window) = self.read(|p| {
            (
                p.requires_duplicate_detection,
                p.duplicate_detection_history_time_window / TICKS_PER_MS,
            )
        });
        let id = message.properties.as_ref().and_then(|p| p.message_id.as_ref());
        let (true, Some(id)) = (on, id) else {
            return false;
        };
        let id = crate::filter::message_id_text(id);
        // A partitioned entity remembers ids per partition.
        let id = match self
            .read(|p| p.enable_partitioning)
            .then(|| partition_of(message))
            .flatten()
        {
            Some(partition) => format!("{partition}/{id}"),
            None => id,
        };
        let mut recent = self.recent_ids.lock().unwrap();
        if recent.get(&id).is_some_and(|seen| now - seen < window) {
            return true;
        }
        recent.insert(id, now);
        drop(recent);
        self.dirty();
        false
    }

    /// Forgets ids older than the history window.
    fn forget_old_ids(&self, now: i64) {
        let window = self.read(|p| p.duplicate_detection_history_time_window / TICKS_PER_MS);
        let mut recent = self.recent_ids.lock().unwrap();
        let before = recent.len();
        recent.retain(|_, seen| now - *seen < window);
        if recent.len() != before {
            drop(recent);
            self.dirty();
        }
    }

    pub fn recent_ids(&self) -> Vec<(String, i64)> {
        let mut ids: Vec<(String, i64)> = self
            .recent_ids
            .lock()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.clone(), *v))
            .collect();
        ids.sort();
        ids
    }

    fn mark_deleted(&self) {
        self.deleted.store(true, Ordering::Relaxed);
        self.dirty();
    }
}

#[derive(Clone, Debug)]
pub struct StoredMessage {
    /// Sequence number in the entity holding the message.
    pub sequence_number: i64,
    /// Sequence number the message got in the entity it was first sent to.
    pub enqueued_sequence_number: i64,
    pub enqueued_at_ms: i64,
    /// Deliveries so far (a lock counts as one).
    pub delivery_count: u32,
    pub expires_at_ms: Option<i64>,
    /// Entity a dead-lettered message came from.
    pub dead_letter_source: Option<String>,
    /// Encoded size, for the runtime properties.
    pub size: usize,
    pub state: MessageState,
    pub message: AmqpMessage,
}

/// `x-opt-message-state`, as the SDKs read it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MessageState {
    Active = 0,
    Deferred = 1,
    Scheduled = 2,
}

const SCHEDULED_ENQUEUE_TIME: &str = "x-opt-scheduled-enqueue-time";

/// When a message asks to be enqueued (`ScheduledEnqueueTime`), in milliseconds.
pub fn scheduled_time(message: &AmqpMessage) -> Option<i64> {
    let annotations = &message.message_annotations.as_ref()?.0;
    let key = OwnedKey::Symbol(Symbol::from(SCHEDULED_ENQUEUE_TIME));
    match annotations.get(&key)? {
        Value::Timestamp(t) => Some(t.milliseconds()),
        Value::Long(ms) => Some(*ms),
        Value::Ulong(ms) => i64::try_from(*ms).ok(),
        _ => None,
    }
}

/// A message handed to a receiver under a lock.
#[derive(Clone, Debug)]
pub struct Locked {
    pub token: Uuid,
    pub locked_until_ms: i64,
    pub message: StoredMessage,
}

#[derive(Default)]
struct Store {
    next_sequence: i64,
    /// Encoded size of every message held, kept up to date for the quota check.
    bytes: usize,
    available: BTreeMap<i64, StoredMessage>,
    locked: HashMap<Uuid, (i64, StoredMessage)>,
    /// Waiting for their enqueue time, which `enqueued_at_ms` holds.
    scheduled: BTreeMap<i64, StoredMessage>,
    /// Set aside by a receiver, received again by sequence number only.
    deferred: BTreeMap<i64, StoredMessage>,
    sessions: HashMap<String, SessionInfo>,
}

#[derive(Clone, Debug, Default)]
struct SessionInfo {
    state: Option<Vec<u8>>,
    /// The receiver holding the session, and until when.
    lock: Option<(Uuid, i64)>,
}

#[derive(Debug, PartialEq)]
pub enum SessionError {
    /// Another receiver holds this session.
    Locked(String),
    /// No session with messages is free right now.
    NoneAvailable,
}

/// The session a message belongs to (`SessionId`, the AMQP group id).
pub fn session_of(message: &AmqpMessage) -> Option<&str> {
    message.properties.as_ref()?.group_id.as_deref()
}

fn in_session(m: &StoredMessage, session: Option<&str>) -> bool {
    session.is_none_or(|s| session_of(&m.message) == Some(s))
}

/// What a receiver decides for a locked message.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    Complete,
    Abandon,
    Defer,
    DeadLetter {
        reason: Option<String>,
        description: Option<String>,
    },
}

/// Something that holds messages: a queue, a subscription, or the dead-letter sub-queue of one.
pub struct Queue {
    /// Entity path: `orders`, `orders/$DeadLetterQueue`, `events/Subscriptions/audit`.
    pub name: String,
    pub meta: Arc<EntityMeta>,
    store: Mutex<Store>,
    dead_letter: Option<Arc<Queue>>,
    changed: watch::Sender<u64>,
}

impl Queue {
    fn new(name: String, meta: Arc<EntityMeta>, changed: watch::Sender<u64>) -> Arc<Self> {
        let dead_letter = Arc::new(Self::bare(
            format!("{name}/$DeadLetterQueue"),
            meta.clone(),
            None,
            changed.clone(),
        ));
        Arc::new(Self::bare(name, meta, Some(dead_letter), changed))
    }

    fn bare(name: String, meta: Arc<EntityMeta>, dead_letter: Option<Arc<Queue>>, changed: watch::Sender<u64>) -> Self {
        Self {
            name,
            meta,
            store: Mutex::new(Store {
                next_sequence: 1,
                ..Default::default()
            }),
            dead_letter,
            changed,
        }
    }

    fn signal(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
        self.meta.dirty();
    }

    pub fn is_dead_letter_queue(&self) -> bool {
        self.dead_letter.is_none()
    }

    pub fn dead_letter_queue(&self) -> Option<&Arc<Queue>> {
        self.dead_letter.as_ref()
    }

    /// Stores a message and returns its sequence number.
    pub fn enqueue(&self, message: AmqpMessage, now: i64) -> i64 {
        self.enqueue_with(message, None, None, now)
    }

    /// `sequence` is the topic's for a subscription; `ttl_cap_ms` the topic's default time to live.
    fn enqueue_with(&self, message: AmqpMessage, sequence: Option<i64>, ttl_cap_ms: Option<i64>, now: i64) -> i64 {
        let ttl = [
            message.header.as_ref().and_then(|h| h.ttl).map(i64::from),
            self.meta.read(|p| ticks_to_ms(p.default_message_time_to_live)),
            ttl_cap_ms,
        ]
        .into_iter()
        .flatten()
        .min();
        let size = crate::amqp::message::encode(&message).map(|b| b.len()).unwrap_or(0);
        // A scheduled message lives from its enqueue time on.
        let scheduled_at = scheduled_time(&message).filter(|at| *at > now);
        let enqueued_at = scheduled_at.unwrap_or(now);
        let seq = {
            let mut store = self.store.lock().unwrap();
            // A subscription takes the topic's number unless a copy made by a rule action
            // already used it.
            let seq = match sequence {
                Some(s) if s >= store.next_sequence => s,
                _ => store.next_sequence,
            };
            store.next_sequence = seq + 1;
            let stored = StoredMessage {
                sequence_number: seq,
                enqueued_sequence_number: sequence.unwrap_or(seq),
                enqueued_at_ms: enqueued_at,
                delivery_count: 0,
                expires_at_ms: ttl.map(|t| enqueued_at.saturating_add(t)),
                dead_letter_source: None,
                size,
                state: if scheduled_at.is_some() {
                    MessageState::Scheduled
                } else {
                    MessageState::Active
                },
                message,
            };
            store.bytes += size;
            if scheduled_at.is_some() {
                store.scheduled.insert(seq, stored);
            } else {
                store.available.insert(seq, stored);
            }
            seq
        };
        self.meta.touch(now);
        self.signal();
        seq
    }

    fn enqueue_stored(&self, mut stored: StoredMessage, now: i64) {
        {
            let mut store = self.store.lock().unwrap();
            stored.sequence_number = store.next_sequence;
            stored.enqueued_at_ms = now;
            store.next_sequence += 1;
            store.bytes += stored.size;
            store.available.insert(stored.sequence_number, stored);
        }
        self.signal();
    }

    /// Makes scheduled messages whose time came available, and removes available messages
    /// whose time to live is over.
    fn take_expired(&self, store: &mut Store, now: i64) -> Vec<StoredMessage> {
        let due: Vec<i64> = store
            .scheduled
            .iter()
            .filter(|(_, m)| m.enqueued_at_ms <= now)
            .map(|(seq, _)| *seq)
            .collect();
        for seq in &due {
            if let Some(mut m) = store.scheduled.remove(seq) {
                m.state = MessageState::Active;
                store.available.insert(*seq, m);
            }
        }
        if !due.is_empty() {
            self.signal();
        }
        let past = |m: &StoredMessage| m.expires_at_ms.is_some_and(|at| at <= now);
        let expired: Vec<i64> = store
            .available
            .iter()
            .filter(|(_, m)| past(m))
            .map(|(seq, _)| *seq)
            .collect();
        let expired_deferred: Vec<i64> = store
            .deferred
            .iter()
            .filter(|(_, m)| past(m))
            .map(|(seq, _)| *seq)
            .collect();
        let mut out: Vec<StoredMessage> = expired.iter().filter_map(|seq| store.available.remove(seq)).collect();
        out.extend(expired_deferred.iter().filter_map(|seq| store.deferred.remove(seq)));
        store.bytes -= out.iter().map(|m| m.size).sum::<usize>();
        if !out.is_empty() {
            self.meta.dirty();
        }
        out
    }

    /// Dead-letters expired messages when the entity asks for it; drops them otherwise.
    fn expire(&self, expired: Vec<StoredMessage>, now: i64) {
        if expired.is_empty() || !self.meta.read(|p| p.dead_lettering_on_message_expiration) {
            return;
        }
        for message in expired {
            self.move_to_dead_letter(
                message,
                Some("TTLExpiredException".into()),
                Some("The message expired and was dead lettered.".into()),
                now,
            );
        }
    }

    fn can_receive(&self) -> bool {
        self.meta.read(|p| p.status.can_receive())
    }

    /// The first available message, of a session or of the whole entity.
    fn pop_available(store: &mut Store, session: Option<&str>) -> Option<StoredMessage> {
        let seq = *store.available.iter().find(|(_, m)| in_session(m, session))?.0;
        store.available.remove(&seq)
    }

    /// Locks the first available message for a peek-lock receiver.
    pub fn lock_next(&self, now: i64) -> Option<Locked> {
        self.lock_next_in(None, now)
    }

    /// Locks the first available message of a session (all of them with `None`).
    pub fn lock_next_in(&self, session: Option<&str>, now: i64) -> Option<Locked> {
        if !self.can_receive() {
            return None;
        }
        let lock_ms = self.meta.read(|p| p.lock_duration / TICKS_PER_MS);
        let (expired, locked) = {
            let mut store = self.store.lock().unwrap();
            let expired = self.take_expired(&mut store, now);
            let locked = Self::pop_available(&mut store, session).map(|mut message| {
                message.delivery_count += 1;
                let token = Uuid::new_v4();
                let locked_until_ms = now + lock_ms;
                store.locked.insert(token, (locked_until_ms, message.clone()));
                Locked {
                    token,
                    locked_until_ms,
                    message,
                }
            });
            (expired, locked)
        };
        self.expire(expired, now);
        if locked.is_some() {
            self.meta.touch(now);
            self.meta.dirty();
        }
        locked
    }

    /// Removes the first available message for a receive-and-delete receiver.
    pub fn take_next(&self, now: i64) -> Option<StoredMessage> {
        self.take_next_in(None, now)
    }

    pub fn take_next_in(&self, session: Option<&str>, now: i64) -> Option<StoredMessage> {
        if !self.can_receive() {
            return None;
        }
        let (expired, taken) = {
            let mut store = self.store.lock().unwrap();
            let expired = self.take_expired(&mut store, now);
            let taken = Self::pop_available(&mut store, session).map(|mut message| {
                message.delivery_count += 1;
                message
            });
            if let Some(m) = &taken {
                store.bytes -= m.size;
            }
            (expired, taken)
        };
        self.expire(expired, now);
        if taken.is_some() {
            self.meta.touch(now);
            self.meta.dirty();
        }
        taken
    }

    /// Settles a locked message; `changes` are the application properties the receiver
    /// modifies (`propertiesToModify`). False when the lock is gone.
    pub fn settle(&self, token: &Uuid, outcome: Outcome, changes: &[(String, SimpleValue)], now: i64) -> bool {
        let Some((_, mut message)) = self.store.lock().unwrap().locked.remove(token) else {
            return false;
        };
        self.meta.dirty();
        if !changes.is_empty() {
            let props = message
                .message
                .application_properties
                .get_or_insert_with(|| ApplicationProperties(Default::default()));
            for (key, value) in changes {
                props.0.insert(key.clone(), value.clone());
            }
        }
        match outcome {
            Outcome::Complete => self.release_bytes(message.size),
            Outcome::Abandon => self.return_or_dead_letter(message, now),
            Outcome::Defer => {
                message.state = MessageState::Deferred;
                self.store
                    .lock()
                    .unwrap()
                    .deferred
                    .insert(message.sequence_number, message);
            }
            Outcome::DeadLetter { reason, description } => {
                self.release_bytes(message.size);
                if self.dead_letter.is_some() {
                    self.move_to_dead_letter(message, reason, description, now);
                }
            }
        }
        true
    }

    pub fn complete(&self, token: &Uuid) -> bool {
        self.settle(token, Outcome::Complete, &[], 0)
    }

    /// Puts a locked message back, or dead-letters it once it reached the max delivery count.
    pub fn abandon(&self, token: &Uuid, now: i64) -> bool {
        self.settle(token, Outcome::Abandon, &[], now)
    }

    pub fn dead_letter(&self, token: &Uuid, reason: Option<String>, description: Option<String>, now: i64) -> bool {
        self.settle(token, Outcome::DeadLetter { reason, description }, &[], now)
    }

    /// Back where it came from (available, or deferred for a message received by sequence
    /// number), unless it reached the max delivery count.
    fn return_or_dead_letter(&self, message: StoredMessage, now: i64) {
        let max = self.meta.read(|p| p.max_delivery_count);
        if message.delivery_count >= max && self.dead_letter.is_some() {
            let description = format!("Message could not be consumed after {max} delivery attempts.");
            self.release_bytes(message.size);
            self.move_to_dead_letter(message, Some("MaxDeliveryCountExceeded".into()), Some(description), now);
        } else if message.state == MessageState::Deferred {
            self.store
                .lock()
                .unwrap()
                .deferred
                .insert(message.sequence_number, message);
        } else {
            self.store
                .lock()
                .unwrap()
                .available
                .insert(message.sequence_number, message);
            self.signal();
        }
    }

    /// Deferred messages by sequence number (`receiveDeferredMessages`), locked or, without
    /// `lock`, removed. `Err` names a number that is not a deferred message of this entity
    /// (of this session, for a session receiver).
    pub fn receive_deferred(
        &self,
        sequence_numbers: &[i64],
        lock: bool,
        session: Option<&str>,
        now: i64,
    ) -> Result<Vec<Locked>, i64> {
        let lock_ms = self.meta.read(|p| p.lock_duration / TICKS_PER_MS);
        let mut store = self.store.lock().unwrap();
        let missing = sequence_numbers
            .iter()
            .find(|s| !store.deferred.get(s).is_some_and(|m| in_session(m, session)));
        if let Some(missing) = missing {
            return Err(*missing);
        }
        let mut out = Vec::with_capacity(sequence_numbers.len());
        for seq in sequence_numbers {
            let Some(mut message) = store.deferred.remove(seq) else {
                continue;
            };
            message.delivery_count += 1;
            let token = Uuid::new_v4();
            let locked_until_ms = now + lock_ms;
            if lock {
                store.locked.insert(token, (locked_until_ms, message.clone()));
            } else {
                store.bytes -= message.size;
            }
            out.push(Locked {
                token,
                locked_until_ms,
                message,
            });
        }
        drop(store);
        self.meta.touch(now);
        self.meta.dirty();
        Ok(out)
    }

    fn move_to_dead_letter(
        &self,
        mut message: StoredMessage,
        reason: Option<String>,
        description: Option<String>,
        now: i64,
    ) {
        let Some(dlq) = &self.dead_letter else { return };
        let props = message
            .message
            .application_properties
            .get_or_insert_with(|| ApplicationProperties(Default::default()));
        if let Some(reason) = reason {
            props.0.insert("DeadLetterReason".into(), SimpleValue::String(reason));
        }
        if let Some(description) = description {
            props
                .0
                .insert("DeadLetterErrorDescription".into(), SimpleValue::String(description));
        }
        message.dead_letter_source = Some(self.name.clone());
        message.expires_at_ms = None;
        dlq.enqueue_stored(message, now);
    }

    /// Extends locks; returns the new expiry of each token that is still locked.
    pub fn renew_locks(&self, tokens: &[Uuid], now: i64) -> Vec<Option<i64>> {
        let until = now + self.meta.read(|p| p.lock_duration / TICKS_PER_MS);
        let mut store = self.store.lock().unwrap();
        tokens
            .iter()
            .map(|t| {
                store.locked.get_mut(t).map(|entry| {
                    entry.0 = until;
                    until
                })
            })
            .collect()
    }

    /// Abandons every lock that ran out and expires messages past their time to live;
    /// returns how many locks were released.
    pub fn sweep(&self, now: i64) -> usize {
        let (expired_locks, expired) = {
            let mut store = self.store.lock().unwrap();
            let tokens: Vec<Uuid> = store
                .locked
                .iter()
                .filter(|(_, (until, _))| *until <= now)
                .map(|(t, _)| *t)
                .collect();
            let locks: Vec<StoredMessage> = tokens
                .iter()
                .filter_map(|t| store.locked.remove(t).map(|(_, m)| m))
                .collect();
            (locks, self.take_expired(&mut store, now))
        };
        self.expire(expired, now);
        let count = expired_locks.len();
        for message in expired_locks {
            self.return_or_dead_letter(message, now);
        }
        count
    }

    /// Messages from a sequence number on, locked ones included, without locking them.
    pub fn peek(&self, from_sequence_number: i64, count: usize, now: i64) -> Vec<StoredMessage> {
        self.peek_in(from_sequence_number, count, None, now)
    }

    /// A peek limited to one session's messages with `Some`.
    pub fn peek_in(
        &self,
        from_sequence_number: i64,
        count: usize,
        session: Option<&str>,
        now: i64,
    ) -> Vec<StoredMessage> {
        let (expired, mut all) = {
            let mut store = self.store.lock().unwrap();
            let expired = self.take_expired(&mut store, now);
            let all: Vec<StoredMessage> = store
                .available
                .range(from_sequence_number..)
                .map(|(_, m)| m)
                .chain(
                    store
                        .locked
                        .values()
                        .filter(|(_, m)| m.sequence_number >= from_sequence_number)
                        .map(|(_, m)| m),
                )
                .chain(store.scheduled.range(from_sequence_number..).map(|(_, m)| m))
                .chain(store.deferred.range(from_sequence_number..).map(|(_, m)| m))
                .filter(|m| in_session(m, session))
                .cloned()
                .collect();
            (expired, all)
        };
        self.expire(expired, now);
        all.sort_by_key(|m| m.sequence_number);
        all.truncate(count);
        all
    }

    /// True for a queue or subscription that requires sessions (its dead-letter sub-queue
    /// does not).
    pub fn requires_session(&self) -> bool {
        !self.is_dead_letter_queue() && self.meta.read(|p| p.requires_session)
    }

    /// Locks a session for `owner`: the one named, or the first free session with available
    /// messages. A session lock lasts the lock duration and is renewed by the receiver.
    pub fn accept_session(&self, wanted: Option<&str>, owner: Uuid, now: i64) -> Result<(String, i64), SessionError> {
        let lock_ms = self.meta.read(|p| p.lock_duration / TICKS_PER_MS);
        let mut store = self.store.lock().unwrap();
        let free = |info: Option<&SessionInfo>| {
            info.and_then(|i| i.lock)
                .is_none_or(|(holder, until)| holder == owner || until <= now)
        };
        let id = match wanted {
            Some(id) if !free(store.sessions.get(id)) => return Err(SessionError::Locked(id.to_string())),
            Some(id) => id.to_string(),
            None => store
                .available
                .values()
                .filter_map(|m| session_of(&m.message))
                .find(|id| free(store.sessions.get(*id)))
                .map(str::to_string)
                .ok_or(SessionError::NoneAvailable)?,
        };
        let until = now + lock_ms;
        store.sessions.entry(id.clone()).or_default().lock = Some((owner, until));
        Ok((id, until))
    }

    /// Gives a session back when its receiver goes away.
    pub fn release_session(&self, id: &str, owner: &Uuid) {
        let mut store = self.store.lock().unwrap();
        if let Some(info) = store.sessions.get_mut(id) {
            if info.lock.is_some_and(|(holder, _)| holder == *owner) {
                info.lock = None;
            }
        }
        drop(store);
        self.signal();
    }

    pub fn holds_session(&self, id: &str, owner: &Uuid, now: i64) -> bool {
        let store = self.store.lock().unwrap();
        store
            .sessions
            .get(id)
            .and_then(|i| i.lock)
            .is_some_and(|(holder, until)| holder == *owner && until > now)
    }

    /// Extends a session lock still held; returns the new expiry.
    pub fn renew_session_lock(&self, id: &str, now: i64) -> Option<i64> {
        let until = now + self.meta.read(|p| p.lock_duration / TICKS_PER_MS);
        let mut store = self.store.lock().unwrap();
        let lock = store.sessions.get_mut(id)?.lock.as_mut()?;
        if lock.1 <= now {
            return None;
        }
        lock.1 = until;
        Some(until)
    }

    pub fn session_state(&self, id: &str) -> Option<Vec<u8>> {
        self.store.lock().unwrap().sessions.get(id)?.state.clone()
    }

    pub fn set_session_state(&self, id: &str, state: Option<Vec<u8>>) {
        self.store
            .lock()
            .unwrap()
            .sessions
            .entry(id.to_string())
            .or_default()
            .state = state;
        self.meta.dirty();
    }

    /// Sessions with messages or a state, sorted.
    pub fn session_ids(&self) -> Vec<String> {
        let store = self.store.lock().unwrap();
        let mut ids: std::collections::BTreeSet<String> = store
            .available
            .values()
            .chain(store.locked.values().map(|(_, m)| m))
            .chain(store.scheduled.values())
            .chain(store.deferred.values())
            .filter_map(|m| session_of(&m.message).map(str::to_string))
            .collect();
        ids.extend(
            store
                .sessions
                .iter()
                .filter(|(_, i)| i.state.is_some())
                .map(|(id, _)| id.clone()),
        );
        ids.into_iter().collect()
    }

    /// Active messages: available, locked and deferred.
    pub fn active_count(&self) -> usize {
        let store = self.store.lock().unwrap();
        store.available.len() + store.locked.len() + store.deferred.len()
    }

    pub fn scheduled_count(&self) -> usize {
        self.store.lock().unwrap().scheduled.len()
    }

    /// Drops scheduled messages before their time; returns how many were found.
    pub fn cancel_scheduled(&self, sequence_numbers: &[i64]) -> usize {
        let mut store = self.store.lock().unwrap();
        let mut n = 0;
        for seq in sequence_numbers {
            if let Some(m) = store.scheduled.remove(seq) {
                store.bytes -= m.size;
                n += 1;
            }
        }
        self.meta.dirty();
        n
    }

    /// Deletes up to `count` available messages enqueued before `before_ms`, oldest first
    /// (`com.microsoft:batch-delete-messages`); returns how many went. Locked, deferred and
    /// scheduled messages stay, and so do those of a session another receiver holds, unless
    /// `session` names it: then only that session's messages go.
    pub fn delete_available(&self, count: usize, before_ms: i64, session: Option<&str>, now: i64) -> usize {
        let (expired, deleted) = {
            let mut store = self.store.lock().unwrap();
            let expired = self.take_expired(&mut store, now);
            let held = |m: &StoredMessage| {
                session_of(&m.message)
                    .and_then(|id| store.sessions.get(id))
                    .and_then(|info| info.lock)
                    .is_some_and(|(_, until)| until > now)
            };
            let chosen: Vec<i64> = store
                .available
                .values()
                .filter(|m| m.enqueued_at_ms < before_ms && in_session(m, session))
                .filter(|m| session.is_some() || !held(m))
                .take(count)
                .map(|m| m.sequence_number)
                .collect();
            for seq in &chosen {
                if let Some(m) = store.available.remove(seq) {
                    store.bytes -= m.size;
                }
            }
            (expired, chosen.len())
        };
        self.expire(expired, now);
        self.meta.touch(now);
        if deleted > 0 {
            self.meta.dirty();
        }
        deleted
    }

    /// Takes every available (unlocked) message, for forwarding.
    fn drain_available(&self) -> Vec<StoredMessage> {
        let mut store = self.store.lock().unwrap();
        let taken = std::mem::take(&mut store.available);
        store.bytes -= taken.values().map(|m| m.size).sum::<usize>();
        drop(store);
        if !taken.is_empty() {
            self.meta.dirty();
        }
        taken.into_values().collect()
    }

    /// Puts back a message `drain_available` took.
    fn put_back(&self, message: StoredMessage) {
        let mut store = self.store.lock().unwrap();
        store.bytes += message.size;
        store.available.insert(message.sequence_number, message);
        drop(store);
        self.signal();
    }

    /// A message left this store for good.
    fn release_bytes(&self, size: usize) {
        let mut store = self.store.lock().unwrap();
        store.bytes = store.bytes.saturating_sub(size);
    }

    /// The largest message this entity takes, in bytes.
    pub fn max_message_bytes(&self) -> u64 {
        self.meta.read(|p| p.max_message_size_in_kilobytes) * 1024
    }

    #[cfg(test)]
    fn recount(&self) -> usize {
        let store = self.store.lock().unwrap();
        store
            .available
            .values()
            .chain(store.locked.values().map(|(_, m)| m))
            .chain(store.scheduled.values())
            .chain(store.deferred.values())
            .map(|m| m.size)
            .sum()
    }

    pub fn dead_letter_count(&self) -> usize {
        self.dead_letter.as_ref().map_or(0, |d| d.active_count())
    }

    /// Bytes held, scheduled, deferred and dead-lettered messages included.
    pub fn size_in_bytes(&self) -> usize {
        let own = self.store.lock().unwrap().bytes;
        own + self.dead_letter.as_ref().map_or(0, |d| d.size_in_bytes())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Rule {
    pub name: String,
    pub filter: Filter,
    /// Applied to the copy of the message this rule selects.
    pub action: Option<SqlAction>,
    pub created_at_ms: i64,
}

pub const DEFAULT_RULE_NAME: &str = "$Default";

impl Rule {
    pub fn default_rule(now: i64) -> Self {
        Self {
            name: DEFAULT_RULE_NAME.into(),
            filter: Filter::True,
            action: None,
            created_at_ms: now,
        }
    }
}

pub struct Subscription {
    pub name: String,
    pub topic_name: String,
    /// Holds the subscription's messages; its `meta` holds the subscription's properties.
    pub queue: Arc<Queue>,
    rules: Mutex<BTreeMap<String, Rule>>,
}

impl Subscription {
    pub fn meta(&self) -> &Arc<EntityMeta> {
        &self.queue.meta
    }

    pub fn rules(&self) -> Vec<Rule> {
        self.rules.lock().unwrap().values().cloned().collect()
    }

    pub fn rule(&self, name: &str) -> Option<Rule> {
        self.rules.lock().unwrap().get(&name.to_ascii_lowercase()).cloned()
    }

    pub fn create_rule(&self, rule: Rule) -> Result<Rule, AdminError> {
        validate_simple_name(&rule.name, "rule")?;
        let mut rules = self.rules.lock().unwrap();
        let key = rule.name.to_ascii_lowercase();
        if rules.contains_key(&key) {
            return Err(AdminError::Conflict(format!(
                "The rule '{}' already exists.",
                rule.name
            )));
        }
        rules.insert(key, rule.clone());
        self.meta().dirty();
        Ok(rule)
    }

    pub fn update_rule(&self, mut rule: Rule) -> Result<Rule, AdminError> {
        let mut rules = self.rules.lock().unwrap();
        let key = rule.name.to_ascii_lowercase();
        let Some(existing) = rules.get(&key) else {
            return Err(AdminError::NotFound(format!(
                "The rule '{}' could not be found.",
                rule.name
            )));
        };
        rule.name = existing.name.clone();
        rule.created_at_ms = existing.created_at_ms;
        rules.insert(key, rule.clone());
        self.meta().dirty();
        Ok(rule)
    }

    pub fn delete_rule(&self, name: &str) -> Result<(), AdminError> {
        match self.rules.lock().unwrap().remove(&name.to_ascii_lowercase()) {
            Some(_) => {
                self.meta().dirty();
                Ok(())
            }
            None => Err(AdminError::NotFound(format!("The rule '{name}' could not be found."))),
        }
    }

    /// The copies of a message the subscription gets, as Service Bus makes them: one for all
    /// the matching rules without an action, and one per matching rule with an action, changed
    /// by it and carrying a `RuleName` property.
    pub fn copies(&self, message: &AmqpMessage) -> Vec<AmqpMessage> {
        let rules = self.rules.lock().unwrap();
        let mut plain = false;
        let mut out = Vec::new();
        for rule in rules.values().filter(|r| r.filter.matches(message)) {
            match &rule.action {
                None => plain = true,
                Some(action) => {
                    let mut copy = message.clone();
                    action.apply(&mut copy);
                    copy.application_properties
                        .get_or_insert_with(|| ApplicationProperties(Default::default()))
                        .0
                        .insert("RuleName".into(), SimpleValue::String(rule.name.clone()));
                    out.push(copy);
                }
            }
        }
        if plain {
            out.insert(0, message.clone());
        }
        out
    }
}

pub struct Topic {
    pub name: String,
    pub meta: Arc<EntityMeta>,
    next_sequence: AtomicI64,
    subscriptions: Mutex<BTreeMap<String, Arc<Subscription>>>,
    /// Scheduled messages by sequence number, with their enqueue time.
    scheduled: Mutex<BTreeMap<i64, (i64, AmqpMessage)>>,
    changed: watch::Sender<u64>,
    version: Arc<AtomicU64>,
}

impl Topic {
    /// The largest message this topic takes, in bytes.
    pub fn max_message_bytes(&self) -> u64 {
        self.meta.read(|p| p.max_message_size_in_kilobytes) * 1024
    }

    pub fn scheduled_count(&self) -> usize {
        self.scheduled.lock().unwrap().len()
    }

    pub fn cancel_scheduled(&self, sequence_numbers: &[i64]) -> usize {
        let mut scheduled = self.scheduled.lock().unwrap();
        let n = sequence_numbers
            .iter()
            .filter(|seq| scheduled.remove(seq).is_some())
            .count();
        self.meta.dirty();
        n
    }

    pub fn subscriptions(&self) -> Vec<Arc<Subscription>> {
        self.subscriptions.lock().unwrap().values().cloned().collect()
    }

    pub fn subscription(&self, name: &str) -> Option<Arc<Subscription>> {
        self.subscriptions
            .lock()
            .unwrap()
            .get(&name.to_ascii_lowercase())
            .cloned()
    }

    /// Creates a subscription with `rule` (the default rule when none is given).
    pub fn create_subscription(
        &self,
        name: &str,
        properties: EntityProperties,
        rule: Option<Rule>,
        now: i64,
    ) -> Result<Arc<Subscription>, AdminError> {
        validate_simple_name(name, "subscription")?;
        let mut subscriptions = self.subscriptions.lock().unwrap();
        let key = name.to_ascii_lowercase();
        if subscriptions.contains_key(&key) {
            return Err(AdminError::Conflict(format!(
                "The subscription '{name}' already exists."
            )));
        }
        let rule = rule.unwrap_or_else(|| Rule::default_rule(now));
        let subscription = Arc::new(Subscription {
            name: name.to_string(),
            topic_name: self.name.clone(),
            queue: Queue::new(
                format!("{}/Subscriptions/{name}", self.name),
                EntityMeta::new(properties, now, self.version.clone()),
                self.changed.clone(),
            ),
            rules: Mutex::new(BTreeMap::from([(rule.name.to_ascii_lowercase(), rule)])),
        });
        subscriptions.insert(key, subscription.clone());
        Ok(subscription)
    }

    pub fn update_subscription(
        &self,
        name: &str,
        properties: EntityProperties,
        now: i64,
    ) -> Result<Arc<Subscription>, AdminError> {
        let subscription = self
            .subscription(name)
            .ok_or_else(|| AdminError::NotFound(format!("The subscription '{name}' could not be found.")))?;
        subscription.meta().set_properties(properties, now);
        Ok(subscription)
    }

    pub fn delete_subscription(&self, name: &str) -> Result<(), AdminError> {
        let removed = self.subscriptions.lock().unwrap().remove(&name.to_ascii_lowercase());
        match removed {
            Some(subscription) => {
                subscription.meta().mark_deleted();
                self.changed.send_modify(|v| *v = v.wrapping_add(1));
                Ok(())
            }
            None => Err(AdminError::NotFound(format!(
                "The subscription '{name}' could not be found."
            ))),
        }
    }

    pub fn size_in_bytes(&self) -> usize {
        self.subscriptions().iter().map(|s| s.queue.size_in_bytes()).sum()
    }
}

#[derive(Clone)]
pub enum Entity {
    Queue(Arc<Queue>),
    Topic(Arc<Topic>),
}

impl Entity {
    pub fn name(&self) -> &str {
        match self {
            Entity::Queue(q) => &q.name,
            Entity::Topic(t) => &t.name,
        }
    }

    pub fn meta(&self) -> &Arc<EntityMeta> {
        match self {
            Entity::Queue(q) => &q.meta,
            Entity::Topic(t) => &t.meta,
        }
    }

    pub fn cancel_scheduled(&self, sequence_numbers: &[i64]) -> usize {
        match self {
            Entity::Queue(q) => q.cancel_scheduled(sequence_numbers),
            Entity::Topic(t) => t.cancel_scheduled(sequence_numbers),
        }
    }
}

#[derive(Debug, PartialEq)]
pub enum AdminError {
    NotFound(String),
    Conflict(String),
    BadRequest(String),
}

#[derive(Debug, PartialEq)]
pub enum SendError {
    /// The entity's status does not take messages.
    Disabled(String),
    NotAllowed(String),
    /// Larger than the entity's `MaxMessageSizeInKilobytes`.
    TooLarge(String),
    /// The entity would grow past its `MaxSizeInMegabytes`.
    QuotaExceeded(String),
}

/// The most messages one batch delete takes on a Standard namespace (4,000 on Premium).
pub const MAX_BATCH_DELETE: i64 = 500;

/// The longest partition key Service Bus takes.
pub const MAX_PARTITION_KEY: usize = 128;

/// A message's `PartitionKey` (`x-opt-partition-key`).
pub fn partition_key(message: &AmqpMessage) -> Option<&str> {
    let annotations = &message.message_annotations.as_ref()?.0;
    match annotations.get(&OwnedKey::Symbol(Symbol::from("x-opt-partition-key")))? {
        Value::String(s) => Some(s),
        _ => None,
    }
}

/// The partition a message goes to on a partitioned entity: its partition key, or else its
/// session id.
pub fn partition_of(message: &AmqpMessage) -> Option<String> {
    partition_key(message)
        .or_else(|| session_of(message))
        .map(str::to_string)
}

/// The rules of a partitioned entity: a partition key of at most 128 characters, equal to the
/// session id when both are set.
fn check_partitioning(meta: &EntityMeta, name: &str, message: &AmqpMessage) -> Result<(), SendError> {
    if !meta.read(|p| p.enable_partitioning) {
        return Ok(());
    }
    let Some(key) = partition_key(message) else {
        return Ok(());
    };
    if key.chars().count() > MAX_PARTITION_KEY {
        return Err(SendError::NotAllowed(format!(
            "The PartitionKey of a message sent to '{name}' is longer than {MAX_PARTITION_KEY} characters."
        )));
    }
    match session_of(message) {
        Some(session) if session != key => Err(SendError::NotAllowed(format!(
            "The SessionId '{session}' and the PartitionKey '{key}' of a message sent to the partitioned entity '{name}' must be the same."
        ))),
        _ => Ok(()),
    }
}

/// The partition key a transactional send to `target` ties its transaction to: on a
/// partitioned entity, all of a transaction's messages share one.
pub fn transaction_partition(target: &Entity, message: &AmqpMessage) -> Option<String> {
    target
        .meta()
        .read(|p| p.enable_partitioning)
        .then(|| partition_of(message))
        .flatten()
}

/// The size checks of a send: the message against `MaxMessageSizeInKilobytes`, the entity's
/// bytes against `MaxSizeInMegabytes`.
fn check_sizes(meta: &EntityMeta, name: &str, held: usize, message: &AmqpMessage) -> Result<(), SendError> {
    let size = crate::amqp::message::encode(message).map(|b| b.len()).unwrap_or(0) as u64;
    let (max_message, max_entity) = meta.read(|p| {
        (
            p.max_message_size_in_kilobytes * 1024,
            p.max_size_in_megabytes * 1024 * 1024,
        )
    });
    if size > max_message {
        return Err(SendError::TooLarge(format!(
            "The message ({size} bytes) is larger than the {max_message} bytes '{name}' takes."
        )));
    }
    if held as u64 + size > max_entity {
        return Err(SendError::QuotaExceeded(format!(
            "The maximum entity size has been reached or exceeded for '{name}'. Size of entity in bytes: {held}, max entity size in bytes: {max_entity}."
        )));
    }
    Ok(())
}

pub struct Broker {
    /// Queues and topics share one namespace, keyed by lower-case name.
    entities: Mutex<BTreeMap<String, Entity>>,
    defaults: EntityProperties,
    auto_create: bool,
    changed: watch::Sender<u64>,
    /// Bumped by every change persistence keeps.
    version: Arc<AtomicU64>,
    pub created_at_ms: i64,
    auth: crate::auth::Auth,
}

impl Broker {
    /// `defaults` apply to entities created without a description (auto-created queues,
    /// queues and topics from the configuration).
    pub fn new(defaults: EntityProperties, auto_create: bool) -> Self {
        Self {
            entities: Mutex::new(BTreeMap::new()),
            defaults,
            auto_create,
            changed: watch::channel(0).0,
            version: Arc::new(AtomicU64::new(0)),
            created_at_ms: now_ms(),
            auth: crate::auth::Auth::default(),
        }
    }

    /// Shared access policies to check tokens against (none checked by default).
    pub fn set_auth(&mut self, auth: crate::auth::Auth) {
        self.auth = auth;
    }

    pub fn auth(&self) -> &crate::auth::Auth {
        &self.auth
    }

    /// Changes so far; persistence saves when it moves.
    pub fn version(&self) -> u64 {
        self.version.load(Ordering::Relaxed)
    }

    pub fn defaults(&self) -> &EntityProperties {
        &self.defaults
    }

    /// Bumped whenever a message becomes available somewhere or an entity goes away.
    pub fn subscribe(&self) -> watch::Receiver<u64> {
        self.changed.subscribe()
    }

    fn signal(&self) {
        self.changed.send_modify(|v| *v = v.wrapping_add(1));
    }

    pub fn create_queue(&self, name: &str, properties: EntityProperties, now: i64) -> Result<Arc<Queue>, AdminError> {
        validate_entity_name(name)?;
        let mut entities = self.entities.lock().unwrap();
        let key = name.to_ascii_lowercase();
        if entities.contains_key(&key) {
            return Err(AdminError::Conflict(format!(
                "The messaging entity '{name}' already exists."
            )));
        }
        let meta = EntityMeta::new(properties, now, self.version.clone());
        let queue = Queue::new(name.to_string(), meta, self.changed.clone());
        entities.insert(key, Entity::Queue(queue.clone()));
        Ok(queue)
    }

    /// The queue of that name, created with the defaults when nothing has the name yet.
    pub fn ensure_queue(&self, name: &str) -> Option<Arc<Queue>> {
        match self.entity(name) {
            Some(Entity::Queue(q)) => Some(q),
            Some(Entity::Topic(_)) => None,
            None => self
                .create_queue(name, self.defaults.clone(), now_ms())
                .ok()
                .or_else(|| self.queue(name)),
        }
    }

    pub fn update_queue(&self, name: &str, properties: EntityProperties, now: i64) -> Result<Arc<Queue>, AdminError> {
        let queue = self
            .queue(name)
            .ok_or_else(|| AdminError::NotFound(format!("The messaging entity '{name}' could not be found.")))?;
        queue.meta.set_properties(properties, now);
        Ok(queue)
    }

    pub fn delete_queue(&self, name: &str) -> Result<(), AdminError> {
        let key = name.to_ascii_lowercase();
        let mut entities = self.entities.lock().unwrap();
        match entities.get(&key) {
            Some(Entity::Queue(q)) => {
                q.meta.mark_deleted();
                entities.remove(&key);
                drop(entities);
                self.signal();
                Ok(())
            }
            _ => Err(AdminError::NotFound(format!(
                "The messaging entity '{name}' could not be found."
            ))),
        }
    }

    pub fn create_topic(&self, name: &str, properties: EntityProperties, now: i64) -> Result<Arc<Topic>, AdminError> {
        validate_entity_name(name)?;
        let mut entities = self.entities.lock().unwrap();
        let key = name.to_ascii_lowercase();
        if entities.contains_key(&key) {
            return Err(AdminError::Conflict(format!(
                "The messaging entity '{name}' already exists."
            )));
        }
        let topic = Arc::new(Topic {
            name: name.to_string(),
            meta: EntityMeta::new(properties, now, self.version.clone()),
            next_sequence: AtomicI64::new(1),
            subscriptions: Mutex::new(BTreeMap::new()),
            scheduled: Mutex::new(BTreeMap::new()),
            changed: self.changed.clone(),
            version: self.version.clone(),
        });
        entities.insert(key, Entity::Topic(topic.clone()));
        Ok(topic)
    }

    pub fn update_topic(&self, name: &str, properties: EntityProperties, now: i64) -> Result<Arc<Topic>, AdminError> {
        let topic = self
            .topic(name)
            .ok_or_else(|| AdminError::NotFound(format!("The messaging entity '{name}' could not be found.")))?;
        topic.meta.set_properties(properties, now);
        Ok(topic)
    }

    pub fn delete_topic(&self, name: &str) -> Result<(), AdminError> {
        let key = name.to_ascii_lowercase();
        let mut entities = self.entities.lock().unwrap();
        match entities.get(&key) {
            Some(Entity::Topic(t)) => {
                t.meta.mark_deleted();
                for subscription in t.subscriptions() {
                    subscription.meta().mark_deleted();
                }
                entities.remove(&key);
                drop(entities);
                self.signal();
                Ok(())
            }
            _ => Err(AdminError::NotFound(format!(
                "The messaging entity '{name}' could not be found."
            ))),
        }
    }

    pub fn entity(&self, name: &str) -> Option<Entity> {
        self.entities.lock().unwrap().get(&name.to_ascii_lowercase()).cloned()
    }

    pub fn queue(&self, name: &str) -> Option<Arc<Queue>> {
        match self.entity(name)? {
            Entity::Queue(q) => Some(q),
            Entity::Topic(_) => None,
        }
    }

    /// A subscription by its path, `events/Subscriptions/audit`.
    pub fn subscription_by_path(&self, path: &str) -> Option<Arc<Subscription>> {
        let at = path.to_ascii_lowercase().rfind(SUBSCRIPTIONS_SEGMENT)?;
        self.topic(&path[..at])?
            .subscription(&path[at + SUBSCRIPTIONS_SEGMENT.len()..])
    }

    pub fn topic(&self, name: &str) -> Option<Arc<Topic>> {
        match self.entity(name)? {
            Entity::Topic(t) => Some(t),
            Entity::Queue(_) => None,
        }
    }

    /// Queues sorted by name.
    pub fn queues(&self) -> Vec<Arc<Queue>> {
        let entities = self.entities.lock().unwrap();
        entities
            .values()
            .filter_map(|e| match e {
                Entity::Queue(q) => Some(q.clone()),
                Entity::Topic(_) => None,
            })
            .collect()
    }

    /// Topics sorted by name.
    pub fn topics(&self) -> Vec<Arc<Topic>> {
        let entities = self.entities.lock().unwrap();
        entities
            .values()
            .filter_map(|e| match e {
                Entity::Topic(t) => Some(t.clone()),
                Entity::Queue(_) => None,
            })
            .collect()
    }

    /// What a link address points at: a queue, a topic, a subscription, or the dead-letter
    /// sub-queue of a queue or subscription (`orders`, `amqp://host/orders/$DeadLetterQueue`,
    /// `events/Subscriptions/audit`). Unknown plain names become queues when auto-create is on.
    pub fn resolve(&self, address: &str) -> Option<Entity> {
        let path = entity_path(address);
        let lower = path.to_ascii_lowercase();
        let (path, dead_letter) = match lower.strip_suffix(DEAD_LETTER_SUFFIX) {
            Some(prefix) => (&path[..prefix.len()], true),
            None => (path, false),
        };
        let pick = |queue: Arc<Queue>| {
            if dead_letter {
                queue.dead_letter.clone().map(Entity::Queue)
            } else {
                Some(Entity::Queue(queue))
            }
        };
        if let Some(at) = path.to_ascii_lowercase().rfind(SUBSCRIPTIONS_SEGMENT) {
            let topic = self.topic(&path[..at])?;
            let subscription = topic.subscription(&path[at + SUBSCRIPTIONS_SEGMENT.len()..])?;
            return pick(subscription.queue.clone());
        }
        if path.is_empty() || path.contains('$') {
            return None;
        }
        match self.entity(path) {
            Some(Entity::Queue(q)) => pick(q),
            Some(Entity::Topic(t)) if !dead_letter => Some(Entity::Topic(t)),
            Some(Entity::Topic(_)) => None,
            None if self.auto_create => self.ensure_queue(path).and_then(pick),
            None => None,
        }
    }

    /// Whether a send would be refused now (a transaction checks its sends when they are
    /// staged).
    pub fn check_send(&self, target: &Entity, message: &AmqpMessage) -> Result<(), SendError> {
        let (name, status) = match target {
            Entity::Queue(q) if q.is_dead_letter_queue() => {
                return Err(SendError::NotAllowed(
                    "Messages can't be sent to a dead-letter queue.".into(),
                ))
            }
            Entity::Queue(q) => {
                if q.requires_session() && session_of(message).is_none() {
                    return Err(SendError::NotAllowed(format!(
                        "The SessionId was not set on a message, and it cannot be sent to the entity '{}'.",
                        q.name
                    )));
                }
                check_sizes(&q.meta, &q.name, q.size_in_bytes(), message)?;
                check_partitioning(&q.meta, &q.name, message)?;
                (&q.name, q.meta.read(|p| p.status))
            }
            Entity::Topic(t) => {
                check_sizes(&t.meta, &t.name, t.size_in_bytes(), message)?;
                check_partitioning(&t.meta, &t.name, message)?;
                (&t.name, t.meta.read(|p| p.status))
            }
        };
        if status.can_send() {
            Ok(())
        } else {
            Err(SendError::Disabled(format!(
                "The messaging entity '{name}' is disabled."
            )))
        }
    }

    /// Sends a message to a queue or topic, following forwarding; returns its sequence number.
    /// A message with a future `x-opt-scheduled-enqueue-time` waits for it.
    pub fn send(&self, target: &Entity, message: AmqpMessage, now: i64) -> Result<i64, SendError> {
        self.route(target, message, now, 0)
    }

    fn forward_target(&self, name: Option<String>, hops: usize) -> Option<Entity> {
        if hops >= MAX_FORWARD_HOPS {
            return None;
        }
        let name = name?;
        self.entity(entity_path(&name))
    }

    fn route(&self, target: &Entity, message: AmqpMessage, now: i64, hops: usize) -> Result<i64, SendError> {
        match target {
            Entity::Queue(queue) => {
                if queue.is_dead_letter_queue() {
                    return Err(SendError::NotAllowed(
                        "Messages can't be sent to a dead-letter queue.".into(),
                    ));
                }
                let (status, forward_to) = queue.meta.read(|p| (p.status, p.forward_to.clone()));
                if !status.can_send() {
                    return Err(SendError::Disabled(format!(
                        "The messaging entity '{}' is disabled.",
                        queue.name
                    )));
                }
                if queue.requires_session() && session_of(&message).is_none() {
                    return Err(SendError::NotAllowed(format!(
                        "The SessionId was not set on a message, and it cannot be sent to the entity '{}'. \
                         Entities that have session support enabled can only receive messages that have the SessionId set.",
                        queue.name
                    )));
                }
                check_sizes(&queue.meta, &queue.name, queue.size_in_bytes(), &message)?;
                check_partitioning(&queue.meta, &queue.name, &message)?;
                // A duplicate is accepted and dropped, as on Azure.
                if queue.meta.is_duplicate(&message, now) {
                    return Ok(0);
                }
                match self.forward_target(forward_to, hops) {
                    Some(next) => self.route(&next, message, now, hops + 1),
                    None => Ok(queue.enqueue(message, now)),
                }
            }
            Entity::Topic(topic) => {
                let (status, ttl_ms) = topic
                    .meta
                    .read(|p| (p.status, ticks_to_ms(p.default_message_time_to_live)));
                if !status.can_send() {
                    return Err(SendError::Disabled(format!(
                        "The messaging entity '{}' is disabled.",
                        topic.name
                    )));
                }
                topic.meta.touch(now);
                check_sizes(&topic.meta, &topic.name, topic.size_in_bytes(), &message)?;
                check_partitioning(&topic.meta, &topic.name, &message)?;
                if topic.meta.is_duplicate(&message, now) {
                    return Ok(0);
                }
                let sequence = topic.next_sequence.fetch_add(1, Ordering::Relaxed);
                match scheduled_time(&message).filter(|at| *at > now) {
                    // Rules see the message when its time comes.
                    Some(at) => {
                        topic.scheduled.lock().unwrap().insert(sequence, (at, message));
                        topic.meta.dirty();
                    }
                    None => self.fan_out(topic, sequence, ttl_ms, message, now, hops),
                }
                Ok(sequence)
            }
        }
    }

    fn fan_out(&self, topic: &Topic, sequence: i64, ttl_ms: Option<i64>, message: AmqpMessage, now: i64, hops: usize) {
        for subscription in topic.subscriptions() {
            let (status, forward_to) = subscription.meta().read(|p| (p.status, p.forward_to.clone()));
            if status == EntityStatus::Disabled {
                continue;
            }
            let target = self.forward_target(forward_to, hops);
            for copy in subscription.copies(&message) {
                match &target {
                    // A forwarding target that refuses the message does not fail the send.
                    Some(next) => {
                        let _ = self.route(next, copy, now, hops + 1);
                    }
                    None => {
                        subscription.queue.enqueue_with(copy, Some(sequence), ttl_ms, now);
                    }
                }
            }
        }
    }

    /// Topic messages whose scheduled time came go to the subscriptions.
    fn release_scheduled_topic_messages(&self, now: i64) {
        for topic in self.topics() {
            let due: Vec<(i64, AmqpMessage)> = {
                let mut scheduled = topic.scheduled.lock().unwrap();
                let ready: Vec<i64> = scheduled
                    .iter()
                    .filter(|(_, (at, _))| *at <= now)
                    .map(|(seq, _)| *seq)
                    .collect();
                ready
                    .into_iter()
                    .filter_map(|seq| scheduled.remove(&seq).map(|(_, m)| (seq, m)))
                    .collect()
            };
            if !due.is_empty() {
                topic.meta.dirty();
            }
            let ttl_ms = topic.meta.read(|p| ticks_to_ms(p.default_message_time_to_live));
            for (sequence, message) in due {
                self.fan_out(&topic, sequence, ttl_ms, message, now, 0);
            }
        }
    }

    /// Every message holder: queues, subscriptions, and their dead-letter sub-queues.
    fn holders(&self) -> Vec<Arc<Queue>> {
        let entities: Vec<Entity> = self.entities.lock().unwrap().values().cloned().collect();
        let mut out = Vec::new();
        for entity in entities {
            let queues = match entity {
                Entity::Queue(q) => vec![q],
                Entity::Topic(t) => t.subscriptions().into_iter().map(|s| s.queue.clone()).collect(),
            };
            for q in queues {
                if let Some(dlq) = q.dead_letter_queue() {
                    out.push(dlq.clone());
                }
                out.push(q);
            }
        }
        out
    }

    /// Releases expired locks, enqueues scheduled messages whose time came and expires
    /// messages everywhere; returns the locks released.
    pub fn sweep(&self, now: i64) -> usize {
        self.release_scheduled_topic_messages(now);
        let released = self.holders().iter().map(|q| q.sweep(now)).sum();
        self.forward_dead_letters(now);
        for entity in self.entities.lock().unwrap().values() {
            entity.meta().forget_old_ids(now);
        }
        self.delete_idle(now);
        released
    }

    /// Deletes queues, topics and subscriptions idle for their `AutoDeleteOnIdle`. A topic
    /// counts the activity of its subscriptions as its own.
    fn delete_idle(&self, now: i64) {
        for queue in self.queues() {
            if queue.meta.idle_since(queue.meta.last_activity_ms(), now) {
                tracing::info!("deleting the queue {} after its idle time", queue.name);
                let _ = self.delete_queue(&queue.name);
            }
        }
        for topic in self.topics() {
            for subscription in topic.subscriptions() {
                let meta = subscription.meta();
                if meta.idle_since(meta.last_activity_ms(), now) {
                    tracing::info!(
                        "deleting the subscription {} after its idle time",
                        subscription.queue.name
                    );
                    let _ = topic.delete_subscription(&subscription.name);
                }
            }
            let last = topic
                .subscriptions()
                .iter()
                .map(|s| s.meta().last_activity_ms())
                .fold(topic.meta.last_activity_ms(), i64::max);
            if topic.meta.idle_since(last, now) {
                tracing::info!("deleting the topic {} after its idle time", topic.name);
                let _ = self.delete_topic(&topic.name);
            }
        }
    }

    /// Dead letters of an entity with `ForwardDeadLetteredMessagesTo` go to that entity, with
    /// the source in `DeadLetterSource`. One a target refuses stays in the dead-letter queue.
    fn forward_dead_letters(&self, now: i64) {
        for source in self.holders().iter().filter(|q| !q.is_dead_letter_queue()) {
            let target_name = source.meta.read(|p| p.forward_dead_lettered_messages_to.clone());
            let (Some(target), Some(dlq)) = (self.forward_target(target_name, 0), source.dead_letter_queue()) else {
                continue;
            };
            for stored in dlq.drain_available() {
                let mut message = stored.message.clone();
                message
                    .message_annotations
                    .get_or_insert_with(|| MessageAnnotations(Default::default()))
                    .0
                    .insert(
                        OwnedKey::Symbol(Symbol::from("x-opt-deadletter-source")),
                        Value::String(source.name.clone()),
                    );
                if self.route(&target, message, now, 1).is_err() {
                    dlq.put_back(stored);
                }
            }
        }
    }
}

/// Queue and topic names: letters, digits, `.`, `-`, `_` and `/` between segments.
fn validate_entity_name(name: &str) -> Result<(), AdminError> {
    let ok = !name.is_empty()
        && name.len() <= 260
        && !name.starts_with('/')
        && !name.ends_with('/')
        && !name.contains("//")
        && name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_' | '/'))
        && !name
            .to_ascii_lowercase()
            .contains(SUBSCRIPTIONS_SEGMENT.trim_end_matches('/'));
    if ok {
        Ok(())
    } else {
        Err(AdminError::BadRequest(format!(
            "The entity name '{name}' is not valid."
        )))
    }
}

/// Subscription and rule names: no `/`, at most 50 characters (`$Default` is allowed).
fn validate_simple_name(name: &str, kind: &str) -> Result<(), AdminError> {
    let ok = !name.is_empty()
        && name.len() <= 50
        && (name == DEFAULT_RULE_NAME
            || name
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')));
    if ok {
        Ok(())
    } else {
        Err(AdminError::BadRequest(format!(
            "The {kind} name '{name}' is not valid."
        )))
    }
}

/// `amqp://host:port/orders/` → `orders`.
pub fn entity_path(address: &str) -> &str {
    let without_scheme = match address.find("://") {
        Some(i) => {
            let rest = &address[i + 3..];
            rest.find('/').map(|j| &rest[j + 1..]).unwrap_or("")
        }
        None => address,
    };
    without_scheme.trim_matches('/')
}

#[cfg(test)]
mod tests {
    use super::*;
    use fe2o3_amqp_types::messaging::AmqpValue;

    fn message(text: &str) -> AmqpMessage {
        Message {
            header: None,
            delivery_annotations: None,
            message_annotations: None,
            properties: None,
            application_properties: None,
            body: Body::Value(AmqpValue(Value::String(text.into()))),
            footer: None,
        }
    }

    fn typed(kind: &str) -> AmqpMessage {
        let mut m = message(kind);
        let mut props = ApplicationProperties(Default::default());
        props.0.insert("MessageType".into(), SimpleValue::String(kind.into()));
        m.application_properties = Some(props);
        m
    }

    fn defaults() -> EntityProperties {
        EntityProperties {
            lock_duration: 30_000 * TICKS_PER_MS,
            max_delivery_count: 3,
            ..Default::default()
        }
    }

    fn broker() -> Broker {
        Broker::new(defaults(), true)
    }

    fn queue(b: &Broker, name: &str) -> Arc<Queue> {
        b.create_queue(name, b.defaults().clone(), 0).unwrap()
    }

    fn dead_letter_reason(m: &StoredMessage) -> Option<String> {
        match m.message.application_properties.as_ref()?.0.get("DeadLetterReason")? {
            SimpleValue::String(s) => Some(s.clone()),
            _ => None,
        }
    }

    #[test]
    fn sequence_numbers_start_at_one_and_grow() {
        let q = queue(&broker(), "orders");
        assert_eq!(q.enqueue(message("a"), 0), 1);
        assert_eq!(q.enqueue(message("b"), 0), 2);
    }

    #[test]
    fn lock_then_complete_removes_the_message() {
        let q = queue(&broker(), "orders");
        q.enqueue(message("a"), 0);
        let locked = q.lock_next(0).unwrap();
        assert_eq!(locked.message.delivery_count, 1);
        assert_eq!(locked.locked_until_ms, 30_000);
        assert!(q.complete(&locked.token));
        assert!(q.lock_next(0).is_none());
        assert_eq!(q.active_count(), 0);
    }

    #[test]
    fn abandon_returns_the_message_until_the_max_delivery_count() {
        let q = queue(&broker(), "orders");
        q.enqueue(message("a"), 0);
        for attempt in 1..=3 {
            let locked = q.lock_next(0).unwrap();
            assert_eq!(locked.message.delivery_count, attempt);
            q.abandon(&locked.token, 0);
        }
        assert!(q.lock_next(0).is_none());
        let dead = q.dead_letter_queue().unwrap().peek(0, 10, 0);
        assert_eq!(dead.len(), 1);
        assert_eq!(
            dead_letter_reason(&dead[0]).as_deref(),
            Some("MaxDeliveryCountExceeded")
        );
        assert_eq!(dead[0].dead_letter_source.as_deref(), Some("orders"));
        assert_eq!(q.dead_letter_count(), 1);
    }

    #[test]
    fn dead_letter_keeps_the_reason_given() {
        let q = queue(&broker(), "orders");
        q.enqueue(message("a"), 0);
        let locked = q.lock_next(0).unwrap();
        assert!(q.dead_letter(&locked.token, Some("BadInput".into()), Some("currency".into()), 5));
        let dead = q.dead_letter_queue().unwrap().peek(0, 10, 5);
        assert_eq!(dead_letter_reason(&dead[0]).as_deref(), Some("BadInput"));
        assert_eq!(dead[0].enqueued_sequence_number, 1);
    }

    #[test]
    fn peek_includes_locked_messages_in_order_and_locks_nothing() {
        let q = queue(&broker(), "orders");
        q.enqueue(message("a"), 0);
        q.enqueue(message("b"), 0);
        q.enqueue(message("c"), 0);
        let _locked = q.lock_next(0).unwrap();
        let peeked = q.peek(0, 10, 0);
        assert_eq!(
            peeked.iter().map(|m| m.sequence_number).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert_eq!(q.peek(2, 1, 0)[0].sequence_number, 2);
        assert_eq!(q.lock_next(0).unwrap().message.sequence_number, 2);
    }

    #[test]
    fn expired_locks_are_abandoned() {
        let q = queue(&broker(), "orders");
        q.enqueue(message("a"), 0);
        q.lock_next(0).unwrap();
        assert_eq!(q.sweep(29_999), 0);
        assert_eq!(q.sweep(30_000), 1);
        assert_eq!(q.lock_next(30_000).unwrap().message.delivery_count, 2);
    }

    #[test]
    fn renewing_a_lock_pushes_its_expiry() {
        let q = queue(&broker(), "orders");
        q.enqueue(message("a"), 0);
        let locked = q.lock_next(0).unwrap();
        assert_eq!(
            q.renew_locks(&[locked.token, Uuid::new_v4()], 10_000),
            vec![Some(40_000), None]
        );
        assert_eq!(q.sweep(30_000), 0);
    }

    #[test]
    fn take_next_removes_without_a_lock() {
        let q = queue(&broker(), "orders");
        q.enqueue(message("a"), 0);
        assert_eq!(q.take_next(0).unwrap().delivery_count, 1);
        assert_eq!(q.active_count(), 0);
    }

    #[test]
    fn addresses_resolve_case_insensitively_with_dead_letter_suffix() {
        let b = broker();
        let Some(Entity::Queue(q)) = b.resolve("amqp://127.0.0.1:5682/Orders") else {
            panic!()
        };
        assert_eq!(q.name, "Orders");
        let Some(Entity::Queue(again)) = b.resolve("orders") else {
            panic!()
        };
        assert!(Arc::ptr_eq(&again, &q));
        let Some(Entity::Queue(dlq)) = b.resolve("orders/$DeadLetterQueue") else {
            panic!()
        };
        assert!(dlq.is_dead_letter_queue());
        assert!(b.resolve("$cbs").is_none());
    }

    #[test]
    fn time_to_live_drops_expired_messages() {
        let q = queue(&broker(), "orders");
        let mut m = message("a");
        m.header = Some(fe2o3_amqp_types::messaging::Header {
            ttl: Some(1_000),
            ..Default::default()
        });
        q.enqueue(m, 0);
        assert!(q.lock_next(1_000).is_none());
        assert_eq!(q.dead_letter_count(), 0);
    }

    #[test]
    fn expired_messages_are_dead_lettered_when_asked() {
        let b = broker();
        let props = EntityProperties {
            default_message_time_to_live: 1_000 * TICKS_PER_MS,
            dead_lettering_on_message_expiration: true,
            ..defaults()
        };
        let q = b.create_queue("orders", props, 0).unwrap();
        q.enqueue(message("a"), 0);
        assert_eq!(q.active_count(), 1);
        b.sweep(1_000);
        assert_eq!(q.active_count(), 0);
        let dead = q.dead_letter_queue().unwrap().peek(0, 10, 1_000);
        assert_eq!(dead_letter_reason(&dead[0]).as_deref(), Some("TTLExpiredException"));
    }

    #[test]
    fn names_are_shared_by_queues_and_topics() {
        let b = broker();
        queue(&b, "orders");
        assert!(matches!(
            b.create_topic("Orders", defaults(), 0),
            Err(AdminError::Conflict(_))
        ));
        assert!(matches!(
            b.create_queue("bad//name", defaults(), 0),
            Err(AdminError::BadRequest(_))
        ));
        assert!(b.delete_topic("orders").is_err());
        assert!(b.delete_queue("orders").is_ok());
        assert!(b.queue("orders").is_none());
    }

    #[test]
    fn topics_fan_out_by_rule_with_the_topic_sequence_number() {
        let b = broker();
        let topic = b.create_topic("events", defaults(), 0).unwrap();
        let all = topic.create_subscription("all", defaults(), None, 0).unwrap();
        let shipments = topic
            .create_subscription(
                "shipments",
                defaults(),
                Some(Rule {
                    name: "shipments".into(),
                    filter: Filter::sql("MessageType LIKE '%Shipment%'").unwrap(),
                    action: None,
                    created_at_ms: 0,
                }),
                0,
            )
            .unwrap();
        let target = Entity::Topic(topic.clone());
        b.send(&target, typed("ShipmentCreated"), 0).unwrap();
        b.send(&target, typed("Heartbeat"), 0).unwrap();
        assert_eq!(all.queue.active_count(), 2);
        assert_eq!(shipments.queue.active_count(), 1);
        assert_eq!(shipments.queue.peek(0, 10, 0)[0].sequence_number, 1);
        assert_eq!(all.queue.peek(0, 10, 0)[1].sequence_number, 2);

        let Some(Entity::Queue(q)) = b.resolve("Events/subscriptions/SHIPMENTS") else {
            panic!()
        };
        assert!(Arc::ptr_eq(&q, &shipments.queue));
        let Some(Entity::Queue(dlq)) = b.resolve("events/Subscriptions/shipments/$DeadLetterQueue") else {
            panic!()
        };
        assert!(dlq.is_dead_letter_queue());
        assert!(b.resolve("events/Subscriptions/missing").is_none());
        assert!(b.resolve("events/$DeadLetterQueue").is_none());
    }

    fn scheduled_at(text: &str, at: i64) -> AmqpMessage {
        let mut m = message(text);
        let mut annotations = fe2o3_amqp_types::messaging::MessageAnnotations(Default::default());
        annotations.0.insert(
            OwnedKey::Symbol(Symbol::from(SCHEDULED_ENQUEUE_TIME)),
            Value::Timestamp(fe2o3_amqp_types::primitives::Timestamp::from_milliseconds(at)),
        );
        m.message_annotations = Some(annotations);
        m
    }

    #[test]
    fn scheduled_messages_wait_for_their_time() {
        let q = queue(&broker(), "orders");
        assert_eq!(q.enqueue(scheduled_at("later", 5_000), 0), 1);
        assert_eq!(q.enqueue(scheduled_at("never", 9_000), 0), 2);
        assert!(q.lock_next(1_000).is_none());
        let peeked = q.peek(0, 10, 1_000);
        assert_eq!(peeked.len(), 2);
        assert!(peeked.iter().all(|m| m.state == MessageState::Scheduled));
        assert_eq!((q.scheduled_count(), q.active_count()), (2, 0));
        assert_eq!(q.cancel_scheduled(&[2, 42]), 1);
        let locked = q.lock_next(5_000).unwrap();
        assert_eq!(locked.message.sequence_number, 1);
        assert_eq!(locked.message.enqueued_at_ms, 5_000);
        assert_eq!(locked.message.state, MessageState::Active);
        assert_eq!(q.scheduled_count(), 0);
        assert!(q.peek(0, 10, 20_000).iter().all(|m| m.sequence_number == 1));
    }

    #[test]
    fn deferred_messages_come_back_by_sequence_number_only() {
        let q = queue(&broker(), "orders");
        q.enqueue(message("a"), 0);
        q.enqueue(message("b"), 0);
        let first = q.lock_next(0).unwrap();
        let changes = [("step".to_string(), SimpleValue::String("deferred".into()))];
        assert!(q.settle(&first.token, Outcome::Defer, &changes, 0));
        assert_eq!(
            q.lock_next(0).unwrap().message.sequence_number,
            2,
            "a deferred message is skipped"
        );
        assert!(q.lock_next(0).is_none());
        assert_eq!(q.active_count(), 2, "deferred messages count as active");
        let peeked = q.peek(1, 1, 0);
        assert_eq!(peeked[0].state, MessageState::Deferred);
        assert_eq!(
            peeked[0].message.application_properties.as_ref().unwrap().0.get("step"),
            Some(&SimpleValue::String("deferred".into()))
        );

        assert_eq!(q.receive_deferred(&[1, 7], true, None, 0).unwrap_err(), 7);
        let again = q.receive_deferred(&[1], true, None, 10).unwrap().remove(0);
        assert_eq!((again.message.delivery_count, again.locked_until_ms), (2, 30_010));
        assert!(q.abandon(&again.token, 10));
        assert!(q.lock_next(10).is_none(), "abandoned, it is deferred again");
        let last = q.receive_deferred(&[1], true, None, 20).unwrap().remove(0);
        assert!(q.complete(&last.token));
        assert!(q.receive_deferred(&[1], false, None, 20).is_err());
    }

    fn in_session_named(text: &str, session: &str) -> AmqpMessage {
        let mut m = message(text);
        m.properties = Some(fe2o3_amqp_types::messaging::Properties {
            group_id: Some(session.into()),
            ..Default::default()
        });
        m
    }

    #[test]
    fn sessions_are_locked_by_one_receiver_and_keep_their_state() {
        let b = broker();
        let props = EntityProperties {
            requires_session: true,
            ..defaults()
        };
        let q = b.create_queue("orders", props, 0).unwrap();
        assert!(matches!(
            b.send(&Entity::Queue(q.clone()), message("no session"), 0),
            Err(SendError::NotAllowed(_))
        ));
        for (text, session) in [("a1", "a"), ("b1", "b"), ("a2", "a")] {
            b.send(&Entity::Queue(q.clone()), in_session_named(text, session), 0)
                .unwrap();
        }
        let (alice, bob) = (Uuid::new_v4(), Uuid::new_v4());
        assert_eq!(q.accept_session(None, alice, 0).unwrap(), ("a".into(), 30_000));
        assert_eq!(q.accept_session(None, bob, 0).unwrap().0, "b", "a is taken");
        assert_eq!(
            q.accept_session(Some("a"), bob, 0),
            Err(SessionError::Locked("a".into()))
        );
        assert_eq!(
            q.accept_session(None, Uuid::new_v4(), 0),
            Err(SessionError::NoneAvailable)
        );

        let first = q.lock_next_in(Some("a"), 0).unwrap();
        let second = q.lock_next_in(Some("a"), 0).unwrap();
        assert_eq!((first.message.sequence_number, second.message.sequence_number), (1, 3));
        assert!(q.lock_next_in(Some("a"), 0).is_none());
        assert_eq!(q.peek_in(0, 10, Some("b"), 0).len(), 1);

        q.set_session_state("a", Some(b"step-2".to_vec()));
        assert_eq!(q.renew_session_lock("a", 20_000), Some(50_000));
        assert!(q.holds_session("a", &alice, 40_000));
        q.release_session("a", &alice);
        assert!(!q.holds_session("a", &alice, 40_000));
        assert_eq!(q.accept_session(Some("a"), bob, 40_000).unwrap().0, "a");
        assert_eq!(q.session_state("a").as_deref(), Some(&b"step-2"[..]));
        assert!(!q.holds_session("b", &bob, 30_000), "the lock of b ran out");
        assert_eq!(q.renew_session_lock("b", 30_000), None);
        assert_eq!(q.session_ids(), vec!["a".to_string(), "b".to_string()]);
        assert!(!q.dead_letter_queue().unwrap().requires_session());
    }

    #[test]
    fn batch_delete_takes_the_oldest_available_messages_enqueued_before_the_cutoff() {
        let q = queue(&broker(), "orders");
        for (text, at) in [("old-1", 0), ("old-2", 10), ("old-3", 20), ("new", 100)] {
            q.enqueue(message(text), at);
        }
        q.enqueue(scheduled_at("scheduled", 50), 30);
        let locked = q.lock_next(40).unwrap();
        assert_eq!(locked.message.sequence_number, 1);
        let deferred = q.lock_next(40).unwrap();
        assert!(q.settle(&deferred.token, Outcome::Defer, &[], 40));

        assert_eq!(q.delete_available(10, 100, None, 45), 1, "only old-3 is eligible");
        assert_eq!(q.delete_available(10, 100, None, 45), 0);
        let left: Vec<i64> = q.peek(0, 10, 45).iter().map(|m| m.sequence_number).collect();
        assert_eq!(left, vec![1, 2, 4, 5], "locked, deferred, new and scheduled stay");
        assert_eq!(q.size_in_bytes(), q.recount());

        for i in 0..5 {
            q.enqueue(message(&format!("more-{i}")), 200);
        }
        assert_eq!(q.delete_available(2, 300, None, 300), 2, "new, and scheduled now due");
        let left: Vec<i64> = q.peek(0, 10, 300).iter().map(|m| m.sequence_number).collect();
        assert_eq!(left, vec![1, 2, 6, 7, 8, 9, 10], "the oldest went first");
        assert!(q.complete(&locked.token));
    }

    #[test]
    fn batch_delete_keeps_to_its_session_and_skips_sessions_held_by_others() {
        let b = broker();
        let props = EntityProperties {
            requires_session: true,
            ..defaults()
        };
        let q = b.create_queue("orders", props, 0).unwrap();
        for (text, session) in [("a1", "a"), ("b1", "b"), ("a2", "a"), ("c1", "c")] {
            b.send(&Entity::Queue(q.clone()), in_session_named(text, session), 0)
                .unwrap();
        }
        q.accept_session(Some("b"), Uuid::new_v4(), 0).unwrap();
        assert_eq!(q.delete_available(10, 1, Some("a"), 0), 2);
        assert_eq!(q.delete_available(10, 1, None, 0), 1, "c goes, b is held");
        assert_eq!(q.peek_in(0, 10, Some("b"), 0).len(), 1);
        assert_eq!(q.delete_available(10, 1, None, 40_000), 1, "the lock of b ran out");
        assert_eq!(q.active_count(), 0);
    }

    #[test]
    fn topics_fan_out_scheduled_messages_when_due() {
        let b = broker();
        let topic = b.create_topic("events", defaults(), 0).unwrap();
        let sub = topic.create_subscription("s", defaults(), None, 0).unwrap();
        let seq = b
            .send(&Entity::Topic(topic.clone()), scheduled_at("later", 5_000), 0)
            .unwrap();
        assert_eq!((topic.scheduled_count(), sub.queue.active_count()), (1, 0));
        b.sweep(4_999);
        assert_eq!(sub.queue.active_count(), 0);
        b.sweep(5_000);
        assert_eq!((topic.scheduled_count(), sub.queue.active_count()), (0, 1));
        assert_eq!(sub.queue.peek(0, 1, 5_000)[0].sequence_number, seq);
        let cancelled = b
            .send(&Entity::Topic(topic.clone()), scheduled_at("never", 9_000), 6_000)
            .unwrap();
        assert_eq!(Entity::Topic(topic.clone()).cancel_scheduled(&[cancelled]), 1);
        b.sweep(10_000);
        assert_eq!(sub.queue.active_count(), 1);
    }

    #[test]
    fn rule_actions_make_their_own_copies() {
        let b = broker();
        let topic = b.create_topic("events", defaults(), 0).unwrap();
        let sub = topic.create_subscription("s", defaults(), None, 0).unwrap();
        let rule = |name: &str, filter: &str, action: Option<&str>| Rule {
            name: name.into(),
            filter: Filter::sql(filter).unwrap(),
            action: action.map(|a| SqlAction::parse(a).unwrap()),
            created_at_ms: 0,
        };
        sub.create_rule(rule("also-all", "1=1", None)).unwrap();
        sub.create_rule(rule("tag-a", "MessageType = 'A'", Some("SET tagged = 'yes'")))
            .unwrap();
        b.send(&Entity::Topic(topic.clone()), typed("A"), 0).unwrap();
        let got = sub.queue.peek(0, 10, 0);
        assert_eq!(got.len(), 2, "one plain copy for both plain rules, one for the action");
        let props = |m: &StoredMessage, k: &str| m.message.application_properties.as_ref().unwrap().0.get(k).cloned();
        assert_eq!(props(&got[0], "tagged"), None);
        assert_eq!(props(&got[1], "tagged"), Some(SimpleValue::String("yes".into())));
        assert_eq!(props(&got[1], "RuleName"), Some(SimpleValue::String("tag-a".into())));
        assert_ne!(got[0].sequence_number, got[1].sequence_number);
        assert_eq!(got[1].enqueued_sequence_number, 1);
        b.send(&Entity::Topic(topic), typed("B"), 0).unwrap();
        assert_eq!(sub.queue.active_count(), 3);
    }

    #[test]
    fn rules_can_be_replaced_and_removed() {
        let b = broker();
        let topic = b.create_topic("events", defaults(), 0).unwrap();
        let sub = topic.create_subscription("s", defaults(), None, 0).unwrap();
        assert!(matches!(
            sub.create_rule(Rule::default_rule(0)),
            Err(AdminError::Conflict(_))
        ));
        sub.delete_rule(DEFAULT_RULE_NAME).unwrap();
        b.send(&Entity::Topic(topic.clone()), typed("A"), 0).unwrap();
        assert_eq!(sub.queue.active_count(), 0, "no rule, no message");
        sub.create_rule(Rule {
            name: "only-b".into(),
            filter: Filter::sql("MessageType = 'B'").unwrap(),
            action: None,
            created_at_ms: 0,
        })
        .unwrap();
        b.send(&Entity::Topic(topic.clone()), typed("A"), 0).unwrap();
        b.send(&Entity::Topic(topic.clone()), typed("B"), 0).unwrap();
        assert_eq!(sub.queue.active_count(), 1);
    }

    #[test]
    fn forwarding_and_status() {
        let b = broker();
        let target = queue(&b, "target");
        let props = EntityProperties {
            forward_to: Some("http://127.0.0.1:5682/target".into()),
            ..defaults()
        };
        let source = b.create_queue("source", props, 0).unwrap();
        b.send(&Entity::Queue(source.clone()), message("a"), 0).unwrap();
        assert_eq!(source.active_count(), 0);
        assert_eq!(target.active_count(), 1);

        let disabled = EntityProperties {
            status: EntityStatus::SendDisabled,
            ..defaults()
        };
        b.update_queue("target", disabled, 1).unwrap();
        assert!(matches!(
            b.send(&Entity::Queue(target.clone()), message("b"), 1),
            Err(SendError::Disabled(_))
        ));
        assert!(target.lock_next(1).is_some(), "send-disabled still receives");
        assert_eq!(target.meta.updated_at_ms(), 1);
    }

    #[test]
    fn dead_letters_are_forwarded_when_asked() {
        let b = broker();
        let archive = queue(&b, "archive");
        let props = EntityProperties {
            forward_dead_lettered_messages_to: Some("archive".into()),
            ..defaults()
        };
        let source = b.create_queue("source", props, 0).unwrap();
        source.enqueue(message("bad"), 0);
        source.enqueue(message("worse"), 0);
        for _ in 0..2 {
            let locked = source.lock_next(0).unwrap();
            source.dead_letter(&locked.token, Some("Bad".into()), None, 0);
        }
        b.update_queue(
            "archive",
            EntityProperties {
                status: EntityStatus::SendDisabled,
                ..defaults()
            },
            0,
        )
        .unwrap();
        b.sweep(1);
        assert_eq!(
            (source.dead_letter_count(), archive.active_count()),
            (2, 0),
            "kept while refused"
        );
        b.update_queue("archive", defaults(), 2).unwrap();
        b.sweep(3);
        assert_eq!((source.dead_letter_count(), archive.active_count()), (0, 2));
        let forwarded = archive.peek(0, 1, 3).remove(0);
        let annotation = forwarded
            .message
            .message_annotations
            .as_ref()
            .unwrap()
            .0
            .get(&OwnedKey::Symbol(Symbol::from("x-opt-deadletter-source")))
            .cloned();
        assert_eq!(annotation, Some(Value::String("source".into())));
        assert_eq!(dead_letter_reason(&forwarded).as_deref(), Some("Bad"));
    }

    fn with_id(text: &str, id: &str) -> AmqpMessage {
        let mut m = message(text);
        m.properties = Some(fe2o3_amqp_types::messaging::Properties {
            message_id: Some(fe2o3_amqp_types::messaging::MessageId::String(id.into())),
            ..Default::default()
        });
        m
    }

    #[test]
    fn duplicates_are_dropped_within_the_window() {
        let b = broker();
        let props = EntityProperties {
            requires_duplicate_detection: true,
            duplicate_detection_history_time_window: 60_000 * TICKS_PER_MS,
            ..defaults()
        };
        let q = b.create_queue("orders", props.clone(), 0).unwrap();
        let target = Entity::Queue(q.clone());
        assert_eq!(b.send(&target, with_id("a", "m-1"), 0).unwrap(), 1);
        assert_eq!(
            b.send(&target, with_id("a again", "m-1"), 1_000).unwrap(),
            0,
            "accepted, dropped"
        );
        assert_eq!(b.send(&target, with_id("b", "m-2"), 1_000).unwrap(), 2);
        assert_eq!(q.active_count(), 2);
        b.sweep(60_500);
        assert_eq!(
            q.meta.recent_ids().len(),
            1,
            "m-1 is forgotten after the window, m-2 not yet"
        );
        assert_eq!(b.send(&target, with_id("a later", "m-1"), 60_500).unwrap(), 3);

        let topic = b.create_topic("events", props, 0).unwrap();
        let sub = topic.create_subscription("s", defaults(), None, 0).unwrap();
        b.send(&Entity::Topic(topic.clone()), with_id("t", "t-1"), 0).unwrap();
        b.send(&Entity::Topic(topic.clone()), with_id("t", "t-1"), 0).unwrap();
        assert_eq!(sub.queue.active_count(), 1);
        let plain = queue(&b, "plain");
        b.send(&Entity::Queue(plain.clone()), with_id("x", "same"), 0).unwrap();
        b.send(&Entity::Queue(plain.clone()), with_id("x", "same"), 0).unwrap();
        assert_eq!(plain.active_count(), 2, "off by default");
    }

    #[test]
    fn idle_entities_are_deleted_after_their_auto_delete_time() {
        let b = broker();
        let idle = EntityProperties {
            auto_delete_on_idle: 10_000 * TICKS_PER_MS,
            ..defaults()
        };
        b.create_queue("quiet", idle.clone(), 0).unwrap();
        let busy = b.create_queue("busy", idle.clone(), 0).unwrap();
        queue(&b, "forever");
        let topic = b.create_topic("events", idle.clone(), 0).unwrap();
        let sub = topic.create_subscription("reader", defaults(), None, 0).unwrap();
        topic.create_subscription("gone", idle, None, 0).unwrap();

        busy.enqueue(message("a"), 6_000);
        sub.meta().touch_by_receiver(8_000);
        b.sweep(9_999);
        assert!(b.queue("quiet").is_some(), "not idle long enough yet");
        b.sweep(10_000);
        assert!(b.queue("quiet").is_none());
        assert!(b.queue("busy").is_some() && b.queue("forever").is_some());
        assert!(topic.subscription("gone").is_none(), "an idle subscription goes");
        assert!(b.topic("events").is_some(), "its subscription kept the topic busy");
        b.sweep(18_000);
        assert!(b.topic("events").is_none());
        b.sweep(16_000);
        assert!(b.queue("busy").is_none());
    }

    #[test]
    fn the_byte_count_follows_every_operation() {
        let b = broker();
        let props = EntityProperties {
            max_delivery_count: 1,
            ..defaults()
        };
        let q = b.create_queue("orders", props, 0).unwrap();
        let check = |q: &Arc<Queue>| {
            let dlq = q.dead_letter_queue().unwrap();
            assert_eq!(q.size_in_bytes(), q.recount() + dlq.recount());
        };
        for text in ["a", "b", "c", "d", "e"] {
            q.enqueue(message(text), 0);
        }
        q.enqueue(scheduled_at("later", 9_000), 0);
        let cancelled = q.enqueue(scheduled_at("never", 9_000), 0);
        check(&q);
        let l = q.lock_next(0).unwrap();
        q.complete(&l.token);
        check(&q);
        let l = q.lock_next(0).unwrap();
        q.abandon(&l.token, 0); // max delivery count 1: dead-lettered
        check(&q);
        let l = q.lock_next(0).unwrap();
        q.settle(&l.token, Outcome::Defer, &[], 0);
        q.receive_deferred(&[l.message.sequence_number], false, None, 0)
            .unwrap();
        check(&q);
        q.take_next(0).unwrap();
        q.cancel_scheduled(&[cancelled]);
        check(&q);
        q.lock_next(0).unwrap();
        b.sweep(60_000); // the lock runs out and the scheduled message comes due
        check(&q);
        assert!(q.size_in_bytes() > 0);
    }

    #[test]
    fn sizes_are_enforced() {
        let b = broker();
        let small = EntityProperties {
            max_message_size_in_kilobytes: 1,
            max_size_in_megabytes: 1,
            ..defaults()
        };
        let q = b.create_queue("small", small.clone(), 0).unwrap();
        let target = Entity::Queue(q.clone());
        assert!(matches!(
            b.send(&target, message(&"x".repeat(2_000)), 0),
            Err(SendError::TooLarge(_))
        ));
        assert!(matches!(
            b.check_send(&target, &message(&"x".repeat(2_000))),
            Err(SendError::TooLarge(_))
        ));
        let mut sent = 0;
        let refused = loop {
            match b.send(&target, message(&"x".repeat(900)), 0) {
                Ok(_) => sent += 1,
                Err(e) => break e,
            }
        };
        assert!(matches!(refused, SendError::QuotaExceeded(_)));
        assert!(q.size_in_bytes() <= 1024 * 1024);
        assert!(sent > 1_000, "{sent} messages fit in a megabyte");
        let topic = b.create_topic("events", small, 0).unwrap();
        topic.create_subscription("s", defaults(), None, 0).unwrap();
        assert!(matches!(
            b.send(&Entity::Topic(topic), message(&"x".repeat(2_000)), 0),
            Err(SendError::TooLarge(_))
        ));
        assert_eq!(q.max_message_bytes(), 1024);
    }

    fn keyed(id: &str, key: Option<&str>, session: Option<&str>) -> AmqpMessage {
        let mut m = with_id("x", id);
        m.properties.as_mut().unwrap().group_id = session.map(Into::into);
        if let Some(key) = key {
            let mut a = MessageAnnotations(Default::default());
            a.0.insert(
                OwnedKey::Symbol(Symbol::from("x-opt-partition-key")),
                Value::String(key.into()),
            );
            m.message_annotations = Some(a);
        }
        m
    }

    #[test]
    fn partitioned_entities_check_their_partition_keys() {
        let b = broker();
        let props = EntityProperties {
            enable_partitioning: true,
            requires_duplicate_detection: true,
            ..defaults()
        };
        let q = b.create_queue("orders", props, 0).unwrap();
        let target = Entity::Queue(q.clone());
        assert!(matches!(
            b.send(&target, keyed("m", Some(&"k".repeat(129)), None), 0),
            Err(SendError::NotAllowed(_))
        ));
        assert!(matches!(
            b.send(&target, keyed("m", Some("a"), Some("b")), 0),
            Err(SendError::NotAllowed(_))
        ));
        assert!(b.check_send(&target, &keyed("m", Some("a"), Some("b"))).is_err());
        b.send(&target, keyed("m", Some("a"), Some("a")), 0).unwrap();
        // Duplicate detection works per partition.
        b.send(&target, keyed("m", Some("b"), None), 0).unwrap();
        b.send(&target, keyed("m", Some("a"), None), 0).unwrap();
        assert_eq!(q.active_count(), 2, "m in a, m in b; the second m in a is a duplicate");

        let plain = queue(&b, "plain");
        b.send(&Entity::Queue(plain.clone()), keyed("m", Some("a"), Some("b")), 0)
            .unwrap();
        assert_eq!(
            plain.active_count(),
            1,
            "the rules are those of partitioned entities only"
        );
    }

    #[test]
    fn deleting_marks_the_entity() {
        let b = broker();
        let topic = b.create_topic("events", defaults(), 0).unwrap();
        let sub = topic.create_subscription("s", defaults(), None, 0).unwrap();
        b.delete_topic("events").unwrap();
        assert!(topic.meta.is_deleted());
        assert!(sub.queue.dead_letter_queue().unwrap().meta.is_deleted());
    }
}
