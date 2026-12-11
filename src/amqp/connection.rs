//! One AMQP connection: SASL, then open, sessions, links, transfers and dispositions. Each
//! connection is a single task: handlers are synchronous and append frames to `out`, which
//! the loop writes after every event.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Result};
use bytes::Bytes;
use fe2o3_amqp_types::definitions::{
    AmqpError, Error as AmqpErrorBody, ErrorCondition, Fields, Handle, Role, SenderSettleMode,
};
use fe2o3_amqp_types::messaging::{Accepted, DeliveryState, Outcome as MessagingOutcome, Rejected, TargetArchetype};
use fe2o3_amqp_types::performatives::{
    Attach, Begin, ChannelMax, Close, Detach, Disposition, End, Flow, MaxFrameSize, Open, Performative, Transfer,
};
use fe2o3_amqp_types::primitives::{Array, Binary, SimpleValue, Symbol};
use fe2o3_amqp_types::sasl::{SaslCode, SaslInit, SaslMechanisms, SaslOutcome};
use fe2o3_amqp_types::transaction::{Declared, TransactionalState};
use serde_amqp::Value;
use serde_bytes::ByteBuf;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::auth::{self, Grant, Rights};
use crate::broker::{now_ms, Broker, Entity, Outcome, Queue, SendError, SessionError, Topic};

use super::frame::{
    decode_performative, encode_frame, read_frame, read_protocol_header, serialize, RawFrame, AMQP_HEADER,
    FRAME_TYPE_AMQP, FRAME_TYPE_SASL, MAX_FRAME_SIZE, SASL_HEADER,
};
use super::transactions::{self, Control, Settlement, StageError, Transactions};
use super::{message, nodes};

/// Session window we offer, in transfer frames.
const WINDOW: u32 = 5_000;
/// Credit we give to a client sending messages.
const CREDIT: u32 = 1_000;

#[derive(Clone)]
enum Node {
    /// A queue, subscription or dead-letter sub-queue.
    Queue(Arc<Queue>),
    /// A topic: senders only.
    Topic(Arc<Topic>),
    Cbs,
    /// `<entity>/$management` of a queue, subscription or topic.
    Management(Entity),
    /// The transaction coordinator.
    Coordinator,
}

impl Node {
    fn deleted(&self) -> Option<&str> {
        match self {
            Node::Queue(q) if q.meta.is_deleted() => Some(&q.name),
            Node::Topic(t) if t.meta.is_deleted() => Some(&t.name),
            Node::Management(e) if e.meta().is_deleted() => Some(e.name()),
            _ => None,
        }
    }
}

/// Link filter a session receiver attaches with: a session id, or null for the next one.
const SESSION_FILTER: &str = "com.microsoft:session-filter";
/// Attach property: the session lock expiry, in .NET ticks.
const LOCKED_UNTIL_UTC: &str = "com.microsoft:locked-until-utc";
/// Attach property of a send-via link: where its messages go.
const TRANSFER_DESTINATION: &str = "com.microsoft:transfer-destination-address";
/// Attach property: how long the client waits for the attach, in milliseconds.
const TIMEOUT_PROPERTY: &str = "com.microsoft:timeout";
/// Longest wait for a free session.
const SESSION_WAIT_MS: i64 = 60_000;
/// .NET ticks at the Unix epoch.
const TICKS_AT_EPOCH: i64 = 621_355_968_000_000_000;

/// What a link needs: Send to send to the entity, Listen to receive from it.
fn link_rights(incoming: bool) -> Rights {
    if incoming {
        Rights::SEND
    } else {
        Rights::LISTEN
    }
}

fn dotnet_ticks(ms: i64) -> i64 {
    TICKS_AT_EPOCH + ms * 10_000
}

fn value_ms(value: &Value) -> Option<i64> {
    match value {
        Value::Uint(v) => Some(i64::from(*v)),
        Value::Int(v) => Some(i64::from(*v)),
        Value::Long(v) => Some(*v),
        Value::Ulong(v) => i64::try_from(*v).ok(),
        Value::Double(v) => Some(v.into_inner() as i64),
        _ => None,
    }
}

fn custom_error(condition: &str, description: String) -> AmqpErrorBody {
    AmqpErrorBody {
        condition: ErrorCondition::Custom(Symbol::from(condition)),
        description: Some(description),
        info: None,
    }
}

/// A session receiver waiting for a session with messages to be free.
struct PendingAttach {
    channel: u16,
    attach: Attach,
    queue: Arc<Queue>,
    owner: Uuid,
    deadline: Instant,
}

struct Link {
    name: String,
    local_handle: u32,
    node: Node,
    /// The session a session receiver holds, and the lock owner id.
    session: Option<(String, Uuid)>,
    /// For a sender through another entity (send-via), the entity it goes through.
    via: Option<String>,
    /// The client sends on this link (we receive).
    incoming: bool,
    target_address: Option<String>,
    // When we send:
    delivery_count: u32,
    credit: u32,
    drain: bool,
    presettled: bool,
    pending: VecDeque<Vec<u8>>,
    // When we receive:
    received: u32,
    credit_limit: u32,
    partial: Option<Partial>,
}

struct Partial {
    delivery_id: Option<u32>,
    format: u32,
    settled: bool,
    /// The transaction a transactional send belongs to.
    txn: Option<Vec<u8>>,
    payload: Vec<u8>,
}

struct Session {
    next_outgoing_id: u32,
    remote_incoming_window: u32,
    incoming_window: u32,
    next_incoming_id: u32,
    next_handle: u32,
    links: HashMap<u32, Link>,
    next_delivery_id: u32,
    /// Our unsettled deliveries: delivery id → (remote handle, queue, lock token).
    deliveries: HashMap<u32, (u32, Arc<Queue>, Uuid)>,
}

struct Connection {
    broker: Arc<Broker>,
    out: Vec<u8>,
    remote_max_frame: usize,
    remote_idle: Option<Duration>,
    last_write: Instant,
    sessions: HashMap<u16, Session>,
    pending: Vec<PendingAttach>,
    transactions: Transactions,
    /// What the client proved with SAS tokens or a SASL login.
    grants: Vec<Grant>,
}

/// The rights a connection holds on an entity path (all of them when checks are off).
fn rights(broker: &Broker, grants: &[Grant], path: &str) -> Rights {
    if broker.auth().enabled {
        auth::rights_on(grants, &auth::resource_path(path), now_ms() / 1000)
    } else {
        Rights::MANAGE
    }
}

/// The SDKs put the token of a management link for `<entity>/$management` or for the entity.
fn management_rights(broker: &Broker, grants: &[Grant], entity: &str) -> Rights {
    let a = rights(broker, grants, entity);
    let b = rights(broker, grants, &format!("{entity}/$management"));
    Rights {
        manage: a.manage || b.manage,
        send: a.send || b.send,
        listen: a.listen || b.listen,
    }
}

fn unauthorized(needed: Rights, path: &str) -> AmqpErrorBody {
    custom_error(
        "amqp:unauthorized-access",
        format!(
            "Unauthorized access. '{}' claim(s) are required to perform this operation on '{path}'.",
            needed.names()
        ),
    )
}

/// Serves one AMQP connection over a byte stream: a TCP socket, or a WebSocket's payload.
pub async fn serve<S>(stream: S, broker: Arc<Broker>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Send + 'static,
{
    let (mut reader, mut writer) = tokio::io::split(stream);

    let mut sasl_grants = Vec::new();
    let mut header = read_protocol_header(&mut reader).await?;
    if header == SASL_HEADER {
        writer.write_all(&SASL_HEADER).await?;
        let mechanisms = SaslMechanisms {
            sasl_server_mechanisms: Array(vec![
                Symbol::from("ANONYMOUS"),
                Symbol::from("PLAIN"),
                Symbol::from("MSSBCBS"),
            ]),
        };
        writer
            .write_all(&encode_frame(FRAME_TYPE_SASL, 0, &serialize(&mechanisms)?, &[]))
            .await?;
        let init = read_frame(&mut reader).await?;
        let init: SaslInit = serde_amqp::from_slice(&init.body)?;
        // PLAIN carries a policy name and its key; ANONYMOUS and MSSBCBS rely on $cbs.
        let mut code = SaslCode::Ok;
        if init.mechanism.as_str() == "PLAIN" {
            let response = init.initial_response.as_ref().map(|r| r.to_vec()).unwrap_or_default();
            let mut parts = response.split(|b| *b == 0).skip(1);
            let user = String::from_utf8_lossy(parts.next().unwrap_or_default()).into_owned();
            let password = String::from_utf8_lossy(parts.next().unwrap_or_default()).into_owned();
            match broker.auth().plain(&user, &password) {
                Some(grant) => sasl_grants.push(grant),
                None => code = SaslCode::Auth,
            }
        }
        let refused = code != SaslCode::Ok;
        let outcome = SaslOutcome {
            code,
            additional_data: None,
        };
        writer
            .write_all(&encode_frame(FRAME_TYPE_SASL, 0, &serialize(&outcome)?, &[]))
            .await?;
        if refused {
            bail!("SASL PLAIN login refused");
        }
        header = read_protocol_header(&mut reader).await?;
    }
    writer.write_all(&AMQP_HEADER).await?;
    if header != AMQP_HEADER {
        bail!("unsupported protocol header {header:?}");
    }

    let (tx, mut rx) = mpsc::channel::<Result<RawFrame>>(64);
    let reader_task = tokio::spawn(async move {
        loop {
            let frame = read_frame(&mut reader).await;
            let failed = frame.is_err();
            if tx.send(frame).await.is_err() || failed {
                break;
            }
        }
    });

    let mut changes = broker.subscribe();
    let mut connection = Connection {
        broker,
        out: Vec::new(),
        remote_max_frame: 512,
        remote_idle: None,
        last_write: Instant::now(),
        sessions: HashMap::new(),
        pending: Vec::new(),
        transactions: Transactions::default(),
        grants: sasl_grants,
    };
    let mut tick = tokio::time::interval(Duration::from_millis(250));
    let result = loop {
        let keep_going = tokio::select! {
            frame = rx.recv() => match frame {
                Some(Ok(frame)) => connection.on_frame(frame),
                // A closed socket ends the connection like a close.
                Some(Err(_)) | None => Ok(false),
            },
            changed = changes.changed() => {
                if changed.is_err() { Ok(false) } else { connection.pump_all(); Ok(true) }
            },
            _ = tick.tick() => { connection.on_tick(); Ok(true) },
        };
        if !connection.out.is_empty() {
            let bytes = std::mem::take(&mut connection.out);
            if let Err(e) = writer.write_all(&bytes).await {
                break Err(e.into());
            }
            connection.last_write = Instant::now();
        }
        match keep_going {
            Ok(true) => {}
            Ok(false) => break Ok(()),
            Err(e) => break Err(e),
        }
    };
    connection.release_all();
    reader_task.abort();
    result
}

fn emit(out: &mut Vec<u8>, channel: u16, performative: Performative, payload: &[u8]) {
    match serialize(&performative) {
        Ok(body) => out.extend_from_slice(&encode_frame(FRAME_TYPE_AMQP, channel, &body, payload)),
        Err(e) => tracing::error!("could not encode a frame: {e}"),
    }
}

fn not_found(description: String) -> AmqpErrorBody {
    AmqpErrorBody {
        condition: ErrorCondition::AmqpError(AmqpError::NotFound),
        description: Some(description),
        info: None,
    }
}

impl Connection {
    fn on_frame(&mut self, frame: RawFrame) -> Result<bool> {
        if frame.frame_type != FRAME_TYPE_AMQP {
            bail!("unexpected frame type {}", frame.frame_type);
        }
        if frame.body.is_empty() {
            return Ok(true); // heartbeat
        }
        let (performative, payload) = decode_performative(&frame.body)?;
        let channel = frame.channel;
        match performative {
            Performative::Open(open) => self.on_open(open),
            Performative::Begin(begin) => self.on_begin(channel, begin),
            Performative::Attach(attach) => self.on_attach(channel, attach),
            Performative::Flow(flow) => self.on_flow(channel, flow),
            Performative::Transfer(transfer) => self.on_transfer(channel, transfer, payload),
            Performative::Disposition(disposition) => self.on_disposition(channel, disposition),
            Performative::Detach(detach) => self.on_detach(channel, detach),
            Performative::End(_) => self.on_end(channel),
            Performative::Close(_) => {
                emit(&mut self.out, 0, Performative::Close(Close { error: None }), &[]);
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn on_open(&mut self, open: Open) {
        self.remote_max_frame = (open.max_frame_size.0 as usize).clamp(512, MAX_FRAME_SIZE as usize * 4);
        self.remote_idle = open
            .idle_time_out
            .filter(|ms| *ms > 0)
            .map(|ms| Duration::from_millis(u64::from(ms)));
        let reply = Open {
            container_id: "busrider-emulator".into(),
            hostname: None,
            max_frame_size: MaxFrameSize(MAX_FRAME_SIZE),
            channel_max: ChannelMax(255),
            idle_time_out: None,
            outgoing_locales: None,
            incoming_locales: None,
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        };
        emit(&mut self.out, 0, Performative::Open(reply), &[]);
    }

    fn on_begin(&mut self, channel: u16, begin: Begin) {
        self.sessions.insert(
            channel,
            Session {
                next_outgoing_id: 0,
                remote_incoming_window: begin.incoming_window,
                incoming_window: WINDOW,
                next_incoming_id: begin.next_outgoing_id,
                next_handle: 0,
                links: HashMap::new(),
                next_delivery_id: 0,
                deliveries: HashMap::new(),
            },
        );
        let reply = Begin {
            remote_channel: Some(channel),
            next_outgoing_id: 0,
            incoming_window: WINDOW,
            outgoing_window: WINDOW,
            handle_max: Handle(u32::MAX),
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        };
        emit(&mut self.out, channel, Performative::Begin(reply), &[]);
    }

    fn resolve_node(&self, address: &str) -> Option<Node> {
        let path = crate::broker::entity_path(address);
        if path.eq_ignore_ascii_case("$cbs") {
            return Some(Node::Cbs);
        }
        let lower = path.to_ascii_lowercase();
        if let Some(prefix) = lower.strip_suffix("/$management") {
            return self.broker.resolve(&path[..prefix.len()]).map(Node::Management);
        }
        match self.broker.resolve(path)? {
            Entity::Queue(q) => Some(Node::Queue(q)),
            Entity::Topic(t) => Some(Node::Topic(t)),
        }
    }

    fn on_attach(&mut self, channel: u16, attach: Attach) {
        let incoming = attach.role == Role::Sender;
        let source_address = attach.source.as_ref().and_then(|s| s.address.clone());
        let target_address = attach.target.as_ref().and_then(|t| match t.as_ref() {
            TargetArchetype::Target(t) => t.address.clone(),
            TargetArchetype::Coordinator(_) => None,
        });
        let address = if incoming {
            target_address.clone()
        } else {
            source_address.clone()
        }
        .unwrap_or_default();
        let filters = attach.source.as_ref().and_then(|s| s.filter.as_ref());
        // Some(None): the next available session; Some(Some(id)): that session.
        let session_filter = filters
            .and_then(|f| f.get(&Symbol::from(SESSION_FILTER)))
            .map(|v| match v {
                Value::String(s) => Some(s.clone()),
                _ => None,
            })
            .or_else(|| {
                filters
                    .is_some_and(|f| f.contains_key(&Symbol::from(SESSION_FILTER)))
                    .then_some(None)
            });
        let other_filters = filters.is_some_and(|f| f.keys().any(|k| k.as_str() != SESSION_FILTER));
        let coordinator = matches!(attach.target.as_deref(), Some(TargetArchetype::Coordinator(_)));
        // A send-via link targets the via entity and names the destination.
        let destination = attach
            .properties
            .as_ref()
            .and_then(|p| p.get(&Symbol::from(TRANSFER_DESTINATION)))
            .and_then(|v| match v {
                Value::String(s) => Some(s.clone()),
                Value::Symbol(s) => Some(s.as_str().to_string()),
                _ => None,
            })
            .filter(|_| incoming);
        let via = destination
            .as_ref()
            .map(|_| crate::broker::entity_path(&address).to_string());
        let node = if coordinator {
            Some(Node::Coordinator)
        } else {
            self.resolve_node(destination.as_deref().unwrap_or(&address))
        };

        let not_allowed = |text: String| AmqpErrorBody {
            condition: ErrorCondition::AmqpError(AmqpError::NotAllowed),
            description: Some(text),
            info: None,
        };
        let refusal = match &node {
            None => Some(not_found(format!(
                "The messaging entity '{address}' could not be found."
            ))),
            Some(Node::Topic(_)) if !incoming => Some(not_allowed(format!(
                "Messages are received from a subscription of '{address}', not the topic."
            ))),
            Some(Node::Queue(q)) if !incoming && session_filter.is_some() && !q.requires_session() => {
                Some(not_allowed(format!(
                    "It is not possible for an entity that doesn't require sessions to create a sessionful message receiver ('{address}')."
                )))
            }
            Some(Node::Queue(q)) if !incoming && session_filter.is_none() && q.requires_session() => {
                Some(not_allowed(format!(
                    "It is not possible for an entity that requires sessions to create a non-sessionful message receiver ('{address}')."
                )))
            }
            Some(Node::Queue(q)) if !rights(&self.broker, &self.grants, &q.name).includes(link_rights(incoming)) => {
                Some(unauthorized(link_rights(incoming), &q.name))
            }
            Some(Node::Topic(t)) if !rights(&self.broker, &self.grants, &t.name).includes(Rights::SEND) => {
                Some(unauthorized(Rights::SEND, &t.name))
            }
            Some(Node::Management(e)) if management_rights(&self.broker, &self.grants, e.name()) == Rights::default() => {
                Some(unauthorized(Rights::LISTEN, e.name()))
            }
            Some(Node::Queue(_)) if other_filters => Some(AmqpErrorBody {
                condition: ErrorCondition::AmqpError(AmqpError::NotImplemented),
                description: Some("Link filters other than the session filter are not supported.".into()),
                info: None,
            }),
            _ => None,
        };
        if let Some(error) = refusal {
            self.refuse(channel, &attach, Some(error));
            return;
        }
        let Some(node) = node else { return };
        if let (Node::Queue(queue), Some(wanted)) = (&node, session_filter) {
            let owner = Uuid::new_v4();
            match queue.accept_session(wanted.as_deref(), owner, now_ms()) {
                Ok((id, until)) => self.open_link(channel, attach, node, Some((id, owner, until))),
                Err(SessionError::Locked(id)) => {
                    let error = custom_error(
                        "com.microsoft:session-cannot-be-locked",
                        format!(
                            "The requested session '{id}' cannot be accepted. It may be locked by another receiver."
                        ),
                    );
                    self.refuse(channel, &attach, Some(error));
                }
                Err(SessionError::NoneAvailable) => {
                    // Wait for a session, at most the time the client gives the attach.
                    let timeout = attach
                        .properties
                        .as_ref()
                        .and_then(|p| p.get(&Symbol::from(TIMEOUT_PROPERTY)))
                        .and_then(value_ms)
                        .map(|ms| ms * 9 / 10)
                        .unwrap_or(SESSION_WAIT_MS)
                        .clamp(0, SESSION_WAIT_MS);
                    self.pending.push(PendingAttach {
                        channel,
                        queue: queue.clone(),
                        owner,
                        deadline: Instant::now() + Duration::from_millis(timeout as u64),
                        attach,
                    });
                }
            }
            return;
        }
        let handle = attach.handle.0;
        self.open_link(channel, attach, node, None);
        if let Some(link) = self.sessions.get_mut(&channel).and_then(|s| s.links.get_mut(&handle)) {
            link.via = via;
        }
    }

    /// Answers an attach with no terminus, then closes it with `error`: how a link is refused.
    fn refuse(&mut self, channel: u16, attach: &Attach, error: Option<AmqpErrorBody>) {
        let Connection { sessions, out, .. } = self;
        let Some(session) = sessions.get_mut(&channel) else {
            return;
        };
        let incoming = attach.role == Role::Sender;
        let local_handle = session.next_handle;
        session.next_handle += 1;
        let reply = Attach {
            name: attach.name.clone(),
            handle: Handle(local_handle),
            role: if incoming { Role::Receiver } else { Role::Sender },
            snd_settle_mode: attach.snd_settle_mode.clone(),
            rcv_settle_mode: attach.rcv_settle_mode.clone(),
            source: if incoming { attach.source.clone() } else { None },
            target: if incoming { None } else { attach.target.clone() },
            unsettled: None,
            incomplete_unsettled: false,
            initial_delivery_count: if incoming { None } else { Some(0) },
            max_message_size: None,
            offered_capabilities: None,
            desired_capabilities: None,
            properties: None,
        };
        emit(out, channel, Performative::Attach(reply), &[]);
        emit(
            out,
            channel,
            Performative::Detach(Detach {
                handle: Handle(local_handle),
                closed: true,
                error,
            }),
            &[],
        );
    }

    /// Accepts a link; `hold` is the session a session receiver locked, with its owner and
    /// lock expiry, which the reply carries in its source filter and properties.
    fn open_link(&mut self, channel: u16, attach: Attach, node: Node, hold: Option<(String, Uuid, i64)>) {
        let incoming = attach.role == Role::Sender;
        let target_address = attach.target.as_ref().and_then(|t| match t.as_ref() {
            TargetArchetype::Target(t) => t.address.clone(),
            TargetArchetype::Coordinator(_) => None,
        });
        let Connection { sessions, out, .. } = self;
        let Some(session) = sessions.get_mut(&channel) else {
            if let (Node::Queue(q), Some((id, owner, _))) = (&node, &hold) {
                q.release_session(id, owner);
            }
            return;
        };
        let local_handle = session.next_handle;
        session.next_handle += 1;
        let mut source = attach.source.clone();
        let mut properties = None;
        if let Some((id, _, until)) = &hold {
            if let Some(filter) = source.as_mut().and_then(|s| s.filter.as_mut()) {
                filter.insert(Symbol::from(SESSION_FILTER), Value::String(id.clone()));
            }
            let mut p = Fields::new();
            p.insert(Symbol::from(LOCKED_UNTIL_UTC), Value::Long(dotnet_ticks(*until)));
            properties = Some(p);
        }
        let reply = Attach {
            name: attach.name.clone(),
            handle: Handle(local_handle),
            role: if incoming { Role::Receiver } else { Role::Sender },
            snd_settle_mode: attach.snd_settle_mode.clone(),
            rcv_settle_mode: attach.rcv_settle_mode.clone(),
            source,
            target: attach.target.clone(),
            unsettled: None,
            incomplete_unsettled: false,
            initial_delivery_count: if incoming { None } else { Some(0) },
            // A sender learns the largest message the entity takes.
            max_message_size: Some(match &node {
                Node::Queue(q) if incoming => q.max_message_bytes(),
                Node::Topic(t) if incoming => t.max_message_bytes(),
                _ => u64::from(MAX_FRAME_SIZE) * 4,
            }),
            offered_capabilities: None,
            desired_capabilities: None,
            properties,
        };
        emit(out, channel, Performative::Attach(reply), &[]);
        tracing::debug!(name = attach.name, incoming, target = ?target_address, properties = ?attach.properties, session = ?hold.as_ref().map(|h| &h.0), "link attached");
        let link = Link {
            session: hold.map(|(id, owner, _)| (id, owner)),
            via: None,
            name: attach.name,
            local_handle,
            node,
            incoming,
            target_address,
            delivery_count: 0,
            credit: 0,
            drain: false,
            presettled: attach.snd_settle_mode == SenderSettleMode::Settled,
            pending: VecDeque::new(),
            received: 0,
            credit_limit: CREDIT,
            partial: None,
        };
        if incoming {
            let flow = link_flow(session, &link);
            emit(out, channel, Performative::Flow(flow), &[]);
        }
        session.links.insert(attach.handle.0, link);
    }

    fn on_flow(&mut self, channel: u16, flow: Flow) {
        let Some(session) = self.sessions.get_mut(&channel) else {
            return;
        };
        session.remote_incoming_window = match flow.next_incoming_id {
            Some(next) => next
                .wrapping_add(flow.incoming_window)
                .wrapping_sub(session.next_outgoing_id),
            None => flow.incoming_window,
        };
        match flow.handle {
            Some(Handle(remote)) => {
                if let Some(link) = session.links.get_mut(&remote) {
                    if !link.incoming {
                        let their_count = flow.delivery_count.unwrap_or(link.delivery_count);
                        link.credit = their_count
                            .wrapping_add(flow.link_credit.unwrap_or(0))
                            .wrapping_sub(link.delivery_count);
                        link.drain = flow.drain;
                    }
                }
                self.pump_link(channel, remote);
                self.finish_drain(channel, remote, flow.echo);
            }
            None => self.pump_session(channel),
        }
    }

    fn on_transfer(&mut self, channel: u16, transfer: Transfer, payload: Bytes) {
        let Connection {
            sessions,
            out,
            broker,
            transactions,
            grants,
            ..
        } = self;
        let Some(session) = sessions.get_mut(&channel) else {
            return;
        };
        session.next_incoming_id = session.next_incoming_id.wrapping_add(1);
        session.incoming_window = session.incoming_window.saturating_sub(1);
        let handle = transfer.handle.0;

        // Gather the frames of the delivery; act once the last one arrived.
        let (delivery, node, via) = {
            let Some(link) = session.links.get_mut(&handle) else {
                return;
            };
            let partial = link.partial.get_or_insert_with(|| Partial {
                delivery_id: transfer.delivery_id,
                format: transfer.message_format.unwrap_or(0),
                settled: transfer.settled.unwrap_or(false),
                txn: match &transfer.state {
                    Some(DeliveryState::TransactionalState(t)) => Some(t.txn_id.to_vec()),
                    _ => None,
                },
                payload: Vec::new(),
            });
            partial.payload.extend_from_slice(&payload);
            if transfer.more {
                return;
            }
            let Some(delivery) = link.partial.take() else { return };
            link.received = link.received.wrapping_add(1);
            (delivery, link.node.clone(), link.via.clone())
        };

        let now = now_ms();
        let outcome: DeliveryState = match &node {
            Node::Queue(_) | Node::Topic(_) => {
                let target = match &node {
                    Node::Topic(t) => Entity::Topic(t.clone()),
                    Node::Queue(q) => Entity::Queue(q.clone()),
                    _ => unreachable!(),
                };
                match message::unpack(delivery.format, &delivery.payload) {
                    Ok(mut messages) => {
                        messages.iter_mut().for_each(message::ensure_message_id);
                        match &delivery.txn {
                            // Checked now, sent at the commit.
                            Some(txn) if transactions.is_open(txn) => {
                                match messages.iter().find_map(|m| broker.check_send(&target, m).err()) {
                                    Some(e) => send_rejection(e),
                                    None => {
                                        let scope = via.clone().unwrap_or_else(|| target.name().to_string());
                                        let staged = messages.into_iter().try_for_each(|m| {
                                            transactions.stage_send(txn, &scope, channel, target.clone(), m)
                                        });
                                        match staged {
                                            Ok(()) => DeliveryState::TransactionalState(TransactionalState {
                                                txn_id: Binary::from(txn.clone()),
                                                outcome: Some(MessagingOutcome::Accepted(Accepted {})),
                                            }),
                                            Err(e) => stage_rejection(e),
                                        }
                                    }
                                }
                            }
                            Some(_) => unknown_transaction(),
                            None => match messages.into_iter().find_map(|m| broker.send(&target, m, now).err()) {
                                None => DeliveryState::Accepted(Accepted {}),
                                Some(e) => send_rejection(e),
                            },
                        }
                    }
                    Err(e) => rejected(AmqpError::DecodeError, &e.to_string()),
                }
            }
            Node::Coordinator => match message::decode(&delivery.payload)
                .map_err(|e| e.to_string())
                .and_then(|m| transactions::control(&m))
            {
                Ok(Control::Declare) => DeliveryState::Declared(Declared {
                    txn_id: Binary::from(transactions.declare()),
                }),
                Ok(Control::Discharge { txn_id, fail }) => {
                    if transactions.discharge(broker, &txn_id, fail, now) {
                        DeliveryState::Accepted(Accepted {})
                    } else {
                        unknown_transaction()
                    }
                }
                Err(e) => rejected(AmqpError::DecodeError, &e),
            },
            Node::Cbs | Node::Management(_) => match message::decode(&delivery.payload) {
                Ok(request) => {
                    let (response, management_of) = match &node {
                        Node::Management(entity) => {
                            let held = management_rights(broker, grants, entity.name());
                            (
                                nodes::management(broker, entity, &request, held),
                                Some(entity.name().to_string()),
                            )
                        }
                        _ => {
                            let (response, grant) = nodes::cbs(broker.auth(), &request);
                            grants.extend(grant);
                            (response, None)
                        }
                    };
                    if let Ok(bytes) = message::encode(&response) {
                        let reply_to = nodes::reply_to(&request);
                        queue_reply(
                            session,
                            reply_to.as_deref(),
                            management_of.is_none(),
                            management_of.as_deref(),
                            bytes,
                        );
                    }
                    DeliveryState::Accepted(Accepted {})
                }
                Err(e) => rejected(AmqpError::DecodeError, &e.to_string()),
            },
        };

        let Some(link) = session.links.get_mut(&handle) else {
            return;
        };
        if !delivery.settled {
            if let Some(id) = delivery.delivery_id {
                let disposition = Disposition {
                    role: Role::Receiver,
                    first: id,
                    last: None,
                    settled: true,
                    state: Some(outcome),
                    batchable: false,
                };
                emit(out, channel, Performative::Disposition(disposition), &[]);
            }
        }
        if link.credit_limit.wrapping_sub(link.received) < CREDIT / 2 {
            link.credit_limit = link.received.wrapping_add(CREDIT);
            let flow = link_flow(session, session.links.get(&handle).unwrap());
            emit(out, channel, Performative::Flow(flow), &[]);
        } else if session.incoming_window < WINDOW / 2 {
            session.incoming_window = WINDOW;
            emit(out, channel, Performative::Flow(session_flow(session)), &[]);
        }
        // Replies wait on the response links: send what the credit allows.
        let handles: Vec<u32> = session
            .links
            .iter()
            .filter(|(_, l)| !l.pending.is_empty())
            .map(|(h, _)| *h)
            .collect();
        for h in handles {
            self.pump_link(channel, h);
        }
    }

    fn on_disposition(&mut self, channel: u16, disposition: Disposition) {
        let Connection {
            sessions,
            out,
            transactions,
            ..
        } = self;
        let Some(session) = sessions.get_mut(&channel) else {
            return;
        };
        if disposition.role != Role::Receiver {
            return; // the client settling our dispositions of its own transfers
        }
        let now = now_ms();
        // A transactional settlement waits for its transaction.
        let (txn, state) = match &disposition.state {
            Some(DeliveryState::TransactionalState(t)) => {
                (Some(t.txn_id.to_vec()), t.outcome.clone().map(delivery_state))
            }
            other => (None, other.clone()),
        };
        let last = disposition.last.unwrap_or(disposition.first);
        let mut id = disposition.first;
        let mut refused = None;
        loop {
            if let Some((_, queue, token)) = session.deliveries.remove(&id) {
                let (outcome, changes) = settlement_of(&state);
                let settlement = Settlement {
                    queue,
                    token,
                    outcome,
                    changes,
                };
                match &txn {
                    Some(t) => match transactions.stage_settlement(t, channel, settlement) {
                        Ok(()) => {}
                        // Not a transaction of this connection: settled at once.
                        Err(refusal) => match *refusal {
                            (s, StageError::Unknown) => {
                                s.queue.settle(&s.token, s.outcome, &s.changes, now);
                            }
                            // The lock stays; the client hears why.
                            (_, StageError::CrossEntity(entity)) => {
                                refused = Some(cross_entity_error(&entity));
                            }
                            (_, StageError::OtherPartition(_)) => {}
                        },
                    },
                    None => {
                        settlement
                            .queue
                            .settle(&settlement.token, settlement.outcome, &settlement.changes, now);
                    }
                }
            }
            if id == last {
                break;
            }
            id = id.wrapping_add(1);
        }
        if !disposition.settled {
            // Settle with the outcome applied. A rejected outcome goes back without its error:
            // the SDKs read an error in the reply as a failed settlement.
            let state = match (refused, disposition.state) {
                (Some(error), _) => Some(DeliveryState::Rejected(Rejected { error: Some(error) })),
                (None, Some(DeliveryState::Rejected(_))) => Some(DeliveryState::Rejected(Rejected { error: None })),
                (None, other) => other,
            };
            let reply = Disposition {
                role: Role::Sender,
                settled: true,
                batchable: false,
                state,
                ..disposition
            };
            emit(out, channel, Performative::Disposition(reply), &[]);
        }
    }

    fn on_detach(&mut self, channel: u16, detach: Detach) {
        let remote = detach.handle.0;
        // A session receiver that gives up waiting.
        if let Some(i) = self
            .pending
            .iter()
            .position(|p| p.channel == channel && p.attach.handle.0 == remote)
        {
            let pending = self.pending.remove(i);
            self.refuse(channel, &pending.attach, None);
            return;
        }
        let Connection { sessions, out, .. } = self;
        let Some(session) = sessions.get_mut(&channel) else {
            return;
        };
        if let Some(link) = session.links.remove(&remote) {
            release_link(session, remote);
            give_back_session(&link);
            emit(
                out,
                channel,
                Performative::Detach(Detach {
                    handle: Handle(link.local_handle),
                    closed: true,
                    error: None,
                }),
                &[],
            );
            tracing::debug!(name = link.name, "link detached");
        }
    }

    fn on_end(&mut self, channel: u16) {
        self.pending.retain(|p| p.channel != channel);
        if let Some(session) = self.sessions.remove(&channel) {
            release_session(&session);
        }
        emit(&mut self.out, channel, Performative::End(End { error: None }), &[]);
    }

    fn on_tick(&mut self) {
        if let Some(idle) = self.remote_idle {
            if self.last_write.elapsed() >= idle / 2 && self.out.is_empty() {
                self.out.extend_from_slice(&encode_frame(FRAME_TYPE_AMQP, 0, &[], &[]));
            }
        }
        self.pump_all();
    }

    fn pump_all(&mut self) {
        self.retry_pending();
        self.detach_lost();
        let channels: Vec<u16> = self.sessions.keys().copied().collect();
        for channel in channels {
            self.pump_session(channel);
        }
    }

    fn pump_session(&mut self, channel: u16) {
        let Some(session) = self.sessions.get(&channel) else {
            return;
        };
        let handles: Vec<u32> = session
            .links
            .iter()
            .filter(|(_, l)| !l.incoming)
            .map(|(h, _)| *h)
            .collect();
        for h in handles {
            self.pump_link(channel, h);
        }
    }

    /// Sends what a link's credit and the session window allow: pending replies first, then
    /// messages of its queue.
    fn pump_link(&mut self, channel: u16, remote: u32) {
        let max_frame = self.remote_max_frame;
        let Connection { sessions, out, .. } = self;
        let Some(session) = sessions.get_mut(&channel) else {
            return;
        };
        loop {
            let Some(link) = session.links.get_mut(&remote) else {
                return;
            };
            if link.incoming || link.credit == 0 || session.remote_incoming_window == 0 {
                return;
            }
            let local_handle = link.local_handle;
            if let Some(bytes) = link.pending.pop_front() {
                link.credit -= 1;
                link.delivery_count = link.delivery_count.wrapping_add(1);
                let tag = Uuid::new_v4().as_bytes().to_vec();
                send_delivery(session, out, channel, local_handle, tag, bytes, true, max_frame);
                continue;
            }
            let Node::Queue(queue) = &link.node else { return };
            let queue = queue.clone();
            let in_session = link.session.as_ref().map(|(id, _)| id.clone());
            let now = now_ms();
            queue.meta.touch_by_receiver(now);
            if link.presettled {
                let Some(stored) = queue.take_next_in(in_session.as_deref(), now) else {
                    return;
                };
                let Ok(bytes) = message::encode_delivery(&message::for_delivery(&stored, None)) else {
                    continue;
                };
                link.credit -= 1;
                link.delivery_count = link.delivery_count.wrapping_add(1);
                let tag = Uuid::new_v4().as_bytes().to_vec();
                send_delivery(session, out, channel, local_handle, tag, bytes, true, max_frame);
            } else {
                let Some(locked) = queue.lock_next_in(in_session.as_deref(), now) else {
                    return;
                };
                let bytes = match message::encode_delivery(&message::for_delivery(
                    &locked.message,
                    Some(locked.locked_until_ms),
                )) {
                    Ok(b) => b,
                    Err(e) => {
                        tracing::error!("could not encode a message: {e}");
                        queue.abandon(&locked.token, now);
                        return;
                    }
                };
                link.credit -= 1;
                link.delivery_count = link.delivery_count.wrapping_add(1);
                // The lock token travels as the delivery tag: the SDKs read it from there.
                let tag = locked.token.to_bytes_le().to_vec();
                let id = send_delivery(session, out, channel, local_handle, tag, bytes, false, max_frame);
                session.deliveries.insert(id, (remote, queue, locked.token));
            }
        }
    }

    /// A drain asks to use up the credit at once: what is left is given back, with a flow.
    fn finish_drain(&mut self, channel: u16, remote: u32, echo: bool) {
        let Connection { sessions, out, .. } = self;
        let Some(session) = sessions.get_mut(&channel) else {
            return;
        };
        let Some(link) = session.links.get_mut(&remote) else {
            return;
        };
        let drained = !link.incoming && link.drain;
        if drained {
            link.delivery_count = link.delivery_count.wrapping_add(link.credit);
            link.credit = 0;
            link.drain = false;
        }
        if drained || echo {
            let mut flow = link_flow(session, session.links.get(&remote).unwrap());
            flow.drain = drained;
            emit(out, channel, Performative::Flow(flow), &[]);
        }
    }

    /// Session receivers still waiting: attached once a session is free, refused at their
    /// deadline.
    fn retry_pending(&mut self) {
        if self.pending.is_empty() {
            return;
        }
        let now = now_ms();
        for p in std::mem::take(&mut self.pending) {
            match p.queue.accept_session(None, p.owner, now) {
                Ok((id, until)) => {
                    let node = Node::Queue(p.queue.clone());
                    self.open_link(p.channel, p.attach, node, Some((id, p.owner, until)));
                }
                Err(_) if Instant::now() >= p.deadline => {
                    let error = custom_error(
                        "com.microsoft:timeout",
                        format!("No session of '{}' became available in time.", p.queue.name),
                    );
                    self.refuse(p.channel, &p.attach, Some(error));
                }
                Err(_) => self.pending.push(p),
            }
        }
    }

    /// Closes links to an entity that was deleted, as Service Bus does (the SDKs open a new
    /// one on next use), and session receivers whose session lock ran out.
    fn detach_lost(&mut self) {
        let now = now_ms();
        let Connection { sessions, out, .. } = self;
        for (channel, session) in sessions.iter_mut() {
            let gone: Vec<(u32, AmqpErrorBody)> = session
                .links
                .iter()
                .filter_map(|(h, l)| {
                    if let Some(name) = l.node.deleted() {
                        return Some((*h, not_found(format!("The messaging entity '{name}' was deleted."))));
                    }
                    match (&l.node, &l.session) {
                        (Node::Queue(q), Some((id, owner))) if !q.holds_session(id, owner, now) => Some((
                            *h,
                            custom_error(
                                "com.microsoft:session-lock-lost",
                                format!("The session lock of '{id}' has expired."),
                            ),
                        )),
                        _ => None,
                    }
                })
                .collect();
            for (remote, error) in gone {
                release_link(session, remote);
                if let Some(link) = session.links.remove(&remote) {
                    give_back_session(&link);
                    let detach = Detach {
                        handle: Handle(link.local_handle),
                        closed: true,
                        error: Some(error),
                    };
                    emit(out, *channel, Performative::Detach(detach), &[]);
                }
            }
        }
    }

    fn release_all(&mut self) {
        for session in self.sessions.values() {
            release_session(session);
            for link in session.links.values() {
                give_back_session(link);
            }
        }
        self.sessions.clear();
        self.pending.clear();
    }
}

/// What a disposition's state means for a locked message. Modified with undeliverable-here
/// is a defer; without, an abandon.
fn settlement_of(state: &Option<DeliveryState>) -> (Outcome, Vec<(String, SimpleValue)>) {
    match state {
        Some(DeliveryState::Accepted(_)) => (Outcome::Complete, Vec::new()),
        Some(DeliveryState::Rejected(r)) => {
            let (reason, description) = dead_letter_info(r);
            (Outcome::DeadLetter { reason, description }, Vec::new())
        }
        Some(DeliveryState::Modified(m)) => {
            let outcome = if m.undeliverable_here == Some(true) {
                Outcome::Defer
            } else {
                Outcome::Abandon
            };
            (outcome, message::field_changes(m.message_annotations.as_ref()))
        }
        _ => (Outcome::Abandon, Vec::new()),
    }
}

fn delivery_state(outcome: MessagingOutcome) -> DeliveryState {
    match outcome {
        MessagingOutcome::Accepted(a) => DeliveryState::Accepted(a),
        MessagingOutcome::Rejected(r) => DeliveryState::Rejected(r),
        MessagingOutcome::Released(r) => DeliveryState::Released(r),
        MessagingOutcome::Modified(m) => DeliveryState::Modified(m),
        MessagingOutcome::Declared(d) => DeliveryState::Declared(d),
    }
}

fn send_rejection(error: SendError) -> DeliveryState {
    match error {
        SendError::NotAllowed(text) => rejected(AmqpError::NotAllowed, &text),
        SendError::TooLarge(text) => DeliveryState::Rejected(Rejected {
            error: Some(custom_error("amqp:link:message-size-exceeded", text)),
        }),
        SendError::QuotaExceeded(text) => DeliveryState::Rejected(Rejected {
            error: Some(custom_error("amqp:resource-limit-exceeded", text)),
        }),
        SendError::Disabled(text) => DeliveryState::Rejected(Rejected {
            error: Some(custom_error("com.microsoft:entity-disabled", text)),
        }),
    }
}

fn cross_entity_error(entity: &str) -> AmqpErrorBody {
    custom_error(
        "amqp:not-allowed",
        format!(
            "Local transactions cannot span multiple top-level entities such as queue or topic: this one works on '{entity}'. Send through it (send-via) to reach another entity."
        ),
    )
}

fn stage_rejection(error: StageError) -> DeliveryState {
    match error {
        StageError::Unknown => unknown_transaction(),
        StageError::OtherPartition(key) => DeliveryState::Rejected(Rejected {
            error: Some(custom_error(
                "amqp:not-allowed",
                format!(
                    "All the messages a transaction sends to partitioned entities must have the same partition key; this one uses '{key}'."
                ),
            )),
        }),
        StageError::CrossEntity(entity) => DeliveryState::Rejected(Rejected {
            error: Some(cross_entity_error(&entity)),
        }),
    }
}

fn unknown_transaction() -> DeliveryState {
    DeliveryState::Rejected(Rejected {
        error: Some(custom_error(
            "amqp:transaction:unknown-id",
            "The transaction is not open on this connection.".into(),
        )),
    })
}

fn rejected(condition: AmqpError, description: &str) -> DeliveryState {
    DeliveryState::Rejected(Rejected {
        error: Some(AmqpErrorBody {
            condition: ErrorCondition::AmqpError(condition),
            description: Some(description.into()),
            info: None,
        }),
    })
}

fn dead_letter_info(rejected: &Rejected) -> (Option<String>, Option<String>) {
    let Some(info) = rejected.error.as_ref().and_then(|e| e.info.as_ref()) else {
        return (None, None);
    };
    let text = |key: &str| match info.get(&Symbol::from(key)) {
        Some(Value::String(s)) => Some(s.clone()),
        Some(Value::Symbol(s)) => Some(s.to_string()),
        _ => None,
    };
    (text("DeadLetterReason"), text("DeadLetterErrorDescription"))
}

fn session_flow(session: &Session) -> Flow {
    Flow {
        next_incoming_id: Some(session.next_incoming_id),
        incoming_window: session.incoming_window,
        next_outgoing_id: session.next_outgoing_id,
        outgoing_window: WINDOW,
        handle: None,
        delivery_count: None,
        link_credit: None,
        available: None,
        drain: false,
        echo: false,
        properties: None,
    }
}

fn link_flow(session: &Session, link: &Link) -> Flow {
    let mut flow = session_flow(session);
    flow.handle = Some(Handle(link.local_handle));
    if link.incoming {
        flow.delivery_count = Some(link.received);
        flow.link_credit = Some(link.credit_limit.wrapping_sub(link.received));
    } else {
        flow.delivery_count = Some(link.delivery_count);
        flow.link_credit = Some(link.credit);
        flow.available = Some(0);
    }
    flow
}

/// Queues a node reply on the client's response link: the one its reply-to names, or else
/// the link the client opened from the same node.
fn queue_reply(session: &mut Session, reply_to: Option<&str>, cbs: bool, management_of: Option<&str>, bytes: Vec<u8>) {
    let same_node = |link: &Link| match (&link.node, management_of) {
        (Node::Cbs, None) => cbs,
        (Node::Management(e), Some(name)) => e.name().eq_ignore_ascii_case(name),
        _ => false,
    };
    let by_address = reply_to.and_then(|to| {
        session
            .links
            .iter()
            .find(|(_, l)| !l.incoming && (l.target_address.as_deref() == Some(to) || l.name == to))
            .map(|(h, _)| *h)
    });
    let key = by_address.or_else(|| {
        session
            .links
            .iter()
            .find(|(_, l)| !l.incoming && same_node(l))
            .map(|(h, _)| *h)
    });
    match key.and_then(|h| session.links.get_mut(&h)) {
        Some(link) => link.pending.push_back(bytes),
        None => tracing::warn!(
            "no response link for a {} reply",
            if cbs { "$cbs" } else { "$management" }
        ),
    }
}

#[allow(clippy::too_many_arguments)]
fn send_delivery(
    session: &mut Session,
    out: &mut Vec<u8>,
    channel: u16,
    handle: u32,
    tag: Vec<u8>,
    payload: Vec<u8>,
    settled: bool,
    max_frame: usize,
) -> u32 {
    let delivery_id = session.next_delivery_id;
    session.next_delivery_id = session.next_delivery_id.wrapping_add(1);
    let first = Transfer {
        handle: Handle(handle),
        delivery_id: Some(delivery_id),
        delivery_tag: Some(ByteBuf::from(tag)),
        message_format: Some(0),
        settled: Some(settled),
        more: false,
        rcv_settle_mode: None,
        state: None,
        resume: false,
        aborted: false,
        batchable: false,
    };
    // Room for the payload once the frame header and the performative are counted.
    let overhead = 8
        + serialize(&Performative::Transfer(first.clone()))
            .map(|b| b.len())
            .unwrap_or(64)
        + 8;
    let room = max_frame.saturating_sub(overhead).max(64);
    let chunks: Vec<&[u8]> = if payload.is_empty() {
        vec![&payload[..]]
    } else {
        payload.chunks(room).collect()
    };
    let count = chunks.len();
    for (i, chunk) in chunks.into_iter().enumerate() {
        let more = i + 1 < count;
        let transfer = if i == 0 {
            Transfer { more, ..first.clone() }
        } else {
            Transfer {
                handle: Handle(handle),
                delivery_id: None,
                delivery_tag: None,
                message_format: None,
                settled: None,
                more,
                rcv_settle_mode: None,
                state: None,
                resume: false,
                aborted: false,
                batchable: false,
            }
        };
        emit(out, channel, Performative::Transfer(transfer), chunk);
        session.next_outgoing_id = session.next_outgoing_id.wrapping_add(1);
        session.remote_incoming_window = session.remote_incoming_window.saturating_sub(1);
    }
    delivery_id
}

/// Locks of a link that goes away are given back.
fn release_link(session: &mut Session, remote: u32) {
    let now = now_ms();
    let ids: Vec<u32> = session
        .deliveries
        .iter()
        .filter(|(_, (h, _, _))| *h == remote)
        .map(|(id, _)| *id)
        .collect();
    for id in ids {
        if let Some((_, queue, token)) = session.deliveries.remove(&id) {
            queue.abandon(&token, now);
        }
    }
}

/// The session lock of a session receiver that goes away is given back.
fn give_back_session(link: &Link) {
    if let (Node::Queue(q), Some((id, owner))) = (&link.node, &link.session) {
        q.release_session(id, owner);
    }
}

fn release_session(session: &Session) {
    let now = now_ms();
    for (_, queue, token) in session.deliveries.values() {
        queue.abandon(token, now);
    }
}
