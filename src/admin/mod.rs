//! The ATOM management API of `ServiceBusAdministrationClient`, over plain HTTP on the AMQP
//! port: with `UseDevelopmentEmulator=true` the SDKs send both to the endpoint's port.

pub mod atom;
pub mod http;
pub mod xml;

use std::sync::Arc;

use anyhow::Result;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

use crate::broker::{now_ms, AdminError, Broker, Entity, EntityProperties, Queue, Rule, Subscription, Topic};
use http::{Request, Response};

const ENTRY: &str = "application/atom+xml;type=entry;charset=utf-8";
const FEED: &str = "application/atom+xml;type=feed;charset=utf-8";
const XML: &str = "application/xml;charset=utf-8";
/// Service Bus returns at most 100 entries per page.
const PAGE_MAX: usize = 100;

/// Serves HTTP on a connection: the management API, or an upgrade to AMQP over WebSockets.
/// `local` names the listener for requests without a Host; `secure` is HTTPS.
pub async fn serve<S>(stream: S, local: String, secure: bool, broker: Arc<Broker>) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (reader, mut writer) = tokio::io::split(stream);
    let mut reader = BufReader::new(reader);
    let scheme = if secure { "https" } else { "http" };
    while let Some(request) = http::read_request(&mut reader, &mut writer).await? {
        // AMQP over WebSockets: the connection leaves HTTP here.
        if crate::websocket::is_upgrade(&request) {
            match crate::websocket::handshake(&request) {
                Ok(answer) => {
                    writer.write_all(&answer).await?;
                    let early = reader.buffer().to_vec();
                    let stream = reader.into_inner().unsplit(writer);
                    tracing::debug!("WebSocket connection opened");
                    return crate::websocket::serve(stream, early, broker).await;
                }
                Err(detail) => {
                    tracing::debug!(detail, headers = ?request.headers, "WebSocket upgrade refused");
                    let refused = error(400, &detail);
                    writer.write_all(&http::encode_response(&refused, false)).await?;
                    return Ok(());
                }
            }
        }
        let host = request
            .header("host")
            .map(str::to_string)
            .unwrap_or_else(|| local.clone());
        let response = handle(&broker, &request, &format!("{scheme}://{host}"), now_ms());
        tracing::debug!(
            method = request.method,
            path = request.path,
            status = response.status,
            "admin request"
        );
        let keep_alive = request.keep_alive();
        writer.write_all(&http::encode_response(&response, keep_alive)).await?;
        if !keep_alive {
            break;
        }
    }
    Ok(())
}

#[derive(Debug, PartialEq)]
enum Route<'a> {
    Queues,
    Topics,
    NamespaceInfo,
    Entity(&'a str),
    Subscriptions(&'a str),
    Subscription(&'a str, &'a str),
    Rules(&'a str, &'a str),
    Rule(&'a str, &'a str, &'a str),
}

/// Topic names may hold `/`; subscription and rule names may not.
fn route(path: &str) -> Option<Route<'_>> {
    let path = path.trim_matches('/');
    let lower = path.to_ascii_lowercase();
    match lower.as_str() {
        "" => return None,
        "$resources/queues" => return Some(Route::Queues),
        "$resources/topics" => return Some(Route::Topics),
        "$namespaceinfo" => return Some(Route::NamespaceInfo),
        _ => {}
    }
    const SEGMENT: &str = "/subscriptions/";
    if let Some(at) = lower.rfind(SEGMENT) {
        let topic = &path[..at];
        let rest: Vec<&str> = path[at + SEGMENT.len()..].split('/').collect();
        return match rest.as_slice() {
            [sub] => Some(Route::Subscription(topic, sub)),
            [sub, rules] if rules.eq_ignore_ascii_case("rules") => Some(Route::Rules(topic, sub)),
            [sub, rules, rule] if rules.eq_ignore_ascii_case("rules") => Some(Route::Rule(topic, sub, rule)),
            _ => None,
        };
    }
    if let Some(topic) = lower.strip_suffix("/subscriptions") {
        return Some(Route::Subscriptions(&path[..topic.len()]));
    }
    Some(Route::Entity(path))
}

fn error(status: u16, detail: &str) -> Response {
    Response {
        status,
        content_type: XML,
        body: atom::error(status, detail),
    }
}

fn bad(detail: impl AsRef<str>) -> Response {
    error(400, detail.as_ref())
}

fn admin_error(e: AdminError) -> Response {
    match e {
        AdminError::NotFound(d) => error(404, &d),
        AdminError::Conflict(d) => error(409, &d),
        AdminError::BadRequest(d) => error(400, &d),
    }
}

fn single(status: u16, entry: String) -> Response {
    Response {
        status,
        content_type: ENTRY,
        body: format!("{}{entry}", atom::XML_DECLARATION),
    }
}

fn not_found_feed(base: &str, now: i64) -> Response {
    Response {
        status: 200,
        content_type: FEED,
        body: atom::empty_feed(base, now),
    }
}

fn queue_entry(base: &str, q: &Queue) -> String {
    let content = atom::queue_description(base, q);
    atom::entry(
        base,
        &q.name,
        &q.name,
        q.meta.created_at_ms,
        q.meta.updated_at_ms(),
        &content,
    )
}

fn topic_entry(base: &str, t: &Topic) -> String {
    let content = atom::topic_description(t);
    atom::entry(
        base,
        &t.name,
        &t.name,
        t.meta.created_at_ms,
        t.meta.updated_at_ms(),
        &content,
    )
}

fn subscription_entry(base: &str, s: &Subscription) -> String {
    let path = format!("{}/Subscriptions/{}", s.topic_name, s.name);
    let content = atom::subscription_description(base, s);
    let meta = s.meta();
    atom::entry(base, &path, &s.name, meta.created_at_ms, meta.updated_at_ms(), &content)
}

fn rule_entry(base: &str, s: &Subscription, r: &Rule) -> String {
    let path = format!("{}/Subscriptions/{}/Rules/{}", s.topic_name, s.name, r.name);
    let content = atom::rule_description(r);
    atom::entry(base, &path, &r.name, r.created_at_ms, r.created_at_ms, &content)
}

/// One page of a listing, as `$skip` and `$top` ask.
fn list<T>(
    req: &Request,
    base: &str,
    path: &str,
    title: &str,
    now: i64,
    items: &[T],
    render: impl Fn(&T) -> String,
) -> Response {
    let skip: usize = req.query("$skip").and_then(|v| v.parse().ok()).unwrap_or(0);
    let top: usize = req
        .query("$top")
        .and_then(|v| v.parse().ok())
        .unwrap_or(PAGE_MAX)
        .clamp(1, PAGE_MAX);
    let page: Vec<String> = items.iter().skip(skip).take(top).map(render).collect();
    let next = (skip + top < items.len()).then_some((skip + top, top));
    Response {
        status: 200,
        content_type: FEED,
        body: atom::feed(base, path, title, now, &page, next),
    }
}

fn body(req: &Request) -> Result<xml::Element, Response> {
    let text = std::str::from_utf8(&req.body).map_err(|_| bad("The request body is not UTF-8."))?;
    xml::parse(text).map_err(|e| bad(format!("The request body is not valid XML: {e}")))
}

/// Service Bus refuses forwarding to an entity that does not exist, or to itself.
fn check_forwarding(broker: &Broker, name: &str, p: &EntityProperties) -> Result<(), Response> {
    for target in [&p.forward_to, &p.forward_dead_lettered_messages_to]
        .into_iter()
        .flatten()
    {
        if target.eq_ignore_ascii_case(name) {
            return Err(bad("An entity can't forward messages to itself."));
        }
        if broker.entity(target).is_none() {
            return Err(bad(format!(
                "The auto-forwarding destination entity '{target}' does not exist."
            )));
        }
    }
    Ok(())
}

fn topic_of(broker: &Broker, name: &str) -> Result<Arc<Topic>, Response> {
    broker
        .topic(name)
        .ok_or_else(|| error(404, &format!("The messaging entity '{name}' could not be found.")))
}

fn subscription_of(broker: &Broker, topic: &str, name: &str) -> Result<Arc<Subscription>, Response> {
    topic_of(broker, topic)?.subscription(name).ok_or_else(|| {
        error(
            404,
            &format!("The subscription '{topic}/Subscriptions/{name}' could not be found."),
        )
    })
}

/// With shared access checks on, the request needs a token with Manage rights on its path.
fn authorize(broker: &Broker, req: &Request) -> Result<(), Response> {
    let auth = broker.auth();
    if !auth.enabled {
        return Ok(());
    }
    let token = req
        .header("authorization")
        .ok_or_else(|| error(401, "The request has no Authorization header."))?;
    let now_s = now_ms() / 1000;
    let grant = auth.validate(token, now_s).map_err(|e| error(401, &e))?;
    let path = crate::auth::resource_path(&req.path);
    if !grant.allows(&path, crate::auth::Rights::MANAGE, now_s) {
        return Err(error(
            401,
            &format!("Unauthorized access. 'Manage' claim(s) are required to perform this operation on '{path}'."),
        ));
    }
    Ok(())
}

pub fn handle(broker: &Broker, req: &Request, base: &str, now: i64) -> Response {
    dispatch(broker, req, base, now).unwrap_or_else(|response| response)
}

fn dispatch(broker: &Broker, req: &Request, base: &str, now: i64) -> Result<Response, Response> {
    // Health checks (Docker, launchers). The SDKs always add `api-version`, so a queue named
    // `health` still answers as a queue.
    if req.method == "GET" && req.path.trim_matches('/') == "health" && req.query("api-version").is_none() {
        return Ok(Response {
            status: 200,
            content_type: "text/plain;charset=utf-8",
            body: "OK".into(),
        });
    }
    authorize(broker, req)?;
    let route = route(&req.path).ok_or_else(|| error(404, "No such resource."))?;
    let update = req.header("if-match").is_some();
    let created = if update { 200 } else { 201 };
    let deleted = || Response {
        status: 200,
        content_type: XML,
        body: String::new(),
    };
    Ok(match (req.method.as_str(), route) {
        ("GET", Route::Queues) => list(req, base, "$Resources/Queues", "Queues", now, &broker.queues(), |q| {
            queue_entry(base, q)
        }),
        ("GET", Route::Topics) => list(req, base, "$Resources/Topics", "Topics", now, &broker.topics(), |t| {
            topic_entry(base, t)
        }),
        ("GET", Route::NamespaceInfo) => single(
            200,
            atom::entry(
                base,
                "$namespaceinfo",
                "emulator",
                broker.created_at_ms,
                broker.created_at_ms,
                &atom::namespace_description(broker.created_at_ms),
            ),
        ),
        ("GET", Route::Entity(name)) => match broker.entity(name) {
            Some(Entity::Queue(q)) => single(200, queue_entry(base, &q)),
            Some(Entity::Topic(t)) => single(200, topic_entry(base, &t)),
            None => not_found_feed(base, now),
        },
        ("PUT", Route::Entity(name)) => {
            let root = body(req)?;
            let description = atom::request_description(&root).map_err(bad)?;
            let properties = atom::read_properties(description, broker.defaults()).map_err(bad)?;
            check_forwarding(broker, name, &properties)?;
            match description.local_name() {
                "QueueDescription" => {
                    let queue = if update {
                        broker.update_queue(name, properties, now)
                    } else {
                        broker.create_queue(name, properties, now)
                    }
                    .map_err(admin_error)?;
                    single(created, queue_entry(base, &queue))
                }
                "TopicDescription" => {
                    let topic = if update {
                        broker.update_topic(name, properties, now)
                    } else {
                        broker.create_topic(name, properties, now)
                    }
                    .map_err(admin_error)?;
                    single(created, topic_entry(base, &topic))
                }
                other => return Err(bad(format!("Unexpected <{other}> in the request."))),
            }
        }
        ("DELETE", Route::Entity(name)) => {
            match broker.entity(name) {
                Some(Entity::Queue(_)) => broker.delete_queue(name),
                Some(Entity::Topic(_)) => broker.delete_topic(name),
                None => Err(AdminError::NotFound(format!(
                    "The messaging entity '{name}' could not be found."
                ))),
            }
            .map_err(admin_error)?;
            deleted()
        }
        ("GET", Route::Subscriptions(topic)) => {
            let topic = topic_of(broker, topic)?;
            let path = format!("{}/Subscriptions", topic.name);
            list(req, base, &path, "Subscriptions", now, &topic.subscriptions(), |s| {
                subscription_entry(base, s)
            })
        }
        ("GET", Route::Subscription(topic, name)) => match broker.topic(topic).and_then(|t| t.subscription(name)) {
            Some(s) => single(200, subscription_entry(base, &s)),
            None => not_found_feed(base, now),
        },
        ("PUT", Route::Subscription(topic, name)) => {
            let topic = topic_of(broker, topic)?;
            let root = body(req)?;
            let description = atom::request_description(&root).map_err(bad)?;
            if description.local_name() != "SubscriptionDescription" {
                return Err(bad(format!("Unexpected <{}> in the request.", description.name)));
            }
            let properties = atom::read_properties(description, broker.defaults()).map_err(bad)?;
            check_forwarding(broker, "", &properties)?;
            if properties
                .forward_to
                .as_deref()
                .is_some_and(|t| t.eq_ignore_ascii_case(&topic.name))
            {
                return Err(bad("A subscription can't forward messages to its own topic."));
            }
            let subscription = if update {
                topic.update_subscription(name, properties, now)
            } else {
                let rule = description
                    .child("DefaultRuleDescription")
                    .map(|r| atom::read_rule(r, r.child_text("Name").unwrap_or(crate::broker::DEFAULT_RULE_NAME), now))
                    .transpose()
                    .map_err(bad)?;
                topic.create_subscription(name, properties, rule, now)
            }
            .map_err(admin_error)?;
            single(created, subscription_entry(base, &subscription))
        }
        ("DELETE", Route::Subscription(topic, name)) => {
            topic_of(broker, topic)?
                .delete_subscription(name)
                .map_err(admin_error)?;
            deleted()
        }
        ("GET", Route::Rules(topic, name)) => {
            let subscription = subscription_of(broker, topic, name)?;
            let path = format!("{}/Subscriptions/{}/Rules", subscription.topic_name, subscription.name);
            list(req, base, &path, "Rules", now, &subscription.rules(), |r| {
                rule_entry(base, &subscription, r)
            })
        }
        ("GET", Route::Rule(topic, name, rule)) => {
            match broker
                .topic(topic)
                .and_then(|t| t.subscription(name))
                .and_then(|s| s.rule(rule).map(|r| (s, r)))
            {
                Some((s, r)) => single(200, rule_entry(base, &s, &r)),
                None => not_found_feed(base, now),
            }
        }
        ("PUT", Route::Rule(topic, name, rule)) => {
            let subscription = subscription_of(broker, topic, name)?;
            let root = body(req)?;
            let description = atom::request_description(&root).map_err(bad)?;
            if description.local_name() != "RuleDescription" {
                return Err(bad(format!("Unexpected <{}> in the request.", description.name)));
            }
            let parsed = atom::read_rule(description, rule, now).map_err(bad)?;
            let saved = if update {
                subscription.update_rule(parsed)
            } else {
                subscription.create_rule(parsed)
            }
            .map_err(admin_error)?;
            single(created, rule_entry(base, &subscription, &saved))
        }
        ("DELETE", Route::Rule(topic, name, rule)) => {
            subscription_of(broker, topic, name)?
                .delete_rule(rule)
                .map_err(admin_error)?;
            deleted()
        }
        _ => error(405, "This operation is not supported."),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broker::{AmqpMessage, EntityProperties};
    use fe2o3_amqp_types::messaging::{AmqpValue, ApplicationProperties, Body, Message};
    use fe2o3_amqp_types::primitives::SimpleValue;
    use serde_amqp::Value;

    const BASE: &str = "http://127.0.0.1:5682";

    fn request(method: &str, path: &str, body: &str, if_match: bool) -> Request {
        let (path, query) = path.split_once('?').unwrap_or((path, ""));
        Request {
            method: method.into(),
            path: format!("/{path}"),
            query: query
                .split('&')
                .filter(|p| !p.is_empty())
                .map(|p| {
                    let (k, v) = p.split_once('=').unwrap();
                    (k.into(), v.into())
                })
                .collect(),
            headers: if if_match {
                vec![("If-Match".into(), "*".into())]
            } else {
                vec![]
            },
            body: body.as_bytes().to_vec(),
            http10: false,
        }
    }

    fn entry(root: &str, inner: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="utf-8"?><entry xmlns="http://www.w3.org/2005/Atom"><updated>2026-10-26T00:00:00Z</updated><content type="application/xml"><{root} xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect" xmlns:i="http://www.w3.org/2001/XMLSchema-instance">{inner}</{root}></content></entry>"#
        )
    }

    fn call(b: &Broker, method: &str, path: &str, body: &str, if_match: bool) -> Response {
        handle(b, &request(method, path, body, if_match), BASE, 0)
    }

    fn typed(kind: &str) -> AmqpMessage {
        let mut props = ApplicationProperties(Default::default());
        props.0.insert("MessageType".into(), SimpleValue::String(kind.into()));
        Message {
            header: None,
            delivery_annotations: None,
            message_annotations: None,
            properties: None,
            application_properties: Some(props),
            body: Body::Value(AmqpValue(Value::Null)),
            footer: None,
        }
    }

    #[test]
    fn the_admin_api_needs_a_manage_token_when_checks_are_on() {
        use crate::auth::{sign, Auth, DEFAULT_KEY, DEFAULT_POLICY};
        let mut b = Broker::new(EntityProperties::default(), false);
        b.set_auth(Auth::with_policies(Auth::parse_policies("Reader=r3ad:Listen").unwrap()));
        let with = |token: Option<String>| {
            let mut r = request("GET", "$Resources/Queues", "", false);
            if let Some(t) = token {
                r.headers.push(("Authorization".into(), t));
            }
            handle(&b, &r, BASE, 0)
        };
        let later = now_ms() / 1000 + 300;
        assert_eq!(with(None).status, 401);
        let url = "https://127.0.0.1:5682/$resources/queues?api-version=2021-05";
        assert_eq!(with(Some(sign(DEFAULT_POLICY, DEFAULT_KEY, url, later))).status, 200);
        let listen_only = with(Some(sign("Reader", "r3ad", url, later)));
        assert_eq!(listen_only.status, 401);
        assert!(listen_only.body.contains("Manage"));
        assert_eq!(with(Some(sign(DEFAULT_POLICY, "wrong", url, later))).status, 401);
        assert_eq!(
            call(&b, "GET", "health", "", false).status,
            200,
            "health needs no token"
        );
    }

    #[test]
    fn health_is_not_a_queue() {
        let b = Broker::new(EntityProperties::default(), false);
        assert_eq!(call(&b, "GET", "health", "", false).body, "OK");
        assert!(call(&b, "GET", "health?api-version=2021-05", "", false)
            .body
            .contains("<feed"));
    }

    #[test]
    fn routes() {
        assert_eq!(route("/$Resources/Queues"), Some(Route::Queues));
        assert_eq!(route("/a/b"), Some(Route::Entity("a/b")));
        assert_eq!(route("/t/Subscriptions"), Some(Route::Subscriptions("t")));
        assert_eq!(route("/t/x/Subscriptions/s"), Some(Route::Subscription("t/x", "s")));
        assert_eq!(route("/t/subscriptions/s/rules"), Some(Route::Rules("t", "s")));
        assert_eq!(
            route("/t/Subscriptions/s/Rules/$Default"),
            Some(Route::Rule("t", "s", "$Default"))
        );
        assert_eq!(route("/"), None);
    }

    #[test]
    fn queue_lifecycle() {
        let b = Broker::new(EntityProperties::default(), false);
        let created = call(
            &b,
            "PUT",
            "orders",
            &entry("QueueDescription", "<LockDuration>PT30S</LockDuration>"),
            false,
        );
        assert_eq!(created.status, 201, "{}", created.body);
        assert!(created.body.contains("<LockDuration>PT30S</LockDuration>"));
        assert!(created
            .body
            .contains("<id>http://127.0.0.1:5682/orders?api-version=2021-05</id>"));
        assert_eq!(
            call(&b, "PUT", "orders", &entry("QueueDescription", ""), false).status,
            409
        );

        let updated = call(
            &b,
            "PUT",
            "orders",
            &entry("QueueDescription", "<MaxDeliveryCount>3</MaxDeliveryCount>"),
            true,
        );
        assert_eq!(updated.status, 200);
        assert!(updated.body.contains("<MaxDeliveryCount>3</MaxDeliveryCount>"));
        assert!(
            updated.body.contains("<LockDuration>PT1M</LockDuration>"),
            "a PUT replaces the description"
        );

        let got = call(&b, "GET", "orders", "", false);
        assert!(got.body.contains("<QueueDescription"));
        assert!(got.body.contains(r#"<CountDetails xmlns:d2p1="http://schemas.microsoft.com/netservices/2011/06/servicebus"><d2p1:ActiveMessageCount>0</d2p1:ActiveMessageCount>"#));

        let missing = call(&b, "GET", "nothing", "", false);
        assert_eq!(missing.status, 200);
        assert!(missing.body.contains("<feed") && !missing.body.contains("<entry"));

        assert_eq!(call(&b, "DELETE", "orders", "", false).status, 200);
        assert_eq!(call(&b, "DELETE", "orders", "", false).status, 404);
        assert_eq!(
            call(&b, "PUT", "gone", &entry("QueueDescription", ""), true).status,
            404
        );
    }

    #[test]
    fn listings_are_paged() {
        let b = Broker::new(EntityProperties::default(), false);
        for i in 0..3 {
            b.create_queue(&format!("q{i}"), EntityProperties::default(), 0)
                .unwrap();
        }
        let first = call(&b, "GET", "$Resources/Queues?$top=2", "", false);
        assert_eq!(first.body.matches("<entry").count(), 2);
        assert!(first
            .body
            .contains(r#"<link rel="next" href="http://127.0.0.1:5682/$Resources/Queues?$skip=2&amp;$top=2"#));
        let second = call(&b, "GET", "$Resources/Queues?$skip=2&$top=2", "", false);
        assert_eq!(second.body.matches("<entry").count(), 1);
        assert!(!second.body.contains(r#"rel="next""#));
    }

    #[test]
    fn topics_subscriptions_and_rules() {
        let b = Broker::new(EntityProperties::default(), false);
        assert_eq!(
            call(&b, "PUT", "events", &entry("TopicDescription", ""), false).status,
            201
        );
        let sub = call(
            &b,
            "PUT",
            "events/Subscriptions/shipments",
            &entry(
                "SubscriptionDescription",
                r#"<LockDuration>PT45S</LockDuration><DefaultRuleDescription><Filter i:type="SqlFilter"><SqlExpression>MessageType LIKE '%Shipment%'</SqlExpression></Filter><Action i:type="EmptyRuleAction"/><Name>shipments</Name></DefaultRuleDescription>"#,
            ),
            false,
        );
        assert_eq!(sub.status, 201, "{}", sub.body);
        assert!(sub
            .body
            .contains("<id>http://127.0.0.1:5682/events/Subscriptions/shipments?api-version=2021-05</id>"));
        assert!(sub.body.contains("<title type=\"text\">shipments</title>"));

        let rules = call(&b, "GET", "events/Subscriptions/shipments/Rules", "", false);
        assert!(rules.body.contains("/events/Subscriptions/shipments/Rules/shipments?"));
        assert!(rules.body.contains(
            r#"<Filter i:type="SqlFilter"><SqlExpression>MessageType LIKE &apos;%Shipment%&apos;</SqlExpression>"#
        ));

        let topic = b.topic("events").unwrap();
        b.send(&Entity::Topic(topic.clone()), typed("ShipmentCreated"), 0).unwrap();
        b.send(&Entity::Topic(topic), typed("Other"), 0).unwrap();
        let listed = call(&b, "GET", "events/Subscriptions", "", false);
        assert!(
            listed.body.contains("<MessageCount>1</MessageCount>"),
            "{}",
            listed.body
        );

        let rule = call(
            &b,
            "PUT",
            "events/Subscriptions/shipments/Rules/other",
            &entry(
                "RuleDescription",
                r#"<Filter i:type="CorrelationFilter"><Label>x</Label></Filter><Action i:type="EmptyRuleAction"/>"#,
            ),
            false,
        );
        assert_eq!(rule.status, 201, "{}", rule.body);
        assert!(rule
            .body
            .contains(r#"<Filter i:type="CorrelationFilter"><Label>x</Label></Filter>"#));
        assert_eq!(
            call(&b, "DELETE", "events/Subscriptions/shipments/Rules/other", "", false).status,
            200
        );
        assert!(!call(&b, "GET", "events/Subscriptions/shipments/Rules/other", "", false)
            .body
            .contains("<entry"));

        let bad_rule = call(
            &b,
            "PUT",
            "events/Subscriptions/shipments/Rules/broken",
            &entry(
                "RuleDescription",
                r#"<Filter i:type="SqlFilter"><SqlExpression>a = </SqlExpression></Filter>"#,
            ),
            false,
        );
        assert_eq!(bad_rule.status, 400);
        assert!(bad_rule.body.contains("<Error><Code>400</Code>"));

        assert_eq!(call(&b, "DELETE", "events/Subscriptions/shipments", "", false).status, 200);
        assert_eq!(call(&b, "GET", "nope/Subscriptions", "", false).status, 404);
        assert_eq!(call(&b, "DELETE", "events", "", false).status, 200);
    }

    #[test]
    fn forwarding_needs_an_existing_target() {
        let b = Broker::new(EntityProperties::default(), false);
        let forward = entry(
            "QueueDescription",
            "<ForwardTo>http://127.0.0.1:5682/target</ForwardTo>",
        );
        assert_eq!(call(&b, "PUT", "source", &forward, false).status, 400);
        call(&b, "PUT", "target", &entry("QueueDescription", ""), false);
        let created = call(&b, "PUT", "source", &forward, false);
        assert_eq!(created.status, 201);
        assert!(created
            .body
            .contains("<ForwardTo>http://127.0.0.1:5682/target</ForwardTo>"));
    }
}
