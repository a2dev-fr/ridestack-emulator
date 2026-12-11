//! ATOM documents of the management API: entities rendered the way Service Bus returns them,
//! and descriptions read from PUT bodies.

use std::fmt::Write;

use crate::broker::{EntityMeta, EntityProperties, EntityStatus, Queue, Rule, Subscription, Topic, MAX_TICKS};
use crate::filter::{CorrelationFilter, Filter, Parameters, SqlAction, Val};

use super::xml::{escape, Element};

pub const API_VERSION: &str = "2021-05";
const ATOM_NS: &str = "http://www.w3.org/2005/Atom";
const SB_NS: &str = "http://schemas.microsoft.com/netservices/2010/10/servicebus/connect";
const XSI_NS: &str = "http://www.w3.org/2001/XMLSchema-instance";
const XSD_NS: &str = "http://www.w3.org/2001/XMLSchema";
const COUNT_NS: &str = "http://schemas.microsoft.com/netservices/2011/06/servicebus";
pub const XML_DECLARATION: &str = r#"<?xml version="1.0" encoding="utf-8"?>"#;

const TICKS_PER_SECOND: i128 = 10_000_000;
const TICKS_PER_MINUTE: i128 = 60 * TICKS_PER_SECOND;
const TICKS_PER_HOUR: i128 = 60 * TICKS_PER_MINUTE;
const TICKS_PER_DAY: i128 = 24 * TICKS_PER_HOUR;

/// `XmlConvert.ToString(TimeSpan)`: `PT1M`, `P10675199DT2H48M5.4775807S`.
pub fn format_duration(ticks: i64) -> String {
    if ticks == 0 {
        return "PT0S".into();
    }
    let mut out = String::from(if ticks < 0 { "-P" } else { "P" });
    let t = i128::from(ticks).abs();
    let (days, rem) = (t / TICKS_PER_DAY, t % TICKS_PER_DAY);
    let (hours, rem) = (rem / TICKS_PER_HOUR, rem % TICKS_PER_HOUR);
    let (minutes, rem) = (rem / TICKS_PER_MINUTE, rem % TICKS_PER_MINUTE);
    let (seconds, fraction) = (rem / TICKS_PER_SECOND, rem % TICKS_PER_SECOND);
    if days > 0 {
        let _ = write!(out, "{days}D");
    }
    if hours + minutes + seconds + fraction > 0 {
        out.push('T');
        if hours > 0 {
            let _ = write!(out, "{hours}H");
        }
        if minutes > 0 {
            let _ = write!(out, "{minutes}M");
        }
        if seconds + fraction > 0 {
            let _ = write!(out, "{seconds}");
            if fraction > 0 {
                let digits = format!("{fraction:07}");
                let _ = write!(out, ".{}", digits.trim_end_matches('0'));
            }
            out.push('S');
        }
    }
    out
}

/// ISO 8601 durations (`PT30S`, `P14D`, `P1DT2H`); years and months count 365 and 30 days.
pub fn parse_duration(text: &str) -> Result<i64, String> {
    let bad = || format!("'{text}' is not a valid duration");
    let trimmed = text.trim();
    let (negative, body) = match trimmed.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, trimmed),
    };
    let body = body.strip_prefix('P').ok_or_else(bad)?;
    let mut total: i128 = 0;
    let mut in_time = false;
    let mut number = String::new();
    let mut any = false;
    for c in body.chars() {
        match c {
            'T' if !in_time && number.is_empty() => in_time = true,
            '0'..='9' | '.' => number.push(c),
            _ => {
                if number.is_empty() {
                    return Err(bad());
                }
                let unit = match (c, in_time) {
                    ('Y', false) => 365 * TICKS_PER_DAY,
                    ('M', false) => 30 * TICKS_PER_DAY,
                    ('W', false) => 7 * TICKS_PER_DAY,
                    ('D', false) => TICKS_PER_DAY,
                    ('H', true) => TICKS_PER_HOUR,
                    ('M', true) => TICKS_PER_MINUTE,
                    ('S', true) => TICKS_PER_SECOND,
                    _ => return Err(bad()),
                };
                let (whole, fraction) = number.split_once('.').unwrap_or((&number, ""));
                if fraction.len() > 7 || (!fraction.is_empty() && c != 'S') {
                    return Err(bad());
                }
                let whole: i128 = whole.parse().map_err(|_| bad())?;
                let fraction: i128 = if fraction.is_empty() {
                    0
                } else {
                    format!("{fraction:0<7}").parse().map_err(|_| bad())?
                };
                total = total
                    .saturating_add(whole.saturating_mul(unit))
                    .saturating_add(fraction);
                number.clear();
                any = true;
            }
        }
    }
    if !number.is_empty() || !any {
        return Err(bad());
    }
    let total = total.min(i128::from(MAX_TICKS));
    Ok(if negative { -(total as i64) } else { total as i64 })
}

/// Milliseconds since the epoch as `2026-10-26T09:41:07.123Z`.
pub fn format_date(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let millis = ms.rem_euclid(1000);
    let days = secs.div_euclid(86_400);
    let sod = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{millis:03}Z",
        sod / 3600,
        sod % 3600 / 60,
        sod % 60
    )
}

fn element(out: &mut String, name: &str, value: impl std::fmt::Display) {
    let _ = write!(out, "<{name}>{}</{name}>", escape(&value.to_string()));
}

fn optional(out: &mut String, name: &str, value: &Option<String>) {
    if let Some(value) = value {
        element(out, name, value);
    }
}

/// Forwarding targets are returned as absolute URLs of this namespace, as Service Bus does.
fn forward(out: &mut String, name: &str, base: &str, value: &Option<String>) {
    if let Some(target) = value {
        element(out, name, format!("{base}/{target}"));
    }
}

fn count_details(out: &mut String, active: usize, dead_letter: usize, scheduled: usize) {
    let _ = write!(out, r#"<CountDetails xmlns:d2p1="{COUNT_NS}">"#);
    for (name, value) in [
        ("ActiveMessageCount", active),
        ("DeadLetterMessageCount", dead_letter),
        ("ScheduledMessageCount", scheduled),
        ("TransferMessageCount", 0),
        ("TransferDeadLetterMessageCount", 0),
    ] {
        let _ = write!(out, "<d2p1:{name}>{value}</d2p1:{name}>");
    }
    out.push_str("</CountDetails>");
}

fn timestamps(out: &mut String, meta: &EntityMeta) {
    element(out, "CreatedAt", format_date(meta.created_at_ms));
    element(out, "UpdatedAt", format_date(meta.updated_at_ms()));
    element(out, "AccessedAt", format_date(meta.accessed_at_ms()));
}

fn description(root: &str, body: &str) -> String {
    format!(r#"<{root} xmlns="{SB_NS}" xmlns:i="{XSI_NS}">{body}</{root}>"#)
}

pub fn queue_description(base: &str, queue: &Queue) -> String {
    let p = queue.meta.properties();
    let active = queue.active_count();
    let dead = queue.dead_letter_count();
    let scheduled = queue.scheduled_count();
    let mut b = String::new();
    element(&mut b, "LockDuration", format_duration(p.lock_duration));
    element(&mut b, "MaxSizeInMegabytes", p.max_size_in_megabytes);
    element(&mut b, "RequiresDuplicateDetection", p.requires_duplicate_detection);
    element(&mut b, "RequiresSession", p.requires_session);
    element(
        &mut b,
        "DefaultMessageTimeToLive",
        format_duration(p.default_message_time_to_live),
    );
    element(
        &mut b,
        "DeadLetteringOnMessageExpiration",
        p.dead_lettering_on_message_expiration,
    );
    element(
        &mut b,
        "DuplicateDetectionHistoryTimeWindow",
        format_duration(p.duplicate_detection_history_time_window),
    );
    element(&mut b, "MaxDeliveryCount", p.max_delivery_count);
    element(&mut b, "EnableBatchedOperations", p.enable_batched_operations);
    element(&mut b, "SizeInBytes", queue.size_in_bytes());
    element(&mut b, "MessageCount", active + dead + scheduled);
    element(&mut b, "IsAnonymousAccessible", false);
    element(&mut b, "Status", p.status.as_str());
    forward(&mut b, "ForwardTo", base, &p.forward_to);
    optional(&mut b, "UserMetadata", &p.user_metadata);
    timestamps(&mut b, &queue.meta);
    element(&mut b, "SupportOrdering", true);
    count_details(&mut b, active, dead, scheduled);
    element(&mut b, "AutoDeleteOnIdle", format_duration(p.auto_delete_on_idle));
    element(&mut b, "EnablePartitioning", p.enable_partitioning);
    element(&mut b, "EntityAvailabilityStatus", "Available");
    forward(
        &mut b,
        "ForwardDeadLetteredMessagesTo",
        base,
        &p.forward_dead_lettered_messages_to,
    );
    element(&mut b, "EnableExpress", p.enable_express);
    element(&mut b, "MaxMessageSizeInKilobytes", p.max_message_size_in_kilobytes);
    description("QueueDescription", &b)
}

pub fn topic_description(topic: &Topic) -> String {
    let p = topic.meta.properties();
    let mut b = String::new();
    element(
        &mut b,
        "DefaultMessageTimeToLive",
        format_duration(p.default_message_time_to_live),
    );
    element(&mut b, "MaxSizeInMegabytes", p.max_size_in_megabytes);
    element(&mut b, "RequiresDuplicateDetection", p.requires_duplicate_detection);
    element(
        &mut b,
        "DuplicateDetectionHistoryTimeWindow",
        format_duration(p.duplicate_detection_history_time_window),
    );
    element(&mut b, "EnableBatchedOperations", p.enable_batched_operations);
    element(&mut b, "SizeInBytes", topic.size_in_bytes());
    element(&mut b, "FilteringMessagesBeforePublishing", false);
    element(&mut b, "IsAnonymousAccessible", false);
    element(&mut b, "Status", p.status.as_str());
    optional(&mut b, "UserMetadata", &p.user_metadata);
    timestamps(&mut b, &topic.meta);
    element(&mut b, "SupportOrdering", p.support_ordering);
    count_details(&mut b, 0, 0, topic.scheduled_count());
    element(&mut b, "SubscriptionCount", topic.subscriptions().len());
    element(&mut b, "AutoDeleteOnIdle", format_duration(p.auto_delete_on_idle));
    element(&mut b, "EnablePartitioning", p.enable_partitioning);
    element(&mut b, "IsExpress", p.enable_express);
    element(&mut b, "EntityAvailabilityStatus", "Available");
    element(&mut b, "EnableExpress", p.enable_express);
    element(&mut b, "MaxMessageSizeInKilobytes", p.max_message_size_in_kilobytes);
    description("TopicDescription", &b)
}

pub fn subscription_description(base: &str, subscription: &Subscription) -> String {
    let queue = &subscription.queue;
    let p = queue.meta.properties();
    let active = queue.active_count();
    let dead = queue.dead_letter_count();
    let scheduled = queue.scheduled_count();
    let mut b = String::new();
    element(&mut b, "LockDuration", format_duration(p.lock_duration));
    element(&mut b, "RequiresSession", p.requires_session);
    element(
        &mut b,
        "DefaultMessageTimeToLive",
        format_duration(p.default_message_time_to_live),
    );
    element(
        &mut b,
        "DeadLetteringOnMessageExpiration",
        p.dead_lettering_on_message_expiration,
    );
    element(
        &mut b,
        "DeadLetteringOnFilterEvaluationExceptions",
        p.dead_lettering_on_filter_evaluation_exceptions,
    );
    element(&mut b, "MessageCount", active + dead + scheduled);
    element(&mut b, "MaxDeliveryCount", p.max_delivery_count);
    element(&mut b, "EnableBatchedOperations", p.enable_batched_operations);
    element(&mut b, "Status", p.status.as_str());
    forward(&mut b, "ForwardTo", base, &p.forward_to);
    timestamps(&mut b, &queue.meta);
    count_details(&mut b, active, dead, scheduled);
    optional(&mut b, "UserMetadata", &p.user_metadata);
    forward(
        &mut b,
        "ForwardDeadLetteredMessagesTo",
        base,
        &p.forward_dead_lettered_messages_to,
    );
    element(&mut b, "AutoDeleteOnIdle", format_duration(p.auto_delete_on_idle));
    element(&mut b, "EntityAvailabilityStatus", "Available");
    description("SubscriptionDescription", &b)
}

/// `<Properties>` of a correlation filter or `<Parameters>` of SQL: typed key-value pairs.
fn key_values(out: &mut String, tag: &str, properties: &std::collections::BTreeMap<String, Val>) {
    if properties.is_empty() {
        return;
    }
    let _ = write!(out, "<{tag}>");
    for (key, value) in properties {
        let (kind, text) = match value {
            Val::Str(s) => ("string", s.clone()),
            Val::Int(i) if i32::try_from(*i).is_ok() => ("int", i.to_string()),
            Val::Int(i) => ("long", i.to_string()),
            Val::Float(f) => ("double", f.to_string()),
            Val::Bool(b) => ("boolean", b.to_string()),
            Val::Null => continue,
        };
        let _ = write!(
            out,
            r#"<KeyValueOfstringanyType><Key>{}</Key><Value i:type="d6p1:{kind}" xmlns:d6p1="{XSD_NS}">{}</Value></KeyValueOfstringanyType>"#,
            escape(key),
            escape(&text)
        );
    }
    let _ = write!(out, "</{tag}>");
}

fn sql_xml(out: &mut String, element: &str, kind: &str, expression: &str, parameters: &Parameters) {
    let _ = write!(
        out,
        r#"<{element} i:type="{kind}"><SqlExpression>{}</SqlExpression>"#,
        escape(expression)
    );
    key_values(out, "Parameters", parameters);
    let _ = write!(out, "<CompatibilityLevel>20</CompatibilityLevel></{element}>");
}

fn filter_xml(out: &mut String, filter: &Filter) {
    let none = Parameters::new();
    match filter {
        Filter::True => sql_xml(out, "Filter", "TrueFilter", "1=1", &none),
        Filter::False => sql_xml(out, "Filter", "FalseFilter", "1=0", &none),
        Filter::Sql(f) => sql_xml(out, "Filter", "SqlFilter", &f.expression, &f.parameters),
        Filter::Correlation(f) => {
            out.push_str(r#"<Filter i:type="CorrelationFilter">"#);
            optional(out, "CorrelationId", &f.correlation_id);
            optional(out, "MessageId", &f.message_id);
            optional(out, "To", &f.to);
            optional(out, "ReplyTo", &f.reply_to);
            optional(out, "Label", &f.label);
            optional(out, "SessionId", &f.session_id);
            optional(out, "ReplyToSessionId", &f.reply_to_session_id);
            optional(out, "ContentType", &f.content_type);
            key_values(out, "Properties", &f.properties);
            out.push_str("</Filter>");
        }
    }
}

pub fn rule_description(rule: &Rule) -> String {
    let mut b = String::new();
    filter_xml(&mut b, &rule.filter);
    match &rule.action {
        Some(action) => sql_xml(
            &mut b,
            "Action",
            "SqlRuleAction",
            &action.expression,
            &action.parameters,
        ),
        None => b.push_str(r#"<Action i:type="EmptyRuleAction"/>"#),
    }
    element(&mut b, "CreatedAt", format_date(rule.created_at_ms));
    element(&mut b, "Name", &rule.name);
    description("RuleDescription", &b)
}

pub fn namespace_description(created_at_ms: i64) -> String {
    let mut b = String::new();
    element(&mut b, "CreatedTime", format_date(created_at_ms));
    element(&mut b, "MessagingSKU", "Standard");
    element(&mut b, "MessagingUnits", 0);
    element(&mut b, "ModifiedTime", format_date(created_at_ms));
    element(&mut b, "Name", "emulator");
    element(&mut b, "NamespaceType", "Messaging");
    description("NamespaceInfo", &b)
}

/// An entry. Its `id` carries the entity path, which the SDKs read names from, so the
/// `Subscriptions` and `Rules` segments keep their casing.
pub fn entry(base: &str, path: &str, title: &str, created_ms: i64, updated_ms: i64, content: &str) -> String {
    let url = format!("{base}/{}?api-version={API_VERSION}", escape(path));
    format!(
        r#"<entry xmlns="{ATOM_NS}"><id>{url}</id><title type="text">{}</title><published>{}</published><updated>{}</updated><author><name>emulator</name></author><link rel="self" href="{url}"/><content type="application/xml">{content}</content></entry>"#,
        escape(title),
        format_date(created_ms),
        format_date(updated_ms),
    )
}

/// A feed; `next_skip` adds the link the SDKs follow for the next page.
pub fn feed(
    base: &str,
    path: &str,
    title: &str,
    now_ms: i64,
    entries: &[String],
    next: Option<(usize, usize)>,
) -> String {
    let self_url = format!("{base}/{}?api-version={API_VERSION}", escape(path));
    let mut out = format!(
        r#"{XML_DECLARATION}<feed xmlns="{ATOM_NS}"><title type="text">{}</title><id>{self_url}</id><updated>{}</updated><link rel="self" href="{self_url}"/>"#,
        escape(title),
        format_date(now_ms),
    );
    if let Some((skip, top)) = next {
        let _ = write!(
            out,
            r#"<link rel="next" href="{base}/{}?$skip={skip}&amp;$top={top}&amp;api-version={API_VERSION}"/>"#,
            escape(path)
        );
    }
    for e in entries {
        out.push_str(e);
    }
    out.push_str("</feed>");
    out
}

/// What Service Bus answers a GET of an entity that does not exist: a feed with no entry.
pub fn empty_feed(base: &str, now_ms: i64) -> String {
    format!(
        r#"{XML_DECLARATION}<feed xmlns="{ATOM_NS}"><title type="text">Publicly Listed Services</title><subtitle type="text">This is the list of publicly-listed services currently available.</subtitle><id>{base}/</id><updated>{}</updated><generator>Busrider emulator</generator></feed>"#,
        format_date(now_ms)
    )
}

pub fn error(code: u16, detail: &str) -> String {
    format!(
        "{XML_DECLARATION}<Error><Code>{code}</Code><Detail>{}</Detail></Error>",
        escape(detail)
    )
}

// --- Reading request bodies ---

/// The description inside a PUT body: `entry/content/<root>`.
pub fn request_description(root: &Element) -> Result<&Element, String> {
    let content = if root.local_name() == "entry" {
        root.child("content").ok_or("the entry has no content")?
    } else {
        return Err(format!("expected an ATOM entry, got <{}>", root.name));
    };
    content
        .children
        .first()
        .ok_or_else(|| "the entry content is empty".to_string())
}

fn parse_bool(text: &str, field: &str) -> Result<bool, String> {
    match text.trim().to_ascii_lowercase().as_str() {
        "true" => Ok(true),
        "false" => Ok(false),
        _ => Err(format!("{field}: '{text}' is not a boolean")),
    }
}

fn parse_number<T: std::str::FromStr>(text: &str, field: &str) -> Result<T, String> {
    text.trim()
        .parse()
        .map_err(|_| format!("{field}: '{text}' is not a number"))
}

/// A forwarding target sent as a name or an absolute URL, kept as a name.
fn target_name(text: &str) -> Option<String> {
    let name = crate::broker::entity_path(text.trim());
    (!name.is_empty()).then(|| name.to_string())
}

/// Reads the fields of a queue, topic or subscription description over `base`: a PUT
/// replaces the whole description, so what it leaves out takes the default.
pub fn read_properties(description: &Element, base: &EntityProperties) -> Result<EntityProperties, String> {
    let mut p = base.clone();
    for field in &description.children {
        let name = field.local_name();
        let text = field.text.as_str();
        match name {
            "LockDuration" => p.lock_duration = parse_duration(text)?,
            "MaxSizeInMegabytes" => p.max_size_in_megabytes = parse_number(text, name)?,
            "MaxMessageSizeInKilobytes" => p.max_message_size_in_kilobytes = parse_number(text, name)?,
            "RequiresDuplicateDetection" => p.requires_duplicate_detection = parse_bool(text, name)?,
            "RequiresSession" => p.requires_session = parse_bool(text, name)?,
            "DefaultMessageTimeToLive" => p.default_message_time_to_live = parse_duration(text)?,
            "DeadLetteringOnMessageExpiration" => p.dead_lettering_on_message_expiration = parse_bool(text, name)?,
            "DeadLetteringOnFilterEvaluationExceptions" => {
                p.dead_lettering_on_filter_evaluation_exceptions = parse_bool(text, name)?
            }
            "DuplicateDetectionHistoryTimeWindow" => p.duplicate_detection_history_time_window = parse_duration(text)?,
            "MaxDeliveryCount" => p.max_delivery_count = parse_number(text, name)?,
            "EnableBatchedOperations" => p.enable_batched_operations = parse_bool(text, name)?,
            "EnablePartitioning" => p.enable_partitioning = parse_bool(text, name)?,
            "EnableExpress" => p.enable_express = parse_bool(text, name)?,
            "SupportOrdering" => p.support_ordering = parse_bool(text, name)?,
            "AutoDeleteOnIdle" => p.auto_delete_on_idle = parse_duration(text)?,
            "Status" => {
                p.status = EntityStatus::parse(text.trim()).ok_or_else(|| format!("Status: '{text}' is not valid"))?
            }
            "ForwardTo" => p.forward_to = target_name(text),
            "ForwardDeadLetteredMessagesTo" => p.forward_dead_lettered_messages_to = target_name(text),
            "UserMetadata" => p.user_metadata = Some(text.to_string()),
            _ => {}
        }
    }
    if p.max_delivery_count == 0 {
        return Err("MaxDeliveryCount must be at least 1".into());
    }
    if p.lock_duration <= 0 {
        return Err("LockDuration must be positive".into());
    }
    Ok(p)
}

fn read_value(value: &Element) -> Result<Val, String> {
    let text = value.text.as_str();
    Ok(match value.type_attribute().unwrap_or("string") {
        "int" | "long" | "short" | "byte" | "unsignedInt" | "unsignedShort" | "unsignedByte" => {
            Val::Int(parse_number(text, "Value")?)
        }
        "double" | "float" | "decimal" => {
            let f: f64 = parse_number(text, "Value")?;
            // The JavaScript SDK sends every number as a double.
            if f.fract() == 0.0 && f.abs() < 9.0e15 {
                Val::Int(f as i64)
            } else {
                Val::Float(f)
            }
        }
        "boolean" => Val::Bool(parse_bool(text, "Value")?),
        _ => Val::Str(text.to_string()),
    })
}

/// The typed key-value pairs of a `<Properties>` or `<Parameters>` child.
fn read_pairs(parent: &Element, tag: &str) -> Result<Parameters, String> {
    let mut out = Parameters::new();
    for pair in parent
        .child(tag)
        .into_iter()
        .flat_map(|p| p.children_named("KeyValueOfstringanyType"))
    {
        let key = pair.child_text("Key").ok_or("a pair has no Key")?;
        let value = pair.child("Value").ok_or("a pair has no Value")?;
        out.insert(key.to_string(), read_value(value)?);
    }
    Ok(out)
}

fn read_filter(filter: &Element) -> Result<Filter, String> {
    match filter.type_attribute() {
        Some("TrueFilter") => Ok(Filter::True),
        Some("FalseFilter") => Ok(Filter::False),
        Some("CorrelationFilter") => {
            let text = |name: &str| filter.child_text(name).map(str::to_string);
            let mut correlation = CorrelationFilter {
                correlation_id: text("CorrelationId"),
                message_id: text("MessageId"),
                to: text("To"),
                reply_to: text("ReplyTo"),
                label: text("Label"),
                session_id: text("SessionId"),
                reply_to_session_id: text("ReplyToSessionId"),
                content_type: text("ContentType"),
                ..Default::default()
            };
            correlation.properties = read_pairs(filter, "Properties")?;
            Ok(Filter::Correlation(correlation))
        }
        _ => Filter::sql_with(
            filter.child_text("SqlExpression").unwrap_or("1=1"),
            read_pairs(filter, "Parameters")?,
        ),
    }
}

/// A rule description (or a subscription's `DefaultRuleDescription`).
pub fn read_rule(description: &Element, name: &str, now_ms: i64) -> Result<Rule, String> {
    let filter = match description.child("Filter") {
        Some(f) => read_filter(f)?,
        None => Filter::True,
    };
    let action = match description
        .child("Action")
        .filter(|a| a.type_attribute() == Some("SqlRuleAction"))
    {
        Some(a) => match a.child_text("SqlExpression") {
            Some(text) => Some(
                SqlAction::parse_with(text, read_pairs(a, "Parameters")?)
                    .map_err(|e| format!("The rule action is not valid: {e}"))?,
            ),
            None => None,
        },
        None => None,
    };
    Ok(Rule {
        name: name.to_string(),
        filter,
        action,
        created_at_ms: now_ms,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::xml::parse;
    use crate::broker::TICKS_PER_MS;

    #[test]
    fn durations_round_trip_like_xml_convert() {
        for (text, ticks) in [
            ("PT1M", 60_000 * TICKS_PER_MS),
            ("PT30S", 30_000 * TICKS_PER_MS),
            ("PT10M", 600_000 * TICKS_PER_MS),
            ("P14D", 14 * 86_400_000 * TICKS_PER_MS),
            (
                "P1DT2H3M4.5S",
                (86_400_000 + 7_200_000 + 180_000 + 4_500) * TICKS_PER_MS,
            ),
            ("P10675199DT2H48M5.4775807S", MAX_TICKS),
            ("PT0S", 0),
        ] {
            assert_eq!(parse_duration(text).unwrap(), ticks, "{text}");
            assert_eq!(format_duration(ticks), text);
        }
        assert_eq!(parse_duration("PT0.5S").unwrap(), 500 * TICKS_PER_MS);
        assert_eq!(parse_duration("P1Y").unwrap(), 365 * 86_400_000 * TICKS_PER_MS);
        assert!(parse_duration("1M").is_err());
        assert!(parse_duration("PT").is_err());
        assert!(parse_duration("P1H").is_err());
    }

    #[test]
    fn dates_are_iso() {
        assert_eq!(format_date(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(format_date(1_793_007_667_123), "2026-10-26T09:41:07.123Z");
        assert_eq!(format_date(951_782_400_000), "2000-02-29T00:00:00.000Z");
    }

    #[test]
    fn reads_a_queue_description_over_defaults() {
        let doc = parse(&format!(
            r#"<entry xmlns="{ATOM_NS}"><content type="application/xml"><QueueDescription xmlns="{SB_NS}">
            <LockDuration>PT30S</LockDuration><MaxDeliveryCount>5</MaxDeliveryCount><Status>SendDisabled</Status>
            <ForwardTo>http://127.0.0.1:5682/target</ForwardTo><EntityAvailabilityStatus>Available</EntityAvailabilityStatus>
            </QueueDescription></content></entry>"#
        ))
        .unwrap();
        let p = read_properties(request_description(&doc).unwrap(), &EntityProperties::default()).unwrap();
        assert_eq!(p.lock_duration, 30_000 * TICKS_PER_MS);
        assert_eq!(p.max_delivery_count, 5);
        assert_eq!(p.status, EntityStatus::SendDisabled);
        assert_eq!(p.forward_to.as_deref(), Some("target"));
        assert_eq!(p.max_size_in_megabytes, 1024);
    }

    #[test]
    fn reads_rules_from_both_sdks() {
        let js = parse(&format!(
            r#"<RuleDescription xmlns="{SB_NS}"><Filter p4:type="CorrelationFilter" xmlns:p4="{XSI_NS}">
            <Label>order</Label><Properties><KeyValueOfstringanyType><Key>n</Key>
            <Value p4:type="l28:double" xmlns:l28="{XSD_NS}">5</Value></KeyValueOfstringanyType></Properties>
            </Filter><Action p4:type="EmptyRuleAction" xmlns:p4="{XSI_NS}"/><Name>r</Name></RuleDescription>"#
        ))
        .unwrap();
        let rule = read_rule(&js, "r", 0).unwrap();
        let Filter::Correlation(f) = &rule.filter else { panic!() };
        assert_eq!(f.label.as_deref(), Some("order"));
        assert_eq!(f.properties.get("n"), Some(&Val::Int(5)));
        assert_eq!(rule.action, None);

        let sql = parse(&format!(
            r#"<RuleDescription xmlns="{SB_NS}" xmlns:i="{XSI_NS}"><Filter i:type="SqlFilter">
            <SqlExpression>MessageType = 'A'</SqlExpression></Filter><Action i:type="SqlRuleAction">
            <SqlExpression>SET x = 1</SqlExpression></Action></RuleDescription>"#
        ))
        .unwrap();
        let rule = read_rule(&sql, "r", 0).unwrap();
        assert!(matches!(&rule.filter, Filter::Sql(f) if f.expression == "MessageType = 'A'"));
        assert_eq!(rule.action.as_ref().map(|a| a.expression.as_str()), Some("SET x = 1"));
        let broken = parse(&format!(
            r#"<RuleDescription xmlns="{SB_NS}" xmlns:i="{XSI_NS}"><Action i:type="SqlRuleAction">
            <SqlExpression>SET = 1</SqlExpression></Action></RuleDescription>"#
        ))
        .unwrap();
        assert!(read_rule(&broken, "r", 0).is_err());
        assert!(rule_description(&rule)
            .contains(r#"<Filter i:type="SqlFilter"><SqlExpression>MessageType = &apos;A&apos;</SqlExpression>"#));
    }
}
