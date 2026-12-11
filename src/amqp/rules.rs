//! The rule operations of a subscription's `$management` node, which `ServiceBusRuleManager`
//! uses: `add-rule`, `remove-rule` and `enumerate-rules`. Requests describe rules as maps;
//! listings answer with the described lists Service Bus uses.

use std::sync::Arc;

use fe2o3_amqp_types::primitives::{OrderedMap, SimpleValue, Timestamp};
use serde_amqp::described::Described;
use serde_amqp::descriptor::Descriptor;
use serde_amqp::Value;

use crate::broker::{now_ms, AdminError, AmqpMessage, Broker, Entity, Rule, Subscription};
use crate::filter::{simple_to_val, val_to_simple, CorrelationFilter, Filter, Parameters, SqlAction};

use super::nodes::{as_i64, failure, get, management_status, ok_with, text};

const RULE_DESCRIPTION: u64 = 0x0000_0137_0000_0004;
const EMPTY_RULE_ACTION: u64 = 0x0000_0137_0000_0005;
const SQL_RULE_ACTION: u64 = 0x0000_0137_0000_0006;
const SQL_FILTER: u64 = 0x0000_0013_7000_0006;
const TRUE_FILTER: u64 = 0x0000_0013_7000_0007;
const FALSE_FILTER: u64 = 0x0000_0013_7000_0008;
const CORRELATION_FILTER: u64 = 0x0000_0013_7000_0009;
const COMPATIBILITY_LEVEL: i32 = 20;

fn described(code: u64, items: Vec<Value>) -> Value {
    Value::Described(Box::new(Described {
        descriptor: Descriptor::Code(code),
        value: Value::List(items),
    }))
}

fn optional(text: &Option<String>) -> Value {
    text.clone().map(Value::String).unwrap_or(Value::Null)
}

fn sql(code: u64, expression: &str) -> Value {
    described(
        code,
        vec![Value::String(expression.into()), Value::Int(COMPATIBILITY_LEVEL)],
    )
}

fn filter_value(filter: &Filter) -> Value {
    match filter {
        Filter::True => sql(TRUE_FILTER, "1=1"),
        Filter::False => sql(FALSE_FILTER, "1=0"),
        Filter::Sql(f) => sql(SQL_FILTER, &f.expression),
        Filter::Correlation(c) => {
            let mut properties = OrderedMap::new();
            for (k, v) in &c.properties {
                properties.insert(Value::String(k.clone()), Value::from(val_to_simple(v.clone())));
            }
            described(
                CORRELATION_FILTER,
                vec![
                    optional(&c.correlation_id),
                    optional(&c.message_id),
                    optional(&c.to),
                    optional(&c.reply_to),
                    optional(&c.label),
                    optional(&c.session_id),
                    optional(&c.reply_to_session_id),
                    optional(&c.content_type),
                    Value::Map(properties),
                ],
            )
        }
    }
}

fn rule_value(rule: &Rule) -> Value {
    let action = match &rule.action {
        Some(a) => sql(SQL_RULE_ACTION, &a.expression),
        None => described(EMPTY_RULE_ACTION, Vec::new()),
    };
    described(
        RULE_DESCRIPTION,
        vec![
            filter_value(&rule.filter),
            action,
            Value::String(rule.name.clone()),
            Value::Timestamp(Timestamp::from_milliseconds(rule.created_at_ms)),
        ],
    )
}

fn map<'a>(args: &'a OrderedMap<Value, Value>, key: &str) -> Option<&'a OrderedMap<Value, Value>> {
    match get(args, key) {
        Some(Value::Map(m)) => Some(m),
        _ => None,
    }
}

/// SQL parameters of a filter or action map, under `parameters` or `sql-parameters`.
fn parameters(of: &OrderedMap<Value, Value>) -> Parameters {
    let mut out = Parameters::new();
    for (k, v) in map(of, "parameters")
        .or_else(|| map(of, "sql-parameters"))
        .into_iter()
        .flat_map(|m| m.iter())
    {
        let (Value::String(key) | Value::Symbol(serde_amqp::primitives::Symbol(key))) = k else {
            continue;
        };
        if let Ok(value) = SimpleValue::try_from(v.clone()) {
            out.insert(key.clone(), simple_to_val(&value));
        }
    }
    out
}

/// A rule from an `add-rule` request: `rule-name`, and a `rule-description` map holding a
/// `sql-filter` or `correlation-filter` map and an optional `sql-rule-action` map.
fn read_rule(args: &OrderedMap<Value, Value>, now: i64) -> Result<Rule, String> {
    let description = map(args, "rule-description").ok_or("The request has no rule description.")?;
    let name = text(args, "rule-name")
        .or_else(|| text(description, "rule-name"))
        .ok_or("The request has no rule name.")?;
    let filter = if let Some(f) = map(description, "sql-filter") {
        Filter::sql_with(
            &text(f, "expression").ok_or("The SQL filter has no expression.")?,
            parameters(f),
        )?
    } else if let Some(c) = map(description, "correlation-filter") {
        let mut filter = CorrelationFilter {
            correlation_id: text(c, "correlation-id"),
            message_id: text(c, "message-id"),
            to: text(c, "to"),
            reply_to: text(c, "reply-to"),
            label: text(c, "label"),
            session_id: text(c, "session-id"),
            reply_to_session_id: text(c, "reply-to-session-id"),
            content_type: text(c, "content-type"),
            ..Default::default()
        };
        for (k, v) in map(c, "properties").into_iter().flat_map(|m| m.iter()) {
            let (Value::String(key) | Value::Symbol(serde_amqp::primitives::Symbol(key))) = k else {
                continue;
            };
            if let Ok(value) = SimpleValue::try_from(v.clone()) {
                filter.properties.insert(key.clone(), simple_to_val(&value));
            }
        }
        Filter::Correlation(filter)
    } else if get(description, "false-filter").is_some() {
        Filter::False
    } else {
        Filter::True
    };
    let action = match map(description, "sql-rule-action") {
        Some(a) => match text(a, "expression") {
            Some(e) => Some(SqlAction::parse_with(&e, parameters(a))?),
            None => None,
        },
        None => None,
    };
    Ok(Rule {
        name,
        filter,
        action,
        created_at_ms: now,
    })
}

/// The subscription a `$management` node belongs to, when it is one.
fn subscription(broker: &Broker, entity: &Entity) -> Option<Arc<Subscription>> {
    match entity {
        Entity::Queue(q) => broker.subscription_by_path(&q.name),
        Entity::Topic(_) => None,
    }
}

pub fn operation(
    broker: &Broker,
    entity: &Entity,
    request: &AmqpMessage,
    op: &str,
    args: &OrderedMap<Value, Value>,
) -> AmqpMessage {
    let Some(subscription) = subscription(broker, entity) else {
        return failure(
            request,
            400,
            "amqp:not-allowed",
            &format!("Rules belong to subscriptions; '{}' is not one.", entity.name()),
        );
    };
    let admin_failure = |e: AdminError| match e {
        AdminError::NotFound(d) => failure(request, 404, "amqp:not-found", &d),
        AdminError::Conflict(d) => failure(request, 409, "com.microsoft:entity-already-exists", &d),
        AdminError::BadRequest(d) => failure(request, 400, "amqp:invalid-field", &d),
    };
    match op {
        "com.microsoft:add-rule" => match read_rule(args, now_ms()) {
            Ok(rule) => match subscription.create_rule(rule) {
                Ok(_) => management_status(request, 200, "OK", Value::Map(OrderedMap::new())),
                Err(e) => admin_failure(e),
            },
            Err(e) => failure(request, 400, "amqp:invalid-field", &e),
        },
        "com.microsoft:remove-rule" => {
            let Some(name) = text(args, "rule-name") else {
                return failure(request, 400, "amqp:invalid-field", "The request has no rule name.");
            };
            match subscription.delete_rule(&name) {
                Ok(()) => management_status(request, 200, "OK", Value::Map(OrderedMap::new())),
                Err(e) => admin_failure(e),
            }
        }
        _ => {
            let skip = as_i64(get(args, "skip")).unwrap_or(0).max(0) as usize;
            let top = as_i64(get(args, "top")).unwrap_or(i64::from(i32::MAX)).max(0) as usize;
            let rules: Vec<Value> = subscription
                .rules()
                .iter()
                .skip(skip)
                .take(top)
                .map(|r| {
                    let mut entry = OrderedMap::new();
                    entry.insert(Value::String("rule-description".into()), rule_value(r));
                    Value::Map(entry)
                })
                .collect();
            if rules.is_empty() {
                return management_status(request, 204, "No Content", Value::Map(OrderedMap::new()));
            }
            ok_with(request, "rules", Value::List(rules))
        }
    }
}
