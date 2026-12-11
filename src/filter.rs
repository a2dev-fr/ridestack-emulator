//! Subscription rules: the Service Bus SQL filter language (the subset rules use in practice),
//! correlation filters, and SQL rule actions (`SET`, `REMOVE`) applied to a message.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use fe2o3_amqp_types::messaging::{ApplicationProperties, MessageId};
use fe2o3_amqp_types::primitives::{SimpleValue, Symbol};

use crate::broker::AmqpMessage;

#[derive(Clone, Debug, PartialEq)]
pub enum Filter {
    True,
    False,
    Sql(SqlFilter),
    Correlation(CorrelationFilter),
}

#[derive(Clone, Debug, PartialEq)]
pub struct SqlFilter {
    pub expression: String,
    /// Values of the `@name` placeholders of the expression.
    pub parameters: Parameters,
    compiled: Expr,
}

/// SQL parameters by name, `@` included as the SDKs send them.
pub type Parameters = BTreeMap<String, Val>;

impl SqlFilter {
    pub fn parse(expression: &str) -> Result<Self, String> {
        Self::parse_with(expression, Parameters::new())
    }

    pub fn parse_with(expression: &str, parameters: Parameters) -> Result<Self, String> {
        let compiled = Parser::with_parameters(expression, &parameters)?.parse_all()?;
        Ok(Self {
            expression: expression.to_string(),
            parameters,
            compiled,
        })
    }
}

/// A rule action: `SET name = expression` and `REMOVE name` statements, separated by `;`.
#[derive(Clone, Debug, PartialEq)]
pub struct SqlAction {
    pub expression: String,
    pub parameters: Parameters,
    statements: Vec<Statement>,
}

#[derive(Clone, Debug, PartialEq)]
enum Statement {
    Set(Property, Expr),
    Remove(Property),
}

#[derive(Clone, Debug, PartialEq)]
enum Property {
    Sys(String),
    User(String),
}

impl SqlAction {
    pub fn parse(expression: &str) -> Result<Self, String> {
        Self::parse_with(expression, Parameters::new())
    }

    pub fn parse_with(expression: &str, parameters: Parameters) -> Result<Self, String> {
        let statements = Parser::with_parameters(expression, &parameters)?.parse_action()?;
        if statements.is_empty() {
            return Err("the action has no statement".into());
        }
        Ok(Self {
            expression: expression.to_string(),
            parameters,
            statements,
        })
    }

    /// Runs the statements in order; each one sees what the previous ones changed.
    pub fn apply(&self, message: &mut AmqpMessage) {
        for statement in &self.statements {
            match statement {
                Statement::Set(Property::Sys(name), e) => {
                    let value = eval(e, message);
                    set_system_property(message, name, value);
                }
                Statement::Set(Property::User(name), e) => {
                    let value = eval(e, message);
                    let props = message
                        .application_properties
                        .get_or_insert_with(|| ApplicationProperties(Default::default()));
                    let key = props
                        .0
                        .keys()
                        .find(|k| k.eq_ignore_ascii_case(name))
                        .cloned()
                        .unwrap_or_else(|| name.clone());
                    props.0.insert(key, val_to_simple(value));
                }
                Statement::Remove(Property::Sys(name)) => set_system_property(message, name, Val::Null),
                Statement::Remove(Property::User(name)) => {
                    if let Some(props) = message.application_properties.as_mut() {
                        let key = props.0.keys().find(|k| k.eq_ignore_ascii_case(name)).cloned();
                        if let Some(key) = key {
                            props.0.shift_remove(&key);
                        }
                    }
                }
            }
        }
    }
}

fn val_text(value: &Val) -> Option<String> {
    match value {
        Val::Null => None,
        Val::Bool(b) => Some(b.to_string()),
        Val::Int(i) => Some(i.to_string()),
        Val::Float(f) => Some(f.to_string()),
        Val::Str(s) => Some(s.clone()),
    }
}

/// SQL integer constants are longs in Service Bus.
pub fn val_to_simple(value: Val) -> SimpleValue {
    match value {
        Val::Null => SimpleValue::Null,
        Val::Bool(b) => SimpleValue::Bool(b),
        Val::Int(i) => SimpleValue::Long(i),
        Val::Float(f) => SimpleValue::Double(f.into()),
        Val::Str(s) => SimpleValue::String(s),
    }
}

fn set_system_property(message: &mut AmqpMessage, name: &str, value: Val) {
    let p = message.properties.get_or_insert_with(Default::default);
    let text = val_text(&value);
    match name.to_ascii_lowercase().as_str() {
        "messageid" => p.message_id = text.map(MessageId::String),
        "correlationid" => p.correlation_id = text.map(MessageId::String),
        "to" => p.to = text,
        "replyto" => p.reply_to = text,
        "label" | "subject" => p.subject = text,
        "sessionid" => p.group_id = text,
        "replytosessionid" => p.reply_to_group_id = text,
        "contenttype" => p.content_type = text.map(Symbol::from),
        _ => {}
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CorrelationFilter {
    pub correlation_id: Option<String>,
    pub message_id: Option<String>,
    pub to: Option<String>,
    pub reply_to: Option<String>,
    pub label: Option<String>,
    pub session_id: Option<String>,
    pub reply_to_session_id: Option<String>,
    pub content_type: Option<String>,
    pub properties: BTreeMap<String, Val>,
}

impl Filter {
    /// `1=1` and `1=0` stay recognisable: the admin API reports them as true and false filters.
    pub fn sql(expression: &str) -> Result<Self, String> {
        match expression.split_whitespace().collect::<String>().as_str() {
            "1=1" => Ok(Filter::True),
            "1=0" => Ok(Filter::False),
            _ => SqlFilter::parse(expression).map(Filter::Sql),
        }
    }

    /// A SQL filter whose `@name` placeholders take `parameters`.
    pub fn sql_with(expression: &str, parameters: Parameters) -> Result<Self, String> {
        if parameters.is_empty() {
            return Self::sql(expression);
        }
        SqlFilter::parse_with(expression, parameters).map(Filter::Sql)
    }

    pub fn matches(&self, message: &AmqpMessage) -> bool {
        match self {
            Filter::True => true,
            Filter::False => false,
            Filter::Sql(f) => eval(&f.compiled, message).as_bool() == Some(true),
            Filter::Correlation(f) => correlation_matches(f, message),
        }
    }
}

/// A value inside a filter: what a property holds, as SQL filters compare it.
#[derive(Clone, Debug, PartialEq)]
pub enum Val {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

impl Val {
    fn as_bool(&self) -> Option<bool> {
        match self {
            Val::Bool(b) => Some(*b),
            _ => None,
        }
    }

    fn compare(&self, other: &Val) -> Option<Ordering> {
        match (self, other) {
            (Val::Int(a), Val::Int(b)) => Some(a.cmp(b)),
            (Val::Int(a), Val::Float(b)) => (*a as f64).partial_cmp(b),
            (Val::Float(a), Val::Int(b)) => a.partial_cmp(&(*b as f64)),
            (Val::Float(a), Val::Float(b)) => a.partial_cmp(b),
            (Val::Str(a), Val::Str(b)) => Some(a.cmp(b)),
            (Val::Bool(a), Val::Bool(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}

pub fn simple_to_val(value: &SimpleValue) -> Val {
    match value {
        SimpleValue::Null => Val::Null,
        SimpleValue::Bool(b) => Val::Bool(*b),
        SimpleValue::Ubyte(v) => Val::Int(i64::from(*v)),
        SimpleValue::Ushort(v) => Val::Int(i64::from(*v)),
        SimpleValue::Uint(v) => Val::Int(i64::from(*v)),
        SimpleValue::Ulong(v) => Val::Int(*v as i64),
        SimpleValue::Byte(v) => Val::Int(i64::from(*v)),
        SimpleValue::Short(v) => Val::Int(i64::from(*v)),
        SimpleValue::Int(v) => Val::Int(i64::from(*v)),
        SimpleValue::Long(v) => Val::Int(*v),
        SimpleValue::Float(v) => Val::Float(f64::from(v.into_inner())),
        SimpleValue::Double(v) => Val::Float(v.into_inner()),
        SimpleValue::String(s) => Val::Str(s.clone()),
        SimpleValue::Symbol(s) => Val::Str(s.as_str().to_string()),
        SimpleValue::Timestamp(t) => Val::Int(t.milliseconds()),
        SimpleValue::Uuid(u) => Val::Str(uuid::Uuid::from_bytes(u.clone().into_inner()).to_string()),
        SimpleValue::Char(c) => Val::Str(c.to_string()),
        _ => Val::Null,
    }
}

pub fn message_id_text(id: &MessageId) -> String {
    match id {
        MessageId::String(s) => s.clone(),
        MessageId::Ulong(v) => v.to_string(),
        MessageId::Uuid(u) => uuid::Uuid::from_bytes(u.clone().into_inner()).to_string(),
        MessageId::Binary(b) => b.iter().map(|x| format!("{x:02x}")).collect(),
    }
}

/// A system property (`sys.Label`, `sys.MessageId`…), by its Service Bus name.
fn system_property(message: &AmqpMessage, name: &str) -> Val {
    let p = message.properties.as_ref();
    let text = |s: Option<String>| s.map(Val::Str).unwrap_or(Val::Null);
    match name.to_ascii_lowercase().as_str() {
        "messageid" => text(p.and_then(|p| p.message_id.as_ref()).map(message_id_text)),
        "correlationid" => text(p.and_then(|p| p.correlation_id.as_ref()).map(message_id_text)),
        "to" => text(p.and_then(|p| p.to.clone())),
        "replyto" => text(p.and_then(|p| p.reply_to.clone())),
        "label" | "subject" => text(p.and_then(|p| p.subject.clone())),
        "sessionid" => text(p.and_then(|p| p.group_id.clone())),
        "replytosessionid" => text(p.and_then(|p| p.reply_to_group_id.clone())),
        "contenttype" => text(p.and_then(|p| p.content_type.as_ref().map(|s| s.as_str().to_string()))),
        _ => Val::Null,
    }
}

/// A user property; exact name first, then ignoring case.
fn user_property(message: &AmqpMessage, name: &str) -> Option<Val> {
    let props = &message.application_properties.as_ref()?.0;
    props
        .get(name)
        .or_else(|| props.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v))
        .map(simple_to_val)
}

fn correlation_matches(f: &CorrelationFilter, message: &AmqpMessage) -> bool {
    let checks = [
        ("CorrelationId", &f.correlation_id),
        ("MessageId", &f.message_id),
        ("To", &f.to),
        ("ReplyTo", &f.reply_to),
        ("Label", &f.label),
        ("SessionId", &f.session_id),
        ("ReplyToSessionId", &f.reply_to_session_id),
        ("ContentType", &f.content_type),
    ];
    let system_ok = checks.iter().all(|(name, expected)| match expected {
        None => true,
        Some(expected) => system_property(message, name) == Val::Str(expected.clone()),
    });
    system_ok
        && f.properties.iter().all(|(name, expected)| {
            user_property(message, name).is_some_and(|v| v.compare(expected) == Some(Ordering::Equal))
        })
}

// --- SQL filter language ---

#[derive(Clone, Debug, PartialEq)]
enum Expr {
    Lit(Val),
    Sys(String),
    User(String),
    Not(Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
    Cmp(Box<Expr>, CmpOp, Box<Expr>),
    Arith(Box<Expr>, char, Box<Expr>),
    Neg(Box<Expr>),
    Like {
        value: Box<Expr>,
        pattern: String,
        escape: Option<char>,
        negated: bool,
    },
    In {
        value: Box<Expr>,
        list: Vec<Expr>,
        negated: bool,
    },
    IsNull {
        value: Box<Expr>,
        negated: bool,
    },
    Exists(String),
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug, PartialEq)]
enum Tok {
    Ident(String),
    Str(String),
    Num(String),
    Op(String),
    LParen,
    RParen,
    Comma,
    Semicolon,
    /// `@name`, `@` included.
    Param(String),
}

fn tokenize(input: &str) -> Result<Vec<Tok>, String> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut out = Vec::new();
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            i += 1;
        } else if c == '\'' {
            let mut s = String::new();
            i += 1;
            loop {
                match chars.get(i) {
                    None => return Err("unterminated string".into()),
                    Some('\'') if chars.get(i + 1) == Some(&'\'') => {
                        s.push('\'');
                        i += 2;
                    }
                    Some('\'') => {
                        i += 1;
                        break;
                    }
                    Some(ch) => {
                        s.push(*ch);
                        i += 1;
                    }
                }
            }
            out.push(Tok::Str(s));
        } else if c == '[' {
            let end = chars[i + 1..]
                .iter()
                .position(|ch| *ch == ']')
                .ok_or("unterminated [name]")?;
            out.push(Tok::Ident(chars[i + 1..i + 1 + end].iter().collect()));
            i += end + 2;
        } else if c.is_ascii_digit() || (c == '.' && chars.get(i + 1).is_some_and(|d| d.is_ascii_digit())) {
            let start = i;
            while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                i += 1;
            }
            out.push(Tok::Num(chars[start..i].iter().collect()));
        } else if c.is_alphabetic() || c == '_' || c == '$' {
            let start = i;
            while i < chars.len() && (chars[i].is_alphanumeric() || matches!(chars[i], '_' | '.' | '$' | '-')) {
                i += 1;
            }
            out.push(Tok::Ident(chars[start..i].iter().collect()));
        } else if c == '(' {
            out.push(Tok::LParen);
            i += 1;
        } else if c == ')' {
            out.push(Tok::RParen);
            i += 1;
        } else if c == ',' {
            out.push(Tok::Comma);
            i += 1;
        } else if c == ';' {
            out.push(Tok::Semicolon);
            i += 1;
        } else if c == '@' {
            let start = i;
            i += 1;
            while i < chars.len() && (chars[i].is_alphanumeric() || chars[i] == '_') {
                i += 1;
            }
            if i == start + 1 {
                return Err("@ without a parameter name".into());
            }
            out.push(Tok::Param(chars[start..i].iter().collect()));
        } else {
            let two: String = chars[i..chars.len().min(i + 2)].iter().collect();
            if ["<>", "!=", "<=", ">="].contains(&two.as_str()) {
                out.push(Tok::Op(two));
                i += 2;
            } else if "=<>+-*/%".contains(c) {
                out.push(Tok::Op(c.to_string()));
                i += 1;
            } else {
                return Err(format!("unexpected character '{c}'"));
            }
        }
    }
    Ok(out)
}

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
    parameters: Parameters,
}

impl Parser {
    fn with_parameters(input: &str, parameters: &Parameters) -> Result<Self, String> {
        Ok(Self {
            toks: tokenize(input)?,
            pos: 0,
            parameters: parameters.clone(),
        })
    }

    /// A parameter's value; its name is looked up with and without `@`, then ignoring case.
    fn parameter(&self, name: &str) -> Result<Val, String> {
        let bare = name.trim_start_matches('@');
        self.parameters
            .get(name)
            .or_else(|| self.parameters.get(bare))
            .or_else(|| {
                self.parameters
                    .iter()
                    .find(|(k, _)| k.trim_start_matches('@').eq_ignore_ascii_case(bare))
                    .map(|(_, v)| v)
            })
            .cloned()
            .ok_or_else(|| format!("the parameter {name} has no value"))
    }

    fn parse_all(mut self) -> Result<Expr, String> {
        let e = self.or()?;
        if self.pos != self.toks.len() {
            return Err(format!("unexpected {:?}", self.toks[self.pos]));
        }
        Ok(e)
    }

    fn parse_action(mut self) -> Result<Vec<Statement>, String> {
        let mut statements = Vec::new();
        loop {
            while self.peek() == Some(&Tok::Semicolon) {
                self.pos += 1;
            }
            if self.pos == self.toks.len() {
                return Ok(statements);
            }
            if self.eat_keyword("SET") {
                let property = self.property()?;
                self.expect(Tok::Op("=".into()))?;
                statements.push(Statement::Set(property, self.or()?));
            } else if self.eat_keyword("REMOVE") {
                statements.push(Statement::Remove(self.property()?));
            } else {
                return Err(format!("expected SET or REMOVE, got {:?}", self.peek()));
            }
            if !matches!(self.peek(), None | Some(Tok::Semicolon)) {
                return Err(format!("unexpected {:?} after a statement", self.peek()));
            }
        }
    }

    fn property(&mut self) -> Result<Property, String> {
        let Some(Tok::Ident(name)) = self.peek().cloned() else {
            return Err(format!("expected a property name, got {:?}", self.peek()));
        };
        self.pos += 1;
        let lower = name.to_ascii_lowercase();
        Ok(if lower.starts_with("sys.") {
            Property::Sys(name[4..].to_string())
        } else if lower.starts_with("user.") {
            Property::User(name[5..].to_string())
        } else {
            Property::User(name)
        })
    }

    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn keyword(&self, word: &str) -> bool {
        matches!(self.peek(), Some(Tok::Ident(s)) if s.eq_ignore_ascii_case(word))
    }

    fn eat_keyword(&mut self, word: &str) -> bool {
        if self.keyword(word) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, tok: Tok) -> Result<(), String> {
        if self.peek() == Some(&tok) {
            self.pos += 1;
            Ok(())
        } else {
            Err(format!("expected {tok:?}"))
        }
    }

    fn or(&mut self) -> Result<Expr, String> {
        let mut left = self.and()?;
        while self.eat_keyword("OR") {
            left = Expr::Or(Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Expr, String> {
        let mut left = self.not()?;
        while self.eat_keyword("AND") {
            left = Expr::And(Box::new(left), Box::new(self.not()?));
        }
        Ok(left)
    }

    fn not(&mut self) -> Result<Expr, String> {
        if self.eat_keyword("NOT") {
            return Ok(Expr::Not(Box::new(self.not()?)));
        }
        self.predicate()
    }

    fn predicate(&mut self) -> Result<Expr, String> {
        if self.keyword("EXISTS") {
            self.pos += 1;
            self.expect(Tok::LParen)?;
            let Some(Tok::Ident(name)) = self.peek().cloned() else {
                return Err("EXISTS needs a property".into());
            };
            self.pos += 1;
            self.expect(Tok::RParen)?;
            return Ok(Expr::Exists(name));
        }
        let value = self.additive()?;
        let negated = self.eat_keyword("NOT");
        if self.eat_keyword("LIKE") {
            let Some(Tok::Str(pattern)) = self.peek().cloned() else {
                return Err("LIKE needs a string".into());
            };
            self.pos += 1;
            let escape = if self.eat_keyword("ESCAPE") {
                let Some(Tok::Str(e)) = self.peek().cloned() else {
                    return Err("ESCAPE needs a string".into());
                };
                self.pos += 1;
                e.chars().next()
            } else {
                None
            };
            return Ok(Expr::Like {
                value: Box::new(value),
                pattern,
                escape,
                negated,
            });
        }
        if self.eat_keyword("IN") {
            self.expect(Tok::LParen)?;
            let mut list = vec![self.additive()?];
            while self.peek() == Some(&Tok::Comma) {
                self.pos += 1;
                list.push(self.additive()?);
            }
            self.expect(Tok::RParen)?;
            return Ok(Expr::In {
                value: Box::new(value),
                list,
                negated,
            });
        }
        if negated {
            return Err("NOT must be followed by LIKE or IN here".into());
        }
        if self.eat_keyword("IS") {
            let negated = self.eat_keyword("NOT");
            if !self.eat_keyword("NULL") {
                return Err("IS must be followed by NULL".into());
            }
            return Ok(Expr::IsNull {
                value: Box::new(value),
                negated,
            });
        }
        if let Some(Tok::Op(op)) = self.peek().cloned() {
            let op = match op.as_str() {
                "=" => Some(CmpOp::Eq),
                "<>" | "!=" => Some(CmpOp::Ne),
                "<" => Some(CmpOp::Lt),
                "<=" => Some(CmpOp::Le),
                ">" => Some(CmpOp::Gt),
                ">=" => Some(CmpOp::Ge),
                _ => None,
            };
            if let Some(op) = op {
                self.pos += 1;
                let right = self.additive()?;
                return Ok(Expr::Cmp(Box::new(value), op, Box::new(right)));
            }
        }
        Ok(value)
    }

    fn additive(&mut self) -> Result<Expr, String> {
        let mut left = self.multiplicative()?;
        while let Some(Tok::Op(op)) = self.peek().cloned() {
            if op != "+" && op != "-" {
                break;
            }
            self.pos += 1;
            left = Expr::Arith(
                Box::new(left),
                op.chars().next().unwrap(),
                Box::new(self.multiplicative()?),
            );
        }
        Ok(left)
    }

    fn multiplicative(&mut self) -> Result<Expr, String> {
        let mut left = self.unary()?;
        while let Some(Tok::Op(op)) = self.peek().cloned() {
            if !["*", "/", "%"].contains(&op.as_str()) {
                break;
            }
            self.pos += 1;
            left = Expr::Arith(Box::new(left), op.chars().next().unwrap(), Box::new(self.unary()?));
        }
        Ok(left)
    }

    fn unary(&mut self) -> Result<Expr, String> {
        if self.peek() == Some(&Tok::Op("-".into())) {
            self.pos += 1;
            return Ok(Expr::Neg(Box::new(self.unary()?)));
        }
        self.primary()
    }

    fn primary(&mut self) -> Result<Expr, String> {
        match self.peek().cloned() {
            Some(Tok::LParen) => {
                self.pos += 1;
                let e = self.or()?;
                self.expect(Tok::RParen)?;
                Ok(e)
            }
            Some(Tok::Str(s)) => {
                self.pos += 1;
                Ok(Expr::Lit(Val::Str(s)))
            }
            Some(Tok::Num(n)) => {
                self.pos += 1;
                if n.contains('.') {
                    n.parse()
                        .map(|f| Expr::Lit(Val::Float(f)))
                        .map_err(|_| format!("bad number {n}"))
                } else {
                    n.parse()
                        .map(|i| Expr::Lit(Val::Int(i)))
                        .map_err(|_| format!("bad number {n}"))
                }
            }
            Some(Tok::Param(name)) => {
                self.pos += 1;
                Ok(Expr::Lit(self.parameter(&name)?))
            }
            Some(Tok::Ident(name)) => {
                self.pos += 1;
                let lower = name.to_ascii_lowercase();
                Ok(match lower.as_str() {
                    "true" => Expr::Lit(Val::Bool(true)),
                    "false" => Expr::Lit(Val::Bool(false)),
                    "null" => Expr::Lit(Val::Null),
                    _ if lower.starts_with("sys.") => Expr::Sys(name[4..].to_string()),
                    _ if lower.starts_with("user.") => Expr::User(name[5..].to_string()),
                    _ => Expr::User(name),
                })
            }
            other => Err(format!("unexpected {other:?}")),
        }
    }
}

/// Three-valued logic: `Null` stands for unknown.
fn eval(expr: &Expr, m: &AmqpMessage) -> Val {
    match expr {
        Expr::Lit(v) => v.clone(),
        Expr::Sys(name) => system_property(m, name),
        Expr::User(name) => user_property(m, name).unwrap_or(Val::Null),
        Expr::Exists(name) => {
            let name = name.strip_prefix("user.").unwrap_or(name);
            Val::Bool(user_property(m, name).is_some())
        }
        Expr::Not(e) => match eval(e, m) {
            Val::Bool(b) => Val::Bool(!b),
            _ => Val::Null,
        },
        Expr::And(a, b) => match (eval(a, m), eval(b, m)) {
            (Val::Bool(false), _) | (_, Val::Bool(false)) => Val::Bool(false),
            (Val::Bool(true), Val::Bool(true)) => Val::Bool(true),
            _ => Val::Null,
        },
        Expr::Or(a, b) => match (eval(a, m), eval(b, m)) {
            (Val::Bool(true), _) | (_, Val::Bool(true)) => Val::Bool(true),
            (Val::Bool(false), Val::Bool(false)) => Val::Bool(false),
            _ => Val::Null,
        },
        Expr::Cmp(a, op, b) => {
            let (a, b) = (eval(a, m), eval(b, m));
            match a.compare(&b) {
                None => Val::Null,
                Some(ord) => Val::Bool(match op {
                    CmpOp::Eq => ord == Ordering::Equal,
                    CmpOp::Ne => ord != Ordering::Equal,
                    CmpOp::Lt => ord == Ordering::Less,
                    CmpOp::Le => ord != Ordering::Greater,
                    CmpOp::Gt => ord == Ordering::Greater,
                    CmpOp::Ge => ord != Ordering::Less,
                }),
            }
        }
        Expr::Arith(a, op, b) => match (eval(a, m), eval(b, m)) {
            (Val::Int(x), Val::Int(y)) => match op {
                '+' => Val::Int(x.wrapping_add(y)),
                '-' => Val::Int(x.wrapping_sub(y)),
                '*' => Val::Int(x.wrapping_mul(y)),
                '/' if y != 0 => Val::Int(x / y),
                '%' if y != 0 => Val::Int(x % y),
                _ => Val::Null,
            },
            (Val::Str(x), Val::Str(y)) if *op == '+' => Val::Str(x + &y),
            (x, y) => match (num(&x), num(&y)) {
                (Some(x), Some(y)) => match op {
                    '+' => Val::Float(x + y),
                    '-' => Val::Float(x - y),
                    '*' => Val::Float(x * y),
                    '/' => Val::Float(x / y),
                    _ => Val::Null,
                },
                _ => Val::Null,
            },
        },
        Expr::Neg(e) => match eval(e, m) {
            Val::Int(x) => Val::Int(-x),
            Val::Float(x) => Val::Float(-x),
            _ => Val::Null,
        },
        Expr::Like {
            value,
            pattern,
            escape,
            negated,
        } => match eval(value, m) {
            Val::Str(s) => Val::Bool(like(&s, pattern, *escape) != *negated),
            _ => Val::Null,
        },
        Expr::In { value, list, negated } => {
            let v = eval(value, m);
            if v == Val::Null {
                return Val::Null;
            }
            let found = list
                .iter()
                .any(|item| v.compare(&eval(item, m)) == Some(Ordering::Equal));
            Val::Bool(found != *negated)
        }
        Expr::IsNull { value, negated } => Val::Bool((eval(value, m) == Val::Null) != *negated),
    }
}

fn num(v: &Val) -> Option<f64> {
    match v {
        Val::Int(i) => Some(*i as f64),
        Val::Float(f) => Some(*f),
        _ => None,
    }
}

/// SQL LIKE: `%` any run, `_` any one character, with an optional escape character.
fn like(text: &str, pattern: &str, escape: Option<char>) -> bool {
    #[derive(Debug)]
    enum P {
        Any,
        One,
        Lit(char),
    }
    let mut parts = Vec::new();
    let mut chars = pattern.chars();
    while let Some(c) = chars.next() {
        if Some(c) == escape {
            if let Some(next) = chars.next() {
                parts.push(P::Lit(next));
            }
        } else if c == '%' {
            parts.push(P::Any);
        } else if c == '_' {
            parts.push(P::One);
        } else {
            parts.push(P::Lit(c));
        }
    }
    let text: Vec<char> = text.chars().collect();
    // dp[j]: the first i characters of text match the first j parts.
    let mut dp = vec![false; parts.len() + 1];
    dp[0] = true;
    for (j, p) in parts.iter().enumerate() {
        if matches!(p, P::Any) {
            dp[j + 1] = dp[j];
        }
    }
    for ch in &text {
        let mut next = vec![false; parts.len() + 1];
        for (j, p) in parts.iter().enumerate() {
            next[j + 1] = match p {
                P::Any => next[j] || dp[j + 1],
                P::One => dp[j],
                P::Lit(l) => dp[j] && l == ch,
            };
        }
        dp = next;
    }
    dp[parts.len()]
}

#[cfg(test)]
mod tests {
    use super::*;
    use fe2o3_amqp_types::messaging::{AmqpValue, ApplicationProperties, Body, Message, Properties};
    use fe2o3_amqp_types::primitives::OrderedMap;
    use serde_amqp::Value;

    fn msg(props: &[(&str, SimpleValue)], subject: Option<&str>) -> AmqpMessage {
        let mut map = OrderedMap::new();
        for (k, v) in props {
            map.insert(k.to_string(), v.clone());
        }
        Message {
            header: None,
            delivery_annotations: None,
            message_annotations: None,
            properties: Some(Properties {
                subject: subject.map(Into::into),
                ..Default::default()
            }),
            application_properties: Some(ApplicationProperties(map)),
            body: Body::Value(AmqpValue(Value::Null)),
            footer: None,
        }
    }

    fn check(sql: &str, m: &AmqpMessage) -> bool {
        Filter::sql(sql).unwrap().matches(m)
    }

    fn typed(t: &str) -> AmqpMessage {
        msg(&[("MessageType", SimpleValue::String(t.into()))], None)
    }

    #[test]
    fn realistic_rules_route_like_a_real_namespace() {
        let shipment = typed("Contoso.Messages.ShipmentDispatchedV2");
        let heartbeat = typed("Contoso.Messages.Heartbeat");
        let not_heartbeat = "MessageType NOT LIKE 'Contoso.Messages.%Heartbeat'";
        assert!(check(not_heartbeat, &shipment));
        assert!(!check(not_heartbeat, &heartbeat));
        assert!(check(
            "MessageType IN ('Contoso.Messages.ShipmentDispatchedV2', 'Contoso.Messages.ReturnCancelled')",
            &shipment
        ));
        assert!(!check("MessageType IN ('Contoso.Messages.ReturnCancelled')", &shipment));
        assert!(check("MessageType = 'Contoso.Messages.Heartbeat'", &heartbeat));
        assert!(check(
            "MessageType NOT IN ('Contoso.Messages.InventoryHealthCheck')",
            &shipment
        ));
        let replay = msg(
            &[
                ("Target", SimpleValue::String("MobileInventoryReplay".into())),
                ("MessageType", SimpleValue::String("X".into())),
            ],
            None,
        );
        assert!(check(
            "Target IN ('MobileInventoryReplay', 'AllInventoryReplay')",
            &replay
        ));
        assert!(!check(
            "Target IN ('PlanningInventoryReplay') AND MessageType IN ('X')",
            &replay
        ));
    }

    #[test]
    fn true_and_false_are_recognised() {
        assert_eq!(Filter::sql("1=1").unwrap(), Filter::True);
        assert_eq!(Filter::sql(" 1 = 0 ").unwrap(), Filter::False);
    }

    #[test]
    fn numbers_nulls_and_logic() {
        let m = msg(
            &[("n", SimpleValue::Int(7)), ("price", SimpleValue::Double(2.5.into()))],
            Some("order"),
        );
        assert!(check("n > 5 AND n <= 10", &m));
        assert!(check("n + 1 = 8", &m));
        assert!(check("price < 3", &m));
        assert!(check("missing IS NULL", &m));
        assert!(check("n IS NOT NULL", &m));
        assert!(!check("missing = 1", &m), "unknown is not true");
        assert!(!check("NOT (missing = 1)", &m), "NOT unknown is still unknown");
        assert!(check("missing = 1 OR n = 7", &m));
        assert!(check("EXISTS(n) AND NOT EXISTS(missing)", &m));
        assert!(check("sys.Label = 'order'", &m));
        assert!(check("sys.label LIKE 'ord%'", &m));
    }

    #[test]
    fn like_patterns() {
        assert!(like("abc", "a_c", None));
        assert!(like("a%c", "a!%c", Some('!')));
        assert!(!like("abc", "a!%c", Some('!')));
        assert!(like("", "%", None));
        assert!(!like("ab", "a", None));
    }

    #[test]
    fn strings_with_quotes_and_brackets() {
        let m = msg(&[("my prop", SimpleValue::String("it's".into()))], None);
        assert!(check("[my prop] = 'it''s'", &m));
    }

    #[test]
    fn parse_errors_are_reported() {
        assert!(Filter::sql("MessageType = ").is_err());
        assert!(Filter::sql("MessageType LIKE 5").is_err());
    }

    fn prop(m: &AmqpMessage, name: &str) -> Option<SimpleValue> {
        m.application_properties.as_ref()?.0.get(name).cloned()
    }

    #[test]
    fn actions_set_and_remove_properties_in_order() {
        let mut m = msg(
            &[("n", SimpleValue::Int(7)), ("Drop", SimpleValue::Bool(true))],
            Some("order"),
        );
        SqlAction::parse("SET n = n + 1; SET doubled = n * 2; SET sys.Label = 'routed'; REMOVE drop;")
            .unwrap()
            .apply(&mut m);
        assert_eq!(prop(&m, "n"), Some(SimpleValue::Long(8)));
        assert_eq!(prop(&m, "doubled"), Some(SimpleValue::Long(16)));
        assert_eq!(prop(&m, "Drop"), None);
        assert_eq!(m.properties.as_ref().unwrap().subject.as_deref(), Some("routed"));
        SqlAction::parse("SET sys.CorrelationId = 'c-9'; SET [my prop] = 'x'")
            .unwrap()
            .apply(&mut m);
        assert!(matches!(&m.properties.as_ref().unwrap().correlation_id, Some(MessageId::String(s)) if s == "c-9"));
        assert_eq!(prop(&m, "my prop"), Some(SimpleValue::String("x".into())));
    }

    #[test]
    fn parameters_fill_placeholders_in_filters_and_actions() {
        let m = msg(
            &[("n", SimpleValue::Int(7)), ("kind", SimpleValue::String("a".into()))],
            None,
        );
        let params = Parameters::from([
            ("@min".to_string(), Val::Int(5)),
            ("Kind".to_string(), Val::Str("a".into())),
        ]);
        let f = Filter::sql_with("n > @min AND kind = @kind", params.clone()).unwrap();
        assert!(f.matches(&m));
        assert!(matches!(&f, Filter::Sql(s) if s.parameters == params));
        assert!(
            Filter::sql_with("n > @max", params.clone()).is_err(),
            "a parameter without a value"
        );
        let mut m2 = m.clone();
        SqlAction::parse_with("SET floor = @min", params)
            .unwrap()
            .apply(&mut m2);
        assert_eq!(prop(&m2, "floor"), Some(SimpleValue::Long(5)));
        assert!(SqlFilter::parse("n > @").is_err());
    }

    #[test]
    fn bad_actions_are_reported() {
        assert!(SqlAction::parse("").is_err());
        assert!(SqlAction::parse("SET = 1").is_err());
        assert!(SqlAction::parse("SET a = 1 SET b = 2").is_err());
        assert!(SqlAction::parse("DELETE a").is_err());
    }

    #[test]
    fn correlation_filters_compare_every_field_set() {
        let mut m = msg(&[("kind", SimpleValue::String("a".into()))], Some("order"));
        m.properties.as_mut().unwrap().correlation_id = Some(MessageId::String("c-1".into()));
        let mut f = CorrelationFilter {
            correlation_id: Some("c-1".into()),
            ..Default::default()
        };
        assert!(Filter::Correlation(f.clone()).matches(&m));
        f.properties.insert("kind".into(), Val::Str("a".into()));
        f.label = Some("order".into());
        assert!(Filter::Correlation(f.clone()).matches(&m));
        f.properties.insert("kind".into(), Val::Str("b".into()));
        assert!(!Filter::Correlation(f).matches(&m));
    }
}
