//! Busrider's local Azure Service Bus emulator.
//!
//! `broker` holds queues, topics, subscriptions and messages; `filter` evaluates subscription
//! rules; `amqp` speaks AMQP 1.0 the way Service Bus does and `admin` answers the ATOM
//! management API, both on one port (`server`), so the official SDKs connect to it with
//! `UseDevelopmentEmulator=true`.

pub mod admin;
pub mod amqp;
pub mod auth;
pub mod base64;
pub mod broker;
pub mod filter;
pub mod server;
pub mod tls;
pub mod websocket;
