//! Shared core of the notator apps: Tauri apps in which a human annotates a
//! document and an AI agent waits for the comments via MCP, changes the
//! document and replies.
//!
//! The core is independent of the document type. Tauri is only pulled in by the
//! `tauri` feature.

pub mod app;
#[cfg(test)]
mod bench;
pub mod bridge;
#[cfg(test)]
mod conformance;
pub mod events;
pub mod http;
pub mod paths;
pub mod protocol;
pub mod review;
pub mod server;
pub mod spec;
pub mod tasks;
#[cfg(any(test, feature = "testkit"))]
pub mod testkit;
pub mod text;
pub mod tools;

pub use app::{App, CallCtx, Comment, Doc, ReplyNotes};
/// The boxed future of the [`App`] and [`Doc`] methods.
pub use futures_util::future::BoxFuture;
pub use http::{guard_layer, mcp_router};
pub use protocol::RpcResult;
pub use server::{McpServer, answer_static};
pub use spec::{AppSpec, Texts, ToolPolicy};

/// The examples of the README are compiled with the doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct Readme;
