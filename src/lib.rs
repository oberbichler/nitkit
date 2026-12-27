//! Shared core of the notator apps: Tauri apps in which a human annotates a
//! document and an AI agent waits for the comments via MCP, changes the
//! document and replies.
//!
//! The core is independent of the document type. Tauri is only pulled in by the
//! `tauri` feature.

pub mod app;
pub mod events;
pub mod paths;
pub mod protocol;
pub mod review;
pub mod spec;
pub mod tasks;
pub mod text;

pub use app::Comment;
pub use protocol::RpcResult;
pub use spec::{AppSpec, Texts, ToolPolicy};
