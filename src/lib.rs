//! Shared core of the notator apps: Tauri apps in which a human annotates a
//! document and an AI agent waits for the comments via MCP, changes the
//! document and replies.
//!
//! The core is independent of the document type. Tauri is only pulled in by the
//! `tauri` feature.
