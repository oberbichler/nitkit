//! Events sent from the backend to the viewer UI.
//!
//! The core logic only depends on the [`EventSink`] trait, so it can be tested
//! without a running Tauri application.

use serde_json::Value;

/// Names of the events the core emits; the apps define their own besides.
pub mod name {
    /// The agent fetched comments – payload `{ doc, ids }`.
    pub const FEEDBACK_DELIVERED: &str = "feedback-delivered";
    /// The agent replied – payload `{ doc, message, resolved }`.
    pub const AGENT_MESSAGE: &str = "agent-message";
}

/// Receiver for backend → UI notifications.
pub trait EventSink: Send + Sync + 'static {
    /// Emit an event to the UI.
    fn emit(&self, event: &str, payload: Value);

    /// Bring the viewer window to the front and update its title.
    fn reveal(&self, _title: &str) {}
}

#[cfg(feature = "tauri")]
impl EventSink for tauri::AppHandle {
    fn emit(&self, event: &str, payload: Value) {
        if let Err(err) = tauri::Emitter::emit(self, event, payload) {
            let app = self.package_info().crate_name;
            eprintln!("{app}: failed to emit {event}: {err}");
        }
    }

    fn reveal(&self, title: &str) {
        use tauri::Manager;
        if let Some(window) = self.get_webview_window("main") {
            let _ = window.set_title(title);
            let _ = window.unminimize();
            let _ = window.show();
            let _ = window.set_focus();
        }
    }
}

/// Shared, replaceable sink: documents keep a handle while the app connects
/// the real UI sink once it is ready. Every event is also broadcast to remote
/// viewers (e.g. tablets, see [`Self::subscribe`]).
pub struct Emitter {
    sink: std::sync::RwLock<std::sync::Arc<dyn EventSink>>,
    remote: tokio::sync::broadcast::Sender<(String, Value)>,
}

/// Events buffered per remote viewer before a slow one starts missing some.
const REMOTE_BACKLOG: usize = 256;

impl Default for Emitter {
    fn default() -> Self {
        Self {
            sink: std::sync::RwLock::new(std::sync::Arc::new(NoopSink)),
            remote: tokio::sync::broadcast::channel(REMOTE_BACKLOG).0,
        }
    }
}

impl std::fmt::Debug for Emitter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Emitter")
    }
}

impl Emitter {
    /// Connect the UI; replaces the current sink.
    pub fn set(&self, sink: std::sync::Arc<dyn EventSink>) {
        *self.sink.write().unwrap() = sink;
    }

    fn sink(&self) -> std::sync::Arc<dyn EventSink> {
        self.sink.read().unwrap().clone()
    }

    pub fn emit(&self, event: &str, payload: Value) {
        if self.remote.receiver_count() > 0 {
            let _ = self.remote.send((event.to_owned(), payload.clone()));
        }
        self.sink().emit(event, payload);
    }

    /// Receive every event from now on (for a remote viewer).
    pub fn subscribe(&self) -> tokio::sync::broadcast::Receiver<(String, Value)> {
        self.remote.subscribe()
    }

    pub fn reveal(&self, title: &str) {
        self.sink().reveal(title);
    }
}

/// Sink that drops all events (used before the app is ready and in tests).
#[derive(Debug, Default)]
pub struct NoopSink;

impl EventSink for NoopSink {
    fn emit(&self, _event: &str, _payload: Value) {}
}

/// Sink that records events, for assertions in tests.
#[derive(Debug, Default)]
pub struct RecordingSink(pub std::sync::Mutex<Vec<(String, Value)>>);

impl RecordingSink {
    /// Names of all recorded events, in order.
    #[must_use]
    pub fn names(&self) -> Vec<String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .map(|(n, _)| n.clone())
            .collect()
    }

    /// Payload of the most recent event with this name.
    #[must_use]
    pub fn last(&self, event: &str) -> Option<Value> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find(|(n, _)| n == event)
            .map(|(_, v)| v.clone())
    }
}

impl EventSink for RecordingSink {
    fn emit(&self, event: &str, payload: Value) {
        self.0.lock().unwrap().push((event.to_owned(), payload));
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::*;

    #[test]
    fn emits_to_the_sink_and_to_subscribers() {
        let emitter = Emitter::default();
        // dropped: no sink yet
        emitter.emit("early", json!(1));
        let sink = Arc::new(RecordingSink::default());
        emitter.set(sink.clone());
        let mut remote = emitter.subscribe();
        emitter.emit("a", json!(2));
        emitter.emit("a", json!(3));
        assert_eq!(sink.names(), ["a", "a"]);
        assert_eq!(sink.last("a"), Some(json!(3)));
        assert_eq!(sink.last("early"), None);
        assert_eq!(remote.try_recv().unwrap(), ("a".to_owned(), json!(2)));
    }
}
