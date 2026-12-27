//! What an app built on the core provides at runtime: its documents (each
//! with a review channel) and its own tools.

use std::sync::Arc;

use futures_util::future::BoxFuture;
use serde_json::Value;
use tokio::sync::Notify;

use crate::review::Channel;

/// One comment of the user. The core only needs to tell comments apart;
/// everything else about them belongs to the app.
pub trait Comment: Clone + Send + Sync + 'static {
    /// Stable id like `c3`, used by the agent to resolve comments.
    fn id(&self) -> &str;
}

/// What [`Doc::after_reply`] adds to the result of `reply`.
///
/// The result reads `Shown to the user.{ok} Call wait_for_feedback … Do not
/// end your turn.{notes}`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ReplyNotes {
    /// Right after "Shown to the user.", e.g. " Document compiles fine."
    pub ok: String,
    /// At the end, e.g. compile errors and warnings.
    pub notes: String,
}

/// One open document.
pub trait Doc: Send + Sync + 'static {
    type Comment: Comment;

    /// The review channel between the user and the agent.
    fn channel(&self) -> &Channel<Self::Comment>;

    /// The path the agent passes in follow-up calls.
    fn display_path(&self) -> String;

    /// Adjust comments before they are handed to the agent (pdfnotator:
    /// follow source lines through later edits).
    fn prepare(&self, _items: &mut [Self::Comment]) {}

    /// Result content of `wait_for_feedback`; no comments means the wait timed
    /// out. Empty content for a timeout gets
    /// [`keep_waiting_note`](crate::text::keep_waiting_note). May block (runs
    /// in `spawn_blocking`); if it panics, the comments stay queued.
    fn feedback_content(&self, items: &[Self::Comment]) -> Vec<Value>;

    /// Result content of `get_comments`. May block (runs in `spawn_blocking`).
    fn details_content(&self, items: &[Self::Comment]) -> Vec<Value>;

    /// Called after `reply` showed the agent's message: wait for the document
    /// to settle (pdfnotator: the compile after the agent's edit) and say how
    /// it is.
    fn after_reply(&self) -> BoxFuture<'_, ReplyNotes> {
        Box::pin(async { ReplyNotes::default() })
    }

    /// The app exits (see [`crate::McpServer::shutdown`]). Closed by the user
    /// (`by_user`), waiting agents learn that the review is over; otherwise
    /// they wait again, which restarts the app. Override to also stop the
    /// document's background work, and call [`shutdown_channel`] from it.
    fn shutdown(&self, by_user: bool) {
        shutdown_channel(self, by_user);
    }

    /// The lines of `viewer_status` about this document, each ending in `\n`.
    fn status_text(&self) -> String;
}

/// What [`Doc::shutdown`] does by default: close the channel (`by_user`) or
/// quit it.
pub fn shutdown_channel<D: Doc + ?Sized>(doc: &D, by_user: bool) {
    if by_user {
        doc.channel().close();
    } else {
        doc.channel().quit();
    }
}

/// Context of a call of one of the app's own tools.
#[derive(Debug)]
pub struct CallCtx<'a> {
    /// Agent session id.
    pub client: Option<&'a str>,
    /// The agent's name, if it told us.
    pub agent_name: Option<String>,
    /// Notified when the agent cancels the call.
    pub cancel: &'a Notify,
}

/// An app built on the core.
pub trait App: Send + Sync + 'static {
    type Doc: Doc;

    /// The app's static description.
    fn spec(&self) -> &'static crate::AppSpec;

    /// The document an agent call refers to: the given path, or the only open
    /// document. The error tells the agent what to do.
    fn resolve(&self, path: Option<&str>) -> Result<Arc<Self::Doc>, String>;

    /// Open a document again that is not open (the app was restarted, the
    /// tab closed by a crash). `Ok(None)`: nothing to reopen (the path is
    /// invalid or not an existing file), the agent gets the error of
    /// [`Self::resolve`]. `Err`: the file exists but opening it failed, the
    /// agent gets this error.
    fn reopen<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Arc<Self::Doc>>, String>>;

    /// All open documents, in tab order.
    fn documents(&self) -> Vec<Arc<Self::Doc>>;

    /// Run one of the app's own tools (`open_X`, …). `Err` is a tool error
    /// (`isError: true`).
    fn call<'a>(
        &'a self,
        ctx: CallCtx<'a>,
        name: &'a str,
        args: Value,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>>;
}
