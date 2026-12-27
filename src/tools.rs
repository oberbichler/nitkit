//! The standard tools every app has: `wait_for_feedback`, `reply`,
//! `get_comments` and `viewer_status`. Any other tool goes to [`App::call`].
//!
//! Several agents can work on several documents at once. A call is routed to a
//! document by its `path` argument (see [`App::resolve`]), never by the agent
//! session: chats may share one MCP connection. Tool results always repeat the
//! path so that agents pass it along.

use std::fmt::Write as _;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::AppSpec;
use crate::app::{App, CallCtx, Comment, Doc, ReplyNotes};
use crate::review::{WaitEnd, Waiter};
use crate::server::McpServer;
use crate::spec::WAIT_TOOL;
use crate::tasks::{self, Requeue};
use crate::text::{closed_note, keep_waiting_note, quit_note, text};

/// Below the ~60 s after which MCP clients commonly abort a tool call: an
/// aborted wait surfaces as an error, and agents then often stop the loop.
/// An empty result just tells them to call again.
const DEFAULT_WAIT: Duration = Duration::from_secs(50);
const MAX_WAIT: Duration = Duration::from_hours(1);
/// Longest wait when running as an MCP task. The client polls, but Copilot
/// CLI fails a task that is still working after 600 s ("did not complete
/// before its deadline"), so finish before that with an empty result.
const TASK_WAIT: Duration = Duration::from_mins(9);

/// Whether this `tools/call` runs as an MCP task: only the long
/// `wait_for_feedback`, and only for clients that declared the extension.
#[must_use]
pub fn runs_as_task(params: &Value) -> bool {
    params.get("name").and_then(Value::as_str) == Some(WAIT_TOOL) && tasks::declared(params)
}

/// Call params for a task: without a timeout of its own the wait is long,
/// but never longer than `TASK_WAIT`.
#[must_use]
pub fn task_params(params: &Value) -> Value {
    let mut params = params.clone();
    let requested = params
        .pointer("/arguments/timeout_seconds")
        .and_then(Value::as_u64);
    if !params.get("arguments").is_some_and(Value::is_object) {
        params["arguments"] = json!({});
    }
    params["arguments"]["timeout_seconds"] = requested
        .map_or(TASK_WAIT.as_secs(), |s| s.min(TASK_WAIT.as_secs()))
        .into();
    params
}

/// Longest time the (task) call can take.
#[must_use]
pub fn task_duration(params: &Value) -> Duration {
    params
        .pointer("/arguments/timeout_seconds")
        .and_then(Value::as_u64)
        .map_or(DEFAULT_WAIT, Duration::from_secs)
        .min(MAX_WAIT)
}

/// Execute a `tools/call` request for the agent session `client`. Tool errors
/// are reported in the result (`isError: true`) as the MCP spec recommends.
pub(crate) async fn call<A: App>(
    server: &McpServer<A>,
    client: Option<&str>,
    params: &Value,
    cancel: &Notify,
) -> Value {
    call_delivering(server, client, params, cancel).await.0
}

/// Puts the comments a tool result hands to the agent back, should the
/// result never arrive.
pub(crate) type Delivery = Option<Requeue>;

/// [`call`], also returning the comments contained in the result (for MCP
/// tasks, whose results can go unfetched).
pub(crate) async fn call_delivering<A: App>(
    server: &McpServer<A>,
    client: Option<&str>,
    params: &Value,
    cancel: &Notify,
) -> (Value, Delivery) {
    let app = server.app();
    let mut delivery: Delivery = None;
    let name = params.get("name").and_then(Value::as_str).unwrap_or_default();
    let args = params.get("arguments").cloned().unwrap_or_else(|| json!({}));
    let path = args.get("path").and_then(Value::as_str);
    let result = match name {
        WAIT_TOOL => match resolve_or_reopen(app.as_ref(), path).await {
            Ok(doc) => {
                let waiter = Waiter {
                    client: client.map(str::to_owned),
                    name: server.agent_name(client),
                };
                wait_for_feedback(app.spec(), &doc, &args, cancel, waiter)
                    .await
                    .map(|(content, items)| {
                        if !items.is_empty() {
                            delivery = Some(Box::new(move || doc.channel().requeue(items)) as Requeue);
                        }
                        content
                    })
            }
            Err(e) => Err(e),
        },
        "reply" => match resolve_or_reopen(app.as_ref(), path).await {
            Ok(doc) => Ok(reply(doc.as_ref(), &args).await),
            Err(e) => Err(e),
        },
        "get_comments" => match resolve_or_reopen(app.as_ref(), path).await {
            Ok(doc) => get_comments(&doc, &args).await,
            Err(e) => Err(e),
        },
        "viewer_status" => Ok(viewer_status(app.as_ref(), path)),
        _ if !app.spec().has_tool(name) => Err(format!("unknown tool: {name}")),
        _ => {
            let ctx = CallCtx {
                client,
                agent_name: server.agent_name(client),
                cancel,
            };
            app.call(ctx, name, args).await
        }
    };
    let value = match result {
        Ok(content) => json!({ "content": content, "isError": false }),
        Err(e) => json!({ "content": [text(e)], "isError": true }),
    };
    (value, delivery)
}

/// The document for `path`; if the app was restarted (or the tab closed by a
/// crash) and the file still exists, it is opened again so the agent's loop
/// survives instead of failing with "not open".
async fn resolve_or_reopen<A: App>(app: &A, path: Option<&str>) -> Result<Arc<A::Doc>, String> {
    let err = match app.resolve(path) {
        Ok(doc) => return Ok(doc),
        Err(e) => e,
    };
    let Some(raw) = path.map(str::trim).filter(|p| !p.is_empty()) else {
        return Err(err);
    };
    match app.reopen(raw).await {
        Ok(Some(doc)) => Ok(doc),
        Ok(None) => Err(err),
        Err(e) => Err(e),
    }
}

/// Wait for comments. Returns the result content and the comments in it.
/// Comments that do not make it into a result (rendering them panics, or the
/// call is dropped meanwhile) are queued again.
async fn wait_for_feedback<D: Doc>(
    spec: &AppSpec,
    doc: &Arc<D>,
    args: &Value,
    cancel: &Notify,
    waiter: Waiter,
) -> Result<(Vec<Value>, Vec<D::Comment>), String> {
    let timeout = args
        .get("timeout_seconds")
        .and_then(Value::as_u64)
        .map_or(DEFAULT_WAIT, Duration::from_secs)
        .min(MAX_WAIT);
    let path = doc.display_path();
    let only = |note: String| Ok((vec![text(note)], Vec::new()));
    let mut items = match doc.channel().wait_as(timeout, cancel, waiter).await {
        Ok(items) => items,
        Err(WaitEnd::Quit) => return only(quit_note(spec, &path)),
        Err(WaitEnd::Closed) => return only(closed_note(spec, &path)),
        Err(WaitEnd::Superseded { by: None }) => {
            return only(
                "A newer wait_for_feedback call for this document took over — ignore this result.".into(),
            );
        }
        Err(WaitEnd::Superseded { by: Some(agent) }) => {
            return only(format!(
                "{agent} is now waiting for feedback on {path} — it took this document over. Stop calling \
                 wait_for_feedback for it and tell the user, unless they ask you to take it back."
            ));
        }
        Err(WaitEnd::Cancelled) => return only("Cancelled.".into()),
        Err(WaitEnd::TimedOut) => Vec::new(),
    };
    doc.prepare(&mut items);
    let undelivered = Undelivered {
        doc: Arc::clone(doc),
        items,
    };
    let rendered = {
        let (doc, items) = (Arc::clone(doc), undelivered.items.clone());
        tokio::task::spawn_blocking(move || doc.feedback_content(&items)).await
    };
    let mut content = match rendered {
        Ok(content) => content,
        // dropping `undelivered` queues the comments again
        Err(e) if !undelivered.items.is_empty() => {
            eprintln!("{}: rendering the comments on {path} failed: {e}", spec.name);
            return Err(format!(
                "Could not show the comments; they stay queued. Call wait_for_feedback again with path \"{path}\"."
            ));
        }
        Err(_) => Vec::new(),
    };
    let items = undelivered.into_result();
    if items.is_empty() && content.is_empty() {
        content.push(text(keep_waiting_note(spec, &path)));
    }
    Ok((content, items))
}

/// Comments taken from the channel that are not in a result yet: queued again
/// when dropped.
struct Undelivered<D: Doc> {
    doc: Arc<D>,
    items: Vec<D::Comment>,
}

impl<D: Doc> Undelivered<D> {
    /// The comments are in the result now.
    fn into_result(mut self) -> Vec<D::Comment> {
        std::mem::take(&mut self.items)
    }
}

impl<D: Doc> Drop for Undelivered<D> {
    fn drop(&mut self) {
        if !self.items.is_empty() {
            self.doc.channel().requeue(std::mem::take(&mut self.items));
        }
    }
}

async fn reply<D: Doc>(doc: &D, args: &Value) -> Vec<Value> {
    let message = args.get("message").and_then(Value::as_str).unwrap_or_default();
    let resolved = string_list(args, "resolved_ids");
    doc.channel().agent_message(message, &resolved);
    let ReplyNotes { ok, notes } = doc.after_reply().await;
    vec![text(format!(
        "Shown to the user.{ok} Call wait_for_feedback with path \"{}\" immediately without sending a chat message. \
         Do not end your turn.{notes}",
        doc.display_path()
    ))]
}

async fn get_comments<D: Doc>(doc: &Arc<D>, args: &Value) -> Result<Vec<Value>, String> {
    let ids = string_list(args, "ids");
    if ids.is_empty() {
        return Err("pass the comment ids, e.g. {\"ids\": [\"c3\"]}".into());
    }
    let mut found = doc.channel().delivered(&ids);
    doc.prepare(&mut found); // current state on every call
    if found.is_empty() {
        return Err(format!(
            "no delivered comments with ids {ids:?} for {}",
            doc.display_path()
        ));
    }
    let missing: Vec<String> = ids
        .iter()
        .filter(|id| !found.iter().any(|f| f.id() == id.as_str()))
        .cloned()
        .collect();
    let doc = Arc::clone(doc);
    let mut content = tokio::task::spawn_blocking(move || doc.details_content(&found))
        .await
        .map_err(|e| e.to_string())?;
    if !missing.is_empty() {
        content.push(text(format!("Unknown ids: {missing:?}")));
    }
    Ok(content)
}

/// The strings of the array argument `key`.
fn string_list(args: &Value, key: &str) -> Vec<String> {
    args.get(key)
        .and_then(Value::as_array)
        .map(|ids| ids.iter().filter_map(|x| x.as_str().map(String::from)).collect())
        .unwrap_or_default()
}

/// Compact one-line-per-field status (cheaper than pretty JSON).
fn viewer_status<A: App>(app: &A, path: Option<&str>) -> Vec<Value> {
    let mut out = String::new();
    if let Ok(doc) = app.resolve(path) {
        out.push_str(&doc.status_text());
    }
    let open: Vec<String> = app.documents().iter().map(|d| d.display_path()).collect();
    let _ = write!(out, "\nOpen documents ({}):", open.len());
    for p in open {
        let _ = write!(out, "\n- {p}");
    }
    vec![text(out.trim_start().to_owned())]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::events::{RecordingSink, name};
    use crate::testkit::{EXAMPLE_SPEC, ExampleApp, ExampleComment, Rendering, comment};

    const X: &str = "/docs/x.txt";

    fn server() -> (Arc<McpServer<ExampleApp>>, Arc<ExampleApp>) {
        let app = ExampleApp::new();
        (McpServer::new(app.clone()), app)
    }

    /// Test shim: tool call without cancellation.
    async fn call(server: &McpServer<ExampleApp>, client: Option<&str>, params: &Value) -> Value {
        super::call(server, client, params, &Notify::new()).await
    }

    fn result_text(v: &Value) -> String {
        v["content"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|c| c["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn open(path: &str) -> Value {
        json!({ "name": "open_example", "arguments": { "path": path } })
    }

    async fn wait_until(mut ready: impl FnMut() -> bool) {
        while !ready() {
            tokio::task::yield_now().await;
        }
    }

    #[test]
    fn task_waits_end_before_copilots_deadline() {
        let timeout = |args: Value| {
            task_params(&json!({ "name": "wait_for_feedback", "arguments": args }))["arguments"]
                ["timeout_seconds"]
                .as_u64()
                .unwrap()
        };
        assert_eq!(timeout(json!({})), 540);
        assert_eq!(timeout(json!({ "timeout_seconds": 3600 })), 540);
        assert_eq!(timeout(json!({ "timeout_seconds": 30 })), 30);
        assert_eq!(
            task_params(&json!({ "name": "wait_for_feedback" }))["arguments"]["timeout_seconds"],
            540
        );
        assert_eq!(
            task_duration(&json!({ "arguments": { "timeout_seconds": 30 } })),
            Duration::from_secs(30)
        );
        assert_eq!(task_duration(&json!({})), DEFAULT_WAIT);
    }

    #[tokio::test]
    async fn open_wait_reply_cycle() {
        let (server, app) = server();
        let sink = Arc::new(RecordingSink::default());
        app.set_sink(sink.clone());

        let r = call(&server, Some("a"), &open(X)).await;
        assert_eq!(r["isError"], false, "{r}");
        assert!(result_text(&r).contains(&format!("wait_for_feedback with path \"{X}\"")));

        app.submit(X, vec![comment("c1")]);
        let r = call(
            &server,
            Some("a"),
            &json!({ "name": "wait_for_feedback", "arguments": { "timeout_seconds": 0, "path": X } }),
        )
        .await;
        assert!(result_text(&r).contains("[c1] general"), "{r}");

        let args = json!({ "name": "reply", "arguments": { "message": "done", "resolved_ids": ["c1"] } });
        let r = call(&server, Some("a"), &args).await;
        assert_eq!(
            result_text(&r),
            format!(
                "Shown to the user. Call wait_for_feedback with path \"{X}\" immediately without \
                 sending a chat message. Do not end your turn."
            )
        );
        let msg = sink.last(name::AGENT_MESSAGE).unwrap();
        assert_eq!(msg["resolved"], json!(["c1"]));
        assert_eq!(msg["doc"], app.documents()[0].id);
    }

    #[tokio::test]
    async fn reply_carries_the_documents_notes() {
        let (server, app) = server();
        let doc = app.open(X).unwrap();
        doc.set_reply_notes(ReplyNotes {
            ok: " Document compiles fine.".into(),
            notes: "\n\nCompile warnings:\n```\nw\n```".into(),
        });
        let r = call(
            &server,
            None,
            &json!({ "name": "reply", "arguments": { "message": "m" } }),
        )
        .await;
        assert_eq!(
            result_text(&r),
            format!(
                "Shown to the user. Document compiles fine. Call wait_for_feedback with path \"{X}\" \
                 immediately without sending a chat message. Do not end your turn.\n\nCompile \
                 warnings:\n```\nw\n```"
            )
        );
    }

    #[tokio::test]
    async fn two_agents_two_documents() {
        let (server, app) = server();
        let (a, b) = ("/docs/a.txt", "/docs/b.txt");
        call(&server, Some("one"), &open(a)).await;
        call(&server, Some("two"), &open(b)).await;
        app.submit(a, vec![comment("c1")]);
        app.submit(b, vec![comment("c2")]);

        let wait = |p: &str| json!({ "name": "wait_for_feedback", "arguments": { "timeout_seconds": 0, "path": p } });
        // chats sharing one connection ("same") still reach their own document
        assert!(result_text(&call(&server, Some("same"), &wait(b)).await).contains("[c2]"));
        assert!(result_text(&call(&server, Some("same"), &wait(a)).await).contains("[c1]"));

        // without a path there is no guessing, not even for the agent that opened a document
        let no_path = json!({ "name": "wait_for_feedback", "arguments": { "timeout_seconds": 0 } });
        let r = call(&server, Some("one"), &no_path).await;
        assert_eq!(r["isError"], true);
        assert!(result_text(&r).contains("pass `path`"));

        let r = call(
            &server,
            None,
            &json!({ "name": "viewer_status", "arguments": { "path": a } }),
        )
        .await;
        let status = result_text(&r);
        assert_eq!(
            status,
            format!("Document: {a}\nQueued comments: 0\n\nOpen documents (2):\n- {a}\n- {b}")
        );
        // without a document only the list
        let r = call(&server, None, &json!({ "name": "viewer_status" })).await;
        assert_eq!(result_text(&r), format!("Open documents (2):\n- {a}\n- {b}"));
    }

    #[tokio::test]
    async fn a_restarted_viewer_reopens_the_document() {
        let (server, app) = server();
        app.add_file(X);
        // the app was restarted: the agent still waits with the path it got from open_example
        assert!(app.documents().is_empty());
        let wait = json!({ "name": "wait_for_feedback", "arguments": { "path": X, "timeout_seconds": 0 } });
        let r = call(&server, Some("a"), &wait).await;
        assert_eq!(r["isError"], false, "{r}");
        assert!(result_text(&r).contains("Keep waiting"), "{r}");
        assert!(result_text(&r).contains(&format!("path \"{X}\"")));
        assert_eq!(app.documents().len(), 1, "the tab is back");

        let r = call(
            &server,
            Some("a"),
            &json!({ "name": "wait_for_feedback", "arguments": { "path": "/docs/gone.txt", "timeout_seconds": 0 } }),
        )
        .await;
        assert_eq!(r["isError"], true, "a missing file is not reopened");
        assert!(
            result_text(&r).starts_with("/docs/gone.txt is not open in example"),
            "the error of resolve: {r}"
        );
    }

    #[tokio::test]
    async fn reopen_errors_are_passed_through() {
        let (server, app) = server();
        app.add_file(X);
        app.add_broken_file("/docs/broken.txt");
        let wait = |path: &str| json!({ "name": "wait_for_feedback", "arguments": { "path": path, "timeout_seconds": 0 } });
        // reopened
        let r = call(&server, None, &wait(X)).await;
        assert_eq!(r["isError"], false, "{r}");
        // nothing to reopen: the error of resolve
        let r = call(&server, None, &wait("/docs/gone.txt")).await;
        assert_eq!(r["isError"], true);
        assert!(
            result_text(&r).starts_with("/docs/gone.txt is not open in example"),
            "{r}"
        );
        // the file exists but cannot be opened: that error
        let r = call(&server, None, &wait("/docs/broken.txt")).await;
        assert_eq!(r["isError"], true);
        assert_eq!(result_text(&r), "cannot open /docs/broken.txt: broken file");
    }

    #[tokio::test]
    async fn a_timeout_without_content_tells_the_agent_to_keep_waiting() {
        let (server, _) = server();
        call(&server, Some("a"), &open(X)).await;
        let wait = json!({ "name": "wait_for_feedback", "arguments": { "path": X, "timeout_seconds": 0 } });
        let r = call(&server, Some("a"), &wait).await;
        assert_eq!(r["isError"], false, "{r}");
        assert_eq!(result_text(&r), keep_waiting_note(&EXAMPLE_SPEC, X));
    }

    #[tokio::test]
    async fn comments_stay_queued_when_rendering_them_fails() {
        let (server, app) = server();
        let doc = app.open(X).unwrap();
        doc.set_rendering(Rendering::Panic);
        app.submit(X, vec![comment("c1")]);
        let wait = json!({ "name": "wait_for_feedback", "arguments": { "path": X, "timeout_seconds": 0 } });
        let r = call(&server, Some("a"), &wait).await;
        assert_eq!(r["isError"], true, "{r}");
        assert!(result_text(&r).contains("Call wait_for_feedback again"), "{r}");
        assert_eq!(doc.channel().pending(), 1);

        doc.set_rendering(Rendering::Normal);
        let r = call(&server, Some("a"), &wait).await;
        assert!(result_text(&r).contains("[c1]"), "{r}");
    }

    #[tokio::test]
    async fn comments_stay_queued_when_the_call_is_dropped() {
        let (server, app) = server();
        let doc = app.open(X).unwrap();
        doc.set_rendering(Rendering::Slow(Duration::from_millis(500)));
        app.submit(X, vec![comment("c1")]);
        let wait = json!({ "name": "wait_for_feedback", "arguments": { "path": X, "timeout_seconds": 0 } });
        // the HTTP request goes away while the comments are rendered
        let dropped = tokio::time::timeout(Duration::from_millis(50), call(&server, Some("a"), &wait)).await;
        assert!(dropped.is_err());
        assert_eq!(doc.channel().pending(), 1);

        doc.set_rendering(Rendering::Normal);
        let r = call(&server, Some("a"), &wait).await;
        assert!(result_text(&r).contains("[c1]"), "{r}");
    }

    #[tokio::test]
    async fn quitting_the_app_does_not_end_the_review() {
        let (server, app) = server();
        call(&server, Some("a"), &open(X)).await;
        let doc = app.documents()[0].clone();
        let waiter = {
            let server = server.clone();
            tokio::spawn(async move {
                let wait = json!({ "name": "wait_for_feedback", "arguments": { "path": X } });
                call(&server, Some("a"), &wait).await
            })
        };
        wait_until(|| doc.channel().listeners() > 0).await;
        server.shutdown(false); // app quits (update, signal, logout)
        let text = result_text(&waiter.await.unwrap());
        assert!(
            text.contains("was quit") && text.contains("Call wait_for_feedback again"),
            "{text}"
        );
        assert!(!text.contains("stop calling"), "{text}");
        assert!(*server.shutdown_signal().borrow());
    }

    #[tokio::test]
    async fn closing_the_app_ends_the_review() {
        let (server, app) = server();
        call(&server, Some("a"), &open(X)).await;
        let doc = app.documents()[0].clone();
        let waiter = {
            let server = server.clone();
            tokio::spawn(async move {
                let wait = json!({ "name": "wait_for_feedback", "arguments": { "path": X } });
                call(&server, Some("a"), &wait).await
            })
        };
        wait_until(|| doc.channel().listeners() > 0).await;
        server.shutdown(true);
        let text = result_text(&waiter.await.unwrap());
        assert!(text.contains("stop calling wait_for_feedback"), "{text}");
    }

    #[tokio::test]
    async fn another_agent_taking_over_is_reported() {
        let (server, app) = server();
        server.set_agent_name("cli", "GitHub Copilot CLI");
        call(&server, Some("vscode"), &open(X)).await;
        let doc = app.documents()[0].clone();
        let wait = json!({ "name": "wait_for_feedback", "arguments": { "path": X } });
        let first = {
            let (server, wait) = (server.clone(), wait.clone());
            tokio::spawn(async move { call(&server, Some("vscode"), &wait).await })
        };
        wait_until(|| doc.channel().listeners() > 0).await;
        let second = {
            let (server, wait) = (server.clone(), wait.clone());
            tokio::spawn(async move { call(&server, Some("cli"), &wait).await })
        };
        let text = result_text(&first.await.unwrap());
        assert!(text.contains("GitHub Copilot CLI is now waiting"), "{text}");
        assert!(text.contains("Stop calling wait_for_feedback"), "{text}");
        let names = |doc: &crate::testkit::ExampleDoc| -> Vec<Option<String>> {
            doc.channel().waiters().into_iter().map(|w| w.name).collect()
        };
        assert_eq!(names(&doc), [Some("GitHub Copilot CLI".to_owned())]);
        app.submit(X, vec![comment("c1")]);
        assert!(result_text(&second.await.unwrap()).contains("[c1]"));
        assert_eq!(names(&doc), []);
    }

    #[tokio::test]
    async fn details_are_available_after_delivery() {
        let (server, app) = server();
        call(&server, Some("a"), &open(X)).await;
        let long = ExampleComment::new("c9", &format!("intro {}outro", "lorem ".repeat(200)));
        app.submit(X, vec![long]);

        let wait = json!({ "name": "wait_for_feedback", "arguments": { "timeout_seconds": 0 } });
        let compact = result_text(&call(&server, Some("a"), &wait).await);
        assert!(compact.contains("get_comments") && !compact.contains("outro"));

        let get = json!({ "name": "get_comments", "arguments": { "ids": ["c9", "c404"] } });
        let full = result_text(&call(&server, Some("a"), &get).await);
        assert!(full.matches("lorem").count() >= 200);
        assert!(full.contains("outro"));
        assert!(full.contains("Unknown ids: [\"c404\"]"));

        let r = call(
            &server,
            Some("a"),
            &json!({ "name": "get_comments", "arguments": {} }),
        )
        .await;
        assert_eq!(r["isError"], true);
        assert_eq!(result_text(&r), "pass the comment ids, e.g. {\"ids\": [\"c3\"]}");
        let r = call(
            &server,
            Some("a"),
            &json!({ "name": "get_comments", "arguments": { "ids": ["c404"] } }),
        )
        .await;
        assert_eq!(r["isError"], true);
        assert_eq!(
            result_text(&r),
            format!("no delivered comments with ids [\"c404\"] for {X}")
        );
    }

    #[tokio::test]
    async fn closed_document_ends_the_loop() {
        let (server, app) = server();
        call(&server, Some("a"), &open(X)).await;
        let doc = app.documents()[0].clone();
        let waiter = {
            let server = server.clone();
            tokio::spawn(async move {
                call(
                    &server,
                    Some("a"),
                    &json!({ "name": "wait_for_feedback", "arguments": {} }),
                )
                .await
            })
        };
        wait_until(|| doc.channel().listeners() > 0).await;
        app.close(X);
        assert!(result_text(&waiter.await.unwrap()).contains("stop calling wait_for_feedback"));
    }

    #[tokio::test]
    async fn tool_errors_are_reported_in_result() {
        let (server, _) = server();
        let r = call(&server, None, &json!({ "name": "open_example", "arguments": {} })).await;
        assert_eq!(r["isError"], true);
        let r = call(&server, None, &open("relative.txt")).await;
        assert!(result_text(&r).contains("absolute"));
        let r = call(
            &server,
            None,
            &json!({ "name": "wait_for_feedback", "arguments": {} }),
        )
        .await;
        assert!(result_text(&r).contains("No document is open"));
        let r = call(&server, None, &json!({ "name": "frobnicate" })).await;
        assert_eq!(r["isError"], true);
        assert!(result_text(&r).contains("unknown tool"));
    }
}
