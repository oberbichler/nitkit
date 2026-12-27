//! The MCP server of an app: answers requests, runs tool calls (blocking or as
//! MCP tasks), lets agents cancel them and remembers the agents' names.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::sync::{Notify, watch};

use crate::app::{App, Doc};
use crate::protocol::{
    META_SERVER, PROTOCOL_VERSIONS, Request, RpcResult, capabilities, code, invalid,
    negotiate_version, reply, version_error,
};
use crate::tasks::{self, Tasks};
use crate::{AppSpec, tools};

/// How long a cancel for a call that has not started yet is kept.
const EARLY_CANCEL: Duration = Duration::from_secs(10);
/// Maximum number of remembered agent session names (prevents unbounded growth).
const MAX_AGENTS: usize = 256;

/// The MCP server of the app `A`.
pub struct McpServer<A: App> {
    app: Arc<A>,
    /// MCP tasks (long waits the client polls).
    tasks: Tasks,
    /// Agent session id → the agent's name (from MCP `clientInfo`), shown in the UI.
    agents: Mutex<(HashMap<String, String>, VecDeque<String>)>,
    /// Running tool calls by `(client, request id)`, so `notifications/cancelled` can stop them.
    inflight: Mutex<HashMap<String, Arc<Notify>>>,
    /// Cancels that arrived before their call (the bridge sends them on another connection).
    early_cancels: Mutex<HashMap<String, Instant>>,
    /// Signalled on [`Self::shutdown`] so the HTTP server drains gracefully.
    shutdown: watch::Sender<bool>,
}

impl<A: App> std::fmt::Debug for McpServer<A> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("McpServer")
            .field("app", &self.app.spec().name)
            .field("tasks", &self.tasks)
            .finish_non_exhaustive()
    }
}

/// A running tool call; unregisters itself when dropped (also if the HTTP
/// request is aborted and its future discarded).
#[derive(Debug)]
pub struct CallGuard<'a, A: App> {
    server: &'a McpServer<A>,
    key: String,
    /// Notified when the agent cancels the call.
    pub cancel: Arc<Notify>,
}

impl<A: App> Drop for CallGuard<'_, A> {
    fn drop(&mut self) {
        self.server.inflight.lock().unwrap().remove(&self.key);
    }
}

fn call_key(client: Option<&str>, request_id: &Value) -> String {
    format!("{}\u{0}{request_id}", client.unwrap_or_default())
}

impl<A: App> McpServer<A> {
    #[must_use]
    pub fn new(app: Arc<A>) -> Arc<Self> {
        Arc::new(Self {
            app,
            tasks: Tasks::default(),
            agents: Mutex::default(),
            inflight: Mutex::default(),
            early_cancels: Mutex::default(),
            shutdown: watch::channel(false).0,
        })
    }

    /// The app this server serves.
    #[must_use]
    pub fn app(&self) -> &Arc<A> {
        &self.app
    }

    /// Handle one JSON-RPC message from the agent session `client`.
    /// Returns `None` when no response is due.
    pub async fn handle(self: &Arc<Self>, client: Option<&str>, msg: &Value) -> Option<Value> {
        if msg.get("id").is_none()
            && msg.get("method").and_then(Value::as_str) == Some("notifications/cancelled")
        {
            if let Some(request_id) = msg.pointer("/params/requestId") {
                self.cancel_call(client, request_id);
            }
            return None;
        }
        let req = Request::parse(msg)?;
        let spec = self.app.spec();
        if let Some(resp) = answer_static(spec, &req) {
            return Some(resp);
        }
        let result = match req.method.as_str() {
            "tools/call" if tools::runs_as_task(&req.params) => {
                Ok(self.start_task(client, &req.params))
            }
            "tools/call" => {
                let call = self.begin_call(client, &req.id);
                Ok(tools::call(self, client, &req.params, &call.cancel).await)
            }
            "tasks/get" | "tasks/update" | "tasks/cancel" => return Some(self.task_request(&req)),
            _ => Err((
                code::METHOD_NOT_FOUND,
                format!("method not found: {}", req.method),
            )),
        };
        Some(reply(spec, &req, result))
    }

    /// Run a long tool call as a task and return its `CreateTaskResult`.
    fn start_task(self: &Arc<Self>, client: Option<&str>, params: &Value) -> Value {
        let params = tools::task_params(params);
        let (id, cancel, created) = self.tasks.create(tools::task_duration(&params));
        let (server, client) = (Arc::clone(self), client.map(str::to_owned));
        tokio::spawn(async move {
            let work = tools::call_delivering(&server, client.as_deref(), &params, &cancel);
            tokio::pin!(work);
            // a client that stopped polling (crashed, restarted) must not keep the
            // wait, which would take the user's next comments
            let (mut result, requeue) = loop {
                tokio::select! {
                    r = &mut work => break r,
                    () = tokio::time::sleep(tasks::ABANDONED / 6) => {
                        if server.tasks.idle(&id).is_some_and(|idle| idle > tasks::ABANDONED) {
                            server.tasks.cancel(&id);
                        }
                    }
                }
            };
            result["resultType"] = "complete".into();
            if let Some(settled) = server.tasks.complete(&id, result, requeue) {
                tokio::select! {
                    () = settled.notified() => {}
                    () = tokio::time::sleep(tasks::UNFETCHED) => {
                        server.tasks.release_unfetched(&id);
                    }
                }
            }
        });
        created
    }

    /// `tasks/get`, `tasks/update` and `tasks/cancel`.
    fn task_request(&self, req: &Request) -> Value {
        let spec = self.app.spec();
        if !tasks::declared(&req.params) {
            return tasks::missing_capability(req.id.clone());
        }
        let id = tasks::task_id(&req.params).unwrap_or_default();
        let known = match req.method.as_str() {
            "tasks/get" => match self.tasks.get(id) {
                Some(task) => return reply(spec, req, Ok(task)),
                None => false,
            },
            // a task that finished first is acknowledged too: cancelling is eventually consistent
            "tasks/cancel" => self.tasks.cancel(id) != tasks::Cancel::Unknown,
            // wait_for_feedback never asks for input; nothing to update
            _ => self.tasks.contains(id),
        };
        let result = if known {
            Ok(json!({}))
        } else {
            Err((
                code::INVALID_PARAMS,
                format!("task {id:?} not found (unknown or expired)"),
            ))
        };
        reply(spec, req, result)
    }

    /// Remember the name of the agent behind session `client`.
    pub fn set_agent_name(&self, client: &str, name: &str) {
        let name = name.trim();
        if name.is_empty() {
            return;
        }
        let (map, order) = &mut *self.agents.lock().unwrap();
        let trimmed: String = name.chars().take(60).collect();
        if map.get(client).map(String::as_str) == Some(trimmed.as_str()) {
            return;
        }
        if !map.contains_key(client) {
            while map.len() >= MAX_AGENTS {
                if let Some(oldest) = order.pop_front() {
                    map.remove(&oldest);
                } else {
                    break;
                }
            }
            order.push_back(client.to_owned());
        }
        map.insert(client.to_owned(), trimmed);
    }

    /// Name of the agent behind session `client`, if it told us.
    #[must_use]
    pub fn agent_name(&self, client: Option<&str>) -> Option<String> {
        client.and_then(|c| self.agents.lock().unwrap().0.get(c).cloned())
    }

    /// Register a running tool call so it can be cancelled.
    pub fn begin_call(&self, client: Option<&str>, request_id: &Value) -> CallGuard<'_, A> {
        let key = call_key(client, request_id);
        let cancel = Arc::new(Notify::new());
        {
            let mut early = self.early_cancels.lock().unwrap();
            if early.remove(&key).is_some() {
                cancel.notify_one();
            }
            if !early.is_empty() {
                early.retain(|_, at| at.elapsed() < EARLY_CANCEL);
            }
        }
        self.inflight
            .lock()
            .unwrap()
            .insert(key.clone(), cancel.clone());
        CallGuard {
            server: self,
            key,
            cancel,
        }
    }

    /// Cancel a running tool call (MCP `notifications/cancelled`). Returns whether it was found.
    pub fn cancel_call(&self, client: Option<&str>, request_id: &Value) -> bool {
        let key = call_key(client, request_id);
        let token = self.inflight.lock().unwrap().get(&key).cloned();
        let Some(token) = token else {
            // the call may not have started yet: remember the cancel for a while
            let mut early = self.early_cancels.lock().unwrap();
            early.retain(|_, at| at.elapsed() < EARLY_CANCEL);
            early.insert(key, Instant::now());
            return false;
        };
        // notify_one stores a permit, so a cancel that races ahead of the wait is not lost
        token.notify_one();
        true
    }

    /// Stop before exit: calls [`Doc::shutdown`] for every document. Closed by
    /// the user, waiting agents learn that the review is over; otherwise
    /// (update, signal) they wait again, which restarts the app.
    pub fn shutdown(&self, by_user: bool) {
        for doc in self.app.documents() {
            doc.shutdown(by_user);
        }
        // `send_replace`: also when nobody subscribed yet
        self.shutdown.send_replace(true);
    }

    /// Receiver fired when [`Self::shutdown`] is called (for a graceful HTTP shutdown).
    #[must_use]
    pub fn shutdown_signal(&self) -> watch::Receiver<bool> {
        self.shutdown.subscribe()
    }
}

/// Answer a request that needs no running app (or has an unsupported
/// version). `None` = needs the app.
#[must_use]
pub fn answer_static(spec: &AppSpec, req: &Request) -> Option<Value> {
    version_error(req)
        .or_else(|| invalid(spec, req))
        .or_else(|| handle_static(spec, &req.method, &req.params).map(|r| reply(spec, req, r)))
}

/// Handle methods that don't need the app. `None` = not a static method.
fn handle_static(spec: &AppSpec, method: &str, params: &Value) -> Option<RpcResult> {
    let result = match method {
        "initialize" => {
            let requested = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or_default();
            Ok(json!({
                "protocolVersion": negotiate_version(requested),
                "capabilities": capabilities(),
                "serverInfo": spec.server_info(),
                "instructions": spec.texts.instructions,
            }))
        }
        "server/discover" => Ok(json!({
            "supportedVersions": PROTOCOL_VERSIONS,
            "capabilities": capabilities(),
            "instructions": spec.texts.instructions,
            "ttlMs": 3_600_000,
            "cacheScope": "public",
            "_meta": { META_SERVER: spec.server_info() },
        })),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": spec.tool_definitions(params) })),
        "prompts/list" => Ok(json!({ "prompts": (spec.texts.prompts)() })),
        "prompts/get" => (spec.texts.get_prompt)(params),
        "resources/list" => Ok(json!({ "resources": [] })),
        "resources/templates/list" => Ok(json!({ "resourceTemplates": [] })),
        _ => return None,
    };
    Some(result)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::STATELESS_VERSION;
    use crate::testkit::{EXAMPLE_SPEC, ExampleApp, comment};

    const A: &str = "/docs/a.txt";

    fn call(method: &str, params: Value) -> Value {
        let req = Request::parse(
            &json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }),
        )
        .unwrap();
        answer_static(&EXAMPLE_SPEC, &req).unwrap()["result"].clone()
    }

    fn server_with(paths: &[&str]) -> (Arc<McpServer<ExampleApp>>, Arc<ExampleApp>) {
        let app = ExampleApp::new();
        for path in paths {
            app.open(path).unwrap();
        }
        (McpServer::new(app.clone()), app)
    }

    fn meta(tasks: bool) -> Value {
        let caps = if tasks {
            json!({ "extensions": { tasks::EXTENSION: {} } })
        } else {
            json!({})
        };
        json!({
            "io.modelcontextprotocol/protocolVersion": STATELESS_VERSION,
            "io.modelcontextprotocol/clientInfo": { "name": "claude-code", "version": "1" },
            tasks::META_CAPABILITIES: caps,
        })
    }

    /// All text blocks of a tool result, joined.
    fn text_of(v: &Value) -> String {
        let blocks = v["result"]["content"]
            .as_array()
            .cloned()
            .unwrap_or_default();
        blocks
            .iter()
            .filter_map(|b| b["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n")
    }

    async fn wait_until(mut ready: impl FnMut() -> bool) {
        while !ready() {
            tokio::task::yield_now().await;
        }
    }

    #[test]
    fn negotiates_protocol_version() {
        assert_eq!(
            call("initialize", json!({ "protocolVersion": "2025-03-26" }))["protocolVersion"],
            "2025-03-26"
        );
        assert_eq!(
            call("initialize", json!({ "protocolVersion": "1999-01-01" }))["protocolVersion"],
            "2025-06-18"
        );
        let init = call("initialize", json!({}));
        assert!(
            init["instructions"]
                .as_str()
                .unwrap()
                .contains("open in example")
        );
        assert!(init["capabilities"]["prompts"].is_object());
        assert_eq!(init["serverInfo"]["name"], "example");
    }

    #[test]
    fn discovery_advertises_tasks_and_versions() {
        let req = Request::parse(
            &json!({ "jsonrpc": "2.0", "id": 1, "method": "server/discover",
            "params": { "_meta": meta(false) } }),
        )
        .unwrap();
        let r = answer_static(&EXAMPLE_SPEC, &req).unwrap();
        assert_eq!(r["result"]["resultType"], "complete");
        assert_eq!(r["result"]["supportedVersions"][0], STATELESS_VERSION);
        assert!(r["result"]["capabilities"]["extensions"][tasks::EXTENSION].is_object());
        assert_eq!(
            r["result"]["_meta"]["io.modelcontextprotocol/serverInfo"]["name"],
            "example"
        );
        // initialize-based clients never get the stateless revision
        assert_eq!(
            call(
                "initialize",
                json!({ "protocolVersion": STATELESS_VERSION })
            )["protocolVersion"],
            "2025-06-18"
        );
        // older clients' results stay as they were
        assert!(call("tools/list", json!({})).get("resultType").is_none());
    }

    #[test]
    fn answers_the_other_static_methods() {
        assert_eq!(call("ping", json!({})), json!({}));
        assert_eq!(
            call("resources/list", json!({})),
            json!({ "resources": [] })
        );
        assert_eq!(
            call("resources/templates/list", json!({})),
            json!({ "resourceTemplates": [] })
        );
        assert_eq!(
            call("prompts/list", json!({}))["prompts"][0]["name"],
            "review"
        );
        // these need the app
        for method in ["tools/call", "tasks/get", "nope"] {
            let req = Request::parse(
                &json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": { "name": "viewer_status" } }),
            )
            .unwrap();
            assert!(answer_static(&EXAMPLE_SPEC, &req).is_none(), "{method}");
        }
    }

    #[test]
    fn lists_tools_with_schemas() {
        let tools = call("tools/list", json!({}));
        let names: Vec<_> = tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            names,
            [
                "open_example",
                "wait_for_feedback",
                "get_comments",
                "reply",
                "viewer_status"
            ]
        );
        for tool in tools["tools"].as_array().unwrap() {
            assert_eq!(tool["inputSchema"]["type"], "object", "{tool}");
        }
    }

    #[test]
    fn marks_the_wait_as_task_only_for_clients_that_declare_tasks() {
        let support = |tasks: bool| {
            let tools = call("tools/list", json!({ "_meta": meta(tasks) }));
            let tools = tools["tools"].as_array().unwrap().clone();
            let marked: Vec<_> = tools
                .iter()
                .filter(|t| t.get("execution").is_some())
                .collect();
            assert!(marked.len() <= 1);
            marked
                .first()
                .map(|t| (t["name"].clone(), t["execution"]["taskSupport"].clone()))
        };
        assert_eq!(
            support(true),
            Some((json!("wait_for_feedback"), json!("required")))
        );
        assert_eq!(support(false), None);
    }

    #[test]
    fn review_prompt_uses_file_argument() {
        let p = call(
            "prompts/get",
            json!({ "name": "review", "arguments": { "file": "/a/b.txt" } }),
        );
        assert!(
            p["messages"][0]["content"]["text"]
                .as_str()
                .unwrap()
                .contains("`/a/b.txt`")
        );
        let p = call("prompts/get", json!({ "name": "review" }));
        assert!(
            p["messages"][0]["content"]["text"]
                .as_str()
                .unwrap()
                .contains("the document")
        );
        let req = Request::parse(&json!({ "jsonrpc": "2.0", "id": 1, "method": "prompts/get",
            "params": { "name": "nope" } }))
        .unwrap();
        assert_eq!(
            answer_static(&EXAMPLE_SPEC, &req).unwrap()["error"]["code"],
            code::INVALID_PARAMS
        );
    }

    #[test]
    fn rejects_before_answering() {
        let req = Request::parse(&json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list",
            "params": { "_meta": { "io.modelcontextprotocol/protocolVersion": "2099-01-01" } } }))
        .unwrap();
        let r = answer_static(&EXAMPLE_SPEC, &req).unwrap();
        assert_eq!(r["error"]["code"], code::UNSUPPORTED_PROTOCOL_VERSION);
        let req = Request::parse(&json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "nope" } }))
        .unwrap();
        let r = answer_static(&EXAMPLE_SPEC, &req).unwrap();
        assert_eq!(r["error"]["code"], code::INVALID_PARAMS);
    }

    #[tokio::test]
    async fn unknown_method_is_an_error() {
        let (s, _) = server_with(&[]);
        let r = s
            .handle(
                None,
                &json!({ "jsonrpc": "2.0", "id": 7, "method": "nope" }),
            )
            .await
            .unwrap();
        assert_eq!(r["id"], 7);
        assert_eq!(r["error"]["code"], code::METHOD_NOT_FOUND);
        // notifications get no answer
        assert!(
            s.handle(
                None,
                &json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })
            )
            .await
            .is_none()
        );
    }

    /// Start a blocking `wait_for_feedback` on the only document for `client` as request `id`.
    async fn start_wait(
        s: &Arc<McpServer<ExampleApp>>,
        client: &'static str,
        id: i64,
    ) -> tokio::task::JoinHandle<Option<Value>> {
        let doc = s.app().documents()[0].clone();
        let before = doc.channel().waits_started();
        let task = tokio::spawn({
            let s = s.clone();
            async move {
                let msg = json!({ "jsonrpc": "2.0", "id": id, "method": "tools/call",
                    "params": { "name": "wait_for_feedback", "arguments": {} } });
                s.handle(Some(client), &msg).await
            }
        });
        wait_until(|| doc.channel().waits_started() != before).await;
        task
    }

    /// Regression: a cancelled wait used to keep listening and swallow the next comments.
    #[tokio::test]
    async fn cancelled_wait_stops_and_keeps_comments_for_the_next_call() {
        let (s, app) = server_with(&[A]);
        let doc = app.documents()[0].clone();

        let waiting = start_wait(&s, "agent", 1).await;
        // another client cannot cancel it
        let cancel = |client| {
            let s = s.clone();
            async move {
                let msg = json!({ "jsonrpc": "2.0", "method": "notifications/cancelled", "params": { "requestId": 1 } });
                assert!(s.handle(Some(client), &msg).await.is_none());
            }
        };
        cancel("someone-else").await;
        assert_eq!(doc.channel().listeners(), 1);
        cancel("agent").await;
        assert_eq!(text_of(&waiting.await.unwrap().unwrap()), "Cancelled.");
        assert_eq!(doc.channel().listeners(), 0);

        app.submit(A, vec![comment("c1")]);
        let next = start_wait(&s, "agent", 2).await;
        assert!(text_of(&next.await.unwrap().unwrap()).contains("[c1]"));
    }

    #[tokio::test]
    async fn wait_runs_as_a_task_for_clients_that_declare_it() {
        let (s, app) = server_with(&[A]);
        let doc = app.documents()[0].clone();
        let rpc = |method: &str, params: Value| {
            let s = s.clone();
            let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
            async move { s.handle(Some("agent"), &msg).await.unwrap() }
        };
        let wait = |tasks: bool| json!({ "name": "wait_for_feedback", "arguments": {}, "_meta": meta(tasks) });

        let created = rpc("tools/call", wait(true)).await;
        assert_eq!(created["result"]["resultType"], "task");
        assert_eq!(created["result"]["status"], "working");
        let id = created["result"]["taskId"].as_str().unwrap().to_owned();
        let get = |tasks: bool| json!({ "taskId": id, "_meta": meta(tasks) });

        assert_eq!(
            rpc("tasks/get", get(false)).await["error"]["code"],
            code::MISSING_REQUIRED_CLIENT_CAPABILITY
        );
        assert_eq!(
            rpc(
                "tasks/get",
                json!({ "taskId": "nope", "_meta": meta(true) })
            )
            .await["error"]["code"],
            code::INVALID_PARAMS
        );
        wait_until(|| doc.channel().listeners() > 0).await;
        assert_eq!(
            rpc("tasks/get", get(true)).await["result"]["status"],
            "working"
        );
        assert_eq!(
            rpc("tasks/update", get(true)).await["result"]["resultType"],
            "complete"
        );

        app.submit(A, vec![comment("c1")]);
        let done = loop {
            let r = rpc("tasks/get", get(true)).await;
            if r["result"]["status"] != "working" {
                break r;
            }
            tokio::task::yield_now().await;
        };
        assert_eq!(done["result"]["status"], "completed");
        assert_eq!(done["result"]["result"]["resultType"], "complete");
        assert!(
            done["result"]["result"]["content"]
                .to_string()
                .contains("[c1]")
        );

        // cancelling releases the user's comments for the next wait
        let id = rpc("tools/call", wait(true)).await["result"]["taskId"]
            .as_str()
            .unwrap()
            .to_owned();
        wait_until(|| doc.channel().listeners() > 0).await;
        let cancel = json!({ "taskId": id, "_meta": meta(true) });
        assert_eq!(
            rpc("tasks/cancel", cancel.clone()).await["result"]["resultType"],
            "complete"
        );
        wait_until(|| doc.channel().listeners() == 0).await;
        assert_eq!(
            rpc("tasks/get", cancel).await["result"]["status"],
            "cancelled"
        );
    }

    /// Regression: comments in a task result the client never fetched were lost.
    #[tokio::test]
    async fn comments_of_an_unfetched_task_result_are_not_lost() {
        let (s, app) = server_with(&[A]);
        let doc = app.documents()[0].clone();
        let rpc = |method: &str, params: Value| {
            let s = s.clone();
            let msg = json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params });
            async move { s.handle(Some("agent"), &msg).await.unwrap() }
        };
        let wait = json!({ "name": "wait_for_feedback", "arguments": {}, "_meta": meta(true) });
        let id = rpc("tools/call", wait.clone()).await["result"]["taskId"]
            .as_str()
            .unwrap()
            .to_owned();
        wait_until(|| doc.channel().listeners() > 0).await;
        app.submit(A, vec![comment("c1")]);
        // the task completed with c1 (checked without fetching the result) …
        wait_until(|| s.tasks.is_completed(&id)).await;
        assert_eq!(doc.channel().pending(), 0);
        // … but the client gives up without fetching it
        let cancel = rpc("tasks/cancel", json!({ "taskId": id, "_meta": meta(true) })).await;
        // acknowledged although the task already finished (eventually consistent)
        assert_eq!(cancel["result"]["resultType"], "complete", "{cancel}");
        // and its comments are back in the queue right away
        assert_eq!(doc.channel().pending(), 1);
        let plain = json!({ "name": "wait_for_feedback", "arguments": { "timeout_seconds": 0 } });
        let next = rpc("tools/call", plain).await;
        assert!(text_of(&next).contains("[c1]"), "{next}");
    }

    /// Stress test: concurrent multi-agent task waits, submits, polls and cancels lose no comments.
    #[tokio::test]
    async fn concurrent_multi_agent_stress_preserves_all_comments() {
        let paths: Vec<String> = (0..6).map(|i| format!("/docs/d{i}.txt")).collect();
        let refs: Vec<&str> = paths.iter().map(String::as_str).collect();
        let (s, app) = server_with(&refs);
        let mut handles = Vec::new();
        for (idx, path) in paths.into_iter().enumerate() {
            let (s, app) = (s.clone(), app.clone());
            handles.push(tokio::spawn(async move {
                let doc = app.document(&path).unwrap();
                let client = format!("agent-{idx}");
                let wait = json!({
                    "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                    "params": { "name": "wait_for_feedback", "arguments": { "path": path }, "_meta": meta(true) }
                });
                let first = s.handle(Some(&client), &wait).await.unwrap();
                let first_id = first["result"]["taskId"].as_str().unwrap().to_owned();
                wait_until(|| doc.channel().listeners() > 0).await;
                let cancel = json!({
                    "jsonrpc": "2.0", "id": 2, "method": "tasks/cancel",
                    "params": { "taskId": first_id, "_meta": meta(true) }
                });
                let _ = s.handle(Some(&client), &cancel).await.unwrap();
                wait_until(|| doc.channel().listeners() == 0).await;

                let second = s.handle(Some(&client), &wait).await.unwrap();
                let task_id = second["result"]["taskId"].as_str().unwrap().to_owned();
                wait_until(|| doc.channel().listeners() > 0).await;
                app.submit(
                    &path,
                    vec![comment(&format!("c{idx}-1")), comment(&format!("c{idx}-2"))],
                );
                let get = json!({
                    "jsonrpc": "2.0", "id": 3, "method": "tasks/get",
                    "params": { "taskId": task_id, "_meta": meta(true) }
                });
                let done = loop {
                    let r = s.handle(Some(&client), &get).await.unwrap();
                    if r["result"]["status"] != "working" {
                        break r;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                };
                assert_eq!(done["result"]["status"], "completed");
                let text = done["result"]["result"]["content"].to_string();
                assert!(text.contains(&format!("[c{idx}-1]")), "{text}");
                assert!(text.contains(&format!("[c{idx}-2]")), "{text}");
            }));
        }
        for h in handles {
            h.await.unwrap();
        }
        for doc in app.documents() {
            assert_eq!(doc.channel().listeners(), 0);
            assert_eq!(doc.channel().pending(), 0);
        }
        s.shutdown(false);
    }

    /// Regression: a stale wait that was never cancelled must not take the comments.
    #[tokio::test]
    async fn newer_wait_takes_over_from_a_stale_one() {
        let (s, app) = server_with(&[A]);
        let doc = app.documents()[0].clone();

        let stale = start_wait(&s, "agent", 1).await;
        let fresh = tokio::spawn({
            let s = s.clone();
            async move {
                let msg = json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                    "params": { "name": "wait_for_feedback", "arguments": {} } });
                s.handle(Some("agent"), &msg).await
            }
        });
        assert_eq!(
            text_of(&stale.await.unwrap().unwrap()),
            "A newer wait_for_feedback call for this document took over — ignore this result."
        );
        wait_until(|| doc.channel().waits_started() >= 2).await;
        app.submit(A, vec![comment("c1")]);
        assert!(text_of(&fresh.await.unwrap().unwrap()).contains("[c1]"));
    }

    #[test]
    fn shutdown_reaches_every_document_with_the_flag() {
        for by_user in [false, true] {
            let (s, app) = server_with(&[A, "/docs/b.txt"]);
            s.shutdown(by_user);
            for doc in app.documents() {
                assert_eq!(doc.shutdowns(), [by_user]);
                assert!(doc.channel().is_closed());
            }
            assert!(*s.shutdown_signal().borrow());
        }
    }

    #[test]
    fn remembers_agent_names() {
        let (s, _) = server_with(&[]);
        assert_eq!(s.agent_name(Some("x")), None);
        s.set_agent_name("x", "  ");
        assert_eq!(s.agent_name(Some("x")), None);
        s.set_agent_name("x", "GitHub Copilot CLI");
        assert_eq!(
            s.agent_name(Some("x")).as_deref(),
            Some("GitHub Copilot CLI")
        );
        assert_eq!(s.agent_name(None), None);
    }

    #[test]
    fn agent_names_are_bounded() {
        let (s, _) = server_with(&[]);
        for i in 0..(MAX_AGENTS + 50) {
            s.set_agent_name(&format!("client-{i}"), "Agent");
        }
        assert!(s.agents.lock().unwrap().0.len() <= MAX_AGENTS);
        assert_eq!(s.agent_name(Some("client-0")), None, "oldest evicted");
        assert_eq!(
            s.agent_name(Some(&format!("client-{}", MAX_AGENTS + 49)))
                .as_deref(),
            Some("Agent")
        );
    }

    #[test]
    fn a_cancel_that_overtakes_its_call_still_cancels_it() {
        let (s, _) = server_with(&[]);
        assert!(!s.cancel_call(Some("a"), &json!(5)));
        let call = s.begin_call(Some("a"), &json!(5));
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            tokio::time::timeout(Duration::from_secs(1), call.cancel.notified())
                .await
                .expect("cancelled");
        });
        drop(call);
        let other = s.begin_call(Some("b"), &json!(5));
        rt.block_on(async {
            assert!(
                tokio::time::timeout(Duration::from_millis(50), other.cancel.notified())
                    .await
                    .is_err()
            );
        });
    }
}
