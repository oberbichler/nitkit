//! An example app with in-memory documents, for the tests of the core and of
//! the apps built on it (feature `testkit`), and [`assert_conformance`] to
//! check results against the official MCP schema.
//!
//! Documents are identified by their path string; nothing touches the file
//! system. A path counts as existing on disk once it was opened or announced
//! with [`ExampleApp::add_file`], so [`App::reopen`] behaves like a real app
//! after a restart.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex};

use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use crate::app::{App, CallCtx, Comment, Doc, ReplyNotes, shutdown_channel};
use crate::events::{Emitter, EventSink};
use crate::protocol::code;
use crate::review::Channel;
use crate::text::{shorten, text};
use crate::{AppSpec, RpcResult, Texts, ToolPolicy};

/// The official MCP 2026-07-28 JSON schema, from
/// github.com/modelcontextprotocol/modelcontextprotocol,
/// `schema/2026-07-28/schema.json`.
static SCHEMA: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!("../tests/fixtures/mcp-schema-2026-07-28.json")).unwrap()
});

/// Fail with the schema errors unless `response` is a valid `definition` of
/// the MCP 2026-07-28 schema, e.g. `CallToolResultResponse` for a whole
/// `tools/call` response. Strict clients such as opencode validate every
/// result against it.
#[track_caller]
pub fn assert_conformance(response: &Value, definition: &str) {
    let mut schema = SCHEMA.clone();
    assert!(
        schema["$defs"].get(definition).is_some(),
        "no definition {definition}"
    );
    schema["$ref"] = json!(format!("#/$defs/{definition}"));
    let validator = jsonschema::validator_for(&schema).unwrap();
    let errors: Vec<String> = validator
        .iter_errors(response)
        .map(|e| format!("{} at {}", e, e.instance_path()))
        .collect();
    assert!(errors.is_empty(), "{definition}: {errors:#?}\n{response:#}");
}

/// Comments longer than this are shortened in `wait_for_feedback`.
const COMPACT_LIMIT: usize = 80;

/// A comment of the example app.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExampleComment {
    pub id: String,
    pub text: String,
}

impl ExampleComment {
    #[must_use]
    pub fn new(id: &str, text: &str) -> Self {
        Self {
            id: id.to_owned(),
            text: text.to_owned(),
        }
    }
}

impl Comment for ExampleComment {
    fn id(&self) -> &str {
        &self.id
    }
}

/// A comment with id `id` and a short text.
#[must_use]
pub fn comment(id: &str) -> ExampleComment {
    ExampleComment::new(id, "general")
}

/// How [`ExampleDoc`] renders comments for `wait_for_feedback`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Rendering {
    #[default]
    Normal,
    /// Panic when there are comments.
    Panic,
    /// Take this long when there are comments.
    Slow(std::time::Duration),
}

/// An open document of the example app.
#[derive(Debug)]
pub struct ExampleDoc {
    pub id: u64,
    path: String,
    channel: Channel<ExampleComment>,
    rendering: Mutex<Rendering>,
    reply_notes: Mutex<ReplyNotes>,
    /// The `by_user` flags of the [`Doc::shutdown`] calls so far.
    shutdowns: Mutex<Vec<bool>>,
}

impl ExampleDoc {
    /// How the next comments are rendered.
    pub fn set_rendering(&self, rendering: Rendering) {
        *self.rendering.lock().unwrap() = rendering;
    }

    /// What the next `reply` adds to its result.
    pub fn set_reply_notes(&self, notes: ReplyNotes) {
        *self.reply_notes.lock().unwrap() = notes;
    }

    /// The `by_user` flags of the [`Doc::shutdown`] calls so far.
    #[must_use]
    pub fn shutdowns(&self) -> Vec<bool> {
        self.shutdowns.lock().unwrap().clone()
    }
}

impl Doc for ExampleDoc {
    type Comment = ExampleComment;

    fn channel(&self) -> &Channel<ExampleComment> {
        &self.channel
    }

    fn display_path(&self) -> String {
        self.path.clone()
    }

    fn feedback_content(&self, items: &[ExampleComment]) -> Vec<Value> {
        // nothing to add to a timeout: the core tells the agent to keep waiting
        if items.is_empty() {
            return Vec::new();
        }
        let rendering = *self.rendering.lock().unwrap();
        match rendering {
            Rendering::Normal => {}
            Rendering::Panic => panic!("rendering failed"),
            Rendering::Slow(duration) => std::thread::sleep(duration),
        }
        let path = &self.path;
        let mut out = vec![text(format!("{} comment(s) on {path}:", items.len()))];
        let mut cut = false;
        for item in items {
            let (body, c) = shorten(&item.text, COMPACT_LIMIT);
            cut |= c;
            out.push(text(format!("[{}] {body}", item.id)));
        }
        if cut {
            out.push(text("Shortened – call get_comments for the full texts."));
        }
        out
    }

    fn details_content(&self, items: &[ExampleComment]) -> Vec<Value> {
        items
            .iter()
            .map(|item| text(format!("[{}] {}", item.id, item.text)))
            .collect()
    }

    fn after_reply(&self) -> BoxFuture<'_, ReplyNotes> {
        let notes = self.reply_notes.lock().unwrap().clone();
        Box::pin(async move { notes })
    }

    fn shutdown(&self, by_user: bool) {
        self.shutdowns.lock().unwrap().push(by_user);
        shutdown_channel(self, by_user);
    }

    fn status_text(&self) -> String {
        format!(
            "Document: {}\nQueued comments: {}\n",
            self.path,
            self.channel.pending()
        )
    }
}

/// The example app: in-memory documents keyed by path.
#[derive(Debug)]
pub struct ExampleApp {
    emitter: Arc<Emitter>,
    docs: Mutex<Vec<Arc<ExampleDoc>>>,
    /// Paths that "exist on disk": opened once or added with [`Self::add_file`].
    files: Mutex<HashSet<String>>,
    /// Paths that exist on disk but cannot be opened.
    broken: Mutex<HashSet<String>>,
    next_id: AtomicU64,
}

impl ExampleApp {
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            emitter: Arc::new(Emitter::default()),
            docs: Mutex::default(),
            files: Mutex::default(),
            broken: Mutex::default(),
            next_id: AtomicU64::new(1),
        })
    }

    /// Connect a UI.
    pub fn set_sink(&self, sink: Arc<dyn EventSink>) {
        self.emitter.set(sink);
    }

    /// Let `path` exist on disk without opening it.
    pub fn add_file(&self, path: &str) {
        self.files.lock().unwrap().insert(path.to_owned());
    }

    /// Let `path` exist on disk, but fail to open it.
    pub fn add_broken_file(&self, path: &str) {
        self.broken.lock().unwrap().insert(path.to_owned());
    }

    /// Open `path`, in its existing tab if it is open already.
    pub fn open(&self, path: &str) -> Result<Arc<ExampleDoc>, String> {
        if !path.starts_with('/') {
            return Err(format!("path must be absolute: {path}"));
        }
        if self.broken.lock().unwrap().contains(path) {
            return Err(format!("cannot open {path}: broken file"));
        }
        self.add_file(path);
        let mut docs = self.docs.lock().unwrap();
        if let Some(doc) = docs.iter().find(|d| d.path == path) {
            return Ok(doc.clone());
        }
        let id = self.next_id.fetch_add(1, Ordering::SeqCst);
        let doc = Arc::new(ExampleDoc {
            id,
            path: path.to_owned(),
            channel: Channel::new(id, self.emitter.clone(), Arc::new(|| {})),
            rendering: Mutex::default(),
            reply_notes: Mutex::default(),
            shutdowns: Mutex::default(),
        });
        docs.push(doc.clone());
        Ok(doc)
    }

    /// The open document `path`.
    #[must_use]
    pub fn document(&self, path: &str) -> Option<Arc<ExampleDoc>> {
        let docs = self.docs.lock().unwrap();
        docs.iter().find(|d| d.path == path).cloned()
    }

    /// The user closes the tab of `path`.
    pub fn close(&self, path: &str) {
        let doc = {
            let mut docs = self.docs.lock().unwrap();
            docs.iter().position(|d| d.path == path).map(|i| docs.remove(i))
        };
        if let Some(doc) = doc {
            doc.channel.close();
        }
    }

    /// The user sends comments on `path`.
    pub fn submit(&self, path: &str, comments: Vec<ExampleComment>) {
        self.document(path)
            .expect("document is open")
            .channel
            .push(comments);
    }

    fn open_list(&self) -> String {
        let paths: Vec<String> = self
            .documents()
            .iter()
            .map(|d| format!("\n- {}", d.path))
            .collect();
        if paths.is_empty() {
            String::new()
        } else {
            format!("\nOpen documents:{}", paths.concat())
        }
    }

    fn open_example(&self, args: &Value) -> Result<Vec<Value>, String> {
        let path = args.get("path").and_then(Value::as_str).ok_or("missing 'path'")?;
        let doc = self.open(path)?;
        Ok(vec![text(format!(
            "Opened {path} in example.\nNEXT: call wait_for_feedback with path \"{}\" now and keep looping \
             (wait – edit – reply – wait) until the user says they are done. Do not end your turn.",
            doc.path
        ))])
    }
}

impl App for ExampleApp {
    type Doc = ExampleDoc;

    fn spec(&self) -> &'static AppSpec {
        &EXAMPLE_SPEC
    }

    fn resolve(&self, path: Option<&str>) -> Result<Arc<ExampleDoc>, String> {
        if let Some(path) = path.map(str::trim).filter(|p| !p.is_empty()) {
            return self.document(path).ok_or_else(|| {
                format!(
                    "{path} is not open in example – call open_example first.{}",
                    self.open_list()
                )
            });
        }
        match self.documents().as_slice() {
            [only] => Ok(only.clone()),
            [] => Err("No document is open – call open_example first.".into()),
            _ => Err(format!(
                "Several documents are open; pass `path` (the one open_example returned).{}",
                self.open_list()
            )),
        }
    }

    fn reopen<'a>(&'a self, path: &'a str) -> BoxFuture<'a, Result<Option<Arc<ExampleDoc>>, String>> {
        Box::pin(async move {
            let exists = |set: &Mutex<HashSet<String>>| set.lock().unwrap().contains(path);
            if !exists(&self.files) && !exists(&self.broken) {
                return Ok(None);
            }
            self.open(path).map(Some)
        })
    }

    fn documents(&self) -> Vec<Arc<ExampleDoc>> {
        self.docs.lock().unwrap().clone()
    }

    fn call<'a>(
        &'a self,
        _ctx: CallCtx<'a>,
        name: &'a str,
        args: Value,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
        Box::pin(async move {
            match name {
                "open_example" => self.open_example(&args),
                _ => Err(format!("unknown tool: {name}")),
            }
        })
    }
}

fn app_tools() -> Value {
    json!([{
        "name": "open_example",
        "title": "Open in example",
        "description": "Open a document in the example viewer. Then call wait_for_feedback.",
        "inputSchema": {
            "type": "object",
            "properties": { "path": { "type": "string", "description": "Absolute path of the document" } },
            "required": ["path"]
        },
        "annotations": { "readOnlyHint": false, "destructiveHint": false, "idempotentHint": true, "openWorldHint": false }
    }])
}

fn prompts() -> Value {
    json!([{
        "name": "review",
        "title": "Review in example",
        "description": "Open a document in example and handle the user's comments until they are done.",
        "arguments": [{ "name": "file", "description": "Path of the document", "required": false }]
    }])
}

fn get_prompt(params: &Value) -> RpcResult {
    if params.get("name").and_then(Value::as_str) != Some("review") {
        return Err((code::INVALID_PARAMS, "unknown prompt".to_owned()));
    }
    let file = params
        .pointer("/arguments/file")
        .and_then(Value::as_str)
        .map_or_else(|| "the document".to_owned(), |f| format!("`{f}`"));
    Ok(json!({
        "description": "Review a document in example",
        "messages": [{
            "role": "user",
            "content": { "type": "text", "text": format!("Open {file} in example and handle my comments.") }
        }]
    }))
}

/// The example app's description.
pub static EXAMPLE_SPEC: AppSpec = AppSpec {
    name: "example",
    title: "Example",
    version: env!("CARGO_PKG_VERSION"),
    default_port: 4790,
    env_prefix: "NOTATOR_EXAMPLE",
    forward_env: &[],
    policy: ToolPolicy {
        open_tool: "open_example",
        long_timeout: &["open_example"],
        retry_safe: &["wait_for_feedback", "get_comments", "viewer_status"],
    },
    texts: Texts {
        instructions: "example is a viewer next to you. When the user says \"open in example\", call \
                       open_example, then loop: wait_for_feedback – edit – reply – wait_for_feedback.",
        prompts,
        get_prompt,
        wait_description: "Block until the user sends comments on the document.",
        get_comments_description: "Full details of delivered comments.",
        reply_description: "Show a one-line message to the user and mark comments as resolved.",
        status_description: "Which documents are open and how many comments are queued.",
    },
    app_tools,
};
