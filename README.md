# notator-core

Shared core of the notator apps – Tauri apps in which a human annotates a document and an AI agent waits for the
comments via MCP, changes the document and replies. It holds everything about MCP and that agent loop which does not
depend on the document type, so that fixes and new protocol versions are made only once and a new app can be set up
quickly:

- MCP (up to 2026-07-28, including tasks) over streamable HTTP and a stdio bridge that starts the app on demand
- the standard tools `wait_for_feedback`, `reply`, `get_comments` and `viewer_status`
- the review channel between the user and the agent, one per document

The core knows no document types: comments, their formatting and the app's own tools (`open_X`, …) belong to the app.
See [docs/design.md](docs/design.md) (German) for the design.

## Usage

```toml
[dependencies]
notator-core = { git = "https://github.com/oberbichler/notator-core", tag = "v0.1.0", features = ["tauri"] }
# used by the example below
axum = "0.8"
serde_json = "1"
tokio = { version = "1", features = ["macros", "net", "rt-multi-thread"] }

[dev-dependencies]
notator-core = { git = "https://github.com/oberbichler/notator-core", tag = "v0.1.0", features = ["testkit"] }
```

The repository and the tag are not published yet. Until then, use a path dependency on a local checkout.

| Feature   | Adds                                                            |
| --------- | --------------------------------------------------------------- |
| `tauri`   | `tauri::AppHandle` as an event sink                             |
| `testkit` | An example app and MCP schema checks for the tests of the apps  |

## A new app

An app describes itself in a static [`AppSpec`](src/spec.rs) and implements two traits: `App` (the open documents
and its own tools) and `Doc` (one document with its review channel). The core does the rest.

```rust,no_run
use std::sync::Arc;

use notator_core::events::Emitter;
use notator_core::protocol::code;
use notator_core::review::Channel;
use notator_core::text::text;
use notator_core::{
    App, AppSpec, BoxFuture, CallCtx, Comment, Doc, McpServer, RpcResult, Texts, ToolPolicy, mcp_router,
};
use serde_json::{Value, json};

static SPEC: AppSpec = AppSpec {
    name: "mynotator",
    title: "MyNotator",
    version: env!("CARGO_PKG_VERSION"),
    default_port: 4760,
    env_prefix: "MYNOTATOR", // MYNOTATOR_PORT overrides the port
    forward_env: &[],
    policy: ToolPolicy {
        open_tool: "open_file",
        long_timeout: &[], // tools that may take long besides the open tool and the wait
        retry_safe: &["wait_for_feedback", "get_comments", "viewer_status"],
    },
    texts: Texts {
        instructions: "Call open_file, then loop: wait_for_feedback – edit – reply.",
        prompts: || json!([]),
        get_prompt: |_| -> RpcResult { Err((code::INVALID_PARAMS, "unknown prompt".into())) },
        wait_description: "Block until the user sends comments.",
        get_comments_description: "Full details of delivered comments.",
        reply_description: "Show a message to the user and resolve comments.",
        status_description: "Open documents and queued comments.",
    },
    app_tools: || {
        json!([{
            "name": "open_file",
            "description": "Open a file.",
            "inputSchema": { "type": "object", "properties": { "path": { "type": "string" } } }
        }])
    },
};

#[derive(Clone)]
struct Note {
    id: String,
    body: String,
}

impl Comment for Note {
    fn id(&self) -> &str {
        &self.id
    }
}

struct File {
    path: String,
    channel: Channel<Note>, // the UI sends comments with `channel.push`
}

impl Doc for File {
    type Comment = Note;

    fn channel(&self) -> &Channel<Note> {
        &self.channel
    }

    fn display_path(&self) -> String {
        self.path.clone()
    }

    // no notes: the wait timed out, and the core tells the agent to keep waiting
    fn feedback_content(&self, notes: &[Note]) -> Vec<Value> {
        notes.iter().map(|n| text(format!("[{}] {}", n.id, n.body))).collect()
    }

    fn details_content(&self, notes: &[Note]) -> Vec<Value> {
        self.feedback_content(notes)
    }

    fn status_text(&self) -> String {
        format!("Document: {}\n", self.path)
    }
}

struct Viewer {
    file: Arc<File>,
}

impl App for Viewer {
    type Doc = File;

    fn spec(&self) -> &'static AppSpec {
        &SPEC
    }

    fn resolve(&self, _path: Option<&str>) -> Result<Arc<File>, String> {
        Ok(self.file.clone())
    }

    fn reopen<'a>(&'a self, _path: &'a str) -> BoxFuture<'a, Result<Option<Arc<File>>, String>> {
        Box::pin(async { Ok(None) })
    }

    fn documents(&self) -> Vec<Arc<File>> {
        vec![self.file.clone()]
    }

    fn call<'a>(
        &'a self,
        _ctx: CallCtx<'a>,
        _name: &'a str,
        _args: Value,
    ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
        Box::pin(async { Ok(vec![text("Opened. Now call wait_for_feedback.")]) })
    }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    // `mynotator --mcp`: the stdio server agents start
    if std::env::args().any(|a| a == "--mcp") {
        notator_core::bridge::run(&SPEC);
        return Ok(());
    }
    let port = SPEC.port();
    // closed by the user before: agents may start the app again now
    let _ = std::fs::remove_file(notator_core::paths::closed_marker(SPEC.name, port));
    let emitter = Arc::new(Emitter::default()); // connect the UI with `emitter.set(…)`
    let channel = Channel::new(1, emitter, Arc::new(|| {}));
    let file = Arc::new(File { path: "/tmp/a.txt".into(), channel });
    let server = McpServer::new(Arc::new(Viewer { file }));
    let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
    // the app's own routes (`/api/…`) go into the second argument and are guarded like `/mcp`
    axum::serve(listener, mcp_router(server, axum::Router::new())).await
}
```

When the app exits, it calls `McpServer::shutdown`. If the user closed it, it first writes
`paths::closed_marker`, so that waiting agents do not start it again. `mcp_router` serves the app's own routes next to
`/mcp` and only lets local clients reach them (see the [`http`](src/http.rs) module).

In its tests, an app checks its spec with `AppSpec::validate` and its results against the official MCP schema with
`testkit::assert_conformance` (feature `testkit`).

## Ports

All apps listen on `127.0.0.1` for MCP, so each needs its own default port.

| App                  | Default port | Override                  |
| -------------------- | ------------ | ------------------------- |
| pdfnotator           | 4747         | `PDFNOTATOR_PORT`         |
| pdfnotator (tablets) | 4748         | `PDFNOTATOR_REMOTE_PORT`  |
| slidenotator         | 4748         | `SLIDENOTATOR_PORT`       |
| codenotator          | 4749         | `CODENOTATOR_PORT`        |
| drawionotator        | 4757         | `DRAWIONOTATOR_PORT`      |

The tablet port of pdfnotator is not MCP: it listens on all interfaces and falls back to a free port if 4748 is taken.

Known collision: pdfnotator's tablet port and slidenotator's MCP port are both 4748.

## Development

```sh
cargo fmt --check
cargo check
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --document-private-items --all-features
```

Benchmarks of the bridge, the server and the review channel:

```sh
cargo test --release bench:: -- --ignored --nocapture --test-threads=1
```

On Linux, `--all-features` needs Tauri's system packages (see [the CI workflow](.github/workflows/ci.yml)).

## License

[ISC](LICENSE)
