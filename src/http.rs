//! Local HTTP endpoint: MCP over streamable HTTP (JSON responses) on `/mcp`.
//!
//! Only loopback clients are served. `Host` and `Origin` are validated to defend
//! against DNS-rebinding attacks from web pages.
//!
//! [`mcp_router`] is guarded already. An app merges its own routes into it and
//! guards them with [`guard_layer`]:
//!
//! ```
//! use axum::{Router, routing::get};
//! use notator_core::{App, McpServer, guard_layer, mcp_router};
//! use std::sync::Arc;
//!
//! fn router<A: App>(server: Arc<McpServer<A>>) -> Router {
//!     let api = Router::new().route("/api/status", get(|| async { "ok" }));
//!     mcp_router(server).merge(api.layer(guard_layer()))
//! }
//! ```
//!
//! `Router::merge` does not extend the guard to the merged routes: without
//! [`guard_layer`] they are open to web pages.

use std::sync::Arc;

use axum::{
    Json, Router,
    extract::{Request, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    middleware::{self, FromFnLayer, Next},
    response::{IntoResponse, Response},
    routing::post,
};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};

use crate::app::App;
use crate::protocol::{self, code};
use crate::server::McpServer;

/// The layer of [`guard_layer`].
pub type GuardLayer =
    FromFnLayer<fn(Request, Next) -> BoxFuture<'static, Response>, (), (Request,)>;

/// The router serving `server` on `/mcp`, guarded by [`guard_layer`].
pub fn mcp_router<A: App>(server: Arc<McpServer<A>>) -> Router {
    Router::new()
        .route(
            "/mcp",
            post(mcp_post::<A>)
                // no server-initiated SSE stream; sessions are stateless
                .get(|| async { StatusCode::METHOD_NOT_ALLOWED })
                .delete(|| async { StatusCode::OK }),
        )
        .layer(guard_layer())
        .with_state(server)
}

/// Middleware that only lets local clients through, also for the app's routes.
pub fn guard_layer() -> GuardLayer {
    middleware::from_fn(guard)
}

/// Reject requests whose `Host` or `Origin` is not loopback, or cross-site browser requests.
fn guard(req: Request, next: Next) -> BoxFuture<'static, Response> {
    Box::pin(async move {
        if !host_ok(req.headers()) || !origin_ok(req.headers()) || cross_site(req.headers()) {
            return (
                StatusCode::FORBIDDEN,
                "forbidden: only local clients are allowed",
            )
                .into_response();
        }
        next.run(req).await
    })
}

fn is_loopback_host(host: &str) -> bool {
    let name = if let Some(rest) = host.strip_prefix('[') {
        rest.split(']').next().unwrap_or_default() // [::1]:port
    } else if host.matches(':').count() > 1 {
        host // bare IPv6
    } else {
        host.split(':').next().unwrap_or_default() // name[:port]
    };
    matches!(name, "127.0.0.1" | "localhost" | "::1")
}

fn host_ok(headers: &HeaderMap) -> bool {
    headers
        .get(header::HOST)
        .and_then(|h| h.to_str().ok())
        .is_none_or(is_loopback_host)
}

/// Browsers mark requests a web page makes to us (`<img src=…>`, fetch, forms)
/// as `cross-site`/`same-site`; such requests carry no `Origin` when simple.
fn cross_site(headers: &HeaderMap) -> bool {
    headers
        .get("sec-fetch-site")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v == "cross-site" || v == "same-site")
}

fn origin_ok(headers: &HeaderMap) -> bool {
    let Some(origin) = headers.get(header::ORIGIN).and_then(|o| o.to_str().ok()) else {
        return true; // non-browser clients
    };
    if origin.starts_with("vscode-") || origin.starts_with("tauri://") || origin == "null" {
        return true;
    }
    origin
        .strip_prefix("http://")
        .or_else(|| origin.strip_prefix("https://"))
        .is_some_and(is_loopback_host)
}

/// Header identifying an MCP session (set by us on `initialize`, echoed by clients).
pub const SESSION_HEADER: &str = "mcp-session-id";
/// Must match the version in the body of 2026-07-28+ requests.
const VERSION_HEADER: &str = "mcp-protocol-version";
const METHOD_HEADER: &str = "mcp-method";
const NAME_HEADER: &str = "mcp-name";

/// A 2026-07-28 request sent over HTTP by the agent itself. The stdio bridge
/// (which sends [`AppSpec::agent_header`](crate::AppSpec::agent_header)) is the MCP server towards its agent; its hop
/// to the viewer is internal and keeps the plain JSON-RPC conventions.
fn direct_stateless(agent_header: &str, headers: &HeaderMap, msg: &Value) -> bool {
    !headers.contains_key(agent_header)
        && msg.get("params").and_then(protocol::request_version)
            == Some(protocol::STATELESS_VERSION)
}

/// What `Mcp-Name` must carry for this request, if anything.
fn expected_name<'a>(method: &str, params: &'a Value) -> Option<&'a str> {
    let key = match method {
        "tools/call" | "prompts/get" => "name",
        "resources/read" => "uri",
        "tasks/get" | "tasks/update" | "tasks/cancel" => "taskId",
        _ => return None,
    };
    params.get(key).and_then(Value::as_str)
}

/// A header value, decoding the `=?base64?…?=` form.
fn decoded(value: &HeaderValue) -> Option<String> {
    use base64::Engine;
    let raw = value.to_str().ok()?;
    match raw
        .strip_prefix("=?base64?")
        .and_then(|r| r.strip_suffix("?="))
    {
        Some(b64) => {
            String::from_utf8(base64::engine::general_purpose::STANDARD.decode(b64).ok()?).ok()
        }
        None => Some(raw.to_owned()),
    }
}

/// Reject a request whose MCP headers don't match its body (`-32020`): the
/// version always when sent; for direct 2026-07-28 requests also a missing
/// `MCP-Protocol-Version`, `Mcp-Method` or `Mcp-Name`.
fn header_mismatch(agent_header: &str, headers: &HeaderMap, msg: &Value) -> Option<Response> {
    let params = msg.get("params")?;
    let body = protocol::request_version(params)?;
    let strict = direct_stateless(agent_header, headers, msg) && msg.get("id").is_some();
    let method = msg
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let mut checks = vec![(VERSION_HEADER, Some(body.to_owned()))];
    if strict {
        checks.push((METHOD_HEADER, Some(method.to_owned())));
        if let Some(name) = expected_name(method, params) {
            checks.push((NAME_HEADER, Some(name.to_owned())));
        }
    }
    let (header, problem) =
        checks
            .into_iter()
            .find_map(|(header, want)| match headers.get(header) {
                None if strict => Some((header, "is missing".to_owned())),
                None => None,
                Some(value) => {
                    let got = if header == NAME_HEADER {
                        decoded(value)
                    } else {
                        value.to_str().ok().map(str::to_owned)
                    };
                    (got != want).then(|| {
                        (
                            header,
                            format!(
                                "does not match the request body ({})",
                                want.unwrap_or_default()
                            ),
                        )
                    })
                }
            })?;
    let err = protocol::error_response(
        msg.get("id").cloned().unwrap_or(Value::Null),
        code::HEADER_MISMATCH,
        &format!("Header mismatch: {header} {problem}"),
        json!({ "header": header }),
    );
    Some((StatusCode::BAD_REQUEST, Json(err)).into_response())
}

/// HTTP status of a reply. Direct 2026-07-28 clients get `404` for an unknown
/// method and `400` for every other protocol error; otherwise only version and
/// header errors are `400`.
fn http_status(reply: &Value, direct: bool) -> StatusCode {
    match reply.pointer("/error/code").and_then(Value::as_i64) {
        Some(code::UNSUPPORTED_PROTOCOL_VERSION | code::HEADER_MISMATCH) => StatusCode::BAD_REQUEST,
        Some(code::METHOD_NOT_FOUND) if direct => StatusCode::NOT_FOUND,
        Some(_) if direct => StatusCode::BAD_REQUEST,
        _ => StatusCode::OK,
    }
}

async fn mcp_post<A: App>(
    State(server): State<Arc<McpServer<A>>>,
    headers: HeaderMap,
    Json(msg): Json<Value>,
) -> Response {
    let agent_header = server.app().spec().agent_header();
    let agent_header = agent_header.as_str();
    if let Some(resp) = header_mismatch(agent_header, &headers, &msg) {
        return resp;
    }
    // 2026-07-28 clients have no session: they name themselves in every request
    let meta_name = msg.get("params").and_then(protocol::client_name);
    let client = headers
        .get(SESSION_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned)
        .or_else(|| {
            let name = meta_name.as_deref()?;
            let id = format!("client:{name}");
            server.set_agent_name(&id, name);
            Some(id)
        });
    let client = client.as_deref();
    if let (Some(client), Some(name)) = (
        client,
        headers.get(agent_header).and_then(|v| v.to_str().ok()),
    ) {
        server.set_agent_name(client, name);
    }
    if let Value::Array(batch) = &msg {
        let mut out = Vec::new();
        for m in batch {
            out.extend(server.handle(client, m).await);
        }
        return if out.is_empty() {
            StatusCode::ACCEPTED.into_response()
        } else {
            Json(out).into_response()
        };
    }
    let is_init = msg.get("method").and_then(Value::as_str) == Some("initialize");
    let direct = direct_stateless(agent_header, &headers, &msg);
    match server.handle(client, &msg).await {
        None => StatusCode::ACCEPTED.into_response(),
        Some(reply) => {
            let status = http_status(&reply, direct);
            let mut resp = (status, Json(reply)).into_response();
            let id = uuid::Uuid::new_v4().to_string();
            if is_init && let Ok(value) = HeaderValue::from_str(&id) {
                // direct HTTP clients introduce themselves in `initialize`
                if let Some(name) = msg.get("params").and_then(protocol::client_name) {
                    server.set_agent_name(&id, &name);
                }
                resp.headers_mut().insert(SESSION_HEADER, value);
            }
            resp
        }
    }
}

#[cfg(test)]
mod tests {
    use axum::body::Body;
    use axum::routing::get;
    use futures_util::future::BoxFuture;
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    use super::*;
    use crate::AppSpec;
    use crate::app::CallCtx;
    use crate::protocol::STATELESS_VERSION;
    use crate::tasks;
    use crate::testkit::{EXAMPLE_SPEC, ExampleApp, ExampleDoc};

    fn router() -> Router {
        mcp_router(McpServer::new(ExampleApp::new()))
    }

    async fn send(app: &Router, req: axum::http::Request<Body>) -> (StatusCode, HeaderMap, Value) {
        let resp = app.clone().oneshot(req).await.unwrap();
        let status = resp.status();
        let headers = resp.headers().clone();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        (
            status,
            headers,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    fn rpc(body: &Value) -> axum::http::Request<Body> {
        axum::http::Request::post("/mcp")
            .header(header::HOST, "127.0.0.1:4747")
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(body.to_string()))
            .unwrap()
    }

    fn local(method: &str, uri: &str) -> axum::http::Request<Body> {
        axum::http::Request::builder()
            .method(method)
            .uri(uri)
            .header(header::HOST, "127.0.0.1:4747")
            .body(Body::empty())
            .unwrap()
    }

    #[test]
    fn loopback_detection() {
        for ok in [
            "127.0.0.1",
            "127.0.0.1:4747",
            "localhost:1",
            "[::1]:4747",
            "::1",
        ] {
            assert!(is_loopback_host(ok), "{ok}");
        }
        for bad in [
            "evil.com",
            "evil.com:4747",
            "127.0.0.1.evil.com",
            "localhost.evil.com:80",
        ] {
            assert!(!is_loopback_host(bad), "{bad}");
        }
    }

    #[tokio::test]
    async fn rejects_foreign_host_and_origin() {
        // the way an app adds its own routes: guarded like `/mcp`
        let api = Router::new().route("/api/status", get(|| async { "ok" }));
        let app = router().merge(api.layer(guard_layer()));

        for uri in ["/api/status", "/mcp"] {
            let mut req = local("GET", uri);
            req.headers_mut()
                .insert(header::HOST, HeaderValue::from_static("evil.com:4747"));
            assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN, "{uri}");

            let mut req = local("GET", uri);
            req.headers_mut()
                .insert("sec-fetch-site", HeaderValue::from_static("cross-site"));
            assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN, "{uri}");
        }
        assert_eq!(
            send(&app, local("GET", "/api/status")).await.0,
            StatusCode::OK
        );

        let mut req = rpc(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }));
        req.headers_mut()
            .insert(header::ORIGIN, HeaderValue::from_static("https://evil.com"));
        assert_eq!(send(&app, req).await.0, StatusCode::FORBIDDEN);

        let mut req = rpc(&json!({ "jsonrpc": "2.0", "id": 1, "method": "ping" }));
        req.headers_mut().insert(
            header::ORIGIN,
            HeaderValue::from_static("http://localhost:1420"),
        );
        assert_eq!(send(&app, req).await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn there_is_no_event_stream_and_no_session_to_end() {
        let app = router();
        let (st, ..) = send(&app, local("GET", "/mcp")).await;
        assert_eq!(st, StatusCode::METHOD_NOT_ALLOWED);
        let (st, ..) = send(&app, local("DELETE", "/mcp")).await;
        assert_eq!(st, StatusCode::OK);
    }

    #[tokio::test]
    async fn mcp_initialize_notification_and_batch() {
        let app = router();
        let (st, headers, body) = send(
            &app,
            rpc(&json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {} })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert!(headers.contains_key("mcp-session-id"));
        assert_eq!(body["result"]["serverInfo"]["name"], "example");

        let (st, ..) = send(
            &app,
            rpc(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" })),
        )
        .await;
        assert_eq!(st, StatusCode::ACCEPTED);

        let batch = json!([
            { "jsonrpc": "2.0", "id": 1, "method": "ping" },
            { "jsonrpc": "2.0", "method": "notifications/initialized" },
            { "jsonrpc": "2.0", "id": 2, "method": "tools/list" }
        ]);
        let (_, _, body) = send(&app, rpc(&batch)).await;
        assert_eq!(body.as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn agents_are_named_from_initialize_and_meta() {
        let server = McpServer::new(ExampleApp::new());
        let app = mcp_router(server.clone());
        let init = json!({ "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "clientInfo": { "name": "codex", "version": "1" } } });
        let (_, headers, _) = send(&app, rpc(&init)).await;
        let session = headers[SESSION_HEADER].to_str().unwrap();
        assert_eq!(server.agent_name(Some(session)).as_deref(), Some("codex"));

        let mut ping = stateless(json!(2), "tools/list", json!({}));
        ping["params"]["_meta"]["io.modelcontextprotocol/clientInfo"] =
            json!({ "name": "claude-code", "version": "1" });
        let headers = [
            ("mcp-protocol-version", STATELESS_VERSION),
            ("mcp-method", "tools/list"),
        ];
        let (st, ..) = send(&app, with_headers(&ping, &headers)).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(
            server.agent_name(Some("client:claude-code")).as_deref(),
            Some("claude-code")
        );
    }

    fn stateless(id: Value, method: &str, params: Value) -> Value {
        let mut params = params;
        params["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion": STATELESS_VERSION,
            tasks::META_CAPABILITIES: {},
        });
        json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params })
    }

    fn with_headers(body: &Value, headers: &[(&'static str, &str)]) -> axum::http::Request<Body> {
        let mut req = rpc(body);
        for (name, value) in headers {
            req.headers_mut()
                .insert(*name, HeaderValue::from_str(value).unwrap());
        }
        req
    }

    #[tokio::test]
    async fn direct_stateless_requests_must_carry_matching_mcp_headers() {
        let app = router();
        let list = stateless(json!(1), "tools/list", json!({}));
        let version = ("mcp-protocol-version", STATELESS_VERSION);

        let (st, _, body) = send(
            &app,
            with_headers(&list, &[version, ("mcp-method", "tools/list")]),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{body}");

        for headers in [
            vec![version],
            vec![("mcp-method", "tools/list")],
            vec![version, ("mcp-method", "prompts/list")],
        ] {
            let (st, _, body) = send(&app, with_headers(&list, &headers)).await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{headers:?}");
            assert_eq!(body["error"]["code"], code::HEADER_MISMATCH, "{headers:?}");
        }

        // Mcp-Name, also in its base64 form
        let call = stateless(json!(2), "tools/call", json!({ "name": "nope" }));
        let base = [version, ("mcp-method", "tools/call")];
        let (st, _, body) = send(&app, with_headers(&call, &base)).await;
        assert_eq!(
            (st, &body["error"]["code"]),
            (StatusCode::BAD_REQUEST, &json!(code::HEADER_MISMATCH))
        );
        let (st, _, body) = send(
            &app,
            with_headers(
                &call,
                &[base[0], base[1], ("mcp-name", "=?base64?bm9wZQ==?=")],
            ),
        )
        .await;
        // headers match; the unknown tool itself is the error
        assert_eq!(
            (st, &body["error"]["code"]),
            (StatusCode::BAD_REQUEST, &json!(code::INVALID_PARAMS))
        );
    }

    #[tokio::test]
    async fn direct_stateless_errors_use_http_status_codes() {
        let app = router();
        let version = ("mcp-protocol-version", STATELESS_VERSION);
        let unknown = stateless(json!(1), "nope/nope", json!({}));
        let (st, _, body) = send(
            &app,
            with_headers(&unknown, &[version, ("mcp-method", "nope/nope")]),
        )
        .await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        assert_eq!(body["error"]["code"], code::METHOD_NOT_FOUND);

        let get = stateless(json!(2), "tasks/get", json!({ "taskId": "x" }));
        let (st, _, body) = send(
            &app,
            with_headers(
                &get,
                &[version, ("mcp-method", "tasks/get"), ("mcp-name", "x")],
            ),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(
            body["error"]["code"],
            code::MISSING_REQUIRED_CLIENT_CAPABILITY
        );
    }

    #[tokio::test]
    async fn the_bridge_hop_keeps_plain_json_rpc() {
        let app = router();
        let unknown = stateless(json!(1), "nope/nope", json!({}));
        let (st, _, body) = send(
            &app,
            with_headers(&unknown, &[("x-example-agent", "opencode")]),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(body["error"]["code"], code::METHOD_NOT_FOUND);
    }

    /// The example app under pdfnotator's name.
    struct Renamed(Arc<ExampleApp>);

    static PDFNOTATOR: AppSpec = AppSpec {
        name: "pdfnotator",
        ..EXAMPLE_SPEC
    };

    impl App for Renamed {
        type Doc = ExampleDoc;

        fn spec(&self) -> &'static AppSpec {
            &PDFNOTATOR
        }

        fn resolve(&self, path: Option<&str>) -> Result<Arc<ExampleDoc>, String> {
            self.0.resolve(path)
        }

        fn reopen<'a>(
            &'a self,
            path: &'a str,
        ) -> BoxFuture<'a, Result<Option<Arc<ExampleDoc>>, String>> {
            self.0.reopen(path)
        }

        fn documents(&self) -> Vec<Arc<ExampleDoc>> {
            self.0.documents()
        }

        fn call<'a>(
            &'a self,
            ctx: CallCtx<'a>,
            name: &'a str,
            args: Value,
        ) -> BoxFuture<'a, Result<Vec<Value>, String>> {
            self.0.call(ctx, name, args)
        }
    }

    /// Installed bridges keep running across app updates: the header they
    /// send must stay the one that marks the bridge hop.
    #[tokio::test]
    async fn bridges_of_older_versions_are_still_recognised() {
        let server = McpServer::new(Arc::new(Renamed(ExampleApp::new())));
        let app = mcp_router(server.clone());
        let list = stateless(json!(1), "tools/list", json!({}));

        let headers = [
            ("x-pdfnotator-agent", "opencode"),
            ("mcp-session-id", "bridge-1"),
        ];
        let (st, _, body) = send(&app, with_headers(&list, &headers)).await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(body["error"].is_null(), "{body}");
        assert_eq!(
            server.agent_name(Some("bridge-1")).as_deref(),
            Some("opencode")
        );

        // a bridge that does not know its agent's name yet sends the header empty
        let headers = [("x-pdfnotator-agent", ""), ("mcp-session-id", "bridge-2")];
        let (st, _, body) = send(&app, with_headers(&list, &headers)).await;
        assert_eq!(st, StatusCode::OK, "{body}");
        assert!(body["error"].is_null(), "{body}");

        // without it the request counts as direct and needs the `Mcp-*` headers
        let (st, _, body) = send(&app, rpc(&list)).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(body["error"]["code"], code::HEADER_MISMATCH);
    }
}
