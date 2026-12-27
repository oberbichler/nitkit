//! Model Context Protocol (JSON-RPC 2.0) basics, transport independent:
//! versions, requests, responses and the checks every request passes before it
//! reaches a handler.

use serde_json::{Value, json};

use crate::{AppSpec, tasks};

/// Protocol revisions this server speaks, newest first.
pub const PROTOCOL_VERSIONS: &[&str] = &[
    STATELESS_VERSION,
    "2025-11-25",
    "2025-06-18",
    "2025-03-26",
    "2024-11-05",
];
/// Revisions negotiated with `initialize` (all before 2026-07-28).
const INITIALIZE_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];
/// Revision used when the client asks for one we don't know.
const FALLBACK_VERSION: &str = "2025-06-18";
/// From this revision on there is no `initialize`: every request names its
/// version, client and capabilities in `_meta`, and results carry `resultType`.
pub const STATELESS_VERSION: &str = "2026-07-28";
const META_VERSION: &str = "io.modelcontextprotocol/protocolVersion";
const META_CLIENT: &str = "io.modelcontextprotocol/clientInfo";
pub(crate) const META_SERVER: &str = "io.modelcontextprotocol/serverInfo";

/// JSON-RPC error codes.
pub mod code {
    pub const PARSE_ERROR: i64 = -32700;
    pub const INVALID_REQUEST: i64 = -32600;
    pub const METHOD_NOT_FOUND: i64 = -32601;
    pub const INVALID_PARAMS: i64 = -32602;
    pub const HEADER_MISMATCH: i64 = -32020;
    pub const MISSING_REQUIRED_CLIENT_CAPABILITY: i64 = -32021;
    pub const UNSUPPORTED_PROTOCOL_VERSION: i64 = -32022;
}

/// Result of a JSON-RPC method: a result value or `(code, message)`.
pub type RpcResult = Result<Value, (i64, String)>;

/// Build a JSON-RPC response object.
#[must_use]
pub fn response(id: Value, result: RpcResult) -> Value {
    match result {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err((code, message)) => {
            json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message } })
        }
    }
}

/// A JSON-RPC error response with `data`.
#[must_use]
pub fn error_response(id: Value, code: i64, message: &str, data: Value) -> Value {
    json!({ "jsonrpc": "2.0", "id": id, "error": { "code": code, "message": message, "data": data } })
}

/// The protocol version a 2026-07-28+ request names in its `_meta`.
#[must_use]
pub fn request_version(params: &Value) -> Option<&str> {
    params.get("_meta")?.get(META_VERSION)?.as_str()
}

/// A request as far as routing is concerned.
#[derive(Debug)]
pub struct Request {
    pub id: Value,
    pub method: String,
    pub params: Value,
}

impl Request {
    /// Parse a message. Returns `None` for notifications and responses (no reply needed).
    #[must_use]
    pub fn parse(msg: &Value) -> Option<Self> {
        let id = msg.get("id")?.clone();
        let method = msg.get("method")?.as_str()?.to_owned();
        let params = msg.get("params").cloned().unwrap_or_else(|| json!({}));
        Some(Self { id, method, params })
    }
}

/// The agent's display name (`clientInfo.title`, else `clientInfo.name`) from
/// `initialize` params or, since 2026-07-28, any request's `_meta`; reduced to
/// printable ASCII so it fits in a header.
#[must_use]
pub fn client_name(params: &Value) -> Option<String> {
    let info = params
        .get("clientInfo")
        .or_else(|| params.get("_meta")?.get(META_CLIENT))?;
    let raw = ["title", "name"]
        .iter()
        .filter_map(|k| info.get(*k).and_then(Value::as_str))
        .find(|s| !s.trim().is_empty())?;
    let name: String = raw
        .chars()
        .filter(|c| c.is_ascii_graphic() || *c == ' ')
        .take(60)
        .collect();
    let name = name.trim();
    (!name.is_empty()).then(|| name.to_owned())
}

/// The revision `initialize` answers with when the client asks for `requested`.
#[must_use]
pub fn negotiate_version(requested: &str) -> &'static str {
    INITIALIZE_VERSIONS
        .iter()
        .find(|v| **v == requested)
        .copied()
        .unwrap_or(FALLBACK_VERSION)
}

/// The server capabilities, for `initialize` and `server/discover`.
#[must_use]
pub fn capabilities() -> Value {
    json!({
        "tools": { "listChanged": false },
        "prompts": { "listChanged": false },
        "extensions": { tasks::EXTENSION: {} },
    })
}

/// `-32022` if the request names a protocol version we don't speak.
#[must_use]
pub fn version_error(req: &Request) -> Option<Value> {
    let requested = request_version(&req.params)?;
    if PROTOCOL_VERSIONS.contains(&requested) {
        return None;
    }
    Some(error_response(
        req.id.clone(),
        code::UNSUPPORTED_PROTOCOL_VERSION,
        "Unsupported protocol version",
        json!({ "supported": PROTOCOL_VERSIONS, "requested": requested }),
    ))
}

/// `-32600` for a request with `"id": null`, `-32602` for a 2026-07-28
/// request without `clientCapabilities` in `_meta` or a call of an unknown tool.
#[must_use]
pub fn invalid(spec: &AppSpec, req: &Request) -> Option<Value> {
    let error = |code, message: String| Some(response(req.id.clone(), Err((code, message))));
    if req.id.is_null() {
        // error responses carry no id when the request's id is unusable
        return Some(json!({ "jsonrpc": "2.0", "error": {
            "code": code::INVALID_REQUEST, "message": "request id must not be null" } }));
    }
    if request_version(&req.params) == Some(STATELESS_VERSION)
        && !req
            .params
            .pointer("/_meta")
            .and_then(|m| m.get(tasks::META_CAPABILITIES))
            .is_some_and(Value::is_object)
    {
        return error(
            code::INVALID_PARAMS,
            format!("_meta is missing {}", tasks::META_CAPABILITIES),
        );
    }
    if req.method == "tools/call" {
        let name = req.params.get("name").and_then(Value::as_str);
        if !name.is_some_and(|n| spec.has_tool(n)) {
            return error(
                code::INVALID_PARAMS,
                format!("unknown tool: {}", name.unwrap_or("(none)")),
            );
        }
    }
    None
}

/// How long clients may cache list results (they only change with an update).
const LIST_TTL_MS: u64 = 3_600_000;

/// Build the response; 2026-07-28 results carry `resultType` and the server's
/// identity in `_meta`, and list results the cache hints `ttlMs` and
/// `cacheScope` (required by clients that validate strictly, e.g. opencode).
#[must_use]
pub fn reply(spec: &AppSpec, req: &Request, result: RpcResult) -> Value {
    let stateless = request_version(&req.params) == Some(STATELESS_VERSION);
    let result = result.map(|mut v| {
        if stateless && let Some(obj) = v.as_object_mut() {
            obj.entry("resultType").or_insert_with(|| "complete".into());
            if let Some(meta) = obj
                .entry("_meta")
                .or_insert_with(|| json!({}))
                .as_object_mut()
            {
                meta.entry(META_SERVER)
                    .or_insert_with(|| spec.server_info());
            }
            let scope = match req.method.as_str() {
                // the tool list depends on the client's capabilities (tasks)
                "tools/list" => Some("private"),
                "prompts/list" | "resources/list" | "resources/templates/list" => Some("public"),
                _ => None,
            };
            if let Some(scope) = scope {
                obj.entry("ttlMs").or_insert_with(|| LIST_TTL_MS.into());
                obj.entry("cacheScope").or_insert_with(|| scope.into());
            }
        }
        v
    });
    response(req.id.clone(), result)
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::spec::test_support::test_spec;
    use crate::tasks;

    fn meta() -> Value {
        json!({
            "io.modelcontextprotocol/protocolVersion": STATELESS_VERSION,
            "io.modelcontextprotocol/clientInfo": { "name": "claude-code", "version": "1" },
            tasks::META_CAPABILITIES: {},
        })
    }

    fn request(method: &str, params: Value) -> Request {
        Request::parse(&json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }))
            .unwrap()
    }

    /// The error a request gets before it reaches any handler.
    fn rejection(msg: Value) -> Option<Value> {
        let req = Request::parse(&msg).unwrap();
        version_error(&req).or_else(|| invalid(test_spec(), &req))
    }

    #[test]
    fn reads_the_client_name() {
        let named = |info: Value| client_name(&json!({ "clientInfo": info }));
        assert_eq!(
            named(json!({ "name": "copilot", "title": "GitHub Copilot" })).as_deref(),
            Some("GitHub Copilot")
        );
        assert_eq!(
            named(json!({ "name": "claude-code" })).as_deref(),
            Some("claude-code")
        );
        assert_eq!(
            named(json!({ "name": "Visual Studio Code ✓" })).as_deref(),
            Some("Visual Studio Code")
        );
        assert_eq!(named(json!({ "name": " " })), None);
        assert_eq!(client_name(&json!({})), None);
        assert_eq!(
            client_name(&json!({ "_meta": meta() })).as_deref(),
            Some("claude-code")
        );
    }

    #[test]
    fn negotiates_protocol_version() {
        assert_eq!(negotiate_version("2025-03-26"), "2025-03-26");
        assert_eq!(negotiate_version("1999-01-01"), FALLBACK_VERSION);
        assert_eq!(negotiate_version(""), FALLBACK_VERSION);
        // initialize-based clients never get the stateless revision
        assert_eq!(negotiate_version(STATELESS_VERSION), FALLBACK_VERSION);
    }

    #[test]
    fn advertises_tools_prompts_and_tasks() {
        let caps = capabilities();
        assert!(caps["tools"].is_object());
        assert!(caps["prompts"].is_object());
        assert!(caps["extensions"][tasks::EXTENSION].is_object());
    }

    #[test]
    fn notifications_and_responses_are_not_requests() {
        assert!(
            Request::parse(&json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }))
                .is_none()
        );
        assert!(Request::parse(&json!({ "jsonrpc": "2.0", "id": 1, "result": {} })).is_none());
    }

    #[test]
    fn list_results_carry_cache_hints_for_stateless_clients() {
        for (method, scope) in [
            ("tools/list", "private"),
            ("prompts/list", "public"),
            ("resources/list", "public"),
            ("resources/templates/list", "public"),
        ] {
            let req = request(method, json!({ "_meta": meta() }));
            let r = reply(test_spec(), &req, Ok(json!({})));
            assert_eq!(r["result"]["resultType"], "complete", "{method}");
            assert_eq!(r["result"]["ttlMs"], LIST_TTL_MS, "{method}");
            assert_eq!(r["result"]["cacheScope"], scope, "{method}");
        }
        // older clients' results stay as they were
        let r = reply(
            test_spec(),
            &request("tools/list", json!({})),
            Ok(json!({})),
        );
        assert_eq!(r["result"], json!({}));
    }

    #[test]
    fn rejects_unknown_protocol_versions() {
        let req = request(
            "tools/list",
            json!({ "_meta": { "io.modelcontextprotocol/protocolVersion": "2099-01-01" } }),
        );
        let r = version_error(&req).unwrap();
        assert_eq!(r["error"]["code"], code::UNSUPPORTED_PROTOCOL_VERSION);
        assert_eq!(r["error"]["data"]["requested"], "2099-01-01");
    }

    #[test]
    fn rejects_malformed_requests_without_the_viewer() {
        let r = rejection(json!({ "jsonrpc": "2.0", "id": null, "method": "tools/list" })).unwrap();
        assert_eq!(r["error"]["code"], code::INVALID_REQUEST);
        assert!(r.get("id").is_none(), "{r}");

        let mut no_caps = meta();
        no_caps
            .as_object_mut()
            .unwrap()
            .remove(tasks::META_CAPABILITIES);
        let r = rejection(
            json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": { "_meta": no_caps } }),
        )
        .unwrap();
        assert_eq!(r["error"]["code"], code::INVALID_PARAMS, "{r}");

        for params in [
            json!({ "name": "nope" }),
            json!({}),
            json!({ "name": "nope", "_meta": meta() }),
        ] {
            let r = rejection(
                json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": params }),
            )
            .unwrap();
            assert_eq!(r["error"]["code"], code::INVALID_PARAMS, "{r}");
        }
        // known tools and older clients without _meta go on to the viewer
        for name in ["open_test", "viewer_status"] {
            let call = json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": { "name": name } });
            assert!(rejection(call).is_none(), "{name}");
        }
    }

    #[test]
    fn stateless_results_name_the_server() {
        let req = request("prompts/list", json!({ "_meta": meta() }));
        let r = reply(test_spec(), &req, Ok(json!({ "prompts": [] })));
        assert_eq!(r["result"]["_meta"][META_SERVER]["name"], "testapp");
        let r = reply(
            test_spec(),
            &request("prompts/list", json!({})),
            Ok(json!({})),
        );
        assert!(r["result"].get("_meta").is_none());
    }
}
