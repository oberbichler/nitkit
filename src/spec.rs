//! The static description of an app: everything the core needs to know about
//! it that does not change at runtime.

use serde_json::{Value, json};

use crate::{RpcResult, tasks};

/// The standard tool that blocks until the user comments.
pub const WAIT_TOOL: &str = "wait_for_feedback";

/// An app built on the core.
#[derive(Debug, Clone, Copy)]
pub struct AppSpec {
    /// `serverInfo.name`, also used in file and header names.
    pub name: &'static str,
    /// Display name.
    pub title: &'static str,
    /// The app's `CARGO_PKG_VERSION`.
    pub version: &'static str,
    /// Port of the local HTTP server.
    pub default_port: u16,
    /// `{env_prefix}_PORT` overrides the port.
    pub env_prefix: &'static str,
    /// Environment variables passed on to a viewer the bridge starts.
    pub forward_env: &'static [&'static str],
    pub policy: ToolPolicy,
    pub texts: Texts,
    /// Definitions of the app's own tools (`open_X`, …) as a JSON array.
    pub app_tools: fn() -> Value,
}

/// How the bridge treats the app's tools.
#[derive(Debug, Clone, Copy)]
pub struct ToolPolicy {
    /// The tool that starts a viewer the user has closed.
    pub open_tool: &'static str,
    /// Tools with a long timeout, besides the blocking wait and the open tool,
    /// which always has one: opening may take long (launch the app, first
    /// compile).
    pub long_timeout: &'static [&'static str],
    /// Tools that may be repeated after a connection error.
    pub retry_safe: &'static [&'static str],
}

/// The texts agents see.
#[derive(Debug, Clone, Copy)]
pub struct Texts {
    pub instructions: &'static str,
    /// The `prompts` of `prompts/list`.
    pub prompts: fn() -> Value,
    /// `prompts/get`.
    pub get_prompt: fn(&Value) -> RpcResult,
    /// Descriptions of the standard tools.
    pub wait_description: &'static str,
    pub get_comments_description: &'static str,
    pub reply_description: &'static str,
    pub status_description: &'static str,
}

impl AppSpec {
    /// Check what the compiler cannot: `name` is lowercase `[a-z0-9-]+` (it
    /// goes into header and file names), `app_tools` returns an array of named
    /// tools and the open tool is one of them. Call it in a test of the app.
    pub fn validate(&self) -> Result<(), String> {
        let name = self.name;
        if name.is_empty()
            || !name
                .chars()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
        {
            return Err(format!("name {name:?} must be lowercase [a-z0-9-]+"));
        }
        let Value::Array(tools) = (self.app_tools)() else {
            return Err("app_tools must return an array".into());
        };
        if let Some(tool) = tools.iter().find(|t| !t["name"].is_string()) {
            return Err(format!("app tool without a name: {tool}"));
        }
        let open_tool = self.policy.open_tool;
        if !tools.iter().any(|t| t["name"] == open_tool) {
            return Err(format!("the open tool {open_tool} is not among app_tools"));
        }
        Ok(())
    }

    /// The port from `{env_prefix}_PORT`, else the default.
    #[must_use]
    pub fn port(&self) -> u16 {
        self.port_from(std::env::var(self.port_env_var()).ok().as_deref())
    }

    fn port_env_var(&self) -> String {
        format!("{}_PORT", self.env_prefix)
    }

    fn port_from(&self, value: Option<&str>) -> u16 {
        value.and_then(|p| p.parse().ok()).unwrap_or(self.default_port)
    }

    /// The HTTP header in which the bridge names the agent.
    #[must_use]
    pub fn agent_header(&self) -> String {
        format!("x-{}-agent", self.name)
    }

    /// The `serverInfo` object.
    #[must_use]
    pub fn server_info(&self) -> Value {
        json!({ "name": self.name, "title": self.title, "version": self.version })
    }

    /// `tools/list` for this request: the app's tools, then the standard ones.
    /// Clients that declare the Tasks extension always get `wait_for_feedback`
    /// as a task, so it is marked `taskSupport: "required"` for them: Copilot
    /// CLI only accepts a task result for tools marked that way. Everyone else
    /// sees the plain tool.
    #[must_use]
    pub fn tool_definitions(&self, params: &Value) -> Value {
        let mut tools = self.all_tools();
        if tasks::declared(params)
            && let Some(wait) = tools.iter_mut().find(|t| t["name"] == WAIT_TOOL)
        {
            wait["execution"] = json!({ "taskSupport": "required" });
        }
        Value::Array(tools)
    }

    /// Whether a tool of this name exists.
    #[must_use]
    pub fn has_tool(&self, name: &str) -> bool {
        self.all_tools().iter().any(|t| t["name"] == name)
    }

    fn all_tools(&self) -> Vec<Value> {
        let app_tools = (self.app_tools)();
        debug_assert!(app_tools.is_array(), "app_tools must return an array");
        let mut tools = match app_tools {
            Value::Array(tools) => tools,
            _ => Vec::new(),
        };
        tools.extend(self.standard_tools());
        tools
    }

    /// The tools every app has.
    fn standard_tools(&self) -> [Value; 4] {
        let Self { name, texts, .. } = self;
        let path_param = format!("Document path, as returned by {}", self.policy.open_tool);
        [
            json!({
                "name": WAIT_TOOL,
                "title": format!("Wait for {name} feedback"),
                "description": texts.wait_description,
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": path_param },
                        "timeout_seconds": {
                            "type": "integer",
                            "minimum": 0,
                            "description": "Max wait in seconds (default 50; 0 = only fetch queued comments)"
                        }
                    },
                    "required": ["path"]
                },
                "annotations": { "readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false }
            }),
            json!({
                "name": "get_comments",
                "title": "Comment details",
                "description": texts.get_comments_description,
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "ids": { "type": "array", "items": { "type": "string" }, "description": "Comment ids, e.g. [\"c3\"]" },
                        "path": { "type": "string", "description": path_param }
                    },
                    "required": ["ids", "path"]
                },
                "annotations": { "readOnlyHint": true, "openWorldHint": false }
            }),
            json!({
                "name": "reply",
                "title": format!("Reply in {name}"),
                "description": texts.reply_description,
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "path": { "type": "string", "description": path_param },
                        "message": { "type": "string", "description": "One line, e.g. what you changed" },
                        "resolved_ids": { "type": "array", "items": { "type": "string" } }
                    },
                    "required": ["path", "message"]
                },
                "annotations": { "readOnlyHint": false, "destructiveHint": false, "idempotentHint": false, "openWorldHint": false }
            }),
            json!({
                "name": "viewer_status",
                "title": format!("{name} status"),
                "description": texts.status_description,
                "inputSchema": {
                    "type": "object",
                    "properties": { "path": { "type": "string", "description": path_param } }
                },
                "annotations": { "readOnlyHint": true, "openWorldHint": false }
            }),
        ]
    }
}

#[cfg(test)]
pub(crate) mod test_support {
    use serde_json::{Value, json};

    use crate::protocol::code;
    use crate::{AppSpec, RpcResult, Texts, ToolPolicy};

    fn app_tools() -> Value {
        json!([{
            "name": "open_test",
            "title": "Open in testapp",
            "description": "Open a test document.",
            "inputSchema": {
                "type": "object",
                "properties": { "path": { "type": "string", "description": "Path of the document" } },
                "required": ["path"]
            }
        }])
    }

    fn prompts() -> Value {
        json!([])
    }

    fn get_prompt(params: &Value) -> RpcResult {
        params
            .get("name")
            .map(|_| json!({}))
            .ok_or_else(|| (code::INVALID_PARAMS, "missing name".to_owned()))
    }

    static SPEC: AppSpec = AppSpec {
        name: "testapp",
        title: "TestApp",
        version: "1.2.3",
        default_port: 4799,
        env_prefix: "TESTAPP",
        forward_env: &[],
        policy: ToolPolicy {
            open_tool: "open_test",
            long_timeout: &["open_test"],
            retry_safe: &["viewer_status"],
        },
        texts: Texts {
            instructions: "Test instructions.",
            prompts,
            get_prompt,
            wait_description: "Wait.",
            get_comments_description: "Details.",
            reply_description: "Reply.",
            status_description: "Status.",
        },
        app_tools,
    };

    pub(crate) fn test_spec() -> &'static AppSpec {
        &SPEC
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::test_support::test_spec;
    use crate::{AppSpec, ToolPolicy};

    fn names(tools: &Value) -> Vec<&str> {
        tools
            .as_array()
            .unwrap()
            .iter()
            .map(|t| t["name"].as_str().unwrap())
            .collect()
    }

    #[test]
    fn specs_are_validated() {
        assert_eq!(test_spec().validate(), Ok(()));
        assert_eq!(crate::testkit::EXAMPLE_SPEC.validate(), Ok(()));
        for name in ["", "PDFnotator", "my app", "a_b", "x/y"] {
            let spec = AppSpec { name, ..*test_spec() };
            assert!(spec.validate().unwrap_err().contains("lowercase"), "{name:?}");
        }
        let spec = AppSpec {
            app_tools: || json!({ "name": "open_test" }),
            ..*test_spec()
        };
        assert_eq!(spec.validate(), Err("app_tools must return an array".into()));
        let spec = AppSpec {
            app_tools: || json!([{ "description": "no name" }]),
            ..*test_spec()
        };
        assert!(
            spec.validate()
                .unwrap_err()
                .starts_with("app tool without a name")
        );
        let spec = AppSpec {
            policy: ToolPolicy {
                open_tool: "open_other",
                ..test_spec().policy
            },
            ..*test_spec()
        };
        assert_eq!(
            spec.validate(),
            Err("the open tool open_other is not among app_tools".into())
        );
    }

    #[test]
    fn spec_port_reads_the_prefixed_env_var() {
        let spec = test_spec();
        assert_eq!(spec.port_env_var(), "TESTAPP_PORT");
        assert_eq!(spec.port_from(Some("5001")), 5001);
        assert_eq!(spec.port_from(None), 4799);
        assert_eq!(spec.port_from(Some("not a port")), 4799);
    }

    #[test]
    fn identifies_the_app() {
        let spec = test_spec();
        assert_eq!(spec.agent_header(), "x-testapp-agent");
        assert_eq!(
            spec.server_info(),
            json!({ "name": "testapp", "title": "TestApp", "version": "1.2.3" })
        );
    }

    #[test]
    fn lists_tools_with_schemas() {
        let spec = test_spec();
        let tools = spec.tool_definitions(&json!({}));
        assert_eq!(
            names(&tools),
            [
                "open_test",
                "wait_for_feedback",
                "get_comments",
                "reply",
                "viewer_status"
            ]
        );
        for tool in tools.as_array().unwrap() {
            assert_eq!(tool["inputSchema"]["type"], "object", "{tool}");
        }
        for name in names(&tools) {
            assert!(spec.has_tool(name), "{name}");
        }
        assert!(!spec.has_tool("nope"));
    }

    #[test]
    fn standard_tools_carry_the_apps_texts() {
        let tools = test_spec().tool_definitions(&json!({}));
        assert_eq!(tools[1]["title"], "Wait for testapp feedback");
        assert_eq!(tools[1]["description"], "Wait.");
        assert_eq!(
            tools[1]["inputSchema"]["properties"]["path"]["description"],
            "Document path, as returned by open_test"
        );
        assert_eq!(tools[2]["description"], "Details.");
        assert_eq!(tools[3]["title"], "Reply in testapp");
        assert_eq!(tools[3]["description"], "Reply.");
        assert_eq!(tools[4]["title"], "testapp status");
        assert_eq!(tools[4]["description"], "Status.");
    }
}
