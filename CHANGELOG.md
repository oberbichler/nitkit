# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project follows
[Semantic Versioning](https://semver.org/).

## [Unreleased]

## [0.1.0] - 2026-12-27

### Added

- MCP server core up to protocol revision 2026-07-28: version negotiation, `server/discover`, tools, prompts, MCP
  tasks for long waits, cancellation and agent names
- Streamable HTTP endpoint on `/mcp` that only serves local clients; `mcp_router(server, app_routes)` guards the app's
  own routes the same way, `guard_layer` is there for routes added outside of it
- stdio bridge (`--mcp`) that answers static requests itself, starts the app on demand, leaves it closed after the
  user closed it and answers for tasks lost with it
- Standard tools `wait_for_feedback`, `reply`, `get_comments` and `viewer_status`; a timed-out wait the app adds
  nothing to tells the agent to keep waiting (`text::keep_waiting_note`)
- Review channel per document: queued comments, one listening agent at a time, nothing lost when a result does not
  arrive, the request goes away or rendering the comments panics
- `AppSpec`, `App` and `Doc` as the interface of an app, with `BoxFuture` re-exported and `AppSpec::validate` for the
  app's tests; events to the UI, with `tauri::AppHandle` behind the `tauri` feature
- stdio bridge: the open tool always has the long timeout, whether `ToolPolicy::long_timeout` lists it or not
- Path helpers for agent-supplied paths, marker and lock files
- Example app and `testkit::assert_conformance` (checks results against the official MCP 2026-07-28 JSON schema)
  behind the `testkit` feature
- Conformance tests against that schema, benchmarks and a CI job for the minimum supported Rust version (1.92)

### Fixed

- On Windows the open tool starts the viewer again: a closed port there ends in a connect timeout instead of a refusal, which the bridge took for a busy viewer.
