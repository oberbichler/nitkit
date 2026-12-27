# notator-core

Shared core of the notator apps – Tauri apps in which a human annotates a document and an AI agent waits for the
comments via MCP, changes the document and replies. It holds everything about MCP and that agent loop which does not
depend on the document type, so that fixes and new protocol versions are made only once and a new app can be set up
quickly.

Status: skeleton. The code is being extracted from pdfnotator; see [docs/design.md](docs/design.md) (German).

## Usage

```toml
[dependencies]
notator-core = { git = "https://github.com/oberbichler/notator-core", tag = "v0.1.0" }
```

The repository and the tag are not published yet. Until then, use a path dependency on a local checkout.

| Feature   | Adds                                                        |
| --------- | ----------------------------------------------------------- |
| `tauri`   | `tauri::AppHandle` as an event sink                         |
| `testkit` | An example app for the tests of the core and of the apps    |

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
cargo clippy --all-targets --all-features -- -D warnings
cargo test --all-features
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --document-private-items
```

On Linux, `--all-features` needs Tauri's system packages (see [the CI workflow](.github/workflows/ci.yml)).

## License

[ISC](LICENSE)
