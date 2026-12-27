# notator-core – gemeinsamer Kern für die Notator-Programme

Stand: 2026-12-27

## Absicht und Warum

Es gibt mehrere Notator-Programme – pdfnotator, drawionotator, codenotator,
slidenotator, weitere sind denkbar. Alle sind Tauri-2-Apps, in denen ein Mensch
ein Dokument kommentiert und ein KI-Agent über MCP auf die Kommentare wartet,
das Dokument ändert und antwortet. Die Agent-Anbindung ist in allen per Kopie
entstanden (drawionotator gegenüber pdfnotator: `mcp/tasks.rs` 98 %,
`bridge.rs` 94 %, `mcp/mod.rs` 91 % gleiche Zeilen) und läuft auseinander:
Der opencode-Fix (pdfnotator #41) und die MCP-2026-07-28-Konformität (#45) gibt
es nur in pdfnotator; slidenotator spricht 2026-07-28 noch gar nicht.

Ziel des Nutzers, wörtlich priorisiert:

1. Fixes und neue MCP-Versionen nur einmal machen.
2. Ein neues Programm schnell aufsetzen können.

pdfnotator soll dabei die ausgereifteste KI-Anbindung behalten – der Kern
entsteht aus pdfnotator und ist damit mindestens so gut wie pdfnotator heute.

## Ziele

- Ein Rust-Crate `notator-core` enthält alles, was mit MCP und der Agent-Schleife
  zu tun hat und nicht vom Dokumenttyp abhängt (Liste unten).
- Ein MCP-Fix oder eine neue Protokollversion ist eine Änderung im Kern plus eine
  Versionsanhebung pro Programm – kein Nachbauen.
- Der Schema-Konformitätstest (heute `pdfnotator/src-tauri/src/mcp/conformance.rs`)
  läuft im Kern gegen eine Beispiel-App und sichert so jede App ab, die den Kern nutzt.
- Ein neues Programm entsteht aus einer Vorlage, die den Kern schon nutzt und
  ein lauffähiges Minimalprogramm mit den fünf Standard-Tools enthält.
- pdfnotator und drawionotator laufen nach der Migration auf dem Kern, ohne
  sichtbare Änderung für Nutzer. Agent-Texte dürfen sich ändern, wo ein Test
  die andere Fassung als besser zeigt (siehe Abweichungen); drawionotator
  bekommt die Fixes aus #41/#45.

## Nicht-Ziele

- Keine gemeinsame Oberfläche (TypeScript-Frontend: Composer, Kommentarleiste,
  Skizzen). Kann später ein eigenes npm-Paket werden; nicht Teil dieses Projekts.
- Kein Monorepo; die Programme bleiben eigene Repos mit eigenen Releases,
  Versionsnummern, Homebrew-/Scoop-Einträgen.
- Keine neuen Funktionen in diesem Projekt (keine Ressourcen, kein SyncTeX,
  kein `structuredContent`) – nur Extraktion und Vereinheitlichung.
- codenotator und slidenotator werden in diesem Projekt nicht migriert (siehe
  Reihenfolge); der Kern soll sie aber nicht ausschließen.

## Anti-Ziele (wäre ein Fehlschlag, auch wenn es technisch läuft)

- Der Kern kennt Dokumenttypen (PDF, Typst, draw.io) oder `FeedbackItem`-Felder.
- pdfnotator verliert Funktionalität oder Robustheit, z. B. das Zurücklegen
  nicht abgeholter Kommentare, die Task-Fallbacks für Clients ohne Tasks, das
  Verhalten bei vom Nutzer geschlossenem Viewer.
- Ein Programm muss den Kern forken, um ein abweichendes Tool (z. B.
  `open_diagram` statt `open_pdf`) oder eine eigene Port-/Env-Variable zu nutzen.
- Der Kern zieht Tauri in reine Protokoll-Tests hinein.

## Randbedingungen

- Rust, MSRV = höchste der migrierten Apps (pdfnotator 1.92, drawionotator 1.95
  → Kern 1.92 genügt; `Duration::from_mins` braucht ≥ 1.91). CI wie pdfnotator:
  `cargo +stable clippy --all-targets -D warnings` (Pedantic-Profil von
  pdfnotator), Tests auf macOS, Windows, Linux.
- Gemeinsame Abhängigkeiten in den Versionen, die die Apps schon nutzen: axum
  0.8, tokio 1, ureq 3, serde_json 1, uuid. Tauri nur hinter einem Feature.
- Öffentliches GitHub-Repo `oberbichler/notator-core` (pdfnotator und
  drawionotator sind öffentlich; Git-Abhängigkeiten aus einem privaten Repo
  bräuchten Tokens in jeder CI). Lizenz wie pdfnotator (ISC).
- Arbeitsweise wie in pdfnotator: Branch + PR, Squash-Merge, signierte Commits
  und Tags, Changelog nach Keep a Changelog, keine Erwähnung von KI-Werkzeugen
  in Commits/PRs.

## Ansätze (betrachtet)

- **A – eigenes Repo `notator-core`, eingebunden per Git-Tag (gewählt).**
  Programme bleiben getrennt; ein Fix = Kern-PR + Tag + Versions-PR je Programm
  (automatisierbar mit Dependabot/Renovate). Passt zur bestehenden Arbeitsweise.
- B – Monorepo mit allen Programmen: ein PR fixt alles, aber großer Umbau
  (Historien, Release-Workflows mit Tag-Präfixen, Tap/Scoop je App) und
  gegenseitig blockierende CI.
- C – Kopien behalten, per Skript synchronisieren: schnell, löst das
  Auseinanderlaufen aber nicht.

Der Nutzer hat A gewählt.

## Schnitt: was in den Kern geht

Grundlage ist eine Analyse von pdfnotator gegen die drei anderen Programme.

| Teil | In den Kern | Bleibt in der App |
|---|---|---|
| `mcp/mod.rs` | Versionen, `_meta`-Prüfung, `invalid`, `reply` (resultType, serverInfo, Cache-Hinweise), `server/discover`, `initialize`, Dispatch, Task-Start und `tasks/*` | – |
| `mcp/tasks.rs` | komplett | – |
| `mcp/tools.rs` | `definitions_for` (taskSupport), `exists`, `runs_as_task`, `task_params`/`task_duration`, `isError`-Verpackung; **Verhalten der Standard-Tools** `wait_for_feedback`, `reply`, `get_comments`, `viewer_status`: Ausliefern und Zurücklegen (`call_delivering`), Wiederöffnen nach Neustart/Schließen (`resolve_or_reopen`), Übersetzung der Wait-Enden (beendet, geschlossen, übernommen, Timeout) in Agent-Text | `open_X`, zusätzliche Tools (z. B. `edit_diagram`), Darstellung der Kommentare, Ergänzungen über Hooks |
| `mcp/text.rs` | `text()`, `shorten`, Bild-Helfer, Vorlagen für „Viewer beendet/geschlossen“ | gesamte Feedback-Darstellung, Anweisungen, Review-Prompt |
| `bridge.rs` | komplett, parametrisiert | – |
| `http.rs` | `/mcp`, Loopback/Origin/Cross-Site-Schutz, Header-Prüfung, Statuscodes | `/api/*`-Routen (werden per Router eingehängt) |
| `session.rs` | Agentennamen, laufende Aufrufe/Abbruch, Tasks, Shutdown-Signal | Dokumentliste, `open`, Status |
| `document.rs` | Review-Kanal: Warteschlange, Wartende, Übernahme durch neueren Wait, Historie, `requeue`, `delivered`, Agent-Nachricht, Beenden vs. Schließen | Kompilieren, Watcher, Revisionen, Leases |
| `feedback.rs` | `FeedbackQueue<T>` über ein Trait mit `id()` | `FeedbackItem`, Formen, Locate |
| `paths.rs` | `normalize`, `absolutize`, `home_dir`, Marker/Lock mit App-Name | Dokumentarten |
| `events.rs` | `EventSink`, `Emitter`, Test-Sinks; `impl EventSink for AppHandle` hinter Feature `tauri` | Ereignisnamen |
| `lib.rs` | CLI-Gerüst `--mcp`/`--version`, Port aus Env, Single-Instance-Übergabe, Serve mit Drain | eigene CLI-Schalter, Hilfetext |
| `commands.rs` | – | komplett |

## Öffentliche Schnittstelle (Skizze, nicht verbindlich in Details)

Die App konfiguriert den Kern mit Daten und implementiert ein Trait:

```rust
pub struct AppInfo {            // Name, Titel, Version, Standard-Port,
    name, title, version,       // Env-Präfix ("PDFNOTATOR" → PDFNOTATOR_PORT),
    default_port, env_prefix,   // an den Viewer weitergereichte Env-Variablen
    forward_env: &'static [&'static str],
}
pub struct ToolPolicy {         // welches Tool den Viewer wieder öffnet, welches
    open_tool, wait_tool,       // das lange Warten ist (läuft als Task), welche
    retry_safe: &[&str],        // Aufrufe nach Verbindungsfehler wiederholt
    long_running: &[&str],      // werden dürfen, welche lange Timeouts brauchen
}
pub trait App: Send + Sync + 'static {
    fn definitions(&self) -> Value;          // statisch, auch ohne Viewer (Bridge)
    fn instructions(&self) -> &str;
    fn prompts(&self) -> Value;
    fn get_prompt(&self, params: &Value) -> RpcResult;
    fn call(&self, ctx: CallCtx<'_>, name: &str, args: Value)
        -> BoxFuture<'_, (Result<Vec<Value>, String>, Option<Requeue>)>;
}
```

`Requeue` bleibt ein opakes `Box<dyn FnOnce() + Send>` – so kennt der Kern keine
Kommentar-Typen, kann aber nicht abgeholte Ergebnisse zurücklegen. Der
Review-Kanal ist generisch: `Channel<T: Identified + Clone>`.

Entscheidung (Planer-Rückfrage, Entscheidung des Designers, folgt aus Ziel 1):
Die Standard-Tools sind im Kern implementiert, nicht nur ihre Hilfsfunktionen –
genau dort lagen frühere Fixes (z. B. pdfnotator #21). Die App liefert über
Hooks: Darstellung der Kommentare, Zusatztext im Wait-Ergebnis (z. B.
drawionotators Nutzer-Edits), Zusatzfelder in der Agent-Nachricht, eigene
Formulierungen. Eigene Tools der App laufen weiter über `call`.

Die genaue Form (Trait vs. Struktur von Closures, async-trait vs. BoxFuture,
ein `App`-Trait vs. mehrere) entscheidet der Umsetzende; maßgeblich sind die
Ziele und Anti-Ziele.

## Abweichungen zwischen den Programmen (Entscheidung des Nutzers)

Wo der gemeinsame Code in pdfnotator und drawionotator verschieden ist, gilt
nicht automatisch pdfnotator: **pro Abweichung wird konkret getestet, was besser
funktioniert, und das kommt in den Kern** – für alle Programme. Bekannte Fälle:

- Hinweistexte „Viewer beendet/geschlossen“: drawionotator hat die neuere
  Formulierung („in diesem Turn bleiben, keine Chat-Antwort“, Fix für Copilot
  CLI). Test: beide Fassungen mit Copilot CLI, Claude Code und opencode im
  echten Ablauf (Nutzer schließt/beendet während eines Waits); gewertet wird, ob
  der Agent korrekt im Turn bleibt bzw. sauber endet.
- `highlight` in der Agent-Nachricht (drawionotator): übernehmen als optionales
  Feld, wenn es in drawionotator genutzt wird; sonst weglassen.
- Tasks, Konformität (#41, #45): pdfnotator ist weiter.

Weitere Abweichungen, die beim Extrahieren auffallen, werden genauso behandelt.
Ergebnis und Begründung je Fall stehen im PR, der den Code in den Kern bringt.
Dadurch kann sich der Agent-Text auch in pdfnotator ändern; für Nutzer ist das
nicht sichtbar.

## Versionierung und Verteilung

- Kern nach SemVer, Tags `v0.x.y`; Apps binden `notator-core = { git = "…",
  tag = "v0.x.y" }`. Bis die zweite App migriert ist, darf sich die
  Schnittstelle frei ändern (0.x).
- Änderungen am Kern brauchen einen Changelog-Eintrag, der sagt, ob Apps etwas
  anpassen müssen.
- Dependabot in den Apps meldet neue Kern-Tags als PR.
- Ein Kern-Release ist für Nutzer erst sichtbar, wenn die App ein Release macht.

## Reihenfolge

1. Kern aus pdfnotator extrahieren (Stand nach #45), mit eigener Beispiel-App
   für Tests und Konformitätstest. pdfnotator stellt um – keine sichtbare
   Änderung, alle bestehenden Tests bleiben grün.
2. drawionotator stellt um und erhält damit #41/#45.
3. Vorlage für neue Programme (GitHub-Template-Repo mit Tauri-Gerüst, Kern,
   den fünf Standard-Tools, CI, Release-Workflow mit Tap/Scoop). Oberfläche
   (Entscheidung des Nutzers): minimal und funktionierend – ein
   Platzhalter-Dokument mit Kommentarfeld und Anzeige der Agent-Antworten, damit
   die Schleife Kommentar → Agent → Antwort sofort durchläuft. Keine Kopie der
   pdfnotator-Oberfläche.
4. Später, eigene Projekte: codenotator (abweichend: Repo-Wurzel statt Datei,
   Wait liefert auch Nutzer-Edits), slidenotator (MCP-Schicht fast neu).

## Was der Umsetzende entscheidet

- Exakte Modulstruktur und Trait-Formen im Kern.
- Wie die Tests aufgeteilt werden: Kern-Tests gegen eine Beispiel-App mit
  In-Memory-Kanal; App-spezifische End-to-End-Tests bleiben in den Apps.
- Aufteilung von `bench.rs` (Pipeline-Benchmarks in den Kern, App-Teile bleiben).
- Ob die Bridge-Ende-zu-Ende-Tests im Kern mit der Beispiel-App laufen.
- Port-Tabelle aller Programme im Kern-README (heute 4747/4748/4749/4757;
  pdfnotators Tablet-Port 4748 kollidiert mit slidenotators MCP-Port – im Zuge
  von Schritt 4 klären).
