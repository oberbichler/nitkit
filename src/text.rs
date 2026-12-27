//! Helpers for the texts and images in tool results.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError};

use base64::Engine as _;
use serde_json::{Value, json};

use crate::AppSpec;

/// Result of a wait that ended because the app quit.
#[must_use]
pub fn quit_note(spec: &AppSpec, path: &str) -> String {
    let name = spec.name;
    format!(
        "{name} was quit (e.g. for an update). Call wait_for_feedback again with path \"{path}\" immediately \
         without sending a chat message — that restarts {name} and reopens the document. Do not end your turn; \
         stop only if the user said they are done."
    )
}

/// Result of a wait that timed out without comments, for apps whose
/// [`Doc::feedback_content`](crate::Doc::feedback_content) adds nothing to it.
#[must_use]
pub fn keep_waiting_note(spec: &AppSpec, path: &str) -> String {
    let name = spec.name;
    format!(
        "No feedback in {name} yet. Keep waiting: call wait_for_feedback again with path \"{path}\" immediately \
         without sending a chat message. Do not end your turn until the user says they are done or closes the \
         document."
    )
}

/// Result of a wait that ended because the user closed the document or the app.
#[must_use]
pub fn closed_note(spec: &AppSpec, path: &str) -> String {
    let AppSpec { name, policy, .. } = spec;
    let open_tool = policy.open_tool;
    format!(
        "The user closed {path} in {name}. The review is finished — stop calling wait_for_feedback. If \
         the user asks to continue later, call {open_tool} again."
    )
}

/// A text content block.
pub fn text(s: impl Into<String>) -> Value {
    json!({ "type": "text", "text": s.into() })
}

/// Shorten `s` to about `limit` characters (at a word boundary). Returns the
/// text and whether it was cut.
#[must_use]
pub fn shorten(s: &str, limit: usize) -> (String, bool) {
    if s.chars().count() <= limit {
        return (s.to_owned(), false);
    }
    let cut: String = s.chars().take(limit).collect();
    // break after the last whitespace in the second half (as a char position:
    // `&nbsp;` and other spaces are several bytes long)
    let cut = cut
        .char_indices()
        .enumerate()
        .filter(|&(n, (_, c))| n > limit / 2 && c.is_whitespace())
        .last()
        .map_or(cut.as_str(), |(_, (i, _))| &cut[..i]);
    let rest = s.chars().count() - cut.chars().count();
    (format!("{} … [+{rest} chars]", cut.trim_end()), true)
}

/// Screenshots for clients without image support. A fresh directory per run,
/// only accessible to the user: the shared temp dir is writable by everyone,
/// and a planted symlink there could redirect the write.
#[must_use]
pub fn image_dir(app: &str) -> PathBuf {
    static DIRS: Mutex<BTreeMap<String, PathBuf>> = Mutex::new(BTreeMap::new());
    let mut dirs = DIRS.lock().unwrap_or_else(PoisonError::into_inner);
    dirs.entry(app.to_owned())
        .or_insert_with(|| {
            let dir = std::env::temp_dir().join(format!("{app}-{}", uuid::Uuid::new_v4().simple()));
            #[cfg_attr(not(unix), allow(unused_mut))]
            let mut builder = std::fs::DirBuilder::new();
            #[cfg(unix)]
            std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
            // `create` (not `create_all`) fails if something already exists there
            if let Err(e) = builder.create(&dir) {
                eprintln!("{app}: cannot create {}: {e}", dir.display());
            }
            dir
        })
        .clone()
}

/// Write a base64 encoded PNG to `dir` and return its path. An existing file is
/// kept unless `overwrite` is set.
#[must_use]
pub fn save_png(b64: &str, id: &str, dir: &Path, overwrite: bool) -> Option<PathBuf> {
    let file = dir.join(format!("{}.png", sanitize(id)));
    if !overwrite && file.is_file() {
        return Some(file);
    }
    let bytes = base64::engine::general_purpose::STANDARD.decode(b64).ok()?;
    if !dir.is_dir() {
        std::fs::create_dir_all(dir).ok()?;
    }
    std::fs::write(&file, bytes).ok()?;
    Some(file)
}

/// Ids come from the UI; never let them escape the image directory.
#[must_use]
pub fn sanitize(id: &str) -> String {
    id.chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(64)
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ToolPolicy;
    use crate::spec::test_support::test_spec;

    /// pdfnotator's spec as far as the notes use it.
    fn pdfnotator() -> AppSpec {
        AppSpec {
            name: "pdfnotator",
            title: "PDFnotator",
            policy: ToolPolicy {
                open_tool: "open_pdf",
                ..test_spec().policy
            },
            ..*test_spec()
        }
    }

    #[test]
    fn notes_match_pdfnotator_wording() {
        assert_eq!(
            quit_note(&pdfnotator(), "/d/a.typ"),
            "pdfnotator was quit (e.g. for an update). Call wait_for_feedback again with path \"/d/a.typ\" immediately without sending a chat message — that restarts pdfnotator and reopens the document. Do not end your turn; stop only if the user said they are done."
        );
        assert_eq!(
            closed_note(&pdfnotator(), "/d/a.typ"),
            "The user closed /d/a.typ in pdfnotator. The review is finished — stop calling wait_for_feedback. If the user asks to continue later, call open_pdf again."
        );
    }

    #[test]
    fn keep_waiting_follows_pdfnotators_timeout_wording() {
        assert_eq!(
            keep_waiting_note(test_spec(), "/d/a"),
            "No feedback in testapp yet. Keep waiting: call wait_for_feedback again with path \"/d/a\" immediately without sending a chat message. Do not end your turn until the user says they are done or closes the document."
        );
    }

    #[test]
    fn notes_name_the_app_and_its_open_tool() {
        let quit = quit_note(test_spec(), "/d/a");
        assert!(quit.starts_with("testapp was quit"), "{quit}");
        assert!(quit.contains("restarts testapp"), "{quit}");
        let closed = closed_note(test_spec(), "/d/a");
        assert!(closed.contains("/d/a in testapp."), "{closed}");
        assert!(closed.ends_with("call open_test again."), "{closed}");
    }

    #[test]
    fn text_is_a_content_block() {
        assert_eq!(text("hi"), serde_json::json!({ "type": "text", "text": "hi" }));
    }

    #[test]
    fn save_png_keeps_an_existing_file_unless_overwriting() {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("images");
        let encode = |b: &[u8]| base64::engine::general_purpose::STANDARD.encode(b);
        let file = save_png(&encode(b"ONE"), "../c1", &dir, false).unwrap();
        assert_eq!(file, dir.join("c1.png"));
        assert_eq!(std::fs::read(&file).unwrap(), b"ONE");
        save_png(&encode(b"TWO"), "c1", &dir, false).unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"ONE");
        save_png(&encode(b"TWO"), "c1", &dir, true).unwrap();
        assert_eq!(std::fs::read(&file).unwrap(), b"TWO");
        assert_eq!(save_png("not base64!", "c2", &dir, true), None);
    }

    #[test]
    fn shortens_at_word_boundaries() {
        assert_eq!(shorten("short", 10), ("short".into(), false));
        let (s, cut) = shorten("alpha beta gamma delta", 12);
        assert!(cut);
        assert_eq!(s, "alpha beta … [+12 chars]");
        let (s, _) = shorten("ääääääääää", 4); // multi-byte safe
        assert!(s.starts_with("ääää"));
        // multibyte whitespace (&nbsp;) in the first half must not be mistaken for second half
        let (s, cut) = shorten("ää\u{a0}bbbbbbbbbb", 8);
        assert!(cut);
        assert!(s.starts_with("ää\u{a0}bbbbb"));
    }

    proptest::proptest! {
        #[test]
        fn shorten_never_panics_on_arbitrary_unicode(s in "\\PC{0,300}", limit in 1usize..100) {
            let (out, cut) = shorten(&s, limit);
            if cut {
                proptest::prop_assert!(out.contains("… [+"));
            } else {
                proptest::prop_assert_eq!(out, s);
            }
        }

        #[test]
        fn sanitize_stays_within_directory_and_length(id in "\\PC{0,200}") {
            let clean = sanitize(&id);
            proptest::prop_assert!(clean.len() <= 64);
            proptest::prop_assert!(!clean.contains('/') && !clean.contains('\\') && !clean.contains(".."));
        }
    }

    #[test]
    fn image_ids_cannot_escape_directory() {
        assert_eq!(sanitize("../../etc/passwd"), "etcpasswd");
        assert_eq!(sanitize("c-1_x"), "c-1_x");
    }

    #[cfg(unix)]
    #[test]
    fn screenshots_go_to_a_private_directory() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = image_dir("pdfnotator");
        assert_eq!(dir, image_dir("pdfnotator"), "one directory per run");
        assert!(
            dir.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with("pdfnotator-")
        );
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }

    #[test]
    fn every_app_gets_its_own_image_directory() {
        let name = |app| {
            let dir = image_dir(app);
            dir.file_name().unwrap().to_string_lossy().into_owned()
        };
        assert!(name("testapp").starts_with("testapp-"));
        assert!(name("otherapp").starts_with("otherapp-"));
    }
}
