//! What an app built on the core provides at runtime.

/// One comment of the user. The core only needs to tell comments apart;
/// everything else about them belongs to the app.
pub trait Comment: Clone + Send + Sync + 'static {
    /// Stable id like `c3`, used by the agent to resolve comments.
    fn id(&self) -> &str;
}
