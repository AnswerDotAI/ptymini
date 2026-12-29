//! Pty sessions over one offset-tracked output ring.
//!
//! The crate is the sync, runtime-free core of the `ptymini` Python package:
//! `PtyCore` wraps one pty process over a bounded byte ring with a reader thread, blocking waiters, and a change hook for async embeddings. The asyncio surface lives in the Python layer; a tokio embedding wraps the same two primitives (`read_from` plus the change hook).

mod ring;
mod session;

pub use session::{PtyCore, SpawnOptions};
