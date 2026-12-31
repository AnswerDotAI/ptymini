//! Pty sessions over one offset-tracked output ring.
//!
//! By default the crate is the sync, runtime-free core of the `ptymini` Python package:
//! `PtyCore` wraps one pty process over a bounded byte ring with a reader thread, blocking waiters, and a change hook for async embeddings, paired with `Utf8Decoder` for incremental UTF-8 decoding across chunks. Enable the optional `tokio` feature for `PtyWatch`, `PtyReader`, `PtyTextReader`, and `PtyEvent`.

mod ring;
mod session;
mod utf8;
#[cfg(feature = "tokio")] mod watch;

pub use session::{PtyCore, SpawnOptions};
pub use utf8::Utf8Decoder;
#[cfg(feature = "tokio")] pub use watch::{PtyEvent, PtyReader, PtyTextReader, PtyWatch};
