//! Optional Tokio bridge over `PtyCore`: one `watch` channel feeds `PtyReader` byte cursors and `PtyTextReader` UTF-8 cursors.

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;
use tokio::sync::watch;

use crate::{PtyCore, Utf8Decoder};

/// Async Tokio bridge over a `PtyCore`: wires its change hook once to a `watch` channel.
#[derive(Clone)]
pub struct PtyWatch { pub core: Arc<PtyCore>, changed: watch::Sender<()>, write_lock: Arc<tokio::sync::Mutex<()>> }

impl PtyWatch {
    pub fn new(core: PtyCore) -> Self {
        let (changed, _) = watch::channel(());
        let hook = changed.clone();
        core.set_callback(Arc::new(move || { let _ = hook.send(()); }));
        Self { core: Arc::new(core), changed, write_lock: Arc::new(tokio::sync::Mutex::new(())) }
    }

    pub fn reader(&self) -> PtyReader { PtyReader { core: self.core.clone(), rx: self.changed.subscribe(), off: self.core.start() } }

    pub fn text_reader(&self) -> PtyTextReader { PtyTextReader::new(self.reader()) }

    /// Wait until the pty exits and is reaped.
    pub async fn wait_exit(&self) {
        let mut rx = self.changed.subscribe();
        loop { rx.mark_unchanged(); if !self.core.alive() || rx.changed().await.is_err() { return; } }
    }

    /// Write `data` to the pty master on Tokio's blocking pool, serialized across concurrent writers so large writes cannot interleave or stall worker threads.
    pub async fn write(&self, data: impl Into<Vec<u8>>) -> io::Result<()> {
        let guard = self.write_lock.clone().lock_owned().await;
        let (core, data) = (self.core.clone(), data.into());
        tokio::task::spawn_blocking(move || { let _guard = guard; core.write(&data) }).await.map_err(io::Error::other)?
    }

    /// Escalate SIGHUP/SIGCONT/SIGINT/SIGTERM, then SIGKILL if `force`, on Tokio's blocking pool; true once reaped.
    pub async fn terminate(&self, force: bool) -> bool {
        let core = self.core.clone();
        tokio::task::spawn_blocking(move || core.terminate(force)).await.unwrap_or(false)
    }
}

/// Async byte-stream cursor over a `PtyWatch`'s output ring.
pub struct PtyReader { core: Arc<PtyCore>, rx: watch::Receiver<()>, off: u64 }

impl PtyReader {
    /// Wait for the next output chunk or dropped-byte gap, or `None` once the pty has exited and all buffered bytes are read.
    pub async fn next(&mut self) -> Option<(Vec<u8>, u64)> {
        loop {
            self.rx.mark_unchanged();
            let (data, new_off, dropped, alive) = self.core.read_from(self.off, None);
            self.off = new_off;
            if dropped > 0 || !data.is_empty() { return Some((data, dropped)); }
            if !alive || self.rx.changed().await.is_err() { return None; }
        }
    }

    pub fn exit_code(&self) -> Option<i32> { self.core.exit_code() }
}

/// Incremental UTF-8 output event from a `PtyTextReader`.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum PtyEvent { Text(String), Gap(u64) }

/// Async UTF-8 cursor over a `PtyReader`, flushing incomplete sequences via `Utf8Decoder` before a gap or EOF.
pub struct PtyTextReader { reader: PtyReader, utf8: Utf8Decoder, pending: VecDeque<PtyEvent>, eof: bool }

fn push_text(pending: &mut VecDeque<PtyEvent>, s: String) { if !s.is_empty() { pending.push_back(PtyEvent::Text(s)); } }

impl PtyTextReader {
    pub fn new(reader: PtyReader) -> Self { Self { reader, utf8: Utf8Decoder::new(), pending: VecDeque::new(), eof: false } }

    /// Wait for the next decoded text chunk or dropped-byte gap, or `None` once EOF and any trailing incomplete sequence are flushed.
    pub async fn next(&mut self) -> Option<PtyEvent> {
        loop {
            if let Some(ev) = self.pending.pop_front() { return Some(ev); }
            if self.eof { return None; }
            match self.reader.next().await {
                Some((data, dropped)) => {
                    if dropped > 0 {
                        push_text(&mut self.pending, self.utf8.flush());
                        self.pending.push_back(PtyEvent::Gap(dropped));
                    }
                    if !data.is_empty() { push_text(&mut self.pending, self.utf8.push(&data)); }
                }
                None => {
                    self.eof = true;
                    push_text(&mut self.pending, self.utf8.flush());
                }
            }
        }
    }

    pub fn exit_code(&self) -> Option<i32> { self.reader.exit_code() }
}
