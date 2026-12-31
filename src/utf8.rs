//! Incremental UTF-8 byte-stream decoder.

/// Decodes arbitrary byte chunks into UTF-8 strings, holding an incomplete trailing sequence across `push` calls and replacing it with U+FFFD on `flush`.
#[derive(Clone, Debug, Default)]
pub struct Utf8Decoder { carry: Vec<u8> }

impl Utf8Decoder {
    pub fn new() -> Self { Self::default() }

    fn decode(&mut self, chunk: &[u8], flush: bool) -> String {
        self.carry.extend_from_slice(chunk);
        let (mut out, mut keep) = (String::new(), 0);
        let mut chunks = self.carry.utf8_chunks().peekable();
        while let Some(c) = chunks.next() {
            out.push_str(c.valid());
            let inv = c.invalid();
            if inv.is_empty() { continue; }
            if !flush && chunks.peek().is_none() && std::str::from_utf8(inv).is_err_and(|e| e.error_len().is_none()) { keep = inv.len(); }
            else { out.push('\u{FFFD}'); }
        }
        self.carry.drain(..self.carry.len() - keep);
        out
    }

    /// Decode `chunk`, retaining any incomplete trailing UTF-8 sequence for the next call.
    pub fn push(&mut self, chunk: &[u8]) -> String { self.decode(chunk, false) }

    /// Flush any incomplete trailing UTF-8 sequence as U+FFFD (call before a dropped-byte gap or at EOF).
    pub fn flush(&mut self) -> String { self.decode(&[], true) }
}
