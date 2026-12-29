//! Bounded byte buffer with absolute offsets.
//!
//! `start`..`end` is the retained window; `end` is the total bytes ever appended. The offsets are the contract: reads page deterministically, a reader behind the window learns exactly what it lost, and reading past the end returns empty with the offset unmoved.

use std::collections::VecDeque;

pub(crate) struct Ring { max_bytes: usize, data: VecDeque<u8>, pub(crate) start: u64, pub(crate) end: u64 }

impl Ring {
    pub(crate) fn new(max_bytes: usize) -> Ring { Ring { max_bytes, data: VecDeque::new(), start: 0, end: 0 } }

    pub(crate) fn append(&mut self, data: &[u8]) {
        self.data.extend(data);
        self.data.drain(..self.data.len().saturating_sub(self.max_bytes));
        self.end += data.len() as u64;
        self.start = self.end - self.data.len() as u64;
    }

    /// Read from absolute `offset`: (data, new_offset, dropped). An offset behind `start` counts the missed bytes as dropped; `max_bytes_out` caps the returned data for paging.
    pub(crate) fn read_from(&self, offset: u64, max_bytes_out: Option<usize>) -> (Vec<u8>, u64, u64) {
        let cur = offset.max(self.start);
        let len = self.data.len();
        let from = (cur - self.start).min(len as u64) as usize;
        let to = len.min(from.saturating_add(max_bytes_out.unwrap_or(usize::MAX)));
        let out: Vec<u8> = self.data.range(from..to).copied().collect();
        let new_off = cur + out.len() as u64;
        (out, new_off, self.start.saturating_sub(offset))
    }
}
