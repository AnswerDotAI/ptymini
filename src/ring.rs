//! Bounded byte buffer with absolute offsets.
//!
//! `start`..`end` is the retained window; `end` is the total bytes ever appended. The offsets are the contract: reads page deterministically, a reader behind the window learns exactly what it lost, and reading past the end returns empty with the offset unmoved.

use std::collections::VecDeque;

pub struct Ring { pub max_bytes: usize, data: VecDeque<u8>, pub start: u64, pub end: u64 }

impl Ring {
    pub fn new(max_bytes: usize) -> Ring { Ring { max_bytes, data: VecDeque::new(), start: 0, end: 0 } }

    pub fn len(&self) -> usize { self.data.len() }

    pub fn is_empty(&self) -> bool { self.data.is_empty() }

    pub fn append(&mut self, data: &[u8]) {
        self.data.extend(data);
        self.data.drain(..self.len().saturating_sub(self.max_bytes));
        self.end += data.len() as u64;
        self.start = self.end - self.len() as u64;
    }

    /// Read from absolute `offset`: (data, new_offset, dropped). An offset behind `start` counts the missed bytes as dropped; `max_bytes_out` caps the returned data for paging.
    pub fn read_from(&self, offset: u64, max_bytes_out: Option<usize>) -> (Vec<u8>, u64, u64) {
        let cur = offset.max(self.start);
        let from = self.len().min((cur - self.start) as usize);
        let to = self.len().min(from.saturating_add(max_bytes_out.unwrap_or(usize::MAX)));
        let out: Vec<u8> = self.data.range(from..to).copied().collect();
        let new_off = cur + out.len() as u64;
        (out, new_off, self.start.saturating_sub(offset))
    }
}
