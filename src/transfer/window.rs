//! Sliding Window implementation for reliable UDP transfer
//! 
//! Optimized for LARGE files with Bitmap-based tracking!

use std::collections::HashSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use parking_lot::RwLock;
use std::time::Instant;

use crate::protocol::WINDOW_SIZE;

/// Bitmap for efficient chunk tracking (1 bit per chunk)
/// For 2GB file with 1400 byte chunks = 1.4M chunks = 175KB bitmap
/// 
/// OPTIMIZED: to_ranges() uses word-level operations instead of bit-by-bit!
pub struct ChunkBitmap {
    bits: Vec<u64>,
    total_chunks: u32,
    count: AtomicU32,
}

impl ChunkBitmap {
    pub fn new(total_chunks: u32) -> Self {
        let num_words = ((total_chunks as usize) + 63) / 64;
        Self {
            bits: vec![0u64; num_words],
            total_chunks,
            count: AtomicU32::new(0),
        }
    }

    #[inline]
    pub fn set(&mut self, chunk_id: u32) -> bool {
        if chunk_id >= self.total_chunks {
            return false;
        }
        let word_idx = (chunk_id / 64) as usize;
        let bit_idx = chunk_id % 64;
        let mask = 1u64 << bit_idx;
        
        if self.bits[word_idx] & mask == 0 {
            self.bits[word_idx] |= mask;
            self.count.fetch_add(1, Ordering::Relaxed);
            true // newly set
        } else {
            false // already set
        }
    }

    #[inline]
    pub fn get(&self, chunk_id: u32) -> bool {
        if chunk_id >= self.total_chunks {
            return false;
        }
        let word_idx = (chunk_id / 64) as usize;
        let bit_idx = chunk_id % 64;
        (self.bits[word_idx] >> bit_idx) & 1 == 1
    }

    #[inline]
    pub fn count(&self) -> u32 {
        self.count.load(Ordering::Relaxed)
    }

    /// Convert to ranges for ACK - OPTIMIZED with word-level operations!
    /// Instead of checking each bit individually, we process 64 bits at a time.
    pub fn to_ranges(&self) -> Vec<(u32, u32)> {
        let mut ranges = Vec::with_capacity(64); // Pre-allocate reasonable size
        let mut in_range = false;
        let mut range_start = 0u32;
        
        for (word_idx, &word) in self.bits.iter().enumerate() {
            let base_chunk = (word_idx as u32) * 64;
            
            // Fast path: entire word is all 1s (0xFFFFFFFFFFFFFFFF)
            if word == u64::MAX {
                let chunk_end = std::cmp::min(base_chunk + 63, self.total_chunks - 1);
                if !in_range {
                    range_start = base_chunk;
                    in_range = true;
                }
                // Continue range (don't close it yet)
                continue;
            }
            
            // Fast path: entire word is all 0s
            if word == 0 {
                if in_range {
                    // Close the range at previous chunk
                    let prev_chunk = base_chunk.saturating_sub(1);
                    if prev_chunk < self.total_chunks {
                        ranges.push((range_start, prev_chunk));
                    }
                    in_range = false;
                }
                continue;
            }
            
            // Slow path: mixed word - process bit by bit
            for bit_idx in 0..64 {
                let chunk_id = base_chunk + bit_idx;
                if chunk_id >= self.total_chunks {
                    break;
                }
                
                let is_set = (word >> bit_idx) & 1 == 1;
                
                if is_set && !in_range {
                    range_start = chunk_id;
                    in_range = true;
                } else if !is_set && in_range {
                    ranges.push((range_start, chunk_id - 1));
                    in_range = false;
                }
            }
        }
        
        // Close final range if still open
        if in_range {
            let last_chunk = self.total_chunks - 1;
            // Only add if we haven't already added this range
            if ranges.is_empty() || ranges.last().unwrap().1 < range_start {
                ranges.push((range_start, last_chunk));
            }
        }
        
        ranges
    }
    
    /// Get ranges only within a specific window (for efficient partial ACKs)
    pub fn to_ranges_in_window(&self, window_start: u32, window_size: u32) -> Vec<(u32, u32)> {
        let mut ranges = Vec::new();
        let mut in_range = false;
        let mut range_start = 0u32;
        let window_end = std::cmp::min(window_start + window_size, self.total_chunks);

        // Calculate which words we need to check
        let start_word = (window_start / 64) as usize;
        let end_word = ((window_end + 63) / 64) as usize;
        
        for word_idx in start_word..std::cmp::min(end_word, self.bits.len()) {
            let word = self.bits[word_idx];
            let base_chunk = (word_idx as u32) * 64;
            
            for bit_idx in 0..64 {
                let chunk_id = base_chunk + bit_idx;
                if chunk_id < window_start || chunk_id >= window_end {
                    continue;
                }
                
                let is_set = (word >> bit_idx) & 1 == 1;
                
                if is_set && !in_range {
                    range_start = chunk_id;
                    in_range = true;
                } else if !is_set && in_range {
                    ranges.push((range_start, chunk_id - 1));
                    in_range = false;
                }
            }
        }
        
        if in_range {
            ranges.push((range_start, window_end - 1));
        }
        
        ranges
    }
}

/// High-performance sliding window for sender
pub struct SenderWindow {
    /// Start of the window (lowest unacked chunk)
    window_start: AtomicU32,
    /// Total number of chunks
    total_chunks: u32,
    /// Acknowledged chunks - using Bitmap now!
    acked_bitmap: Arc<RwLock<ChunkBitmap>>,
    /// Send times for RTT calculation (optional)
    send_times: Arc<RwLock<Vec<Option<Instant>>>>,
}

impl SenderWindow {
    /// Create a new sender window
    pub fn new(total_chunks: u32) -> Self {
        let mut send_times = Vec::with_capacity(total_chunks as usize);
        send_times.resize(total_chunks as usize, None);
        
        Self {
            window_start: AtomicU32::new(0),
            total_chunks,
            acked_bitmap: Arc::new(RwLock::new(ChunkBitmap::new(total_chunks))),
            send_times: Arc::new(RwLock::new(send_times)),
        }
    }

    #[inline]
    pub fn window_start(&self) -> u32 {
        self.window_start.load(Ordering::Relaxed)
    }

    #[inline]
    pub fn window_end(&self) -> u32 {
        std::cmp::min(
            self.window_start.load(Ordering::Relaxed) + WINDOW_SIZE as u32,
            self.total_chunks
        )
    }

    /// Get chunk IDs that need to be sent (in window and not yet acked)
    pub fn chunks_to_send(&self) -> Vec<u32> {
        let start = self.window_start();
        let end = self.window_end();
        let bitmap = self.acked_bitmap.read();
        
        (start..end)
            .filter(|id| !bitmap.get(*id))
            .collect()
    }

    /// Mark a chunk as sent
    pub fn mark_sent(&self, chunk_id: u32) {
        if (chunk_id as usize) < self.send_times.read().len() {
            self.send_times.write()[chunk_id as usize] = Some(Instant::now());
        }
    }

    /// Mark a chunk as acknowledged
    pub fn mark_acked(&self, chunk_id: u32) {
        self.acked_bitmap.write().set(chunk_id);
        self.slide_window_forward();
    }

    /// Mark multiple chunks as acknowledged (from ranges)
    pub fn mark_acked_ranges(&self, ranges: &[(u32, u32)]) {
        let mut bitmap = self.acked_bitmap.write();
        for &(start, end) in ranges {
            for id in start..=end {
                bitmap.set(id);
            }
        }
        drop(bitmap);
        self.slide_window_forward();
    }
    
    /// Slide window forward past all acked chunks
    fn slide_window_forward(&self) {
        let bitmap = self.acked_bitmap.read();
        let mut start = self.window_start.load(Ordering::Relaxed);
        while start < self.total_chunks && bitmap.get(start) {
            start += 1;
        }
        drop(bitmap);
        self.window_start.store(start, Ordering::Relaxed);
    }

    /// Get number of acknowledged chunks
    pub fn acked_count(&self) -> usize {
        self.acked_bitmap.read().count() as usize
    }

    /// Check if all chunks are acknowledged
    pub fn is_complete(&self) -> bool {
        self.acked_bitmap.read().count() >= self.total_chunks
    }

    /// Check if a specific chunk is acknowledged
    pub fn is_acked(&self, chunk_id: u32) -> bool {
        self.acked_bitmap.read().get(chunk_id)
    }

    /// Get number of bytes acknowledged
    pub fn acked_bytes(&self, chunk_size: usize) -> u64 {
        (self.acked_bitmap.read().count() as usize * chunk_size) as u64
    }

    /// Get missing chunks that peer doesn't have
    pub fn missing_chunks(&self, peer_has: &HashSet<u32>) -> Vec<u32> {
        (0..self.total_chunks)
            .filter(|id| !peer_has.contains(id))
            .collect()
    }
}

/// High-performance receiver window - Bitmap based!
pub struct ReceiverWindow {
    /// Total expected chunks (set after FILE_INFO)
    total_chunks: AtomicU32,
    /// Received chunks - using Bitmap now!
    received_bitmap: Arc<RwLock<Option<ChunkBitmap>>>,
    /// Last ACKed position (for incremental ACKs)
    last_ack_count: AtomicU32,
}

impl ReceiverWindow {
    /// Create a new receiver window
    pub fn new() -> Self {
        Self {
            total_chunks: AtomicU32::new(0),
            received_bitmap: Arc::new(RwLock::new(None)),
            last_ack_count: AtomicU32::new(0),
        }
    }

    /// Set total expected chunks (called after FILE_INFO)
    pub fn set_total_chunks(&self, total: u32) {
        self.total_chunks.store(total, Ordering::Relaxed);
        *self.received_bitmap.write() = Some(ChunkBitmap::new(total));
    }

    /// Get total expected chunks
    pub fn total_chunks(&self) -> u32 {
        self.total_chunks.load(Ordering::Relaxed)
    }

    /// Mark a chunk as received
    pub fn mark_received(&self, chunk_id: u32) -> bool {
        if let Some(ref mut bitmap) = *self.received_bitmap.write() {
            bitmap.set(chunk_id)
        } else {
            false
        }
    }

    /// Check if a chunk was already received
    pub fn has_chunk(&self, chunk_id: u32) -> bool {
        if let Some(ref bitmap) = *self.received_bitmap.read() {
            bitmap.get(chunk_id)
        } else {
            false
        }
    }

    /// Get number of received chunks
    pub fn received_count(&self) -> usize {
        if let Some(ref bitmap) = *self.received_bitmap.read() {
            bitmap.count() as usize
        } else {
            0
        }
    }

    /// Check if all chunks are received
    pub fn is_complete(&self) -> bool {
        let total = self.total_chunks.load(Ordering::Relaxed);
        total > 0 && self.received_count() as u32 >= total
    }

    /// Get number of bytes received
    pub fn received_bytes(&self, chunk_size: usize) -> u64 {
        (self.received_count() * chunk_size) as u64
    }

    /// Get received ranges for ACK - EFFICIENT!
    pub fn get_received_ranges(&self) -> Vec<(u32, u32)> {
        if let Some(ref bitmap) = *self.received_bitmap.read() {
            bitmap.to_ranges()
        } else {
            Vec::new()
        }
    }

    /// Get number of missing chunks
    pub fn missing_count(&self) -> u32 {
        let total = self.total_chunks.load(Ordering::Relaxed);
        let received = self.received_count() as u32;
        if total > received { total - received } else { 0 }
    }
    
    /// Legacy: Get a copy of received chunk IDs (for compatibility)
    /// WARNING: This is slow for large files! Use get_received_ranges() instead.
    pub fn received_chunks(&self) -> HashSet<u32> {
        let total = self.total_chunks.load(Ordering::Relaxed);
        if let Some(ref bitmap) = *self.received_bitmap.read() {
            (0..total).filter(|id| bitmap.get(*id)).collect()
        } else {
            HashSet::new()
        }
    }
}

impl Default for ReceiverWindow {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bitmap() {
        let mut bitmap = ChunkBitmap::new(1000);
        
        assert!(!bitmap.get(0));
        assert!(bitmap.set(0));
        assert!(bitmap.get(0));
        assert!(!bitmap.set(0)); // already set
        
        bitmap.set(1);
        bitmap.set(2);
        bitmap.set(5);
        bitmap.set(6);
        bitmap.set(7);
        
        let ranges = bitmap.to_ranges();
        assert_eq!(ranges, vec![(0, 2), (5, 7)]);
    }

    #[test]
    fn test_sender_window() {
        let window = SenderWindow::new(100);
        
        assert_eq!(window.window_start(), 0);
        
        window.mark_acked(0);
        window.mark_acked(1);
        window.mark_acked(2);
        
        assert_eq!(window.window_start(), 3);
        assert_eq!(window.acked_count(), 3);
    }

    #[test]
    fn test_receiver_window() {
        let window = ReceiverWindow::new();
        window.set_total_chunks(100);
        
        assert!(!window.is_complete());
        
        window.mark_received(0);
        window.mark_received(5);
        window.mark_received(10);
        
        assert_eq!(window.received_count(), 3);
        
        let ranges = window.get_received_ranges();
        assert_eq!(ranges, vec![(0, 0), (5, 5), (10, 10)]);
    }
}
