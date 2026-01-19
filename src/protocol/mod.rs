//! Protocol module - message types and encoding/decoding

pub mod messages;

pub use messages::*;

/// Protocol constants
pub const CHUNK_SIZE: usize = 1400;  // MTU-safe, no fragmentation
pub const WINDOW_SIZE: usize = 256;
pub const PUNCH_DURATION_SECS: f64 = 20.0;
pub const PUNCH_RATE_PER_SEC: f64 = 15.0;
pub const SOCKET_BUFFER_SIZE: usize = 4 * 1024 * 1024; // 4 MB
pub const INACTIVITY_TIMEOUT_SECS: u64 = 60;
pub const ACK_INTERVAL_MS: u64 = 50;  // 50ms for faster feedback

/// Hole punch packet (8 null bytes)
pub const HOLE_PUNCH_PACKET: &[u8] = &[0u8; 8];
