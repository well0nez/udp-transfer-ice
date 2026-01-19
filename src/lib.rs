//! UDP File Transfer - High Performance Rust Client
//!
//! A high-performance UDP file transfer client with NAT traversal support.
//! Compatible with the Python signaling server.
//!
//! ## Features
//! - UDP Hole Punching for NAT traversal
//! - Sliding window protocol for reliable transfer
//! - CRC32 and SHA256 verification
//! - Progress bar with ETA
//! - Inactivity timeout handling
//! - Cross-platform (Windows + Linux)
//!
//! ## Performance
//! - Event-driven (no fixed sleeps)
//! - Lock-free data structures where possible
//! - Optimized socket buffers
//! - Batch processing

pub mod protocol;
pub mod transport;
pub mod transfer;
pub mod utils;

pub use protocol::*;
pub use transport::{OptimizedSocket, PunchResult, do_hole_punch, is_hole_punch_packet};
pub use transfer::{FileSender, FileReceiver, SenderWindow, ReceiverWindow};
pub use utils::{checksum, progress};
