//! UDP Hole Punching implementation

use std::net::SocketAddr;
use std::time::{Duration, Instant};
use tokio::sync::watch;
use anyhow::Result;
use tracing::{info, debug, error, warn};

use super::udp_socket::OptimizedSocket;
use crate::protocol::{HOLE_PUNCH_PACKET, PUNCH_DURATION_SECS, PUNCH_RATE_PER_SEC};

/// Result of hole punching attempt
#[derive(Debug, Clone)]
pub enum PunchResult {
    /// Successfully established connection
    Success { peer_addr: SocketAddr },
    /// Hole punching timed out
    Timeout { packets_sent: u32 },
    /// Cancelled by shutdown signal
    Cancelled,
}

/// Perform UDP hole punching to establish P2P connection
/// 
/// This function sends punch packets at the specified rate until either:
/// - A packet is received from the peer (success)
/// - The duration expires (timeout)
/// - A shutdown signal is received (cancelled)
pub async fn do_hole_punch(
    socket: &OptimizedSocket,
    peer_addr: SocketAddr,
    start_at: f64,
    connected_tx: watch::Sender<Option<SocketAddr>>,
    mut shutdown_rx: watch::Receiver<bool>,
) -> Result<PunchResult> {
    // Wait until start time
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs_f64();
    
    if start_at > now {
        let wait_duration = Duration::from_secs_f64(start_at - now);
        debug!("Waiting {:.2}s before starting hole punch", wait_duration.as_secs_f64());
        tokio::time::sleep(wait_duration).await;
    }

    info!("Starting hole punch to {}", peer_addr);
    
    let interval = Duration::from_secs_f64(1.0 / PUNCH_RATE_PER_SEC);
    let end_time = Instant::now() + Duration::from_secs_f64(PUNCH_DURATION_SECS);
    let mut punch_count: u32 = 0;
    let mut interval_timer = tokio::time::interval(interval);

    // Receive buffer for checking incoming packets
    let mut recv_buf = [0u8; 65535];

    loop {
        tokio::select! {
            // Check for shutdown signal
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    info!("Hole punch cancelled by shutdown");
                    return Ok(PunchResult::Cancelled);
                }
            }
            
            // Send punch packet at regular intervals
            _ = interval_timer.tick() => {
                if Instant::now() >= end_time {
                    error!("❌ Hole punch failed after {} packets", punch_count);
                    return Ok(PunchResult::Timeout { packets_sent: punch_count });
                }
                
                socket.send_to(HOLE_PUNCH_PACKET, peer_addr).await?;
                punch_count += 1;
                
                if punch_count <= 3 || punch_count % 50 == 0 {
                    debug!("📤 PUNCH #{} sent to {}", punch_count, peer_addr);
                }
            }
            
            // Check for incoming packets
            result = socket.recv_from(&mut recv_buf) => {
                if let Ok((_, from_addr)) = result {
                    // Check if packet is from peer (same IP, port might differ due to NAT)
                    if from_addr.ip() == peer_addr.ip() {
                        let actual_peer = if from_addr.port() != peer_addr.port() {
                            info!("Peer port updated: {} -> {}", peer_addr.port(), from_addr.port());
                            from_addr
                        } else {
                            peer_addr
                        };
                        
                        info!("✅ Hole punch succeeded with {} (sent {} packets)", actual_peer, punch_count);
                        
                        // Notify about connection
                        let _ = connected_tx.send(Some(actual_peer));
                        
                        // Send confirmation packets to ensure peer receives them too
                        info!("Sending confirmation packets...");
                        for _ in 0..20 {
                            socket.send_to(HOLE_PUNCH_PACKET, actual_peer).await?;
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        info!("Confirmation packets sent!");
                        
                        return Ok(PunchResult::Success { peer_addr: actual_peer });
                    }
                }
            }
        }
    }
}

/// Check if an incoming packet is a hole punch packet
#[inline]
pub fn is_hole_punch_packet(data: &[u8]) -> bool {
    // Hole punch packets are 8 null bytes or less
    // Protocol messages have type >= 100 and are longer
    data.len() <= 8 && data.iter().all(|&b| b < 100)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_hole_punch_packet() {
        assert!(is_hole_punch_packet(&[0u8; 8]));
        assert!(is_hole_punch_packet(&[0, 0, 0, 0]));
        assert!(is_hole_punch_packet(&[])); // empty
        assert!(!is_hole_punch_packet(&[100])); // type >= 100 (MSG_READY)
        assert!(!is_hole_punch_packet(&[103, 1, 2, 3, 4, 5, 6, 7, 8, 9])); // MSG_CHUNK (long)
    }
}
