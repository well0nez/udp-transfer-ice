//! File sender with adaptive RTT and congestion control
//!
//! Features:
//! - Dynamic RTT measurement (TCP-style smoothed RTT)
//! - AIMD congestion control (automatic window sizing)
//! - Per-chunk retransmit tracking

use std::collections::{HashSet, HashMap};
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, BufReader};
use tokio::sync::watch;
use bytes::Bytes;
use indicatif::ProgressBar;
use anyhow::{Result, anyhow};
use tracing::{info, warn, debug};

use crate::protocol::*;
use crate::transport::OptimizedSocket;
use crate::utils::{checksum, progress};
use super::window::SenderWindow;

/// Initial RTT estimate (will be refined with measurements)
const INITIAL_RTT_MS: f64 = 100.0;
/// Minimum RTO (retransmit timeout) - MUST be > ACK_INTERVAL (100ms)!
const MIN_RTO_MS: f64 = 250.0;
/// Maximum RTO
const MAX_RTO_MS: f64 = 3000.0;

/// Congestion control: minimum window
const MIN_CWND: usize = 64;
/// Congestion control: maximum window
const MAX_CWND: usize = 16384;
/// Congestion control: initial window
const INITIAL_CWND: usize = 256;
/// Slow start threshold (exponential growth until this)
const INITIAL_SSTHRESH: usize = 4096;

/// RTT estimator using TCP-style smoothed RTT
struct RttEstimator {
    /// Smoothed RTT (SRTT)
    srtt: f64,
    /// RTT variance (RTTVAR)
    rttvar: f64,
    /// Retransmit timeout (RTO)
    rto: f64,
    /// Number of samples
    samples: u32,
}

impl RttEstimator {
    fn new() -> Self {
        Self {
            srtt: INITIAL_RTT_MS,
            rttvar: INITIAL_RTT_MS / 2.0,
            rto: INITIAL_RTT_MS * 3.0,
            samples: 0,
        }
    }

    /// Update RTT estimate with a new sample
    fn update(&mut self, rtt_ms: f64) {
        if self.samples == 0 {
            // First sample
            self.srtt = rtt_ms;
            self.rttvar = rtt_ms / 2.0;
        } else {
            // RFC 6298 algorithm
            let alpha = 0.125;
            let beta = 0.25;
            
            self.rttvar = (1.0 - beta) * self.rttvar + beta * (self.srtt - rtt_ms).abs();
            self.srtt = (1.0 - alpha) * self.srtt + alpha * rtt_ms;
        }
        
        // RTO = SRTT + max(G, 4 * RTTVAR) where G is clock granularity (1ms)
        self.rto = (self.srtt + 4.0 * self.rttvar).clamp(MIN_RTO_MS, MAX_RTO_MS);
        self.samples += 1;
        
        debug!("RTT update: sample={:.1}ms srtt={:.1}ms rttvar={:.1}ms rto={:.1}ms", 
            rtt_ms, self.srtt, self.rttvar, self.rto);
    }

    /// Get current RTO in milliseconds
    fn rto_ms(&self) -> f64 {
        self.rto
    }

    /// Get current RTO as Duration
    fn rto_duration(&self) -> Duration {
        Duration::from_secs_f64(self.rto / 1000.0)
    }
}

/// Cubic-inspired Congestion Control with fast recovery
struct CongestionControl {
    /// Congestion window (in chunks)
    cwnd: usize,
    /// Slow start threshold
    ssthresh: usize,
    /// Maximum cwnd we've reached (for Cubic-style recovery)
    max_cwnd: usize,
    /// Chunks acked since last window increase
    acks_since_increase: usize,
    /// Last time we reacted to loss (for rate limiting)
    last_loss_time: Instant,
    /// Fixed window mode (no congestion control)
    fixed_window: Option<usize>,
}

impl CongestionControl {
    fn new() -> Self {
        Self {
            cwnd: INITIAL_CWND,
            ssthresh: INITIAL_SSTHRESH,
            max_cwnd: INITIAL_CWND,
            acks_since_increase: 0,
            last_loss_time: Instant::now() - Duration::from_secs(10),
            fixed_window: None,
        }
    }
    
    /// Create with fixed window (no congestion control)
    fn with_fixed_window(window: usize) -> Self {
        Self {
            cwnd: window,
            ssthresh: window,
            max_cwnd: window,
            acks_since_increase: 0,
            last_loss_time: Instant::now(),
            fixed_window: Some(window),
        }
    }

    /// Called when chunks are successfully ACKed
    fn on_ack(&mut self, acked_count: usize) {
        // Fixed window mode - no changes
        if self.fixed_window.is_some() {
            return;
        }
        
        self.acks_since_increase += acked_count;
        
        if self.cwnd < self.ssthresh {
            // Slow start: exponential growth
            let increase = acked_count.min(self.ssthresh - self.cwnd);
            self.cwnd = (self.cwnd + increase).min(MAX_CWND);
        } else if self.cwnd < self.max_cwnd {
            // FAST RECOVERY: Cubic-style aggressive growth towards previous max
            // Increase by (max_cwnd - cwnd) / 10 per RTT
            if self.acks_since_increase >= self.cwnd {
                let gap = self.max_cwnd.saturating_sub(self.cwnd);
                let increase = (gap / 10).max(1); // At least +1, up to gap/10
                self.cwnd = (self.cwnd + increase).min(MAX_CWND);
                self.acks_since_increase = 0;
            }
        } else {
            // PROBE: Linear growth above previous max
            if self.acks_since_increase >= self.cwnd {
                self.cwnd = (self.cwnd + 1).min(MAX_CWND);
                self.acks_since_increase = 0;
            }
        }
        
        // Track maximum
        self.max_cwnd = self.max_cwnd.max(self.cwnd);
    }

    /// Called when packet loss is detected (retransmit needed)
    fn on_loss(&mut self) {
        // Fixed window mode - no changes
        if self.fixed_window.is_some() {
            return;
        }
        
        // Rate limit: only react to loss once per 500ms
        if self.last_loss_time.elapsed() < Duration::from_millis(500) {
            return;
        }
        self.last_loss_time = Instant::now();
        
        // Gentle decrease (0.8x) - Cubic-style
        let new_cwnd = ((self.cwnd as f64) * 0.8) as usize;
        self.ssthresh = new_cwnd.max(MIN_CWND);
        self.cwnd = self.ssthresh;
        self.acks_since_increase = 0;
        
        debug!("Congestion: loss detected, cwnd={} ssthresh={} max={}", 
            self.cwnd, self.ssthresh, self.max_cwnd);
    }

    /// Get current window size
    fn window(&self) -> usize {
        self.fixed_window.unwrap_or(self.cwnd)
    }
    
    /// Check if using fixed window
    fn is_fixed(&self) -> bool {
        self.fixed_window.is_some()
    }
}

/// Sender state
pub struct FileSender {
    socket: OptimizedSocket,
    peer_addr: SocketAddr,
    chunks: Vec<Bytes>,
    file_info: FileInfoMessage,
    window: SenderWindow,
    progress_bar: Option<ProgressBar>,
    
    // Tracking: chunks that are sent but not yet acked, with their send time
    in_flight: HashMap<u32, Instant>,
    
    // RTT estimation
    rtt: RttEstimator,
    
    // Congestion control
    cc: CongestionControl,
    
    // Inactivity tracking - detect peer disconnect
    last_ack_time: Instant,
    
    // State flags
    peer_ready: bool,
    file_info_acked: bool,
    
    // Stats
    retransmit_count: u64,
    
    // Shutdown channel (from main)
    shutdown_rx: watch::Receiver<bool>,
}

impl FileSender {
    /// Create a new file sender with pre-calculated SHA256 hash
    pub async fn new_with_hash(
        socket: OptimizedSocket,
        peer_addr: SocketAddr,
        file_path: &str,
        sha256: [u8; 32],
        _window_size: usize, // Now ignored - using congestion control
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<Self> {
        let path = Path::new(file_path);
        if !path.exists() {
            return Err(anyhow!("File not found: {}", file_path));
        }
        
        let file_size = tokio::fs::metadata(path).await?.len();
        let filename = path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unknown")
            .to_string();
        let total_chunks = ((file_size + CHUNK_SIZE as u64 - 1) / CHUNK_SIZE as u64) as u32;
        
        info!("Loading {} chunks into memory...", total_chunks);
        
        let mut chunks = Vec::with_capacity(total_chunks as usize);
        let file = File::open(path).await?;
        let mut reader = BufReader::with_capacity(CHUNK_SIZE * 4, file);
        
        for _ in 0..total_chunks {
            let mut buf = vec![0u8; CHUNK_SIZE];
            let n = reader.read(&mut buf).await?;
            buf.truncate(n);
            chunks.push(Bytes::from(buf));
        }
        
        let file_info = FileInfoMessage {
            filename,
            file_size,
            total_chunks: total_chunks as u64,
            sha256,
        };
        
        let window = SenderWindow::new(total_chunks);
        
        Ok(Self {
            socket,
            peer_addr,
            chunks,
            file_info,
            window,
            progress_bar: None,
            in_flight: HashMap::with_capacity(MAX_CWND),
            rtt: RttEstimator::new(),
            cc: CongestionControl::new(),
            last_ack_time: Instant::now(),
            peer_ready: false,
            file_info_acked: false,
            retransmit_count: 0,
            shutdown_rx,
        })
    }

    /// Create a new file sender (calculates SHA256 - for backwards compatibility)
    #[allow(dead_code)]
    pub async fn new(
        socket: OptimizedSocket,
        peer_addr: SocketAddr,
        file_path: &str,
        window_size: usize,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Result<Self> {
        let path = Path::new(file_path);
        info!("Calculating SHA256...");
        let sha256 = checksum::sha256_file(path).await?;
        info!("SHA256: {}", checksum::sha256_to_hex(&sha256));
        
        Self::new_with_hash(socket, peer_addr, file_path, sha256, window_size, shutdown_rx).await
    }

    #[inline]
    fn is_shutdown(&self) -> bool {
        *self.shutdown_rx.borrow()
    }

    pub async fn run(&mut self) -> Result<()> {
        info!("Waiting for receiver to be ready...");
        let ready_timeout = Duration::from_secs(10);
        let start = Instant::now();
        
        while !self.peer_ready && start.elapsed() < ready_timeout {
            if self.is_shutdown() {
                return Err(anyhow!("Shutdown requested"));
            }
            if self.check_for_messages().await? {
                // Got a message
            }
        }
        
        if !self.peer_ready {
            return Err(anyhow!("Timeout waiting for receiver READY signal"));
        }
        
        info!("Receiver ready! Starting file transfer...");
        info!("Using adaptive congestion control (initial window: {})", self.cc.window());
        
        self.send_file_info().await?;
        
        self.progress_bar = Some(progress::create_transfer_bar(
            self.file_info.file_size,
            &self.file_info.filename
        ));
        
        self.send_file().await?;
        self.finalize_transfer().await?;
        
        if let Some(pb) = &self.progress_bar {
            pb.finish_with_message("Transfer complete!");
        }
        
        info!("Stats: {} retransmits, final RTT={:.1}ms, final window={}", 
            self.retransmit_count, self.rtt.srtt, self.cc.window());
        
        Ok(())
    }

    async fn send_file_info(&mut self) -> Result<()> {
        let info_data = self.file_info.encode();
        let max_retries = 20;
        
        for retry in 0..max_retries {
            if self.is_shutdown() {
                return Err(anyhow!("Shutdown requested"));
            }
            
            self.socket.send_to(&info_data, self.peer_addr).await?;
            
            if retry == 0 {
                info!("Sent file info, waiting for ACK...");
            } else {
                info!("Retrying file info ({}/{})", retry + 1, max_retries);
            }
            
            let start = Instant::now();
            while start.elapsed() < Duration::from_millis(500) {
                if self.check_for_messages().await? && self.file_info_acked {
                    info!("FILE_INFO acknowledged!");
                    return Ok(());
                }
            }
        }
        
        Err(anyhow!("Failed to send FILE_INFO - no ACK after {} retries", max_retries))
    }

    /// Send file using adaptive RTT and congestion control
    async fn send_file(&mut self) -> Result<()> {
        let mut recv_buf = [0u8; 65535];
        let mut last_progress_update = Instant::now();
        let mut last_stats_log = Instant::now();
        let inactivity_timeout = Duration::from_secs(INACTIVITY_TIMEOUT_SECS);
        
        // Reset inactivity timer at start of transfer
        self.last_ack_time = Instant::now();
        
        while !self.window.is_complete() {
            if self.is_shutdown() {
                return Err(anyhow!("Shutdown requested"));
            }
            
            // Check for peer inactivity (no ACKs received)
            if self.last_ack_time.elapsed() > inactivity_timeout {
                return Err(anyhow!(
                    "Inactivity timeout ({} seconds) - peer disconnected?", 
                    INACTIVITY_TIMEOUT_SECS
                ));
            }
            
            let now = Instant::now();
            let rto = self.rtt.rto_duration();
            let current_window = self.cc.window();
            
            // Calculate window bounds
            let window_start = self.window.window_start();
            let window_end = std::cmp::min(
                window_start + current_window as u32,
                self.file_info.total_chunks as u32
            );
            
            let mut sent_count = 0;
            let mut retransmit_count = 0;
            
            // First: Retransmit chunks that have timed out
            let timed_out_chunks: Vec<u32> = self.in_flight.iter()
                .filter(|(_, send_time)| now.duration_since(**send_time) > rto)
                .map(|(chunk_id, _)| *chunk_id)
                .collect();
            
            for chunk_id in timed_out_chunks {
                if !self.window.is_acked(chunk_id) {
                    self.send_chunk(chunk_id).await?;
                    self.in_flight.insert(chunk_id, now);
                    retransmit_count += 1;
                    sent_count += 1;
                    
                    if sent_count >= 100 {
                        break; // Limit retransmits per iteration
                    }
                } else {
                    self.in_flight.remove(&chunk_id);
                }
            }
            
            // Just count retransmits, DON'T call on_loss()!
            // Timeouts != loss! ACK might just be slow.
            // We only reduce cwnd on EXPLICIT gaps in ACKs (see handle_message)
            if retransmit_count > 0 {
                self.retransmit_count += retransmit_count as u64;
                // NO on_loss() here anymore!
            }
            
            // Second: Send new chunks in window that aren't in flight yet
            for chunk_id in window_start..window_end {
                // Don't exceed current congestion window
                if self.in_flight.len() >= self.cc.window() {
                    break;
                }
                
                // Skip if already acked
                if self.window.is_acked(chunk_id) {
                    self.in_flight.remove(&chunk_id);
                    continue;
                }
                
                // Skip if already in flight (not timed out yet)
                if self.in_flight.contains_key(&chunk_id) {
                    continue;
                }
                
                // Send this chunk
                self.send_chunk(chunk_id).await?;
                self.in_flight.insert(chunk_id, now);
                sent_count += 1;
                
                // Limit sends per loop iteration to prevent flooding
                if sent_count >= 500 {
                    break;
                }
            }
            
            // Receive ACKs - wait longer if nothing to send
            let recv_timeout = if sent_count == 0 {
                Duration::from_millis(10)
            } else {
                Duration::from_micros(100)
            };
            
            tokio::select! {
                _ = self.shutdown_rx.changed() => {
                    if self.is_shutdown() {
                        return Err(anyhow!("Shutdown requested"));
                    }
                }
                result = self.socket.recv_from(&mut recv_buf) => {
                    if let Ok((n, from)) = result {
                        if from == self.peer_addr && n > 0 {
                            self.handle_message(&recv_buf[..n]).await?;
                        }
                    }
                }
                _ = tokio::time::sleep(recv_timeout) => {}
            }
            
            // Update progress bar
            if last_progress_update.elapsed() > Duration::from_millis(100) {
                if let Some(pb) = &self.progress_bar {
                    let bytes_acked = self.window.acked_bytes(CHUNK_SIZE);
                    pb.set_position(bytes_acked.min(self.file_info.file_size));
                }
                last_progress_update = Instant::now();
            }
            
            // Log stats periodically
            if last_stats_log.elapsed() > Duration::from_secs(5) {
                info!("Progress: {}/{} chunks, cwnd={}, rtt={:.1}ms, in_flight={}, retransmits={}", 
                    self.window.acked_count(), 
                    self.file_info.total_chunks,
                    self.cc.window(),
                    self.rtt.srtt,
                    self.in_flight.len(),
                    self.retransmit_count);
                last_stats_log = Instant::now();
            }
        }
        
        Ok(())
    }

    async fn send_chunk(&mut self, chunk_id: u32) -> Result<()> {
        let chunk_data = &self.chunks[chunk_id as usize];
        let crc = checksum::crc32(chunk_data);
        
        let msg = ChunkMessage {
            chunk_id,
            crc32: crc,
            data: chunk_data.clone(),
        };
        
        let encoded = msg.encode();
        self.socket.send_to(&encoded, self.peer_addr).await?;
        self.window.mark_sent(chunk_id);
        
        Ok(())
    }

    async fn finalize_transfer(&mut self) -> Result<()> {
        let max_retries = 10;
        let mut recv_buf = [0u8; 65535];
        
        for retry in 0..max_retries {
            if self.is_shutdown() {
                return Err(anyhow!("Shutdown requested"));
            }
            
            let done_msg = DoneMessage.encode();
            self.socket.send_to(&done_msg, self.peer_addr).await?;
            
            if retry == 0 {
                info!("Sent DONE, waiting for FINAL_ACK...");
            }
            
            let start = Instant::now();
            while start.elapsed() < Duration::from_secs(2) {
                tokio::select! {
                    _ = self.shutdown_rx.changed() => {
                        if self.is_shutdown() {
                            return Err(anyhow!("Shutdown requested"));
                        }
                    }
                    result = self.socket.recv_from(&mut recv_buf) => {
                        if let Ok((n, from)) = result {
                            if from == self.peer_addr && n > 0 {
                                if let Some(PeerMessage::FinalAck(final_ack)) = PeerMessage::parse(&recv_buf[..n]) {
                                    let peer_has = final_ack.ranges.iter()
                                        .flat_map(|r| r.start..=r.end)
                                        .collect::<HashSet<_>>();
                                    
                                    let total = self.file_info.total_chunks as u32;
                                    info!("Received FINAL_ACK: Peer has {}/{} chunks", peer_has.len(), total);
                                    
                                    if peer_has.len() as u32 >= total {
                                        info!("✅ Transfer complete! Receiver confirmed all chunks.");
                                        return Ok(());
                                    }
                                    
                                    let missing = self.window.missing_chunks(&peer_has);
                                    info!("Resending {} missing chunks...", missing.len());
                                    for chunk_id in missing {
                                        self.send_chunk(chunk_id).await?;
                                    }
                                }
                            }
                        }
                    }
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                }
            }
            
            warn!("FINAL_ACK timeout, retry {}/{}", retry + 1, max_retries);
        }
        
        Err(anyhow!("Failed to get FINAL_ACK after {} retries", max_retries))
    }

    async fn check_for_messages(&mut self) -> Result<bool> {
        let mut recv_buf = [0u8; 65535];
        
        tokio::select! {
            _ = self.shutdown_rx.changed() => {
                if self.is_shutdown() {
                    return Err(anyhow!("Shutdown requested"));
                }
                Ok(false)
            }
            result = self.socket.recv_from(&mut recv_buf) => {
                if let Ok((n, from)) = result {
                    if from == self.peer_addr && n > 0 {
                        self.handle_message(&recv_buf[..n]).await?;
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            _ = tokio::time::sleep(Duration::from_millis(50)) => {
                Ok(false)
            }
        }
    }

    async fn handle_message(&mut self, data: &[u8]) -> Result<()> {
        let now = Instant::now();
        
        if let Some(msg) = PeerMessage::parse(data) {
            match msg {
                PeerMessage::Ready => {
                    self.peer_ready = true;
                    info!("Received READY signal from receiver");
                }
                PeerMessage::FileInfoAck => {
                    self.file_info_acked = true;
                    debug!("Received FILE_INFO_ACK");
                }
                PeerMessage::Ack(ack) => {
                    // Update inactivity timer - peer is alive!
                    self.last_ack_time = Instant::now();
                    
                    // Measure RTT from acked chunks and update congestion control
                    let mut acked_count = 0;
                    for range in &ack.ranges {
                        for chunk_id in range.start..=range.end {
                            if let Some(send_time) = self.in_flight.remove(&chunk_id) {
                                // Only use RTT sample if this wasn't a retransmit
                                // (Karn's algorithm: don't use RTT from retransmitted packets)
                                let rtt_ms = now.duration_since(send_time).as_secs_f64() * 1000.0;
                                if rtt_ms < self.rtt.rto_ms() * 2.0 {
                                    // Likely not a retransmit
                                    self.rtt.update(rtt_ms);
                                }
                                acked_count += 1;
                            }
                        }
                    }
                    
                    // Update congestion control
                    if acked_count > 0 {
                        self.cc.on_ack(acked_count);
                    }
                    
                    let ranges: Vec<(u32, u32)> = ack.ranges.iter()
                        .map(|r| (r.start, r.end))
                        .collect();
                    self.window.mark_acked_ranges(&ranges);
                    
                    debug!("ACK: {} chunks, cwnd={}, rtt={:.1}ms, in_flight={}", 
                        acked_count, self.cc.window(), self.rtt.srtt, self.in_flight.len());
                }
                PeerMessage::HolePunch => {}
                _ => {
                    debug!("Received unexpected message type");
                }
            }
        }
        Ok(())
    }
}
