//! File receiver with buffered writes for high performance
//!
//! Buffers chunks in memory and writes sequentially to disk for optimal I/O performance.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::Path;
use std::time::{Duration, Instant};
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncWriteExt, AsyncSeekExt, BufWriter};
use tokio::sync::watch;
use indicatif::ProgressBar;
use anyhow::{Result, anyhow};
use tracing::{info, warn, error, debug};
use bytes::Bytes;

use crate::protocol::*;
use crate::transport::OptimizedSocket;
use crate::utils::{checksum, progress};
use super::window::ReceiverWindow;

/// How many chunks to buffer before flushing to disk
const WRITE_BUFFER_CHUNKS: usize = 1000;
/// How often to flush buffered chunks (in milliseconds)
const FLUSH_INTERVAL_MS: u64 = 200;

/// Receiver state with buffered writes
pub struct FileReceiver {
    socket: OptimizedSocket,
    peer_addr: SocketAddr,
    
    // File info (received from sender)
    file_info: Option<FileInfoMessage>,
    
    // Direct-to-disk file handle
    output_file: Option<BufWriter<File>>,
    temp_file_path: Option<String>,
    
    // Window tracking (bitmap-based, memory efficient!)
    window: ReceiverWindow,
    
    // BUFFERED WRITES: Chunks waiting to be written
    pending_chunks: BTreeMap<u32, Bytes>,
    next_write_chunk: u32,  // Next chunk to write sequentially
    last_flush_time: Instant,
    
    // Progress
    progress_bar: Option<ProgressBar>,
    
    // Timing
    last_ack_time: Instant,
    last_activity: Instant,
    
    // Shutdown (from main)
    shutdown_rx: watch::Receiver<bool>,
}

impl FileReceiver {
    /// Create a new file receiver with external shutdown channel
    pub fn new(
        socket: OptimizedSocket, 
        peer_addr: SocketAddr,
        shutdown_rx: watch::Receiver<bool>,
    ) -> Self {
        Self {
            socket,
            peer_addr,
            file_info: None,
            output_file: None,
            temp_file_path: None,
            window: ReceiverWindow::new(),
            pending_chunks: BTreeMap::new(),
            next_write_chunk: 0,
            last_flush_time: Instant::now(),
            progress_bar: None,
            last_ack_time: Instant::now(),
            last_activity: Instant::now(),
            shutdown_rx,
        }
    }

    /// Check if shutdown was requested
    #[inline]
    fn is_shutdown(&self) -> bool {
        *self.shutdown_rx.borrow()
    }

    /// Send READY signal to sender
    pub async fn send_ready(&self) -> Result<()> {
        let ready_msg = ReadyMessage.encode();
        // Send multiple times for reliability
        for _ in 0..3 {
            self.socket.send_to(&ready_msg, self.peer_addr).await?;
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        info!("READY signal sent!");
        Ok(())
    }

    /// Run the receiver - returns when transfer is complete or failed
    pub async fn run(&mut self) -> Result<()> {
        info!("Waiting for file info...");
        
        let mut recv_buf = [0u8; 65535];
        let inactivity_timeout = Duration::from_secs(INACTIVITY_TIMEOUT_SECS);
        
        loop {
            // Check shutdown
            if self.is_shutdown() {
                return Err(anyhow!("Shutdown requested"));
            }
            
            // Check inactivity timeout
            if self.last_activity.elapsed() > inactivity_timeout {
                return Err(anyhow!("Inactivity timeout ({} seconds) - peer disconnected?", 
                    INACTIVITY_TIMEOUT_SECS));
            }
            
            // Receive with shutdown check
            tokio::select! {
                _ = self.shutdown_rx.changed() => {
                    if self.is_shutdown() {
                        return Err(anyhow!("Shutdown requested"));
                    }
                }
                result = self.socket.recv_from(&mut recv_buf) => {
                    if let Ok((n, from)) = result {
                        if from == self.peer_addr && n > 0 {
                            self.last_activity = Instant::now();
                            
                            if let Some(done) = self.handle_message(&recv_buf[..n]).await? {
                                if done {
                                    return Ok(());
                                }
                            }
                        }
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(10)) => {
                    // Periodic tasks
                }
            }
            
            // Flush pending chunks to disk periodically
            if self.file_info.is_some() && 
               (self.pending_chunks.len() >= WRITE_BUFFER_CHUNKS ||
                self.last_flush_time.elapsed() > Duration::from_millis(FLUSH_INTERVAL_MS)) {
                self.flush_pending_chunks().await?;
            }
            
            // Send periodic ACKs if receiving chunks
            if self.file_info.is_some() && 
               self.window.received_count() > 0 && 
               self.last_ack_time.elapsed() > Duration::from_millis(ACK_INTERVAL_MS) {
                self.send_ack().await?;
                self.last_ack_time = Instant::now();
            }
            
            // Update progress bar
            if let Some(pb) = &self.progress_bar {
                let bytes = self.window.received_bytes(CHUNK_SIZE);
                if let Some(info) = &self.file_info {
                    pb.set_position(bytes.min(info.file_size));
                }
            }
        }
    }

    /// Flush pending chunks to disk - write sequential chunks efficiently
    async fn flush_pending_chunks(&mut self) -> Result<()> {
        if self.pending_chunks.is_empty() {
            return Ok(());
        }
        
        let file = match &mut self.output_file {
            Some(f) => f,
            None => return Ok(()),
        };
        
        // Find the longest sequence of chunks starting from next_write_chunk
        let mut chunks_to_write = Vec::new();
        let mut current = self.next_write_chunk;
        
        while let Some(data) = self.pending_chunks.remove(&current) {
            chunks_to_write.push((current, data));
            current += 1;
        }
        
        // Write sequential chunks
        if !chunks_to_write.is_empty() {
            let first_chunk = chunks_to_write[0].0;
            let offset = first_chunk as u64 * CHUNK_SIZE as u64;
            file.seek(std::io::SeekFrom::Start(offset)).await?;
            
            for (_, data) in &chunks_to_write {
                file.write_all(data).await?;
            }
            
            self.next_write_chunk = current;
            
            debug!("Flushed {} sequential chunks ({}-{})", 
                chunks_to_write.len(), first_chunk, current - 1);
        }
        
        // Also write any other chunks that are getting old (out of order)
        // This prevents memory from growing too large
        if self.pending_chunks.len() > WRITE_BUFFER_CHUNKS * 2 {
            let chunks: Vec<_> = self.pending_chunks.keys().copied().collect();
            for chunk_id in chunks.into_iter().take(WRITE_BUFFER_CHUNKS) {
                if let Some(data) = self.pending_chunks.remove(&chunk_id) {
                    let offset = chunk_id as u64 * CHUNK_SIZE as u64;
                    file.seek(std::io::SeekFrom::Start(offset)).await?;
                    file.write_all(&data).await?;
                }
            }
        }
        
        self.last_flush_time = Instant::now();
        Ok(())
    }

    /// Handle an incoming message
    async fn handle_message(&mut self, data: &[u8]) -> Result<Option<bool>> {
        if let Some(msg) = PeerMessage::parse(data) {
            match msg {
                PeerMessage::FileInfo(info) => {
                    self.handle_file_info(info).await?;
                }
                PeerMessage::Chunk(chunk) => {
                    self.handle_chunk(chunk).await?;
                }
                PeerMessage::Done => {
                    return self.handle_done().await.map(Some);
                }
                PeerMessage::HolePunch => {
                    // Ignore hole punch packets
                }
                _ => {
                    debug!("Received unexpected message type");
                }
            }
        }
        Ok(None)
    }

    /// Handle FILE_INFO message
    async fn handle_file_info(&mut self, info: FileInfoMessage) -> Result<()> {
        if self.file_info.is_some() {
            // Already received, just send ACK again
            let ack = FileInfoAckMessage.encode();
            self.socket.send_to(&ack, self.peer_addr).await?;
            return Ok(());
        }
        
        info!("Receiving: {}", info.filename);
        info!("Size: {:.2} MB ({:.2} GB)", 
            info.file_size as f64 / (1024.0 * 1024.0),
            info.file_size as f64 / (1024.0 * 1024.0 * 1024.0));
        info!("Chunks: {}", info.total_chunks);
        
        // Set up receiver state
        self.window.set_total_chunks(info.total_chunks as u32);
        
        // Create temp file for direct-to-disk writing
        let temp_path = format!("{}.tmp", info.filename);
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .open(&temp_path)
            .await?;
        
        // Pre-allocate file size for performance
        file.set_len(info.file_size).await?;
        
        // 4MB buffer for efficient disk I/O
        self.output_file = Some(BufWriter::with_capacity(4 * 1024 * 1024, file));
        self.temp_file_path = Some(temp_path);
        
        // Create progress bar
        self.progress_bar = Some(progress::create_transfer_bar(
            info.file_size,
            &info.filename
        ));
        
        self.file_info = Some(info);
        
        // Send FILE_INFO_ACK
        let ack = FileInfoAckMessage.encode();
        self.socket.send_to(&ack, self.peer_addr).await?;
        info!("Sent FILE_INFO_ACK");
        
        Ok(())
    }

    /// Handle CHUNK message - buffer in memory for sequential writes!
    async fn handle_chunk(&mut self, chunk: ChunkMessage) -> Result<()> {
        // Verify CRC
        if !checksum::verify_crc32(&chunk.data, chunk.crc32) {
            warn!("CRC mismatch for chunk {}", chunk.chunk_id);
            return Ok(());
        }
        
        // Skip if already received
        if self.window.has_chunk(chunk.chunk_id) {
            return Ok(());
        }
        
        // Mark as received in bitmap
        self.window.mark_received(chunk.chunk_id);
        
        // Buffer the chunk for sequential writing
        self.pending_chunks.insert(chunk.chunk_id, chunk.data);
        
        debug!("Received chunk {} ({}/{}, {} buffered)", 
            chunk.chunk_id, 
            self.window.received_count(),
            self.window.total_chunks(),
            self.pending_chunks.len());
        
        Ok(())
    }

    /// Handle DONE message
    async fn handle_done(&mut self) -> Result<bool> {
        let total = self.window.total_chunks();
        let received = self.window.received_count();
        
        info!("Received DONE - have {}/{} chunks", received, total);
        
        // Flush all remaining chunks
        self.flush_all_pending().await?;
        
        // Send FINAL_ACK
        self.send_final_ack().await?;
        
        // Check if complete
        if !self.window.is_complete() {
            warn!("Transfer incomplete! Missing {} chunks", self.window.missing_count());
            info!("Waiting for missing chunks...");
            return Ok(false);
        }
        
        // Finalize file
        self.finalize_file().await?;
        
        Ok(true)
    }

    /// Flush ALL pending chunks (called at end of transfer)
    async fn flush_all_pending(&mut self) -> Result<()> {
        let file = match &mut self.output_file {
            Some(f) => f,
            None => return Ok(()),
        };
        
        // Write all remaining chunks
        let chunks: Vec<_> = std::mem::take(&mut self.pending_chunks).into_iter().collect();
        
        for (chunk_id, data) in chunks {
            let offset = chunk_id as u64 * CHUNK_SIZE as u64;
            file.seek(std::io::SeekFrom::Start(offset)).await?;
            file.write_all(&data).await?;
        }
        
        file.flush().await?;
        info!("All chunks flushed to disk");
        Ok(())
    }

    /// Send ACK with received ranges - EFFICIENT!
    async fn send_ack(&self) -> Result<()> {
        let ranges = self.window.get_received_ranges();
        let ack = AckMessage::from_ranges(&ranges);
        let encoded = ack.encode();
        self.socket.send_to(&encoded, self.peer_addr).await?;
        Ok(())
    }

    /// Send FINAL_ACK with received ranges
    async fn send_final_ack(&self) -> Result<()> {
        let ranges = self.window.get_received_ranges();
        let ack = AckMessage::from_ranges(&ranges);
        let final_ack = FinalAckMessage::from_ack(&ack);
        let encoded = final_ack.encode();
        self.socket.send_to(&encoded, self.peer_addr).await?;
        info!("Sent FINAL_ACK with {} ranges ({} chunks)", 
            ranges.len(), self.window.received_count());
        Ok(())
    }

    /// Finalize file: flush, verify SHA256, rename
    async fn finalize_file(&mut self) -> Result<()> {
        let info = self.file_info.as_ref()
            .ok_or_else(|| anyhow!("No file info received"))?;
        
        // Finish progress bar
        if let Some(pb) = self.progress_bar.take() {
            pb.finish_with_message("All chunks received - verifying...");
        }
        
        // Flush and close file
        if let Some(mut file) = self.output_file.take() {
            file.flush().await?;
        }
        
        let temp_path = self.temp_file_path.as_ref()
            .ok_or_else(|| anyhow!("No temp file path"))?;
        
        // Verify SHA256
        info!("Verifying SHA256...");
        let calculated = checksum::sha256_file(Path::new(temp_path)).await?;
        
        if calculated == info.sha256 {
            // Rename temp file to final name
            let final_path = &info.filename;
            tokio::fs::rename(temp_path, final_path).await?;
            
            info!("✅ Transfer complete! SHA256 verified.");
            info!("File saved: {}", final_path);
            Ok(())
        } else {
            error!("SHA256 mismatch!");
            error!("Expected: {}", checksum::sha256_to_hex(&info.sha256));
            error!("Got:      {}", checksum::sha256_to_hex(&calculated));
            
            // Delete corrupted temp file
            tokio::fs::remove_file(temp_path).await?;
            
            Err(anyhow!("SHA256 verification failed"))
        }
    }
}

impl Drop for FileReceiver {
    fn drop(&mut self) {
        // Clean up temp file if receiver is dropped before completion
        if let Some(ref path) = self.temp_file_path {
            let _ = std::fs::remove_file(path);
        }
    }
}
