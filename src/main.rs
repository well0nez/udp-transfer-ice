//! UDP File Transfer - High Performance Rust Client
//!
//! Usage:
//!   Receive: udp-transfer -s server:port -m receive
//!   Send:    udp-transfer -s server:port -m send -f file.mp4 -c CODE123

use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;
use clap::{Parser, ValueEnum};
use tokio::sync::watch;
use anyhow::{Result, anyhow};
use tracing::{info, error, warn, Level};
use tracing_subscriber::FmtSubscriber;

use udp_transfer::{
    protocol::*,
    transport::*,
    transfer::*,
    utils::checksum,
};

#[derive(Debug, Clone, Copy, ValueEnum)]
enum Mode {
    Send,
    Receive,
}

#[derive(Parser, Debug)]
#[command(name = "udp-transfer")]
#[command(author = "UDP Transfer Team")]
#[command(version = "1.0.0")]
#[command(about = "High-performance UDP file transfer with NAT traversal")]
struct Args {
    /// Server address (host:port)
    #[arg(short, long)]
    server: String,
    
    /// Mode: send or receive
    #[arg(short, long, value_enum)]
    mode: Mode,
    
    /// File to send (sender mode only)
    #[arg(short, long)]
    file: Option<String>,
    
    /// Transfer code (sender mode only)
    #[arg(short, long)]
    code: Option<String>,
    
    /// Window size - chunks in flight (default: 256, max: 8192)
    #[arg(short, long, default_value = "256")]
    window: usize,
    
    /// Enable debug logging
    #[arg(long)]
    debug: bool,
}

/// Pre-calculated file info (SHA256 calculated before connection)
struct PreparedFile {
    file_path: String,
    file_size: u64,
    total_chunks: u32,
    sha256: [u8; 32],
}

/// Client state
struct Client {
    socket: OptimizedSocket,
    server_addr: SocketAddr,
    mode: Mode,
    prepared_file: Option<PreparedFile>,
    code: Option<String>,
    window_size: usize,
    
    // Connection state
    peer_addr: Option<SocketAddr>,
    connected: bool,
    transfer_code: Option<String>,
    
    // Shutdown coordination
    shutdown_tx: watch::Sender<bool>,
    shutdown_rx: watch::Receiver<bool>,
    connected_tx: watch::Sender<Option<SocketAddr>>,
    connected_rx: watch::Receiver<Option<SocketAddr>>,
}

impl Client {
    async fn new(
        server_addr: SocketAddr, 
        mode: Mode, 
        file_path: Option<String>, 
        code: Option<String>,
        window_size: usize,
    ) -> Result<Self> {
        let socket = OptimizedSocket::bind().await?;
        let (shutdown_tx, shutdown_rx) = watch::channel(false);
        let (connected_tx, connected_rx) = watch::channel(None);
        
        // Pre-calculate SHA256 for sender mode BEFORE connection
        let prepared_file = if let (Mode::Send, Some(ref path)) = (mode, &file_path) {
            info!("Preparing file: {}", path);
            let file_path_obj = Path::new(path);
            
            if !file_path_obj.exists() {
                return Err(anyhow!("File not found: {}", path));
            }
            
            let file_size = tokio::fs::metadata(file_path_obj).await?.len();
            let total_chunks = ((file_size + CHUNK_SIZE as u64 - 1) / CHUNK_SIZE as u64) as u32;
            
            info!("File size: {:.2} MB ({} chunks)", 
                file_size as f64 / (1024.0 * 1024.0), total_chunks);
            
            // Calculate SHA256 BEFORE connecting (wichtig!)
            info!("Calculating SHA256 (before connection)...");
            let sha256 = checksum::sha256_file(file_path_obj).await?;
            info!("SHA256: {}", checksum::sha256_to_hex(&sha256));
            
            Some(PreparedFile {
                file_path: path.clone(),
                file_size,
                total_chunks,
                sha256,
            })
        } else {
            None
        };
        
        Ok(Self {
            socket,
            server_addr,
            mode,
            prepared_file,
            code,
            window_size,
            peer_addr: None,
            connected: false,
            transfer_code: None,
            shutdown_tx,
            shutdown_rx,
            connected_tx,
            connected_rx,
        })
    }

    async fn run(&mut self) -> Result<()> {
        match self.mode {
            Mode::Receive => self.run_receiver().await,
            Mode::Send => self.run_sender().await,
        }
    }

    async fn run_receiver(&mut self) -> Result<()> {
        info!("Running in RECEIVE mode");
        info!("Requesting transfer code from server...");
        
        // Request code from server
        let request = ClientRequest::RequestCode;
        let json = serde_json::to_vec(&request)?;
        self.socket.send_to(&json, self.server_addr).await?;
        
        // Wait for code and peer info
        self.wait_for_connection().await?;
        
        if !self.connected {
            return Err(anyhow!("Failed to establish connection"));
        }
        
        let peer_addr = self.peer_addr.ok_or_else(|| anyhow!("No peer address"))?;
        info!("✅ Connected to peer: {}", peer_addr);
        
        // Create receiver with shared shutdown_rx
        let mut receiver = FileReceiver::new(
            self.socket.clone(), 
            peer_addr,
            self.shutdown_rx.clone(),
        );
        receiver.send_ready().await?;
        receiver.run().await
    }

    async fn run_sender(&mut self) -> Result<()> {
        let prepared = self.prepared_file.take()
            .ok_or_else(|| anyhow!("File not prepared"))?;
        let code = self.code.clone()
            .ok_or_else(|| anyhow!("--code required for send mode"))?;
        
        info!("Running in SEND mode");
        info!("File: {}", prepared.file_path);
        info!("Code: {}", code);
        info!("Window size: {} chunks ({:.1} MB in-flight)", 
            self.window_size, 
            (self.window_size * CHUNK_SIZE) as f64 / (1024.0 * 1024.0));
        
        // Join session with code
        let request = ClientRequest::Join { code: code.clone() };
        let json = serde_json::to_vec(&request)?;
        self.socket.send_to(&json, self.server_addr).await?;
        
        // Wait for peer info and connection
        self.wait_for_connection().await?;
        
        if !self.connected {
            return Err(anyhow!("Failed to establish connection"));
        }
        
        let peer_addr = self.peer_addr.ok_or_else(|| anyhow!("No peer address"))?;
        info!("✅ Connected to peer: {}", peer_addr);
        
        // Create sender with pre-calculated SHA256 and shared shutdown_rx
        let mut sender = FileSender::new_with_hash(
            self.socket.clone(), 
            peer_addr, 
            &prepared.file_path,
            prepared.sha256,
            self.window_size,
            self.shutdown_rx.clone(),
        ).await?;
        sender.run().await
    }

    async fn wait_for_connection(&mut self) -> Result<()> {
        let mut recv_buf = [0u8; 65535];
        let timeout = Duration::from_secs(300); // 5 minutes for receiver to wait for sender
        let start = std::time::Instant::now();
        
        // Keepalive interval for receiver mode (keeps NAT mapping alive)
        let mut keepalive_interval = tokio::time::interval(Duration::from_secs(10));
        keepalive_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut got_code = false; // Only send keepalives after we got the code
        let mut hole_punch_started = false; // Stop keepalives once hole punch starts
        
        while !self.connected && start.elapsed() < timeout {
            // Check for shutdown
            if *self.shutdown_rx.borrow() {
                return Err(anyhow!("Shutdown requested"));
            }
            
            tokio::select! {
                // Check for shutdown signal
                _ = self.shutdown_rx.changed() => {
                    if *self.shutdown_rx.borrow() {
                        return Err(anyhow!("Shutdown requested"));
                    }
                }
                
                // Send keepalives to server (receiver mode only, while waiting for sender)
                _ = keepalive_interval.tick(), if matches!(self.mode, Mode::Receive) && got_code && !hole_punch_started => {
                    let keepalive = serde_json::json!({"type": "keepalive"});
                    if let Err(e) = self.socket.send_to(keepalive.to_string().as_bytes(), self.server_addr).await {
                        warn!("Failed to send keepalive: {}", e);
                    } else {
                        tracing::debug!("📡 Keepalive sent to server");
                    }
                }
                
                result = self.socket.recv_from(&mut recv_buf) => {
                    if let Ok((n, from)) = result {
                        if from == self.server_addr {
                            // Track if we got the code (for keepalive logic)
                            if let Ok(msg) = serde_json::from_slice::<ServerMessage>(&recv_buf[..n]) {
                                if matches!(msg, ServerMessage::CodeAssigned { .. }) {
                                    got_code = true;
                                }
                                if matches!(msg, ServerMessage::Go { .. }) {
                                    hole_punch_started = true;
                                }
                            }
                            self.handle_server_message(&recv_buf[..n]).await?;
                        } else if self.peer_addr.is_some() {
                            // Check if from peer (same IP, port might differ)
                            let peer = self.peer_addr.unwrap();
                            if from.ip() == peer.ip() {
                                if from.port() != peer.port() {
                                    info!("Peer port updated: {} -> {}", peer.port(), from.port());
                                    self.peer_addr = Some(from);
                                }
                                self.connected = true;
                                let _ = self.connected_tx.send(Some(from));
                                info!("✅ Hole punch succeeded with {}", from);
                            }
                        }
                    }
                }
                _ = tokio::time::sleep(Duration::from_millis(100)) => {
                    // Check connected status from hole punch task
                    if let Some(addr) = *self.connected_rx.borrow() {
                        self.peer_addr = Some(addr);
                        self.connected = true;
                    }
                }
            }
        }
        
        Ok(())
    }

    async fn handle_server_message(&mut self, data: &[u8]) -> Result<()> {
        let msg: ServerMessage = serde_json::from_slice(data)?;
        
        match msg {
            ServerMessage::CodeAssigned { code } => {
                info!("📋 Your code: {}", code);
                info!("Share this code with the sender!");
                self.transfer_code = Some(code);
            }
            ServerMessage::Peer { peer } => {
                let addr: SocketAddr = format!("{}:{}", peer.0, peer.1).parse()?;
                info!("Peer discovered: {}", addr);
                self.peer_addr = Some(addr);
            }
            ServerMessage::Joined { peer } => {
                let addr: SocketAddr = format!("{}:{}", peer.0, peer.1).parse()?;
                info!("Peer discovered: {}", addr);
                self.peer_addr = Some(addr);
            }
            ServerMessage::Go { start_at } => {
                if let Some(peer_addr) = self.peer_addr {
                    info!("Starting hole punch...");
                    
                    // Spawn hole punch task
                    let socket = self.socket.clone();
                    let connected_tx = self.connected_tx.clone();
                    let shutdown_rx = self.shutdown_rx.clone();
                    
                    tokio::spawn(async move {
                        match do_hole_punch(&socket, peer_addr, start_at, connected_tx, shutdown_rx).await {
                            Ok(PunchResult::Success { peer_addr }) => {
                                info!("Hole punch successful to {}", peer_addr);
                            }
                            Ok(PunchResult::Timeout { packets_sent }) => {
                                error!("Hole punch timed out after {} packets", packets_sent);
                            }
                            Ok(PunchResult::Cancelled) => {
                                info!("Hole punch cancelled");
                            }
                            Err(e) => {
                                error!("Hole punch error: {}", e);
                            }
                        }
                    });
                }
            }
            ServerMessage::Error { error: err } => {
                error!("Server error: {}", err);
                return Err(anyhow!("Server error: {}", err));
            }
        }
        
        Ok(())
    }

    #[allow(dead_code)]
    fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    
    // Set up logging
    let level = if args.debug { Level::DEBUG } else { Level::INFO };
    let _subscriber = FmtSubscriber::builder()
        .with_max_level(level)
        .with_target(false)
        .with_thread_ids(false)
        .with_file(false)
        .with_line_number(false)
        .init();
    
    // Parse server address
    let server_addr: SocketAddr = args.server.parse()
        .map_err(|_| anyhow!("Invalid server address: {}", args.server))?;
    
    // Validate arguments
    if matches!(args.mode, Mode::Send) {
        if args.file.is_none() {
            return Err(anyhow!("--file required for send mode"));
        }
        if args.code.is_none() {
            return Err(anyhow!("--code required for send mode"));
        }
    }
    
    // Clamp window size
    let window_size = args.window.clamp(64, 8192);
    if window_size != args.window {
        warn!("Window size clamped to {} (min: 64, max: 8192)", window_size);
    }
    
    // Create and run client
    let mut client = Client::new(
        server_addr, 
        args.mode, 
        args.file, 
        args.code,
        window_size,
    ).await?;
    
    // Handle Ctrl+C - properly propagate shutdown
    let shutdown_tx = client.shutdown_tx.clone();
    tokio::spawn(async move {
        tokio::signal::ctrl_c().await.ok();
        error!("🛑 Ctrl+C received, shutting down...");
        let _ = shutdown_tx.send(true);
        // Force exit after 2 seconds if graceful shutdown fails
        tokio::time::sleep(Duration::from_secs(2)).await;
        error!("Force exit!");
        std::process::exit(1);
    });
    
    // Run client
    match client.run().await {
        Ok(()) => {
            info!("Transfer completed successfully!");
            Ok(())
        }
        Err(e) => {
            error!("Transfer failed: {}", e);
            Err(e)
        }
    }
}
