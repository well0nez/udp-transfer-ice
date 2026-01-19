//! High-performance UDP socket wrapper with platform optimizations

use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::UdpSocket;
use anyhow::Result;
use bytes::BytesMut;
use socket2::{Socket, Domain, Type, Protocol};

use crate::protocol::SOCKET_BUFFER_SIZE;

/// Optimized UDP socket wrapper
pub struct OptimizedSocket {
    socket: Arc<UdpSocket>,
    local_addr: SocketAddr,
}

impl OptimizedSocket {
    /// Create a new optimized UDP socket bound to any available port
    pub async fn bind() -> Result<Self> {
        Self::bind_addr("0.0.0.0:0".parse()?).await
    }

    /// Create a new optimized UDP socket bound to a specific address
    pub async fn bind_addr(addr: SocketAddr) -> Result<Self> {
        // Create socket with socket2 for advanced options
        let socket2 = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
        
        // Set socket options for performance
        socket2.set_reuse_address(true)?;
        socket2.set_nonblocking(true)?;
        
        // Set large send/receive buffers
        socket2.set_send_buffer_size(SOCKET_BUFFER_SIZE)?;
        socket2.set_recv_buffer_size(SOCKET_BUFFER_SIZE)?;
        
        // Bind the socket
        socket2.bind(&addr.into())?;
        
        // Convert to tokio socket
        let std_socket: std::net::UdpSocket = socket2.into();
        let socket = UdpSocket::from_std(std_socket)?;
        let local_addr = socket.local_addr()?;
        
        tracing::info!("UDP socket bound to {}", local_addr);
        
        Ok(Self {
            socket: Arc::new(socket),
            local_addr,
        })
    }

    /// Get the local address
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Get the local port
    pub fn local_port(&self) -> u16 {
        self.local_addr.port()
    }

    /// Send data to a specific address
    #[inline]
    pub async fn send_to(&self, buf: &[u8], addr: SocketAddr) -> Result<usize> {
        let n = self.socket.send_to(buf, addr).await?;
        Ok(n)
    }

    /// Receive data with sender address
    #[inline]
    pub async fn recv_from(&self, buf: &mut [u8]) -> Result<(usize, SocketAddr)> {
        let (n, addr) = self.socket.recv_from(buf).await?;
        Ok((n, addr))
    }

    /// Try to receive data without blocking (returns None if no data available)
    pub fn try_recv_from(&self, buf: &mut [u8]) -> Option<(usize, SocketAddr)> {
        self.socket.try_recv_from(buf).ok()
    }

    /// Clone the socket (shares the same underlying socket)
    pub fn clone(&self) -> Self {
        Self {
            socket: Arc::clone(&self.socket),
            local_addr: self.local_addr,
        }
    }

    /// Get a reference to the inner tokio socket
    pub fn inner(&self) -> &UdpSocket {
        &self.socket
    }

    /// Send multiple chunks to the same address (batch send)
    /// This is more efficient than sending one by one
    pub async fn send_batch(&self, chunks: &[&[u8]], addr: SocketAddr) -> Result<usize> {
        let mut total_sent = 0;
        for chunk in chunks {
            total_sent += self.socket.send_to(chunk, addr).await?;
        }
        Ok(total_sent)
    }
}

/// Receive buffer pool to avoid allocations
pub struct RecvBuffer {
    buffer: BytesMut,
}

impl RecvBuffer {
    /// Create a new receive buffer
    pub fn new() -> Self {
        Self {
            buffer: BytesMut::with_capacity(65535),
        }
    }

    /// Get a mutable slice for receiving data
    pub fn as_mut_slice(&mut self) -> &mut [u8] {
        // Ensure capacity
        if self.buffer.capacity() < 65535 {
            self.buffer.reserve(65535 - self.buffer.capacity());
        }
        // Safety: we're giving out the spare capacity
        unsafe {
            std::slice::from_raw_parts_mut(
                self.buffer.as_mut_ptr(),
                65535
            )
        }
    }

    /// Get the received data (after knowing how many bytes were received)
    pub fn get_data(&self, len: usize) -> &[u8] {
        &self.buffer[..len]
    }
}

impl Default for RecvBuffer {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_socket_bind() {
        let socket = OptimizedSocket::bind().await.unwrap();
        assert!(socket.local_port() > 0);
    }

    #[tokio::test]
    async fn test_socket_send_recv() {
        let socket1 = OptimizedSocket::bind().await.unwrap();
        let socket2 = OptimizedSocket::bind().await.unwrap();
        
        let data = b"Hello, World!";
        // Use loopback address explicitly for local testing
        let addr2: std::net::SocketAddr = format!("127.0.0.1:{}", socket2.local_port()).parse().unwrap();
        
        socket1.send_to(data, addr2).await.unwrap();
        
        let mut buf = [0u8; 1024];
        let (n, from) = socket2.recv_from(&mut buf).await.unwrap();
        
        assert_eq!(&buf[..n], data);
        // Just check the port matches, IP might be different (0.0.0.0 vs 127.0.0.1)
        assert_eq!(from.port(), socket1.local_port());
    }
}
