//! Protocol message types for UDP file transfer
//! Compatible with Python server protocol

use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::net::SocketAddr;

/// Protocol message type identifiers (must match Python server)
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageType {
    Ready = 100,
    FileInfo = 101,
    FileInfoAck = 102,
    Chunk = 103,
    Ack = 104,
    Done = 105,
    FinalAck = 106,
    Error = 107,
}

impl MessageType {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            100 => Some(Self::Ready),
            101 => Some(Self::FileInfo),
            102 => Some(Self::FileInfoAck),
            103 => Some(Self::Chunk),
            104 => Some(Self::Ack),
            105 => Some(Self::Done),
            106 => Some(Self::FinalAck),
            107 => Some(Self::Error),
            _ => None,
        }
    }
}

/// Ready message - sent by receiver to indicate readiness
#[derive(Debug, Clone)]
pub struct ReadyMessage;

impl ReadyMessage {
    pub fn encode(&self) -> Bytes {
        Bytes::from_static(&[MessageType::Ready as u8])
    }
}

/// File info message - sent by sender with file metadata
#[derive(Debug, Clone)]
pub struct FileInfoMessage {
    pub filename: String,
    pub file_size: u64,
    pub total_chunks: u64,
    pub sha256: [u8; 32],
}

impl FileInfoMessage {
    /// Encode to bytes (compatible with Python format)
    /// Format: type(1) + name_len(4) + size(8) + chunks(8) + name(n) + sha256(32)
    pub fn encode(&self) -> BytesMut {
        let name_bytes = self.filename.as_bytes();
        let total_len = 1 + 4 + 8 + 8 + name_bytes.len() + 32;
        
        let mut buf = BytesMut::with_capacity(total_len);
        buf.put_u8(MessageType::FileInfo as u8);
        buf.put_u32(name_bytes.len() as u32);  // Network byte order (big-endian)
        buf.put_u64(self.file_size);
        buf.put_u64(self.total_chunks);
        buf.put_slice(name_bytes);
        buf.put_slice(&self.sha256);
        buf
    }

    /// Decode from bytes
    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < 21 {
            return None;
        }
        
        let mut cursor = &data[1..]; // Skip message type
        
        let name_len = cursor.get_u32() as usize;
        let file_size = cursor.get_u64();
        let total_chunks = cursor.get_u64();
        
        let required_len = 21 + name_len + 32;
        if data.len() < required_len {
            return None;
        }
        
        let filename = String::from_utf8(cursor[..name_len].to_vec()).ok()?;
        let mut sha256 = [0u8; 32];
        sha256.copy_from_slice(&cursor[name_len..name_len + 32]);
        
        Some(Self {
            filename,
            file_size,
            total_chunks,
            sha256,
        })
    }
}

/// File info acknowledgment
#[derive(Debug, Clone)]
pub struct FileInfoAckMessage;

impl FileInfoAckMessage {
    pub fn encode(&self) -> Bytes {
        Bytes::from_static(&[MessageType::FileInfoAck as u8])
    }
}

/// Data chunk message
#[derive(Debug, Clone)]
pub struct ChunkMessage {
    pub chunk_id: u32,
    pub crc32: u32,
    pub data: Bytes,
}

impl ChunkMessage {
    /// Encode to bytes
    /// Format: type(1) + chunk_id(4) + crc32(4) + data(n)
    pub fn encode(&self) -> BytesMut {
        let mut buf = BytesMut::with_capacity(9 + self.data.len());
        buf.put_u8(MessageType::Chunk as u8);
        buf.put_u32(self.chunk_id);
        buf.put_u32(self.crc32);
        buf.put_slice(&self.data);
        buf
    }

    /// Decode from bytes
    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < 9 {
            return None;
        }
        
        let mut cursor = &data[1..]; // Skip message type
        let chunk_id = cursor.get_u32();
        let crc32 = cursor.get_u32();
        let chunk_data = Bytes::copy_from_slice(&data[9..]);
        
        Some(Self {
            chunk_id,
            crc32,
            data: chunk_data,
        })
    }
}

/// Range of acknowledged chunks
#[derive(Debug, Clone, Copy)]
pub struct ChunkRange {
    pub start: u32,
    pub end: u32,
}

/// Acknowledgment message with ranges
#[derive(Debug, Clone)]
pub struct AckMessage {
    pub ranges: Vec<ChunkRange>,
}

impl AckMessage {
    /// Encode to bytes
    /// Format: type(1) + num_ranges(2) + [start(4) + end(4)]*
    pub fn encode(&self) -> BytesMut {
        let mut buf = BytesMut::with_capacity(3 + self.ranges.len() * 8);
        buf.put_u8(MessageType::Ack as u8);
        buf.put_u16(self.ranges.len() as u16);
        for range in &self.ranges {
            buf.put_u32(range.start);
            buf.put_u32(range.end);
        }
        buf
    }

    /// Decode from bytes
    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < 3 {
            return None;
        }
        
        let mut cursor = &data[1..]; // Skip message type
        let num_ranges = cursor.get_u16() as usize;
        
        if data.len() < 3 + num_ranges * 8 {
            return None;
        }
        
        let mut ranges = Vec::with_capacity(num_ranges);
        for _ in 0..num_ranges {
            let start = cursor.get_u32();
            let end = cursor.get_u32();
            ranges.push(ChunkRange { start, end });
        }
        
        Some(Self { ranges })
    }

    /// Create from a set of chunk IDs (legacy, slow for large files!)
    pub fn from_chunks(chunks: &std::collections::HashSet<u32>) -> Self {
        if chunks.is_empty() {
            return Self { ranges: vec![] };
        }
        
        let mut sorted: Vec<u32> = chunks.iter().copied().collect();
        sorted.sort_unstable();
        
        let mut ranges = Vec::new();
        let mut start = sorted[0];
        let mut end = sorted[0];
        
        for &chunk_id in &sorted[1..] {
            if chunk_id == end + 1 {
                end = chunk_id;
            } else {
                ranges.push(ChunkRange { start, end });
                start = chunk_id;
                end = chunk_id;
            }
        }
        ranges.push(ChunkRange { start, end });
        
        Self { ranges }
    }
    
    /// Create from ranges directly - EFFICIENT! No HashSet needed.
    pub fn from_ranges(ranges: &[(u32, u32)]) -> Self {
        Self {
            ranges: ranges.iter()
                .map(|&(start, end)| ChunkRange { start, end })
                .collect()
        }
    }

    /// Convert ranges to set of chunk IDs
    pub fn to_chunk_set(&self) -> std::collections::HashSet<u32> {
        let mut set = std::collections::HashSet::new();
        for range in &self.ranges {
            for id in range.start..=range.end {
                set.insert(id);
            }
        }
        set
    }
}

/// Done message - sent when all chunks have been sent
#[derive(Debug, Clone)]
pub struct DoneMessage;

impl DoneMessage {
    pub fn encode(&self) -> Bytes {
        Bytes::from_static(&[MessageType::Done as u8])
    }
}

/// Final acknowledgment with received chunks
#[derive(Debug, Clone)]
pub struct FinalAckMessage {
    pub ranges: Vec<ChunkRange>,
}

impl FinalAckMessage {
    /// Encode to bytes (same format as ACK but with FINAL_ACK type)
    pub fn encode(&self) -> BytesMut {
        let mut buf = BytesMut::with_capacity(3 + self.ranges.len() * 8);
        buf.put_u8(MessageType::FinalAck as u8);
        buf.put_u16(self.ranges.len() as u16);
        for range in &self.ranges {
            buf.put_u32(range.start);
            buf.put_u32(range.end);
        }
        buf
    }

    /// Decode from bytes
    pub fn decode(data: &[u8]) -> Option<Self> {
        if data.len() < 3 {
            return None;
        }
        
        let mut cursor = &data[1..]; // Skip message type
        let num_ranges = cursor.get_u16() as usize;
        
        if data.len() < 3 + num_ranges * 8 {
            return None;
        }
        
        let mut ranges = Vec::with_capacity(num_ranges);
        for _ in 0..num_ranges {
            let start = cursor.get_u32();
            let end = cursor.get_u32();
            ranges.push(ChunkRange { start, end });
        }
        
        Some(Self { ranges })
    }

    /// Create from ACK message
    pub fn from_ack(ack: &AckMessage) -> Self {
        Self {
            ranges: ack.ranges.clone(),
        }
    }
}

/// Server messages (JSON format)
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
#[serde(tag = "type")]
pub enum ServerMessage {
    #[serde(rename = "code_assigned")]
    CodeAssigned { code: String },
    
    #[serde(rename = "peer")]
    Peer { peer: (String, u16) },
    
    #[serde(rename = "joined")]
    Joined { peer: (String, u16) },
    
    #[serde(rename = "go")]
    Go { start_at: f64 },
    
    #[serde(rename = "error")]
    Error { error: String },
}

/// Client requests to server (JSON format)
#[derive(Debug, Clone, serde::Serialize)]
#[serde(tag = "type")]
pub enum ClientRequest {
    #[serde(rename = "request_code")]
    RequestCode,
    
    #[serde(rename = "join")]
    Join { code: String },
}

/// Parsed message from peer
#[derive(Debug)]
pub enum PeerMessage {
    Ready,
    FileInfo(FileInfoMessage),
    FileInfoAck,
    Chunk(ChunkMessage),
    Ack(AckMessage),
    Done,
    FinalAck(FinalAckMessage),
    HolePunch, // Punch packets (type < 100)
}

impl PeerMessage {
    /// Parse a message from raw bytes
    pub fn parse(data: &[u8]) -> Option<Self> {
        if data.is_empty() {
            return None;
        }
        
        let msg_type = data[0];
        
        // Hole punch packets have type < 100
        if msg_type < 100 {
            return Some(Self::HolePunch);
        }
        
        match MessageType::from_u8(msg_type)? {
            MessageType::Ready => Some(Self::Ready),
            MessageType::FileInfo => FileInfoMessage::decode(data).map(Self::FileInfo),
            MessageType::FileInfoAck => Some(Self::FileInfoAck),
            MessageType::Chunk => ChunkMessage::decode(data).map(Self::Chunk),
            MessageType::Ack => AckMessage::decode(data).map(Self::Ack),
            MessageType::Done => Some(Self::Done),
            MessageType::FinalAck => FinalAckMessage::decode(data).map(Self::FinalAck),
            MessageType::Error => None, // Handle errors separately
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_file_info_roundtrip() {
        let original = FileInfoMessage {
            filename: "test.mp4".to_string(),
            file_size: 1024 * 1024,
            total_chunks: 100,
            sha256: [0x42; 32],
        };
        
        let encoded = original.encode();
        let decoded = FileInfoMessage::decode(&encoded).unwrap();
        
        assert_eq!(decoded.filename, original.filename);
        assert_eq!(decoded.file_size, original.file_size);
        assert_eq!(decoded.total_chunks, original.total_chunks);
        assert_eq!(decoded.sha256, original.sha256);
    }

    #[test]
    fn test_ack_from_chunks() {
        let mut chunks = std::collections::HashSet::new();
        chunks.insert(0);
        chunks.insert(1);
        chunks.insert(2);
        chunks.insert(5);
        chunks.insert(6);
        
        let ack = AckMessage::from_chunks(&chunks);
        
        assert_eq!(ack.ranges.len(), 2);
        assert_eq!(ack.ranges[0].start, 0);
        assert_eq!(ack.ranges[0].end, 2);
        assert_eq!(ack.ranges[1].start, 5);
        assert_eq!(ack.ranges[1].end, 6);
    }
}
