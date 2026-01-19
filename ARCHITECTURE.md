# 📋 Rust UDP Transfer - Architektur & Projektplan

## 🎯 Performance-Ziele

| Platform | Ziel-Throughput | Technik |
|----------|-----------------|---------|
| Linux | 80-100+ MB/s | io_uring / standard async |
| Windows | 60-80 MB/s | IOCP via Tokio |
| Latenz | <1ms | Event-driven, keine Sleeps |
| Memory | Minimal | Buffer Pools, Zero-Copy |

---

## 🏗️ Projekt-Struktur

```
rust-client/
├── Cargo.toml
├── ARCHITECTURE.md          # Diese Datei
├── src/
│   ├── main.rs              # CLI entry point
│   ├── lib.rs               # Library exports
│   ├── protocol/
│   │   ├── mod.rs
│   │   ├── messages.rs      # Protocol message types
│   │   └── codec.rs         # Serialization/deserialization
│   ├── transport/
│   │   ├── mod.rs
│   │   ├── udp_socket.rs    # Platform-abstracted UDP
│   │   └── hole_punch.rs    # NAT traversal logic
│   ├── transfer/
│   │   ├── mod.rs
│   │   ├── sender.rs        # File sender with sliding window
│   │   ├── receiver.rs      # File receiver
│   │   └── window.rs        # Sliding window implementation
│   └── utils/
│       ├── mod.rs
│       ├── progress.rs      # Progress bar
│       └── checksum.rs      # SHA256/CRC32
```

---

## 📡 Protocol (Kompatibel mit Python-Server)

### Message Types

| Type | Value | Description |
|------|-------|-------------|
| MSG_READY | 100 | Receiver ready |
| MSG_FILE_INFO | 101 | File metadata |
| MSG_FILE_INFO_ACK | 102 | Metadata acknowledged |
| MSG_CHUNK | 103 | Data chunk |
| MSG_ACK | 104 | Chunk acknowledgment |
| MSG_DONE | 105 | Transfer complete |
| MSG_FINAL_ACK | 106 | Final confirmation |
| MSG_ERROR | 107 | Error message |

### Binary Format

```
CHUNK: [type:u8][chunk_id:u32][crc32:u32][data:1400]
ACK:   [type:u8][num_ranges:u16][ranges:(start:u32,end:u32)*]
FILE_INFO: [type:u8][name_len:u32][size:u64][chunks:u64][name:bytes][sha256:32bytes]
```

---

## 🔧 Implementierungs-Checklist

### Phase 1: Foundation ✅
- [x] Cargo.toml mit Dependencies
- [x] Protocol Messages (messages.rs)
- [x] lib.rs mit Modul-Struktur

### Phase 2: Transport ✅
- [x] UDP Socket Wrapper (udp_socket.rs)
- [x] Hole Punching Logic (hole_punch.rs)
- [x] Server Communication (JSON)

### Phase 3: Transfer ✅
- [x] Sliding Window (window.rs)
- [x] Sender mit Flow Control (sender.rs)
- [x] Receiver mit ACK-Logic (receiver.rs)

### Phase 4: Utils & CLI ✅
- [x] Progress Bar (progress.rs)
- [x] Checksum Utils (checksum.rs)
- [x] CLI mit clap (main.rs)

### Phase 5: Optimierung
- [x] Optimierte Socket-Buffer
- [x] Event-driven (keine fixen Sleeps)
- [ ] Buffer Pools (optional)
- [ ] Platform-specific Tuning (io_uring für Linux)
- [ ] Testing & Benchmarking

---

## 🚀 Key Optimierungen

### 1. Event-Driven statt Sleep
```rust
// ❌ Python: await asyncio.sleep(0.001)
// ✅ Rust: tokio::select! für Event-basiertes Warten

tokio::select! {
    result = socket.recv_from(&mut buf) => handle_packet(result),
    _ = window.needs_retransmit() => retransmit_chunks(),
    _ = shutdown_rx.recv() => break,
}
```

### 2. Batch Processing
```rust
// Mehrere Chunks ohne Pause senden
for chunk_id in window_range {
    socket.send_to(&chunks[chunk_id], peer).await?;
}
// Kein sleep() zwischen Chunks!
```

### 3. Lock-Free ACK Tracking
```rust
// Atomic BitSet für empfangene Chunks
use std::sync::atomic::AtomicU64;
struct AckBitmap(Vec<AtomicU64>);
```

### 4. Buffer Pool
```rust
// Reuse Buffers statt neu allokieren
struct BufferPool {
    buffers: crossbeam::ArrayQueue<BytesMut>,
}
```

---

## 📊 Constants

```rust
pub const CHUNK_SIZE: usize = 1400;      // MTU-safe
pub const WINDOW_SIZE: usize = 256;       // Chunks in flight
pub const PUNCH_DURATION: f64 = 20.0;     // Seconds
pub const PUNCH_RATE: f64 = 15.0;         // Packets/sec
pub const SOCKET_BUFFER: usize = 4 * 1024 * 1024;  // 4 MB
pub const INACTIVITY_TIMEOUT: u64 = 60;   // Seconds
pub const ACK_INTERVAL_MS: u64 = 100;     // ACK every 100ms
```

---

## 🔄 State Machines

### Sender States
```
INIT → CONNECTING → PUNCHING → WAITING_READY → SENDING → FINALIZING → DONE
```

### Receiver States
```
INIT → REQUESTING_CODE → PUNCHING → CONNECTED → RECEIVING → VERIFYING → DONE
```

---

## 🛠️ Build Commands

```bash
# Development
cargo build

# Release (optimiert)
cargo build --release

# Cross-compile für Windows (von Linux)
cargo build --release --target x86_64-pc-windows-gnu

# Run
cargo run -- --server 1.2.3.4:9999 --mode receive
cargo run -- --server 1.2.3.4:9999 --mode send --file test.mp4 --code ABC123
```

---

## 📝 CLI Interface

```
USAGE:
    udp-transfer [OPTIONS] --server <HOST:PORT> --mode <MODE>

OPTIONS:
    -s, --server <HOST:PORT>    Server address
    -m, --mode <MODE>           Mode: send or receive
    -f, --file <FILE>           File to send (sender mode)
    -c, --code <CODE>           Transfer code (sender mode)
    -d, --debug                 Enable debug logging
    -h, --help                  Print help
    -V, --version               Print version
```

---

## 🔗 Kompatibilität

- ✅ Kompatibel mit bestehendem Python-Server (server.py)
- ✅ Gleiches Protokoll wie Python-Clients
- ✅ Cross-platform: Windows + Linux
- ✅ Kann mit Python-Clients kommunizieren

---

## 📅 Implementierungs-Reihenfolge

1. **Cargo.toml** - Dependencies definieren
2. **protocol/messages.rs** - Message Enums
3. **protocol/codec.rs** - Serialization
4. **protocol/mod.rs** - Module exports
5. **utils/checksum.rs** - CRC32/SHA256
6. **utils/progress.rs** - Progress Bar
7. **utils/mod.rs** - Module exports
8. **transport/udp_socket.rs** - Socket Wrapper
9. **transport/hole_punch.rs** - NAT Traversal
10. **transport/mod.rs** - Module exports
11. **transfer/window.rs** - Sliding Window
12. **transfer/sender.rs** - Send Logic
13. **transfer/receiver.rs** - Receive Logic
14. **transfer/mod.rs** - Module exports
15. **lib.rs** - Library root
16. **main.rs** - CLI
