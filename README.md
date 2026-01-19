# 🚀 UDP Transfer - High-Performance Rust Client

Ein hochoptimierter UDP File Transfer Client in Rust mit NAT Traversal (Hole Punching).

Hinweis: Dieses Repo enthaelt nur den Rust-Client. Der Rendezvous-Server und der Python-Client liegen in `python-udp-transfer`. Beide sprechen das gleiche Protokoll und sind kompatibel.

## ⚡ Performance

| Platform | Python Client | Rust Client |
|----------|---------------|-------------|
| Linux | ~3 MB/s | **80-100+ MB/s** (Ziel) |
| Windows | ~600 KB/s | **60-80 MB/s** (Ziel) |

## 🔥 Key Features

- **Event-Driven** - Keine fixen `sleep()` calls
- **Optimierte Sockets** - 4 MB Buffer, platform-optimiert
- **Lock-Free Tracking** - Atomare Operationen für ACK-Tracking
- **Zero-Copy** - Wo möglich, keine unnötigen Kopien
- **Sliding Window** - 256 Chunks in-flight für maximalen Throughput
- **CRC32 + SHA256** - Integrität auf Chunk- und File-Level

## 📦 Installation

```bash
# Build Release
cargo build --release

# Binary liegt in:
./target/release/udp-transfer
```

## 🎯 Usage

### Receiver (wartet auf Datei)
```bash
./udp-transfer -s SERVER_IP:9999 -m receive
```

### Sender (sendet Datei)
```bash
./udp-transfer -s SERVER_IP:9999 -m send -f myfile.mp4 -c CODE123
```

### Mit Debug-Logging
```bash
./udp-transfer -s SERVER_IP:9999 -m receive -d
```

## 📋 CLI Options

```
Options:
  -s, --server <HOST:PORT>    Server address (required)
  -m, --mode <MODE>           Mode: send or receive (required)
  -f, --file <FILE>           File to send (sender mode)
  -c, --code <CODE>           Transfer code (sender mode)
  -d, --debug                 Enable debug logging
  -h, --help                  Print help
  -V, --version               Print version
```

## 🔗 Kompatibilität

- ✅ Funktioniert mit dem Python Server (`server.py`)
- ✅ Gleiches Protokoll wie Python Clients
- ✅ Kann mit Python Clients kommunizieren

## 🏗️ Architektur

```
src/
├── main.rs              # CLI entry point
├── lib.rs               # Library exports
├── protocol/            # Message types & encoding
├── transport/           # UDP socket & hole punching
├── transfer/            # Sender, Receiver, Window
└── utils/               # Progress bar, checksums
```

Details siehe [ARCHITECTURE.md](ARCHITECTURE.md)

## 📊 Protokoll

| Message | Type | Description |
|---------|------|-------------|
| READY | 100 | Receiver is ready |
| FILE_INFO | 101 | File metadata |
| FILE_INFO_ACK | 102 | Metadata confirmed |
| CHUNK | 103 | Data chunk (1400 bytes) |
| ACK | 104 | Chunk ranges acknowledged |
| DONE | 105 | All chunks sent |
| FINAL_ACK | 106 | Final verification |

## 🛠️ Development

```bash
# Check compilation
cargo check

# Run tests
cargo test

# Build with release optimizations
cargo build --release

# Cross-compile for Windows (requires mingw-w64)
rustup target add x86_64-pc-windows-gnu
cargo build --release --target x86_64-pc-windows-gnu
```

## 📄 License

MIT
