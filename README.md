# AeroMesh

![Rust](https://img.shields.io/badge/rust-%23000000.svg?style=for-the-badge&logo=rust&logoColor=white)

**AeroMesh** is a decentralized **Edge CDN and Custom Reverse Proxy** designed for resilient networking. It operates as a high-performance peer-to-peer overlay network, forwarding raw TCP/UDP streams over **QUIC** tunnels to bypass unstable network conditions.

## Core Mission
To maximize throughput and minimize packet loss in unstable network conditions (high latency, packet loss, intermittent connectivity) by moving beyond HTTP/REST and handling raw TCP/UDP streams with massive concurrency.

## Architecture

AeroMesh is built on three distinct planes:

1.  **Ingress Plane (The Ear)**: Listens on TCP/UDP, identifies the protocol (L4 vs L7), and holds the client connection.
2.  **Control Plane (The Brain)**: Uses a **Gossip Protocol** over UDP to maintain a real-time map of healthy peers and network conditions without a central master.
3.  **Data Plane (The Muscle)**: Establishes high-speed **QUIC Tunnels** between nodes to blast data across the mesh with Forward Error Correction and zero Head-of-Line blocking.

```mermaid
graph LR
    Client[Client] -->|TCP 8080| NodeA[Gateway Node]
    NodeA -->|QUIC Stream 8082| NodeB[Egress Node]
    NodeB -->|TCP| Origin[Origin Server]
    
    subgraph "Control Plane (UDP 8081)"
    NodeA -.->|Gossip / Heartbeats| NodeB
    NodeB -.->|Gossip / Heartbeats| NodeA
    end
```

## Quick Start (Docker Compose)

Run a complete 2-node cluster locally:

```bash
docker-compose up --build
```

**What happens?**
1.  **Gateway** starts on `localhost:8080`.
2.  **Egress** starts internally and joins the Gateway via Gossip.
3.  **Gateway** detects Egress is healthy via UDP Heartbeats.
4.  Traffic sent to `localhost:8080` is tunneled via QUIC to Egress, then to the Origin (Cloudflare).

Test it:
```bash
curl -v http://localhost:8080
```

## Key Features

*   **Decentralized Control**: No central master. Nodes form a mesh automatically.
*   **Resilient Transport**: Inter-node communication uses **QUIC** to prevent packet loss from stalling streams.
*   **Protocol Agnostic**: Handles any TCP traffic (HTTP, Database, SSH).
*   **Zero-Copy Proxy**: Optimized `epoll`/`kqueue` event loop implementation in Rust.

## Development

**Requirements**: Rust 1.84+, Cargo.

```bash
# Run a node manually
cargo run -- --port 8080 --origin 1.1.1.1:80
```

---
<div align="center">
  <b>Built by @deyndev</b>
</div>
