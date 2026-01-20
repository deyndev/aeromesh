use tokio::net::TcpStream;
use tracing::{info, error};
use tokio::io::AsyncReadExt;
use std::sync::Arc;
use std::net::SocketAddr;
use crate::gossip::ClusterState;
use crate::transport::Transport;

pub struct ProxyEngine {
    state: ClusterState,
    transport: Arc<Transport>,
}

impl ProxyEngine {
    pub fn new(state: ClusterState, transport: Arc<Transport>) -> Self {
        Self { state, transport }
    }

    pub async fn handle_tcp(&self, mut client_stream: TcpStream) -> anyhow::Result<()> {
        let peer_addr = client_stream.peer_addr()?;
        
        let mut buf = [0u8; 4];
        let n = client_stream.peek(&mut buf).await?;
        
        if n < 4 {
            info!("Proxy: [{}] Short stream, treating as Raw TCP", peer_addr);
            return self.proxy_l4(client_stream).await;
        }

        let header = &buf[..n];
        if header.starts_with(b"GET ") || 
           header.starts_with(b"POST") || 
           header.starts_with(b"PUT ") || 
           header.starts_with(b"HEAD") {
            info!("Proxy: [{}] Detected HTTP traffic", peer_addr);
            self.proxy_l7(client_stream).await
        } else {
            info!("Proxy: [{}] Detected Opaque/Raw TCP traffic", peer_addr);
            self.proxy_l4(client_stream).await
        }
    }

    async fn select_upstream(&self) -> Option<SocketAddr> {
        let map = self.state.read().unwrap();
        
        for peer in map.values() {
            if peer.healthy {
                // Heuristic: Peer Address in Gossip is UDP Gossip Port (e.g., 8081)
                // Convention: Transport Port = Gossip Port + 1 (e.g., 8082)
                if let Ok(mut addr) = peer.address.parse::<SocketAddr>() {
                    let new_port = addr.port() + 1;
                    addr.set_port(new_port);
                    return Some(addr);
                }
            }
        }
        None
    }

    async fn proxy_l4(&self, mut client_stream: TcpStream) -> anyhow::Result<()> {
        let upstream_addr = match self.select_upstream().await {
            Some(addr) => addr,
            None => {
                error!("Proxy: No healthy upstreams found!");
                return Ok(());
            }
        };
        
        info!("Proxy (L4): Opening QUIC tunnel to {}", upstream_addr);
        
        // Connect via QUIC
        let connection = match self.transport.connect(upstream_addr).await {
            Ok(conn) => conn,
            Err(e) => {
                 error!("Proxy (L4): QUIC Connect failed: {}", e);
                 return Ok(());
            }
        };

        // Open Bidirectional Stream
        let (mut send, mut recv) = match connection.open_bi().await {
            Ok(s) => s,
            Err(e) => {
                error!("Proxy (L4): QUIC Stream Open failed: {}", e);
                return Ok(());
            }
        };

        // Pipe Data
        let (mut client_read, mut client_write) = client_stream.split();
        
        // We need to write to 'send' (QUIC Write) and read from 'recv' (QUIC Read)
        // tokio::io::copy works with AsyncRead/AsyncWrite. 
        // Quinn streams implement these traits.

        let client_to_upstream = tokio::io::copy(&mut client_read, &mut send);
        let upstream_to_client = tokio::io::copy(&mut recv, &mut client_write);

        match tokio::join!(client_to_upstream, upstream_to_client) {
            (Ok(sent), Ok(received)) => {
                info!("Proxy (L4): Tunnel Closed. Up: {}b, Down: {}b", sent, received);
            }
            (Err(e), _) | (_, Err(e)) => {
                error!("Proxy (L4): Tunnel Error: {}", e);
            }
        }
        
        // Ensure stream is closed gracefully
        let _ = send.finish().await;

        Ok(())
    }

    async fn proxy_l7(&self, client_stream: TcpStream) -> anyhow::Result<()> {
        self.proxy_l4(client_stream).await
    }
}
