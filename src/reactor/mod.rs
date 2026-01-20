use tokio::net::{TcpListener, UdpSocket};
use tracing::{info, error};
use std::sync::Arc;
use crate::proxy::ProxyEngine;
use crate::gossip::ClusterState;
use crate::transport::Transport;

pub struct Reactor {
    port: u16,
    proxy: Arc<ProxyEngine>,
}

impl Reactor {
    pub fn new(port: u16, state: ClusterState, transport: Arc<Transport>) -> Self {
        Self { 
            port,
            proxy: Arc::new(ProxyEngine::new(state, transport)),
        }
    }

    pub async fn run(&self) -> anyhow::Result<()> {
        let tcp_addr = format!("0.0.0.0:{}", self.port);
        let udp_addr = format!("0.0.0.0:{}", self.port);

        info!("Reactor: Binding TCP listener on {}", tcp_addr);
        let tcp_listener = TcpListener::bind(&tcp_addr).await?;

        info!("Reactor: Binding UDP socket on {}", udp_addr);
        let udp_socket = UdpSocket::bind(&udp_addr).await?;
        let _udp_socket = Arc::new(udp_socket);

        // Spawn TCP Acceptor
        let proxy_ref = self.proxy.clone();
        tokio::spawn(async move {
            loop {
                match tcp_listener.accept().await {
                    Ok((socket, addr)) => {
                        info!("Reactor: New TCP connection from {}", addr);
                        let proxy = proxy_ref.clone();
                        tokio::spawn(async move {
                            if let Err(e) = proxy.handle_tcp(socket).await {
                                error!("Reactor: Connection handling error: {}", e);
                            }
                        });
                    }
                    Err(e) => error!("Reactor: TCP Accept error: {}", e),
                }
            }
        });

        // Spawn UDP Reader
        let udp_clone = _udp_socket.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 65535]; 
            loop {
                match udp_clone.recv_from(&mut buf).await {
                    Ok((len, addr)) => {
                        info!("Reactor: Received {} bytes UDP from {}", len, addr);
                    }
                    Err(e) => error!("Reactor: UDP Recv error: {}", e),
                }
            }
        });

        Ok(())
    }
}
