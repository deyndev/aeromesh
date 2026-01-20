use tokio::net::UdpSocket;
use tracing::{info, warn, debug};
use std::time::{Duration, Instant};
use std::collections::HashMap;
use std::sync::{Arc, RwLock};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Peer {
    pub address: String, 
    pub healthy: bool,
    #[serde(skip)]
    pub last_seen: Option<Instant>,
}

#[derive(Debug, Serialize, Deserialize)]
enum GossipMessage {
    Heartbeat { from: String },
}

pub type ClusterState = Arc<RwLock<HashMap<String, Peer>>>;

pub struct GossipEngine {
    local_port: u16,
    initial_peer: String,
    state: ClusterState,
}

impl GossipEngine {
    pub fn new(port: u16, initial_peer: String, state: ClusterState) -> Self {
        Self {
            local_port: port,
            initial_peer,
            state,
        }
    }

    pub async fn start(&self) -> anyhow::Result<()> {
        let addr = format!("0.0.0.0:{}", self.local_port);
        info!("Gossip: Binding to {}", addr);
        
        let socket = Arc::new(UdpSocket::bind(&addr).await?);
        
        if !self.initial_peer.is_empty() && self.initial_peer != "127.0.0.1" {
             let mut map = self.state.write().unwrap();
             map.insert(self.initial_peer.clone(), Peer {
                 address: self.initial_peer.clone(),
                 healthy: true,
                 last_seen: Some(Instant::now()),
             });
             info!("Gossip: Added seed peer {}", self.initial_peer);
        }

        let socket_sender = socket.clone();
        let state_sender = self.state.clone();
        let my_addr = format!("127.0.0.1:{}", self.local_port);

        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            loop {
                interval.tick().await;
                
                let peers: Vec<String> = {
                    let map = state_sender.read().unwrap();
                    map.keys().cloned().collect()
                };

                let msg = GossipMessage::Heartbeat { from: my_addr.clone() };
                let bytes = serde_json::to_vec(&msg).unwrap();

                for peer_addr in peers {
                    if peer_addr == my_addr { continue; }
                    
                    if let Ok(target) = peer_addr.parse::<SocketAddr>() {
                        if let Err(e) = socket_sender.send_to(&bytes, target).await {
                             debug!("Gossip: Failed to send heartbeat to {}: {}", target, e);
                        }
                    }
                }
            }
        });

        let state_receiver = self.state.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 1024];
            loop {
                match socket.recv_from(&mut buf).await {
                    Ok((len, _addr)) => {
                        if let Ok(msg) = serde_json::from_slice::<GossipMessage>(&buf[..len]) {
                            match msg {
                                GossipMessage::Heartbeat { from } => {
                                    debug!("Gossip: Received Heartbeat from {}", from);
                                    let mut map = state_receiver.write().unwrap();
                                    map.entry(from.clone())
                                       .and_modify(|p| {
                                           p.healthy = true;
                                           p.last_seen = Some(Instant::now());
                                       })
                                       .or_insert(Peer {
                                           address: from,
                                           healthy: true,
                                           last_seen: Some(Instant::now()),
                                       });
                                }
                            }
                        }
                    }
                    Err(e) => warn!("Gossip: Recv error: {}", e),
                }
            }
        });

        Ok(())
    }
}
