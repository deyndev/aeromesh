pub mod reactor;
pub mod gossip;
pub mod proxy;
pub mod transport;

use clap::Parser;
use tracing::{info, error};
use reactor::Reactor;
use gossip::GossipEngine;
use transport::Transport;
use std::sync::{Arc, RwLock};
use std::collections::HashMap;
use tokio::net::TcpStream;

#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    #[arg(short, long, default_value_t = 8080)]
    port: u16,

    #[arg(short, long, default_value = "127.0.0.1")]
    gossip_peer: String,

    #[arg(short, long, default_value = "1.1.1.1:80")]
    origin: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    
    let args = Args::parse();
    info!("Starting AeroMesh Node...");
    info!("Data Port: {}", args.port);
    info!("Gossip Port: {}", args.port + 1);
    info!("Transport Port: {}", args.port + 2);
    info!("Static Origin: {}", args.origin);

    let cluster_state = Arc::new(RwLock::new(HashMap::new()));

    // 1. Initialize Inter-Node Transport (QUIC)
    let transport = Arc::new(Transport::new(args.port + 2).await?);

    // 2. Initialize Reactor (Ingress)
    let reactor = Reactor::new(args.port, cluster_state.clone(), transport.clone());
    
    // 3. Initialize Gossip (Control Plane)
    let gossip = GossipEngine::new(args.port + 1, args.gossip_peer.clone(), cluster_state.clone());

    let t_gossip = tokio::spawn(async move {
        if let Err(e) = gossip.start().await {
            tracing::error!("Gossip failed: {}", e);
        }
    });

    let t_reactor = tokio::spawn(async move {
        if let Err(e) = reactor.run().await {
             tracing::error!("Reactor failed: {}", e);
        }
    });

    // 4. Transport Egress Loop (Receive QUIC -> Forward to Origin)
    let origin_target = args.origin.clone();
    let t_transport = tokio::spawn(async move {
        let endpoint = transport.clone();
        while let Some(conn) = endpoint.accept().await {
             let origin = origin_target.clone();
             tokio::spawn(async move {
                 if let Err(e) = handle_incoming_connection(conn, origin).await {
                     error!("Transport Connection Error: {}", e);
                 }
             });
        }
    });

    tokio::signal::ctrl_c().await?;
    info!("Shutting down AeroMesh...");

    Ok(())
}

async fn handle_incoming_connection(conn: quinn::Connecting, origin: String) -> anyhow::Result<()> {
    let connection = conn.await?;
    info!("Transport: New QUIC Tunnel established from {}", connection.remote_address());

    while let Ok((mut send, mut recv)) = connection.accept_bi().await {
        let origin_addr = origin.clone();
        tokio::spawn(async move {
            info!("Egress: Opening connection to Origin {}", origin_addr);
            match TcpStream::connect(&origin_addr).await {
                Ok(mut upstream) => {
                    let (mut read_tcp, mut write_tcp) = upstream.split();
                    
                    let quic_to_tcp = tokio::io::copy(&mut recv, &mut write_tcp);
                    let tcp_to_quic = tokio::io::copy(&mut read_tcp, &mut send);

                    match tokio::join!(quic_to_tcp, tcp_to_quic) {
                        (Ok(down), Ok(up)) => {
                            info!("Egress: Stream finished. Down: {}b, Up: {}b", down, up);
                        }
                        (Err(e), _) | (_, Err(e)) => {
                            error!("Egress: Pipe error: {}", e);
                        }
                    }
                }
                Err(e) => {
                    error!("Egress: Failed to connect to origin {}: {}", origin_addr, e);
                }
            }
        });
    }
    Ok(())
}
