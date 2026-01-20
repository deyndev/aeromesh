use quinn::{Endpoint, ServerConfig, ClientConfig};
use rustls::{Certificate, PrivateKey};
use std::sync::Arc;
use std::net::SocketAddr;
use tracing::{info, warn};
use anyhow::{Context, Result};

pub struct Transport {
    endpoint: Endpoint,
}

impl Transport {
    pub async fn new(port: u16) -> Result<Self> {
        let addr = SocketAddr::from(([0, 0, 0, 0], port));
        
        let (cert, key) = generate_self_signed_cert()?;
        let server_config = configure_server(cert.clone(), key.clone())?;
        let client_config = configure_client(cert)?; // Trust our own certs for now (Mesh Trust)

        let mut endpoint = Endpoint::server(server_config, addr)?;
        endpoint.set_default_client_config(client_config);

        info!("Transport: QUIC Endpoint listening on {}", endpoint.local_addr()?);
        
        Ok(Self { endpoint })
    }

    pub async fn connect(&self, addr: SocketAddr) -> Result<quinn::Connection> {
        // "localhost" is strictly for validation, can be ignored in promiscuous mode
        let connection = self.endpoint.connect(addr, "localhost")?.await?;
        Ok(connection)
    }

    pub fn accept(&self) -> quinn::Accept {
        self.endpoint.accept()
    }
}

fn generate_self_signed_cert() -> Result<(Vec<Certificate>, PrivateKey)> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let cert_der = cert.serialize_der()?;
    let priv_key = cert.serialize_private_key_der();
    
    Ok((
        vec![Certificate(cert_der)],
        PrivateKey(priv_key),
    ))
}

fn configure_server(certs: Vec<Certificate>, key: PrivateKey) -> Result<ServerConfig> {
    let mut server_crypto = rustls::ServerConfig::builder()
        .with_safe_defaults()
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    
    server_crypto.alpn_protocols = vec![b"aeromesh-v1".to_vec()];

    Ok(ServerConfig::with_crypto(Arc::new(server_crypto)))
}

fn configure_client(_cert: Vec<Certificate>) -> Result<ClientConfig> {
    // In a real mesh, we would verify CA. 
    // For now, we use a promiscuous Verifier that accepts ANY cert (Development Only)
    struct SkipServerVerification;
    impl rustls::client::ServerCertVerifier for SkipServerVerification {
        fn verify_server_cert(
            &self,
            _end_entity: &Certificate,
            _intermediates: &[Certificate],
            _server_name: &rustls::ServerName,
            _scts: &mut dyn Iterator<Item = &[u8]>,
            _ocsp_response: &[u8],
            _now: std::time::SystemTime,
        ) -> Result<rustls::client::ServerCertVerified, rustls::Error> {
            Ok(rustls::client::ServerCertVerified::assertion())
        }
    }

    let mut crypto = rustls::ClientConfig::builder()
        .with_safe_defaults()
        .with_custom_certificate_verifier(Arc::new(SkipServerVerification))
        .with_no_client_auth();
    
    crypto.alpn_protocols = vec![b"aeromesh-v1".to_vec()];

    Ok(ClientConfig::new(Arc::new(crypto)))
}
