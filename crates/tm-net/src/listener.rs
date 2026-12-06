//! Inbound TCP listener policy for opt-in local services (such as the Web UI).
//!
//! All socket creation in the workspace lives inside `tm-net`. Non-loopback
//! binds are rejected unless explicitly permitted by the caller.

use std::io;
use std::net::SocketAddr;

use thiserror::Error;
use tokio::net::TcpListener;

#[derive(Debug, Error)]
pub enum ListenError {
    #[error("refusing to bind non-loopback address {0} without explicit opt-in")]
    NonLoopbackRefused(SocketAddr),
    #[error("failed to bind TCP listener: {0}")]
    Bind(#[from] io::Error),
}

/// Binds a TCP listener on `addr`. Refuses non-loopback addresses unless
/// `allow_non_loopback` is `true`.
pub async fn bind_listener(
    addr: SocketAddr,
    allow_non_loopback: bool,
) -> Result<TcpListener, ListenError> {
    if !addr.ip().is_loopback() && !allow_non_loopback {
        return Err(ListenError::NonLoopbackRefused(addr));
    }
    TcpListener::bind(addr).await.map_err(ListenError::Bind)
}
