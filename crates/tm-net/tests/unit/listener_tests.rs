#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};

use super::{bind_listener, ListenError};

#[tokio::test]
async fn bind_listener_accepts_loopback_and_refuses_non_loopback_by_default() {
    let loopback = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
    let listener = bind_listener(loopback, false).await.unwrap();
    assert!(listener.local_addr().unwrap().ip().is_loopback());

    let any = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);
    let err = bind_listener(any, false).await.unwrap_err();
    assert!(matches!(err, ListenError::NonLoopbackRefused(_)));
}

#[tokio::test]
async fn bind_listener_allows_non_loopback_when_explicitly_permitted() {
    let any = SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), 0);
    let listener = bind_listener(any, true).await.unwrap();
    assert_ne!(listener.local_addr().unwrap().port(), 0);
}
