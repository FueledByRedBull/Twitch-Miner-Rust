use super::{read_body_limited, BodyError, NetworkPolicy};

#[path = "../support/mod.rs"]
mod support;

use support::spawn_http_target;

async fn fetch(body: &'static str, limit: usize) -> Result<Vec<u8>, BodyError> {
    let target = spawn_http_target(body).await;
    let response = NetworkPolicy::direct()
        .http_client_builder()
        .build()
        .unwrap()
        .get(format!("http://{}/", target.addr))
        .send()
        .await
        .unwrap();
    read_body_limited(response, limit).await
}

#[tokio::test]
async fn a_body_up_to_the_limit_is_returned_whole() {
    assert_eq!(fetch("0123456789", 10).await.unwrap(), b"0123456789");
}

#[tokio::test]
async fn a_body_past_the_limit_is_rejected() {
    let error = fetch("0123456789", 9).await.unwrap_err();
    assert!(matches!(error, BodyError::TooLarge { limit: 9 }));
}
