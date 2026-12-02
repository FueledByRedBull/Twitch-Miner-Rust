/// Size limit for small JSON API answers (login, token and Helix reads).
///
/// The largest of them, a page of 100 `EventSub` subscriptions, is tens of
/// kilobytes; the limit leaves room for that to grow without letting a
/// compressed body expand without bound.
pub const MAX_API_BODY_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, thiserror::Error)]
pub enum BodyError {
    #[error("response read failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("response body is larger than {limit} bytes")]
    TooLarge { limit: usize },
}

/// Reads a response body, stopping once its decoded size passes `limit`.
pub async fn read_body_limited(
    mut response: reqwest::Response,
    limit: usize,
) -> Result<Vec<u8>, BodyError> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await? {
        if body.len().saturating_add(chunk.len()) > limit {
            return Err(BodyError::TooLarge { limit });
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}
