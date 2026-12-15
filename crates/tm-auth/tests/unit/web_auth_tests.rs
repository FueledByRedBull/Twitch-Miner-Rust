#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::time::{Duration, Instant};

use super::*;

#[test]
fn password_hash_round_trips_and_redacts_debug() {
    let encoded =
        hash_password_with_iterations(b"correct-horse-battery", WEB_PBKDF2_MIN_ITERATIONS).unwrap();
    assert!(encoded.starts_with("pbkdf2-sha256$100000$"));
    let parsed = PasswordHash::parse(&encoded).unwrap();
    assert!(parsed.verify(b"correct-horse-battery"));
    assert!(!parsed.verify(b"wrong-password"));
    assert!(!parsed.verify(b""));
    let dbg = format!("{parsed:?}");
    assert!(dbg.contains("<redacted>"), "{dbg}");
    assert!(!dbg.contains(&encoded), "{dbg}");
}

#[test]
fn password_hash_rejects_malformed_and_out_of_range_inputs() {
    assert!(matches!(
        hash_password_with_iterations(b"", WEB_PBKDF2_MIN_ITERATIONS),
        Err(WebAuthError::EmptyPassword)
    ));
    assert!(matches!(
        hash_password_with_iterations(&vec![b'a'; 1025], WEB_PBKDF2_MIN_ITERATIONS),
        Err(WebAuthError::PasswordTooLong)
    ));
    assert!(matches!(
        hash_password_with_iterations(b"secret", WEB_PBKDF2_MIN_ITERATIONS - 1),
        Err(WebAuthError::InvalidIterations)
    ));
    assert!(matches!(
        PasswordHash::parse("bcrypt$10$abc$def"),
        Err(WebAuthError::MalformedHash)
    ));
    assert!(matches!(
        PasswordHash::parse("pbkdf2-sha256$99999$AAAAAAAAAAAAAAAAAAAAAA$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"),
        Err(WebAuthError::InvalidIterations)
    ));
    assert!(matches!(
        PasswordHash::parse(
            "pbkdf2-sha256$100000$short$AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA"
        ),
        Err(WebAuthError::MalformedHash)
    ));
}

#[test]
fn session_store_enforces_expiry_capacity_csrf_and_revocation() {
    let mut store = SessionStore::new().unwrap();
    let t0 = Instant::now();
    let (cookie, csrf) = store.issue(t0).unwrap();
    assert_eq!(store.active_count(), 1);
    assert_eq!(
        store
            .validate(&cookie, t0 + Duration::from_secs(60))
            .as_deref(),
        Some(csrf.as_str())
    );
    assert!(store.validate_with_csrf(&cookie, &csrf, t0 + Duration::from_secs(60)));
    assert!(!store.validate_with_csrf(&cookie, "wrong-csrf", t0 + Duration::from_secs(60)));
    assert!(!store.validate_with_csrf("wrong-cookie", &csrf, t0 + Duration::from_secs(60)));

    // Idle expiry after 12h + 1s.
    let after_idle = t0 + Duration::from_secs(60 + 12 * 3600 + 1);
    assert!(store.validate(&cookie, after_idle).is_none());
    assert_eq!(store.active_count(), 0);

    // Capacity evicts oldest at > 16 sessions.
    let mut tokens = Vec::new();
    for _ in 0..17 {
        let (tok, _) = store.issue(after_idle).unwrap();
        tokens.push(tok);
    }
    assert_eq!(store.active_count(), 16);
    assert!(store.validate(&tokens[0], after_idle).is_none());
    assert!(store.validate(&tokens[16], after_idle).is_some());

    // Revocation removes the active session.
    store.revoke(&tokens[16]);
    assert!(store.validate(&tokens[16], after_idle).is_none());
}

#[test]
fn validate_with_csrf_does_not_refresh_idle_ttl_on_invalid_csrf() {
    let mut store = SessionStore::new().unwrap();
    let t0 = Instant::now();
    let (cookie, csrf) = store.issue(t0).unwrap();

    // Almost at idle expiry: an invalid CSRF check must NOT extend last_seen.
    let near_expiry = t0 + SESSION_IDLE_TTL.saturating_sub(Duration::from_secs(10));
    assert!(!store.validate_with_csrf(&cookie, "wrong-csrf", near_expiry));
    assert!(!store.validate_with_csrf(&cookie, "!!!not-base64!!!", near_expiry));

    // Past the original idle TTL from t0, the session must have expired.
    let past_original_expiry = t0 + SESSION_IDLE_TTL + Duration::from_secs(1);
    assert!(store.validate(&cookie, past_original_expiry).is_none());
    assert!(!store.validate_with_csrf(&cookie, &csrf, past_original_expiry));
}
