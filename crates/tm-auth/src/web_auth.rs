//! Password hashing and HMAC-backed session store for the opt-in Web UI.
//!
//! All cryptography uses `ring` (PBKDF2-HMAC-SHA256, HMAC-SHA256, constant-time
//! verification, and `SystemRandom`), keeping `ring` isolated inside `tm-auth`.

use std::fmt;
use std::num::NonZeroU32;
use std::time::{Duration, Instant};

use base64::engine::general_purpose::{STANDARD_NO_PAD, URL_SAFE_NO_PAD};
use base64::Engine as _;
use ring::hmac;
use ring::pbkdf2::{self, PBKDF2_HMAC_SHA256};
use ring::rand::{SecureRandom, SystemRandom};
use thiserror::Error;

pub const WEB_PBKDF2_MIN_ITERATIONS: u32 = 100_000;
pub const WEB_PBKDF2_DEFAULT_ITERATIONS: u32 = 600_000;
pub const WEB_PBKDF2_MAX_ITERATIONS: u32 = 10_000_000;

const SCHEME_PREFIX: &str = "pbkdf2-sha256";
const SALT_LEN: usize = 16;
const HASH_LEN: usize = 32;
const MAX_PASSWORD_BYTES: usize = 1024;
const SESSION_TOKEN_BYTES: usize = 32;
const MAX_SESSIONS: usize = 16;
const SESSION_IDLE_TTL: Duration = Duration::from_secs(12 * 60 * 60);
const SESSION_ABSOLUTE_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);

#[derive(Debug, Error)]
pub enum WebAuthError {
    #[error("password must not be empty")]
    EmptyPassword,
    #[error("password exceeds maximum length ({MAX_PASSWORD_BYTES} bytes)")]
    PasswordTooLong,
    #[error(
        "PBKDF2 iterations must be between {WEB_PBKDF2_MIN_ITERATIONS} and {WEB_PBKDF2_MAX_ITERATIONS}"
    )]
    InvalidIterations,
    #[error("web_ui password_hash must use pbkdf2-sha256$<iterations>$<salt_b64>$<hash_b64>")]
    MalformedHash,
    #[error("random source unavailable")]
    RngUnavailable,
}

/// Parsed PBKDF2-HMAC-SHA256 password hash. Salt and digest are redacted in `Debug`.
#[derive(Clone)]
pub struct PasswordHash {
    iterations: NonZeroU32,
    salt: Vec<u8>,
    digest: [u8; HASH_LEN],
}

impl fmt::Debug for PasswordHash {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("PasswordHash")
            .field("iterations", &self.iterations.get())
            .field("salt", &"<redacted>")
            .field("digest", &"<redacted>")
            .finish()
    }
}

impl PasswordHash {
    /// Parses `pbkdf2-sha256$<iterations>$<salt_b64>$<hash_b64>`.
    pub fn parse(encoded: &str) -> Result<Self, WebAuthError> {
        let parts: Vec<&str> = encoded.trim().split('$').collect();
        if parts.len() != 4 || parts[0] != SCHEME_PREFIX {
            return Err(WebAuthError::MalformedHash);
        }
        let iterations: u32 = parts[1].parse().map_err(|_| WebAuthError::MalformedHash)?;
        if !(WEB_PBKDF2_MIN_ITERATIONS..=WEB_PBKDF2_MAX_ITERATIONS).contains(&iterations) {
            return Err(WebAuthError::InvalidIterations);
        }
        let iterations = NonZeroU32::new(iterations).ok_or(WebAuthError::InvalidIterations)?;
        let salt = decode_b64(parts[2])?;
        if salt.len() < SALT_LEN {
            return Err(WebAuthError::MalformedHash);
        }
        let raw_hash = decode_b64(parts[3])?;
        let digest: [u8; HASH_LEN] = raw_hash
            .try_into()
            .map_err(|_| WebAuthError::MalformedHash)?;
        Ok(Self {
            iterations,
            salt,
            digest,
        })
    }

    /// Verifies `password` against this hash in constant time.
    #[must_use]
    pub fn verify(&self, password: &[u8]) -> bool {
        if password.is_empty() || password.len() > MAX_PASSWORD_BYTES {
            return false;
        }
        pbkdf2::verify(
            PBKDF2_HMAC_SHA256,
            self.iterations,
            &self.salt,
            password,
            &self.digest,
        )
        .is_ok()
    }
}

fn decode_b64(input: &str) -> Result<Vec<u8>, WebAuthError> {
    let trimmed = input.trim_end_matches('=');
    STANDARD_NO_PAD
        .decode(trimmed)
        .or_else(|_| URL_SAFE_NO_PAD.decode(trimmed))
        .map_err(|_| WebAuthError::MalformedHash)
}

/// Hashes `password` using `PBKDF2-HMAC-SHA256` with [`WEB_PBKDF2_DEFAULT_ITERATIONS`].
pub fn hash_password(password: &[u8]) -> Result<String, WebAuthError> {
    hash_password_with_iterations(password, WEB_PBKDF2_DEFAULT_ITERATIONS)
}

/// Hashes `password` using `PBKDF2-HMAC-SHA256` with an explicit iteration count.
pub fn hash_password_with_iterations(
    password: &[u8],
    iterations: u32,
) -> Result<String, WebAuthError> {
    if password.is_empty() {
        return Err(WebAuthError::EmptyPassword);
    }
    if password.len() > MAX_PASSWORD_BYTES {
        return Err(WebAuthError::PasswordTooLong);
    }
    if !(WEB_PBKDF2_MIN_ITERATIONS..=WEB_PBKDF2_MAX_ITERATIONS).contains(&iterations) {
        return Err(WebAuthError::InvalidIterations);
    }
    let iterations = NonZeroU32::new(iterations).ok_or(WebAuthError::InvalidIterations)?;
    let mut salt = [0_u8; SALT_LEN];
    SystemRandom::new()
        .fill(&mut salt)
        .map_err(|_| WebAuthError::RngUnavailable)?;
    let mut digest = [0_u8; HASH_LEN];
    pbkdf2::derive(PBKDF2_HMAC_SHA256, iterations, &salt, password, &mut digest);
    Ok(format!(
        "{SCHEME_PREFIX}${}${}${}",
        iterations.get(),
        STANDARD_NO_PAD.encode(salt),
        STANDARD_NO_PAD.encode(digest)
    ))
}

struct ActiveSession {
    tag: [u8; HASH_LEN],
    created_at: Instant,
    last_seen: Instant,
}

/// Server-side Web UI session store. Only HMAC tags of session tokens are stored
/// in memory, so a memory dump cannot forge a cookie.
pub struct SessionStore {
    key: hmac::Key,
    entries: Vec<ActiveSession>,
}

impl fmt::Debug for SessionStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionStore")
            .field("key", &"<redacted>")
            .field("entries", &self.entries.len())
            .finish()
    }
}

impl SessionStore {
    /// Creates a new session store keyed by a fresh per-process 256-bit random key.
    pub fn new() -> Result<Self, WebAuthError> {
        let mut secret = [0_u8; 32];
        SystemRandom::new()
            .fill(&mut secret)
            .map_err(|_| WebAuthError::RngUnavailable)?;
        Ok(Self {
            key: hmac::Key::new(hmac::HMAC_SHA256, &secret),
            entries: Vec::new(),
        })
    }

    /// Issues a fresh session, returning `(cookie_token, csrf_token)`.
    pub fn issue(&mut self, now: Instant) -> Result<(String, String), WebAuthError> {
        self.prune_expired(now);
        if self.entries.len() >= MAX_SESSIONS {
            self.entries.remove(0);
        }
        let mut raw = [0_u8; SESSION_TOKEN_BYTES];
        SystemRandom::new()
            .fill(&mut raw)
            .map_err(|_| WebAuthError::RngUnavailable)?;
        let cookie_token = URL_SAFE_NO_PAD.encode(raw);
        let tag = self.session_tag(&cookie_token);
        let csrf_token = csrf_for_tag(&self.key, &tag);
        self.entries.push(ActiveSession {
            tag,
            created_at: now,
            last_seen: now,
        });
        Ok((cookie_token, csrf_token))
    }

    /// Validates `cookie_token`, updates its idle timestamp, and returns its CSRF token.
    pub fn validate(&mut self, cookie_token: &str, now: Instant) -> Option<String> {
        self.prune_expired(now);
        if cookie_token.is_empty() || cookie_token.len() > 128 {
            return None;
        }
        let message = session_message(cookie_token);
        let key = &self.key;
        for entry in &mut self.entries {
            if hmac::verify(key, &message, &entry.tag).is_ok() {
                entry.last_seen = now;
                return Some(csrf_for_tag(key, &entry.tag));
            }
        }
        None
    }

    /// Validates `cookie_token` and checks `supplied_csrf` in constant time.
    pub fn validate_with_csrf(
        &mut self,
        cookie_token: &str,
        supplied_csrf: &str,
        now: Instant,
    ) -> bool {
        self.prune_expired(now);
        if cookie_token.is_empty() || cookie_token.len() > 128 {
            return false;
        }
        let Ok(supplied_bytes) = URL_SAFE_NO_PAD.decode(supplied_csrf.trim()) else {
            return false;
        };
        let message = session_message(cookie_token);
        for entry in &mut self.entries {
            if hmac::verify(&self.key, &message, &entry.tag).is_ok() {
                let csrf_msg = csrf_message(&entry.tag);
                if hmac::verify(&self.key, &csrf_msg, &supplied_bytes).is_ok() {
                    entry.last_seen = now;
                    return true;
                }
                return false;
            }
        }
        false
    }

    /// Revokes `cookie_token` if present.
    pub fn revoke(&mut self, cookie_token: &str) {
        if cookie_token.is_empty() || cookie_token.len() > 128 {
            return;
        }
        let message = session_message(cookie_token);
        let key = &self.key;
        self.entries
            .retain(|entry| hmac::verify(key, &message, &entry.tag).is_err());
    }

    #[must_use]
    pub fn active_count(&self) -> usize {
        self.entries.len()
    }

    fn prune_expired(&mut self, now: Instant) {
        self.entries.retain(|entry| {
            now.saturating_duration_since(entry.last_seen) < SESSION_IDLE_TTL
                && now.saturating_duration_since(entry.created_at) < SESSION_ABSOLUTE_TTL
        });
    }

    fn session_tag(&self, cookie_token: &str) -> [u8; HASH_LEN] {
        let signed = hmac::sign(&self.key, &session_message(cookie_token));
        let mut out = [0_u8; HASH_LEN];
        out.copy_from_slice(signed.as_ref());
        out
    }
}

fn csrf_for_tag(key: &hmac::Key, tag: &[u8; HASH_LEN]) -> String {
    let signed = hmac::sign(key, &csrf_message(tag));
    URL_SAFE_NO_PAD.encode(signed.as_ref())
}

fn session_message(cookie_token: &str) -> Vec<u8> {
    let mut msg = Vec::with_capacity(8 + cookie_token.len());
    msg.extend_from_slice(b"session:");
    msg.extend_from_slice(cookie_token.as_bytes());
    msg
}

fn csrf_message(tag: &[u8; HASH_LEN]) -> [u8; 5 + HASH_LEN] {
    let mut msg = [0_u8; 5 + HASH_LEN];
    msg[..5].copy_from_slice(b"csrf:");
    msg[5..].copy_from_slice(tag);
    msg
}

#[cfg(test)]
#[path = "../tests/unit/web_auth_tests.rs"]
mod tests;
