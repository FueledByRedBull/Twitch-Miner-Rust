use std::fs;
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use tm_config::IntegrityHelperConfig;
use tm_twitch::{TwitchClient, TwitchEndpoints};

use super::{IntegrityHelper, RenewOutcome};

fn test_client() -> TwitchClient {
    TwitchClient::with_client_and_endpoints(
        reqwest::Client::new(),
        "oauth-secret",
        "test-agent",
        TwitchEndpoints::default(),
    )
}

#[cfg(windows)]
fn cat_cmd(path: &Path) -> Vec<String> {
    vec![
        String::from(r"C:\Windows\System32\cmd.exe"),
        String::from("/C"),
        String::from("type"),
        path.to_string_lossy().into_owned(),
    ]
}

#[cfg(unix)]
fn cat_cmd(path: &Path) -> Vec<String> {
    vec![
        String::from("/bin/cat"),
        path.to_string_lossy().into_owned(),
    ]
}

#[cfg(windows)]
fn fail_exit_cmd() -> Vec<String> {
    vec![
        String::from(r"C:\Windows\System32\cmd.exe"),
        String::from("/C"),
        String::from("exit /B 7"),
    ]
}

#[cfg(unix)]
fn fail_exit_cmd() -> Vec<String> {
    vec![
        String::from("/bin/sh"),
        String::from("-c"),
        String::from("exit 7"),
    ]
}

#[tokio::test]
async fn integrity_helper_renews_token_and_enforces_rate_limit() {
    let dir = tempfile::tempdir().unwrap();
    let payload_path = dir.path().join("response.json");
    let future = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + 3600;
    fs::write(
        &payload_path,
        format!(r#"{{"client_integrity":"v4.public.test-token","expires_at_unix":{future}}}"#),
    )
    .unwrap();

    let cfg = IntegrityHelperConfig {
        command: cat_cmd(&payload_path),
        timeout_seconds: 15,
        min_interval_minutes: 30,
    };
    let client = test_client();
    let mut helper = IntegrityHelper::new(cfg);

    let outcome = helper
        .renew_if_allowed(&client, "oauth-secret", "tester")
        .await
        .expect("helper renewal succeeds");
    assert_eq!(
        outcome,
        RenewOutcome::Renewed {
            expires_at_unix: future
        }
    );
    assert_eq!(
        client.active_client_integrity().as_deref(),
        Some("v4.public.test-token")
    );

    // Immediate second call is rate-limited.
    let second = helper
        .renew_if_allowed(&client, "oauth-secret", "tester")
        .await
        .expect("rate limited without error");
    assert_eq!(second, RenewOutcome::RateLimited);
}

#[tokio::test]
async fn integrity_helper_rejects_bad_json_expired_token_and_nonzero_exit() {
    let dir = tempfile::tempdir().unwrap();
    let client = test_client();

    let bad_path = dir.path().join("bad.json");
    fs::write(&bad_path, "not-json").unwrap();
    let mut bad_json = IntegrityHelper::new(IntegrityHelperConfig {
        command: cat_cmd(&bad_path),
        timeout_seconds: 10,
        min_interval_minutes: 10,
    });
    let err = bad_json
        .renew_if_allowed(&client, "tok", "tester")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("invalid JSON"), "{err}");

    let exp_path = dir.path().join("expired.json");
    fs::write(
        &exp_path,
        r#"{"client_integrity":"v4.old","expires_at_unix":100}"#,
    )
    .unwrap();
    let mut expired = IntegrityHelper::new(IntegrityHelperConfig {
        command: cat_cmd(&exp_path),
        timeout_seconds: 10,
        min_interval_minutes: 10,
    });
    let err = expired
        .renew_if_allowed(&client, "tok", "tester")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("already-expired"), "{err}");

    let mut failed = IntegrityHelper::new(IntegrityHelperConfig {
        command: fail_exit_cmd(),
        timeout_seconds: 10,
        min_interval_minutes: 10,
    });
    let err = failed
        .renew_if_allowed(&client, "tok", "tester")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("status 7"), "{err}");
    assert_eq!(super::classify_helper_error(&err), "non-zero-exit");
    assert_eq!(
        super::classify_helper_error(&anyhow::anyhow!("integrity helper timed out after 10s")),
        "timeout"
    );
    assert_eq!(
        super::classify_helper_error(&anyhow::anyhow!("integrity helper returned invalid JSON")),
        "invalid-json"
    );
    assert_eq!(
        super::classify_helper_error(&anyhow::anyhow!(
            "integrity helper returned an already-expired token"
        )),
        "expired-token"
    );
    assert_eq!(
        super::classify_helper_error(&anyhow::anyhow!(
            "integrity helper returned a malformed token"
        )),
        "malformed-token"
    );
}
