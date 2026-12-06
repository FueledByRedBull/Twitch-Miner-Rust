#![no_main]

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, OnceLock};

use libfuzzer_sys::fuzz_target;
use tm_auth::{hash_password_with_iterations, PasswordHash, WEB_PBKDF2_MIN_ITERATIONS};
use tm_web::{handle_fuzz_bytes, WebAction, WebActionError, WebBackend, WebEvent, WebServerConfig, WebServerState};
use tokio::sync::{broadcast, watch};

struct FuzzBackend {
    tx: broadcast::Sender<WebEvent>,
}

impl WebBackend for FuzzBackend {
    fn status_json(&self) -> serde_json::Value {
        serde_json::json!({"schema_version": 6, "state": "ready"})
    }

    fn subscribe(&self) -> broadcast::Receiver<WebEvent> {
        self.tx.subscribe()
    }

    fn request(&self, _action: WebAction) -> Result<(), WebActionError> {
        Ok(())
    }
}

struct FuzzHarness {
    runtime: tokio::runtime::Runtime,
    state: Arc<WebServerState>,
}

fn harness() -> &'static FuzzHarness {
    static HARNESS: OnceLock<FuzzHarness> = OnceLock::new();
    HARNESS.get_or_init(|| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("build fuzz runtime");
        let encoded =
            hash_password_with_iterations(b"fuzz-pw", WEB_PBKDF2_MIN_ITERATIONS).expect("hash");
        let password_hash = PasswordHash::parse(&encoded).expect("parse hash");
        let (tx, _) = broadcast::channel(8);
        let (_stop_tx, stop_rx) = watch::channel(false);
        let config = WebServerConfig {
            bind: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 8787),
            password_hash,
            allowed_hosts: vec![String::from("miner.lan:8787")],
            allow_non_loopback: false,
        };
        let state = Arc::new(
            WebServerState::new(&config, Arc::new(FuzzBackend { tx }), stop_rx).expect("state"),
        );
        FuzzHarness { runtime, state }
    })
}

fuzz_target!(|data: &[u8]| {
    let h = harness();
    let _ = h.runtime.block_on(handle_fuzz_bytes(&h.state, data));
});
