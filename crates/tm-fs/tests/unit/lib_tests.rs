use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{
    create_private_dir, open_private_append, open_private_truncate, set_private_permissions,
    write_private_atomic, write_private_new, CreateNewOutcome, Durability,
};

static DIR_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_dir(label: &str) -> PathBuf {
    let seq = DIR_SEQ.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!("tm-fs-{label}-{}-{seq}", std::process::id()));
    create_private_dir(&dir).expect("create temp dir");
    dir
}

#[test]
fn atomic_write_creates_and_replaces_without_leaving_temp_files() {
    let dir = temp_dir("atomic");
    let target = dir.join("state.json");

    write_private_atomic(&target, b"first", Durability::File).expect("initial write");
    assert_eq!(fs::read(&target).expect("read first"), b"first");

    write_private_atomic(&target, b"second", Durability::File).expect("replace write");
    assert_eq!(fs::read(&target).expect("read second"), b"second");

    write_private_atomic(&target, b"strict", Durability::FileAndDirStrict).expect("strict write");
    assert_eq!(fs::read(&target).expect("read strict"), b"strict");

    let leftover: Vec<_> = fs::read_dir(&dir)
        .expect("read dir")
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(leftover.is_empty(), "leftover tmp files: {leftover:?}");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&target).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
    }

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn atomic_write_cleans_temp_file_on_failure() {
    let dir = temp_dir("fail");
    // Target is an existing directory, so rename fails.
    let target = dir.join("is-a-dir");
    fs::create_dir(&target).expect("create dir");

    assert!(write_private_atomic(&target, b"payload", Durability::File).is_err());

    let leftover: Vec<_> = fs::read_dir(&dir)
        .expect("read dir")
        .filter_map(Result::ok)
        .filter(|e| e.file_name().to_string_lossy().ends_with(".tmp"))
        .collect();
    assert!(leftover.is_empty(), "leftover tmp files: {leftover:?}");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn write_private_new_does_not_clobber_existing_file() {
    let dir = temp_dir("new");
    let target = dir.join("session.key");

    let first = write_private_new(&target, b"first-key").expect("create new");
    assert_eq!(first, CreateNewOutcome::Created);

    let second = write_private_new(&target, b"second-key").expect("race");
    assert_eq!(second, CreateNewOutcome::AlreadyExists);
    assert_eq!(fs::read(&target).expect("read"), b"first-key");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn private_open_append_and_permissions_work() {
    let dir = temp_dir("open");
    let log = dir.join("app.log");

    {
        let mut f = open_private_truncate(&log).expect("truncate");
        f.write_all(b"line1\n").expect("write 1");
    }
    {
        let mut f = open_private_append(&log).expect("append");
        f.write_all(b"line2\n").expect("write 2");
    }
    set_private_permissions(&log).expect("set perms");
    assert_eq!(fs::read(&log).expect("read"), b"line1\nline2\n");

    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn set_private_permissions_tightens_mode_and_reports_missing_file() {
    let dir = temp_dir("perms");
    let file = dir.join("config.json");
    fs::write(&file, b"{}").expect("write file");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).expect("widen mode");
    }

    set_private_permissions(&file).expect("tighten permissions");
    // Second call hits the already-0o600 fast path on Unix.
    set_private_permissions(&file).expect("keep private permissions");

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&file).expect("meta").permissions().mode() & 0o7777;
        assert_eq!(mode, 0o600);
    }

    let missing = dir.join("does-not-exist.json");
    let err = set_private_permissions(&missing).expect_err("missing file must fail");
    assert_eq!(err.kind(), std::io::ErrorKind::NotFound);

    let _ = fs::remove_dir_all(&dir);
}
