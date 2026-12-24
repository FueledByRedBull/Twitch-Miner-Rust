//! Private file and directory I/O primitives shared across workspace crates.
//!
//! Every writer here creates files with owner-only permissions (`0o600` on
//! Unix), flushes data to disk before publishing, and replaces destinations
//! atomically so concurrent readers or crashes never observe a half-written
//! file.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

/// How aggressively an atomic write syncs and publishes its temporary file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Durability {
    /// Fsync the temporary file and replace the target (with a Windows
    /// rename-aside fallback when `fs::rename` refuses to overwrite).
    File,
    /// Fsync the temporary file and its parent directory on Unix, and use
    /// direct `fs::rename` without moving the target aside first (so a crash
    /// never creates a window where the target is absent).
    FileAndDirStrict,
}

/// Result of [`write_private_new`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateNewOutcome {
    /// This call created and published the file.
    Created,
    /// Another writer created the file first; the destination was untouched.
    AlreadyExists,
}

/// Atomically writes `bytes` to `path` with owner-only permissions (`0o600` on Unix).
pub fn write_private_atomic(path: &Path, bytes: &[u8], durability: Durability) -> io::Result<()> {
    let (temporary, mut file) = create_unique_private_temp(path)?;
    let result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        publish_temporary(&temporary, path, durability)?;
        if matches!(durability, Durability::FileAndDirStrict) {
            sync_parent_directory(path)?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

/// Atomically creates a new private file at `path` without overwriting an
/// existing file. Uses `hard_link` so concurrent callers race cleanly without
/// clobbering one another, falling back to `create_new` on filesystems that do
/// not support hard links.
pub fn write_private_new(path: &Path, bytes: &[u8]) -> io::Result<CreateNewOutcome> {
    let (temporary, mut file) = create_unique_private_temp(path)?;
    let write_result = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        match fs::hard_link(&temporary, path) {
            Ok(()) => {
                sync_parent_directory(path)?;
                Ok(CreateNewOutcome::Created)
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                Ok(CreateNewOutcome::AlreadyExists)
            }
            Err(error) if error.kind() == io::ErrorKind::Unsupported => {
                write_private_create_new_fallback(path, bytes)
            }
            Err(error) => Err(error),
        }
    })();
    let _ = fs::remove_file(&temporary);
    write_result
}

fn write_private_create_new_fallback(path: &Path, bytes: &[u8]) -> io::Result<CreateNewOutcome> {
    let mut file = match open_private_create_new(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            return Ok(CreateNewOutcome::AlreadyExists);
        }
        Err(error) => return Err(error),
    };
    if let Err(error) = (|| {
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        sync_parent_directory(path)
    })() {
        let _ = fs::remove_file(path);
        return Err(error);
    }
    Ok(CreateNewOutcome::Created)
}

fn create_unique_private_temp(path: &Path) -> io::Result<(PathBuf, File)> {
    for _ in 0..32 {
        let candidate = unique_temp_path(path);
        match open_private_create_new(&candidate) {
            Ok(file) => return Ok((candidate, file)),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "could not allocate a unique temporary file",
    ))
}

fn open_private_create_new(path: &Path) -> io::Result<File> {
    #[cfg(unix)]
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o600);
    let file = options.open(path)?;
    #[cfg(unix)]
    {
        let mut permissions = file.metadata()?.permissions();
        permissions.set_mode(0o600);
        file.set_permissions(permissions)?;
    }
    Ok(file)
}

/// Opens `path` for writing, creating or truncating it with owner-only
/// permissions (`0o600` on Unix).
pub fn open_private_truncate(path: &Path) -> io::Result<File> {
    open_private_with(path, true, false)
}

/// Opens `path` for appending, creating it with owner-only permissions (`0o600`
/// on Unix).
pub fn open_private_append(path: &Path) -> io::Result<File> {
    open_private_with(path, false, true)
}

fn open_private_with(path: &Path, truncate: bool, append: bool) -> io::Result<File> {
    #[cfg(unix)]
    use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};

    let mut options = OpenOptions::new();
    options.create(true).write(true);
    if truncate {
        options.truncate(true);
    }
    if append {
        options.read(true).append(true);
    }
    #[cfg(unix)]
    options.mode(0o600);
    let file = options.open(path)?;
    #[cfg(unix)]
    {
        let mut permissions = file.metadata()?.permissions();
        permissions.set_mode(0o600);
        file.set_permissions(permissions)?;
    }
    Ok(file)
}

/// Enforces owner-only (`0o600`) permissions on an existing file on Unix, or
/// verifies the file exists on other platforms.
pub fn set_private_permissions(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if fs::metadata(path)?.permissions().mode() & 0o7777 == 0o600 {
            return Ok(());
        }
        fs::set_permissions(path, fs::Permissions::from_mode(0o600))
    }
    #[cfg(not(unix))]
    {
        fs::metadata(path).map(|_| ())
    }
}

/// Creates `path` (and missing parents) and enforces owner-only (`0o700`)
/// permissions on Unix.
pub fn create_private_dir(path: &Path) -> io::Result<()> {
    fs::create_dir_all(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if fs::metadata(path)?.permissions().mode() & 0o7777 != 0o700 {
            fs::set_permissions(path, fs::Permissions::from_mode(0o700))?;
        }
    }
    Ok(())
}

fn unique_temp_path(path: &Path) -> PathBuf {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file");
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    path.with_file_name(format!(".{file_name}.{}.{seq}.tmp", std::process::id()))
}

fn publish_temporary(temporary: &Path, path: &Path, durability: Durability) -> io::Result<()> {
    #[cfg(not(windows))]
    let _ = durability;
    match fs::rename(temporary, path) {
        Ok(()) => Ok(()),
        #[cfg(windows)]
        Err(_) if matches!(durability, Durability::File) && path.is_file() => {
            replace_windows_file(temporary, path)
        }
        Err(error) => Err(error),
    }
}

#[cfg(windows)]
fn replace_windows_file(temporary: &Path, path: &Path) -> io::Result<()> {
    let file_name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("file");
    let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let backup = path.with_file_name(format!(
        ".{file_name}.{}.{seq}.replace.tmp",
        std::process::id()
    ));

    fs::rename(path, &backup)?;
    if let Err(error) = fs::rename(temporary, path) {
        let _ = fs::rename(&backup, path);
        return Err(error);
    }
    let _ = fs::remove_file(backup);
    Ok(())
}

#[cfg(unix)]
fn sync_parent_directory(path: &Path) -> io::Result<()> {
    let Some(parent) = path.parent() else {
        return Ok(());
    };
    let dir = if parent.as_os_str().is_empty() {
        Path::new(".")
    } else {
        parent
    };
    File::open(dir)?.sync_all()
}

#[cfg(not(unix))]
#[allow(clippy::unnecessary_wraps)]
fn sync_parent_directory(_path: &Path) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
#[path = "../tests/unit/lib_tests.rs"]
mod tests;
