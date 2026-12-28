//! Hardened macOS single-instance IPC confined to a private `0700` runtime
//! directory (`$SAGE_HOME/run/shell-instance.sock` with exclusive `flock`)
//! instead of world-writable `/tmp`. Both client and listener verify peer UID
//! (`getpeereid`) and peer executable path (`LOCAL_PEERPID` + `proc_pidpath`).
use sha2::{Digest, Sha256};
use std::ffi::{OsStr, c_int, c_void};
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::{Path, PathBuf};
use std::time::Duration;

const MAX_REOPEN_PAYLOAD_BYTES: u64 = 4096;
const MAX_UNIX_SUN_PATH_BYTES: usize = 96;
const LOCK_EX: c_int = 2;
const LOCK_NB: c_int = 4;
const SOL_LOCAL: c_int = 0;
const LOCAL_PEERPID: c_int = 0x002;
const PROC_PIDPATHINFO_MAXSIZE: usize = 4096;

unsafe extern "C" {
    fn geteuid() -> u32;
    fn getpeereid(fildes: c_int, euid: *mut u32, egid: *mut u32) -> c_int;
    fn flock(fd: c_int, operation: c_int) -> c_int;
    fn getsockopt(
        socket: c_int,
        level: c_int,
        option_name: c_int,
        option_value: *mut c_void,
        option_len: *mut u32,
    ) -> c_int;
    fn proc_pidpath(pid: c_int, buffer: *mut c_void, buffersize: u32) -> c_int;
}

/// Keeps the exclusive macOS single-instance lock file and socket path alive
/// for the lifetime of the primary process.
pub struct InstanceGuard {
    _lock_file: File,
    socket_path: PathBuf,
}

impl Drop for InstanceGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.socket_path);
    }
}

fn current_euid() -> u32 {
    // SAFETY: geteuid takes no arguments and has no preconditions.
    unsafe { geteuid() }
}

fn local_peer_pid(stream: &UnixStream) -> Option<u32> {
    let mut pid: i32 = 0;
    let size = std::mem::size_of_val(&pid) as u32;
    let mut len = size;
    // SAFETY: stream owns a live Unix socket fd and pid/len match LOCAL_PEERPID.
    let rc = unsafe {
        getsockopt(
            stream.as_raw_fd(),
            SOL_LOCAL,
            LOCAL_PEERPID,
            std::ptr::addr_of_mut!(pid).cast(),
            &mut len,
        )
    };
    (rc == 0 && len == size && pid > 0).then_some(pid as u32)
}

fn kernel_executable(pid: u32) -> Option<PathBuf> {
    let mut buf = [0u8; PROC_PIDPATHINFO_MAXSIZE];
    // SAFETY: buf is an initialized writable byte buffer with its exact capacity.
    let len = unsafe { proc_pidpath(pid as c_int, buf.as_mut_ptr().cast(), buf.len() as u32) };
    if len <= 0 || len as usize >= buf.len() || buf[0] != b'/' {
        return None;
    }
    Some(PathBuf::from(OsStr::from_bytes(&buf[..len as usize])))
}

fn verify_peer_stream(stream: &UnixStream, expected_executable: &Path) -> bool {
    let uid = current_euid();
    let (mut peer_uid, mut peer_gid) = (0u32, 0u32);
    // SAFETY: peer_uid and peer_gid are valid writable pointers on a live fd.
    let rc = unsafe { getpeereid(stream.as_raw_fd(), &mut peer_uid, &mut peer_gid) };
    if rc != 0 || peer_uid != uid {
        return false;
    }
    let Some(pid) = local_peer_pid(stream) else {
        return false;
    };
    kernel_executable(pid).is_some_and(|peer| peer.as_os_str() == expected_executable.as_os_str())
}

fn private_socket_paths(sage_home: &Path) -> (PathBuf, PathBuf, PathBuf) {
    let run_dir = sage_home.join("run");
    let sock = run_dir.join("shell-instance.sock");
    let lock = run_dir.join("shell-instance.lock");
    if sock.as_os_str().as_bytes().len() <= MAX_UNIX_SUN_PATH_BYTES {
        return (run_dir, sock, lock);
    }
    let mut hash = Sha256::new();
    hash.update(sage_home.as_os_str().as_bytes());
    let digest = hash.finalize();
    let tag: String = digest[..8].iter().map(|b| format!("{b:02x}")).collect();
    let fallback_dir = std::env::temp_dir().join(format!("sage-si-{}", current_euid()));
    let fallback_sock = fallback_dir.join(format!("{tag}.sock"));
    let fallback_lock = fallback_dir.join(format!("{tag}.lock"));
    (fallback_dir, fallback_sock, fallback_lock)
}

fn verify_private_dir(dir: &Path) -> io::Result<()> {
    let meta = dir.symlink_metadata()?;
    if meta.file_type().is_symlink()
        || !meta.is_dir()
        || meta.uid() != current_euid()
        || meta.permissions().mode() & 0o077 != 0
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsafe SAGE single-instance runtime directory",
        ));
    }
    Ok(())
}

fn ensure_private_dir(dir: &Path) -> io::Result<()> {
    if !dir.exists() {
        DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    }
    let meta = dir.symlink_metadata()?;
    if meta.file_type().is_symlink() || !meta.is_dir() || meta.uid() != current_euid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsafe SAGE single-instance runtime directory",
        ));
    }
    if meta.permissions().mode() & 0o077 != 0 {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    verify_private_dir(dir)
}

pub fn try_handoff(sage_home: &Path, route: Option<&str>) -> bool {
    let Some(executable) = kernel_executable(std::process::id()) else {
        return false;
    };
    let (dir, sock, _) = private_socket_paths(sage_home);
    try_notify_at(&dir, &sock, &executable, route).unwrap_or(false)
}

fn try_notify_at(
    dir: &Path,
    socket_path: &Path,
    executable: &Path,
    route: Option<&str>,
) -> io::Result<bool> {
    verify_private_dir(dir)?;
    let meta = socket_path.symlink_metadata()?;
    if meta.file_type().is_symlink()
        || !meta.file_type().is_socket()
        || meta.uid() != current_euid()
        || meta.permissions().mode() & 0o077 != 0
    {
        return Ok(false);
    }
    let mut stream = UnixStream::connect(socket_path)?;
    let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
    let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
    if !verify_peer_stream(&stream, executable) {
        return Ok(false);
    }
    if let Some(route) = route {
        stream.write_all(route.as_bytes())?;
    }
    stream.flush()?;
    stream.shutdown(std::net::Shutdown::Write)?;
    let mut ack = [0u8; 1];
    Ok(stream.read_exact(&mut ack).is_ok() && ack == [1])
}

pub fn acquire_and_listen(
    sage_home: &Path,
    on_reopen: impl Fn(Option<String>) + Send + 'static,
) -> io::Result<Option<InstanceGuard>> {
    let Some(executable) = kernel_executable(std::process::id()) else {
        return Err(io::Error::other(
            "could not resolve current executable path",
        ));
    };
    let (dir, socket_path, lock_path) = private_socket_paths(sage_home);
    ensure_private_dir(&dir)?;

    if let Ok(meta) = lock_path.symlink_metadata()
        && (meta.file_type().is_symlink() || !meta.is_file() || meta.uid() != current_euid())
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "refusing unsafe SAGE single-instance lockfile path",
        ));
    }
    const O_NOFOLLOW: i32 = 0x0100;
    let lock_file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .mode(0o600)
        .custom_flags(O_NOFOLLOW)
        .open(&lock_path)?;
    let lock_meta = lock_file.metadata()?;
    if !lock_meta.is_file() || lock_meta.uid() != current_euid() {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "unsafe SAGE single-instance lockfile",
        ));
    }
    // SAFETY: lock_file owns a valid open fd for the non-blocking flock call.
    let rc = unsafe { flock(lock_file.as_raw_fd(), LOCK_EX | LOCK_NB) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::WouldBlock {
            return Ok(None);
        }
        return Err(err);
    }

    if let Ok(meta) = socket_path.symlink_metadata() {
        if meta.file_type().is_symlink()
            || !meta.file_type().is_socket()
            || meta.uid() != current_euid()
        {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "refusing unsafe SAGE single-instance socket path",
            ));
        }
        let _ = std::fs::remove_file(&socket_path);
    }

    let listener = UnixListener::bind(&socket_path)?;
    std::fs::set_permissions(&socket_path, std::fs::Permissions::from_mode(0o600))?;

    std::thread::spawn(move || {
        for incoming in listener.incoming() {
            let Ok(mut stream) = incoming else {
                continue;
            };
            let _ = stream.set_read_timeout(Some(Duration::from_millis(500)));
            let _ = stream.set_write_timeout(Some(Duration::from_millis(500)));
            if !verify_peer_stream(&stream, &executable) {
                continue;
            }
            let mut payload = Vec::new();
            let _ = (&stream)
                .take(MAX_REOPEN_PAYLOAD_BYTES)
                .read_to_end(&mut payload);
            let _ = stream.write_all(&[1]);
            let route = std::str::from_utf8(&payload)
                .ok()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_owned);
            on_reopen(route);
        }
    });

    Ok(Some(InstanceGuard {
        _lock_file: lock_file,
        socket_path,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;

    #[test]
    fn private_socket_never_targets_shared_tmp_root() {
        let home = PathBuf::from("/Users/example/.sage");
        let (dir, sock, _) = private_socket_paths(&home);
        assert_eq!(dir, PathBuf::from("/Users/example/.sage/run"));
        assert_eq!(
            sock,
            PathBuf::from("/Users/example/.sage/run/shell-instance.sock")
        );
        assert!(!sock.starts_with("/tmp/"));
    }

    #[test]
    fn primary_listener_enforces_private_modes_and_forwards_verified_reopen() {
        let mut id = [0u8; 8];
        getrandom::fill(&mut id).unwrap();
        let home = std::env::temp_dir().join(format!("sage-si-v11-{:x}", u64::from_ne_bytes(id)));
        let (tx, rx) = mpsc::channel();
        let guard = acquire_and_listen(&home, move |route| {
            let _ = tx.send(route);
        })
        .expect("acquire primary instance")
        .expect("primary must win lock");

        assert!(
            acquire_and_listen(&home, |_| {})
                .expect("contended acquire")
                .is_none()
        );
        assert!(try_handoff(&home, Some("/tasks")));
        assert_eq!(
            rx.recv_timeout(Duration::from_secs(1)).unwrap(),
            Some("/tasks".into())
        );

        drop(guard);
        let _ = std::fs::remove_dir_all(&home);
    }
}
