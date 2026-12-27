//! Avoid building a second AppKit event loop for plain executable relaunches.
//! The normal single-instance plugin still owns the listener and all routing.
use std::ffi::OsStr;
use std::io::{self, Write};
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileTypeExt, MetadataExt};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use tauri::Manager;

// The single-instance listener runs on a worker. Resolve the window on the
// main thread so a queued request cannot activate an already closed window.
pub fn focus_existing<R: tauri::Runtime>(app: &tauri::AppHandle<R>) {
    let handle = app.clone();
    let _ = app.run_on_main_thread(move || {
        let Some(window) = handle.get_webview_window("main") else {
            return;
        };
        let Some(main) = objc2_foundation::MainThreadMarker::new() else {
            return;
        };
        let app = objc2_app_kit::NSApplication::sharedApplication(main);
        // Tao's set_focus checks isMiniaturized and can silently skip
        // activation while the Dock is restoring the window. Request app
        // activation independently, then order the same window front once.
        if !app.isActive() {
            // An executable relaunch has no cooperating foreground app to
            // yield activation. Match Tao's explicit focus request here:
            // NSApp.activate() can leave the original window behind it.
            #[allow(deprecated)]
            app.activateIgnoringOtherApps(true);
        }
        let _ = window.unminimize();
        let _ = window.show();
    });
}

// If peer validation fails after connect, the plugin decodes EOF with no
// request as one empty argument. Wait for the normal launcher's real handoff.
pub fn empty_probe(args: &[String], cwd: &str) -> bool {
    cwd.is_empty() && matches!(args, [arg] if arg.is_empty())
}

pub fn notify(identifier: &str, args: impl ExactSizeIterator) -> bool {
    // Leave any arguments (including deep links) to the complete plugin stack.
    if args.len() != 1 {
        return false;
    }
    let Some(executable) = kernel_executable(std::process::id()) else {
        return false;
    };
    try_notify(&socket_path(identifier), &executable).unwrap_or(false)
}

// A launcher can spell the same file as /tmp/... or /private/tmp/....
// Compare both processes using the kernel's paths, without re-resolving
// any caller-supplied symlinks or accepting a basename-only match.
fn kernel_executable(pid: u32) -> Option<PathBuf> {
    let mut buf = [0u8; libc::PROC_PIDPATHINFO_MAXSIZE as usize];
    // SAFETY: pass an initialized byte buffer and its exact capacity. The
    // reported length excludes the trailing NUL.
    let len = unsafe { libc::proc_pidpath(pid as _, buf.as_mut_ptr().cast(), buf.len() as _) };
    if len <= 0 || len as usize >= buf.len() || buf[0] != b'/' {
        return None;
    }
    Some(PathBuf::from(OsStr::from_bytes(&buf[..len as usize])))
}

// Match pinned tauri-plugin-single-instance 2.4.3, macOS, without 'semver'.
// Never create, unlink, chmod or take ownership of the plugin's socket here.
fn socket_path(identifier: &str) -> PathBuf {
    let name = identifier.replace(['.', '-'], "_");
    PathBuf::from(format!("/tmp/{name}_si.sock"))
}

fn try_notify(path: &Path, executable: &Path) -> io::Result<bool> {
    let metadata = path.symlink_metadata()?;
    // SAFETY: geteuid takes no arguments and has no preconditions.
    let uid = unsafe { libc::geteuid() };
    if !metadata.file_type().is_socket() || metadata.uid() != uid {
        return Ok(false);
    }
    let mut stream = UnixStream::connect(path)?;
    let (mut user, mut group) = (0, 0);
    // SAFETY: both output pointers are valid for the call on a live local socket.
    let result = unsafe { libc::getpeereid(stream.as_raw_fd(), &mut user, &mut group) };
    if result != 0 || user != uid {
        return Ok(false);
    }
    let Some(pid) = crate::control::local_peer_pid(&stream) else {
        return Ok(false);
    };
    if kernel_executable(pid).is_none_or(|peer| peer.as_os_str() != executable.as_os_str()) {
        return Ok(false);
    }
    // The plugin reads cwd, two NULs, then argv through EOF. The primary only
    // needs a focus request. Send neither the caller's working directory nor
    // its executable path, and fall back to the plugin on a failed write.
    stream.write_all(b"\0\0sage-shell")?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::os::unix::{fs::symlink, net::UnixListener};

    #[test]
    fn ignore_only_an_abandoned_handoff() {
        assert!(empty_probe(&[String::new()], ""));
        assert!(!empty_probe(&["sage-shell".into()], ""));
        assert!(!empty_probe(
            &["sage-shell".into(), "sage://tasks".into()],
            ""
        ));
        assert!(!empty_probe(&[String::new()], "/somewhere"));
    }

    #[test]
    fn relaunch_via_directory_alias_reaches_the_existing_process() {
        const CHILD: &str = "SAGE_TEST_REOPEN_CHILD";
        if let Ok(value) = std::env::var(CHILD) {
            let nonce = value.parse::<u64>().unwrap();
            let id = format!("dev.sage.reopen-test-{nonce:x}");
            assert!(notify(&id, ["sage-shell"].into_iter()));
            return;
        }

        let nonce = getrandom::u64().unwrap();
        let path = socket_path(&format!("dev.sage.reopen-test-{nonce:x}"));
        let listener = UnixListener::bind(&path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let executable = std::env::current_exe().unwrap();
        let alias = path.with_extension("dir");
        symlink(executable.parent().unwrap(), &alias).unwrap();
        let status = std::process::Command::new(alias.join(executable.file_name().unwrap()))
            .args([
                "--exact",
                "reopen::tests::relaunch_via_directory_alias_reaches_the_existing_process",
            ])
            .env(CHILD, nonce.to_string())
            .status();
        std::fs::remove_file(alias).unwrap();
        std::fs::remove_file(path).unwrap();
        assert!(status.unwrap().success());
        let mut data = Vec::new();
        listener.accept().unwrap().0.read_to_end(&mut data).unwrap();
        assert_eq!(data, b"\0\0sage-shell");
    }

    #[test]
    fn only_the_same_executable_gets_a_pathless_reopen_request() {
        let mut random = [0; 8];
        getrandom::fill(&mut random).unwrap();
        let identifier = format!("dev.sage.relaunch-{:016x}", u64::from_le_bytes(random));
        let path = socket_path(&identifier);
        let listener = UnixListener::bind(&path).unwrap();
        let executable = std::env::current_exe().unwrap();
        assert!(!notify(
            &identifier,
            ["sage-shell", "sage://tasks"].into_iter()
        ));
        assert!(!notify(&identifier, ["sage-shell", "--other"].into_iter()));
        assert!(notify(&identifier, ["sage-shell"].into_iter()));
        let mut data = Vec::new();
        listener.accept().unwrap().0.read_to_end(&mut data).unwrap();
        assert_eq!(data, b"\0\0sage-shell");

        let link = path.with_extension("link");
        symlink(&path, &link).unwrap();
        assert!(!try_notify(&link, &executable).unwrap());
        std::fs::remove_file(link).unwrap();
        assert!(!try_notify(&path, Path::new("/another/app")).unwrap());
        let mut rejected = Vec::new();
        listener
            .accept()
            .unwrap()
            .0
            .read_to_end(&mut rejected)
            .unwrap();
        assert!(rejected.is_empty());
        listener.set_nonblocking(true).unwrap();
        assert_eq!(
            listener.accept().unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        drop(listener);
        // On macOS with concurrent child launches, the kernel can still
        // accept a connection briefly after drop. Establish that the socket
        // is stale independently, then exercise the real handoff only once.
        let mut probe = UnixStream::connect(&path);
        for _ in 0..25 {
            if probe.is_err() {
                break;
            }
            drop(probe);
            std::thread::sleep(std::time::Duration::from_millis(4));
            probe = UnixStream::connect(&path);
        }
        assert_eq!(probe.unwrap_err().kind(), io::ErrorKind::ConnectionRefused);
        assert!(try_notify(&path, &executable).is_err());
        assert!(!notify(&identifier, ["sage-shell"].into_iter()));
        assert!(path.exists(), "the plugin owns stale socket cleanup");
        std::fs::remove_file(path).unwrap();
    }
}
