//! Safe macOS shell relaunch handoff after an in-place app upgrade.
//!
//! When `sage-gui serve` restarts across a version boundary (e.g. via the
//! in-app "Restart to finish update" flow or after Finder replacement), the
//! previously running `sage-shell` process still holds its old binary version,
//! LaunchServices identity, and private single-instance `flock`. Rather than
//! leaving the user stranded on `RecoveryView::VersionMismatch`, this module
//! verifies that the on-disk `.app` bundle at the startup bundle path was
//! replaced with a cryptographically valid bundle matching the newly running
//! daemon version, enforces a durable cross-process anti-loop stamp, releases
//! the single-instance guard, launches the upgraded bundle via `/usr/bin/open -n -a`,
//! and lets the stale shell exit cleanly.

use std::ffi::{OsStr, OsString};
use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use serde::Deserialize;

use crate::control::{self, DaemonState};
use crate::{reopen, scrub_sage_env};

const HANDOFF_STAMP_FILE: &str = "shell-upgrade-handoff";
const MAX_STAMP_BYTES: usize = 1024;
const O_NOFOLLOW: i32 = 0x0100;
const O_NONBLOCK: i32 = 0x0004;
const PRODUCTION_TEAM_IDENTIFIER: &str = "2N7GKZ8D8Z";
const DAEMON_SIGNING_IDENTIFIER: &str = "sage-gui";
const HELPER_SIGNING_IDENTIFIER: &str = "sage-update-helper";

unsafe extern "C" {
    fn geteuid() -> u32;
}

fn current_euid() -> u32 {
    // SAFETY: geteuid takes no arguments and has no preconditions.
    unsafe { geteuid() }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LaunchIdentity {
    pub(crate) bundle_root: PathBuf,
    pub(crate) exe_dev: u64,
    pub(crate) exe_ino: u64,
}

impl LaunchIdentity {
    pub(crate) fn capture() -> Option<Self> {
        let exe = reopen::current_executable()?;
        Self::from_executable(&exe)
    }

    fn from_executable(exe: &Path) -> Option<Self> {
        let bundle_root = extract_app_bundle_root(exe)?;
        let meta = fs::symlink_metadata(exe).ok()?;
        if !meta.file_type().is_file() {
            return None;
        }
        Some(Self {
            bundle_root,
            exe_dev: meta.dev(),
            exe_ino: meta.ino(),
        })
    }
}

pub(crate) fn extract_app_bundle_root(exe: &Path) -> Option<PathBuf> {
    if !exe.is_absolute() || exe.file_name() != Some(OsStr::new("sage-shell")) {
        return None;
    }
    let macos_dir = exe.parent()?;
    if macos_dir.file_name() != Some(OsStr::new("MacOS")) {
        return None;
    }
    let contents_dir = macos_dir.parent()?;
    if contents_dir.file_name() != Some(OsStr::new("Contents")) {
        return None;
    }
    let bundle_root = contents_dir.parent()?;
    let ext = bundle_root.extension()?.to_str()?;
    if !ext.eq_ignore_ascii_case("app") {
        return None;
    }
    Some(bundle_root.to_path_buf())
}

#[derive(Debug, Deserialize)]
struct BundlePlist {
    #[serde(rename = "CFBundleIdentifier")]
    bundle_identifier: Option<String>,
    #[serde(rename = "CFBundleExecutable")]
    bundle_executable: Option<String>,
    #[serde(rename = "CFBundleShortVersionString")]
    short_version: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HandoffStamp {
    generation: String,
    daemon_version: String,
    target_dev: u64,
    target_ino: u64,
}

impl HandoffStamp {
    fn encode(&self) -> String {
        format!(
            "{}\n{}\n{}:{}\n",
            self.generation, self.daemon_version, self.target_dev, self.target_ino
        )
    }

    fn decode(raw: &str) -> Option<Self> {
        let mut lines = raw.lines();
        let generation = lines.next()?.trim();
        let daemon_version = lines.next()?.trim();
        let dev_ino = lines.next()?.trim();
        if lines.next().is_some() || generation.is_empty() || daemon_version.is_empty() {
            return None;
        }
        let (dev, ino) = dev_ino.split_once(':')?;
        Some(Self {
            generation: generation.to_owned(),
            daemon_version: daemon_version.to_owned(),
            target_dev: dev.parse().ok()?,
            target_ino: ino.parse().ok()?,
        })
    }

    fn blocks(&self, candidate: &Self) -> bool {
        (self.generation == candidate.generation && self.daemon_version == candidate.daemon_version)
            || (self.daemon_version == candidate.daemon_version
                && self.target_dev == candidate.target_dev
                && self.target_ino == candidate.target_ino)
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum HandoffCheck {
    NotEligible,
    NotUpgraded,
    AlreadyChecked,
    Rejected(&'static str),
    Ready {
        bundle_root: PathBuf,
        normalized_version: String,
    },
}

fn normalize_version(raw: &str) -> &str {
    raw.trim().strip_prefix('v').unwrap_or(raw.trim())
}

fn require_real_dir(path: &Path) -> bool {
    fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_dir())
}

fn require_real_file(path: &Path) -> Option<fs::Metadata> {
    let meta = fs::symlink_metadata(path).ok()?;
    meta.file_type().is_file().then_some(meta)
}

fn require_safe_executable(path: &Path) -> Option<fs::Metadata> {
    let meta = require_real_file(path)?;
    let mode = meta.permissions().mode();
    if mode & 0o111 == 0 || mode & 0o022 != 0 {
        return None;
    }
    Some(meta)
}

fn read_bundle_plist(plist_path: &Path) -> Result<BundlePlist, &'static str> {
    let mut cmd = Command::new("/usr/bin/plutil");
    scrub_sage_env(&mut cmd);
    let output = cmd
        .args(["-convert", "json", "-o", "-", "--"])
        .arg(plist_path)
        .stdin(Stdio::null())
        .output()
        .map_err(|_| "plutil invocation failed")?;
    if !output.status.success() {
        return Err("plutil rejected Info.plist");
    }
    serde_json::from_slice(&output.stdout).map_err(|_| "invalid Info.plist JSON")
}

fn developer_id_requirement(expected_identifier: &str, expected_team: &str) -> String {
    // Leading `=` tells `/usr/bin/codesign -R` to parse inline requirement text
    // rather than treating the argument as a filesystem path.
    format!(
        "=anchor apple generic and identifier \"{expected_identifier}\" \
         and certificate 1[field.1.2.840.113635.100.6.2.6] \
         and certificate leaf[field.1.2.840.113635.100.6.1.13] \
         and certificate leaf[subject.OU] = \"{expected_team}\""
    )
}

fn verify_codesign_target(
    path: &Path,
    deep: bool,
    expected_identifier: &str,
    expected_team: &str,
) -> Result<(), &'static str> {
    let requirement = developer_id_requirement(expected_identifier, expected_team);
    let mut verify = Command::new("/usr/bin/codesign");
    scrub_sage_env(&mut verify);
    verify.arg("--verify");
    if deep {
        verify.arg("--deep");
    }
    verify
        .args(["--strict", "--verbose=2", "-R", &requirement, "--"])
        .arg(path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    let status = verify
        .status()
        .map_err(|_| "codesign verify spawn failed")?;
    if !status.success() {
        return Err("codesign verification or Developer ID requirement failed");
    }
    Ok(())
}

fn verify_production_bundle_signatures(
    bundle_root: &Path,
    shell_exe: &Path,
    daemon_exe: &Path,
    helper_exe: Option<&Path>,
    expected_bundle_id: &str,
) -> Result<(), &'static str> {
    verify_codesign_target(
        bundle_root,
        true,
        expected_bundle_id,
        PRODUCTION_TEAM_IDENTIFIER,
    )?;
    verify_codesign_target(
        shell_exe,
        false,
        expected_bundle_id,
        PRODUCTION_TEAM_IDENTIFIER,
    )?;
    verify_codesign_target(
        daemon_exe,
        false,
        DAEMON_SIGNING_IDENTIFIER,
        PRODUCTION_TEAM_IDENTIFIER,
    )?;
    if let Some(helper) = helper_exe {
        verify_codesign_target(
            helper,
            false,
            HELPER_SIGNING_IDENTIFIER,
            PRODUCTION_TEAM_IDENTIFIER,
        )?;
    }
    Ok(())
}

fn verified_run_dir(sage_home: &Path) -> Option<PathBuf> {
    let run_dir = sage_home.join("run");
    let meta = fs::symlink_metadata(&run_dir).ok()?;
    if !meta.file_type().is_dir()
        || meta.uid() != current_euid()
        || meta.permissions().mode() & 0o077 != 0
    {
        return None;
    }
    Some(run_dir)
}

fn read_existing_stamp(stamp_path: &Path) -> Result<Option<HandoffStamp>, &'static str> {
    match fs::symlink_metadata(stamp_path) {
        Ok(meta) => {
            if !meta.file_type().is_file()
                || meta.uid() != current_euid()
                || meta.len() > MAX_STAMP_BYTES as u64
            {
                return Err("unsafe handoff stamp path");
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err("cannot stat handoff stamp"),
    }
    let mut file = OpenOptions::new()
        .read(true)
        .custom_flags(O_NOFOLLOW | O_NONBLOCK)
        .open(stamp_path)
        .map_err(|_| "cannot open handoff stamp")?;
    let meta = file.metadata().map_err(|_| "cannot stat open stamp")?;
    if !meta.file_type().is_file()
        || meta.uid() != current_euid()
        || meta.len() > MAX_STAMP_BYTES as u64
    {
        return Err("unsafe open handoff stamp");
    }
    let mut contents = String::new();
    file.read_to_string(&mut contents)
        .map_err(|_| "cannot read handoff stamp")?;
    Ok(HandoffStamp::decode(&contents))
}

fn write_stamp_atomic(run_dir: &Path, stamp: &HandoffStamp) -> Result<(), &'static str> {
    let final_path = run_dir.join(HANDOFF_STAMP_FILE);
    let pid = std::process::id();
    let nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let tmp_path = run_dir.join(format!(".{HANDOFF_STAMP_FILE}.{pid}.{nonce}.tmp"));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .custom_flags(O_NOFOLLOW)
        .open(&tmp_path)
        .map_err(|_| "cannot create temporary handoff stamp")?;
    if file.write_all(stamp.encode().as_bytes()).is_err() || file.sync_all().is_err() {
        let _ = fs::remove_file(&tmp_path);
        return Err("cannot write temporary handoff stamp");
    }
    drop(file);
    if fs::rename(&tmp_path, &final_path).is_err() {
        let _ = fs::remove_file(&tmp_path);
        return Err("cannot commit handoff stamp");
    }
    Ok(())
}

pub(crate) fn clear_handoff_stamp(sage_home: &Path) {
    let Some(run_dir) = verified_run_dir(sage_home) else {
        return;
    };
    let stamp_path = run_dir.join(HANDOFF_STAMP_FILE);
    let Ok(meta) = fs::symlink_metadata(&stamp_path) else {
        return;
    };
    if meta.file_type().is_file() && meta.uid() == current_euid() {
        let _ = fs::remove_file(&stamp_path);
    }
}

pub(crate) fn build_open_command(
    bundle_root: &Path,
    explicit_sage_home: Option<&OsStr>,
) -> Command {
    let mut cmd = Command::new("/usr/bin/open");
    scrub_sage_env(&mut cmd);
    cmd.arg("-n").arg("-a").arg(bundle_root);
    if let Some(configured_home) = explicit_sage_home.filter(|v| !v.is_empty()) {
        let mut env_arg = OsString::from("SAGE_HOME=");
        env_arg.push(configured_home);
        cmd.arg("--env").arg(env_arg);
    }
    cmd.stdin(Stdio::null());
    cmd
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn check_and_record_handoff(
    sage_home: &Path,
    identity: &LaunchIdentity,
    current_shell_version: &str,
    expected_bundle_id: &str,
    require_exact_release: bool,
    daemon_version: &str,
    instance_generation: &str,
    daemon_state: DaemonState,
    last_checked: &mut Option<(u64, u64, String)>,
) -> HandoffCheck {
    check_and_record_handoff_with_verifier(
        sage_home,
        identity,
        current_shell_version,
        expected_bundle_id,
        require_exact_release,
        daemon_version,
        instance_generation,
        daemon_state,
        last_checked,
        verify_production_bundle_signatures,
    )
}

#[allow(clippy::too_many_arguments)]
fn check_and_record_handoff_with_verifier<F>(
    sage_home: &Path,
    identity: &LaunchIdentity,
    current_shell_version: &str,
    expected_bundle_id: &str,
    require_exact_release: bool,
    daemon_version: &str,
    instance_generation: &str,
    daemon_state: DaemonState,
    last_checked: &mut Option<(u64, u64, String)>,
    verify_signatures: F,
) -> HandoffCheck
where
    F: FnOnce(&Path, &Path, &Path, Option<&Path>, &str) -> Result<(), &'static str>,
{
    let normalized_daemon = normalize_version(daemon_version);
    let normalized_shell = normalize_version(current_shell_version);
    if instance_generation.is_empty()
        || matches!(daemon_state, DaemonState::Draining | DaemonState::Failed)
        || normalized_daemon == normalized_shell
        || !control::is_valid_v12_release(normalized_daemon)
    {
        return HandoffCheck::NotEligible;
    }

    let bundle_root = &identity.bundle_root;
    let contents_dir = bundle_root.join("Contents");
    let macos_dir = contents_dir.join("MacOS");
    let plist_path = contents_dir.join("Info.plist");
    let shell_exe = macos_dir.join("sage-shell");
    if !require_real_dir(bundle_root)
        || !require_real_dir(&contents_dir)
        || !require_real_dir(&macos_dir)
        || require_real_file(&plist_path).is_none()
    {
        return HandoffCheck::Rejected("unsafe bundle layout");
    }
    let Some(shell_meta) = require_safe_executable(&shell_exe) else {
        return HandoffCheck::Rejected("unsafe shell executable");
    };

    let target_dev = shell_meta.dev();
    let target_ino = shell_meta.ino();
    if target_dev == identity.exe_dev && target_ino == identity.exe_ino {
        return HandoffCheck::NotUpgraded;
    }

    let check_key = (target_dev, target_ino, instance_generation.to_owned());
    if last_checked.as_ref() == Some(&check_key) {
        return HandoffCheck::AlreadyChecked;
    }
    *last_checked = Some(check_key);

    let plist = match read_bundle_plist(&plist_path) {
        Ok(plist) => plist,
        Err(reason) => return HandoffCheck::Rejected(reason),
    };
    if plist.bundle_identifier.as_deref() != Some(expected_bundle_id) {
        return HandoffCheck::Rejected("bundle identifier mismatch");
    }
    if plist.bundle_executable.as_deref() != Some("sage-shell") {
        return HandoffCheck::Rejected("bundle executable mismatch");
    }
    let Some(plist_version) = plist.short_version.as_deref().map(normalize_version) else {
        return HandoffCheck::Rejected("missing bundle version");
    };
    if plist_version != normalized_daemon || plist_version == normalized_shell {
        return HandoffCheck::Rejected("bundle version does not match running daemon");
    }

    if require_exact_release {
        let resources_dir = contents_dir.join("Resources");
        let binaries_dir = resources_dir.join("binaries");
        if !require_real_dir(&resources_dir) || !require_real_dir(&binaries_dir) {
            return HandoffCheck::Rejected("unsafe bundled binaries directory");
        }
        let daemon_exe = binaries_dir.join("sage-gui");
        if require_safe_executable(&daemon_exe).is_none() {
            return HandoffCheck::Rejected("unsafe bundled daemon executable");
        }
        let helper_path = macos_dir.join(HELPER_SIGNING_IDENTIFIER);
        let helper_exe = match fs::symlink_metadata(&helper_path) {
            Ok(_) => {
                if require_safe_executable(&helper_path).is_none() {
                    return HandoffCheck::Rejected("unsafe bundled update helper");
                }
                Some(helper_path.as_path())
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => return HandoffCheck::Rejected("cannot stat bundled update helper"),
        };
        if let Err(reason) = verify_signatures(
            bundle_root,
            &shell_exe,
            &daemon_exe,
            helper_exe,
            expected_bundle_id,
        ) {
            return HandoffCheck::Rejected(reason);
        }
    }

    // Re-stat shell_exe after verification to close the slow-codesign swap window.
    let Some(post_meta) = require_safe_executable(&shell_exe) else {
        return HandoffCheck::Rejected("shell executable changed during verification");
    };
    if post_meta.dev() != target_dev || post_meta.ino() != target_ino {
        return HandoffCheck::Rejected("bundle swapped during verification");
    }

    let Some(run_dir) = verified_run_dir(sage_home) else {
        return HandoffCheck::Rejected("unsafe runtime directory");
    };
    let candidate_stamp = HandoffStamp {
        generation: instance_generation.to_owned(),
        daemon_version: normalized_daemon.to_owned(),
        target_dev,
        target_ino,
    };
    let stamp_path = run_dir.join(HANDOFF_STAMP_FILE);
    match read_existing_stamp(&stamp_path) {
        Ok(Some(existing)) if existing.blocks(&candidate_stamp) => {
            return HandoffCheck::Rejected("handoff already attempted for this target");
        }
        Ok(_) => {}
        Err(reason) => return HandoffCheck::Rejected(reason),
    }
    if let Err(reason) = write_stamp_atomic(&run_dir, &candidate_stamp) {
        return HandoffCheck::Rejected(reason);
    }

    HandoffCheck::Ready {
        bundle_root: bundle_root.clone(),
        normalized_version: normalized_daemon.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    fn temp_root(name: &str) -> PathBuf {
        let nonce = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        let dir = std::env::temp_dir().join(format!(
            "sage-upgrade-handoff-{name}-{}-{nonce}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write_fake_bundle(root: &Path, bundle_id: &str, version: &str) -> PathBuf {
        let app = root.join("SAGE.app");
        let macos = app.join("Contents/MacOS");
        let bins = app.join("Contents/Resources/binaries");
        fs::create_dir_all(&macos).unwrap();
        fs::create_dir_all(&bins).unwrap();
        let plist = format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0"><dict>
<key>CFBundleIdentifier</key><string>{bundle_id}</string>
<key>CFBundleExecutable</key><string>sage-shell</string>
<key>CFBundleShortVersionString</key><string>{version}</string>
</dict></plist>"#
        );
        fs::write(app.join("Contents/Info.plist"), plist).unwrap();
        for exe in [macos.join("sage-shell"), bins.join("sage-gui")] {
            fs::write(&exe, b"#!/bin/sh\nexit 0\n").unwrap();
            fs::set_permissions(&exe, fs::Permissions::from_mode(0o755)).unwrap();
        }
        app
    }

    fn make_private_home(root: &Path) -> PathBuf {
        let home = root.join("home");
        let run = home.join("run");
        fs::create_dir_all(&run).unwrap();
        fs::set_permissions(&run, fs::Permissions::from_mode(0o700)).unwrap();
        home
    }

    #[test]
    fn launch_identity_extracts_exact_app_bundle_and_rejects_non_bundles() {
        assert_eq!(
            extract_app_bundle_root(Path::new(
                "/Applications/SAGE.app/Contents/MacOS/sage-shell"
            )),
            Some(PathBuf::from("/Applications/SAGE.app"))
        );
        assert_eq!(
            extract_app_bundle_root(Path::new("/usr/local/bin/sage-shell")),
            None
        );
        assert_eq!(
            extract_app_bundle_root(Path::new("/Applications/SAGE.app/Contents/MacOS/other")),
            None
        );
        assert_eq!(
            extract_app_bundle_root(Path::new("/Applications/SAGE/Contents/MacOS/sage-shell")),
            None
        );
        assert_eq!(
            extract_app_bundle_root(Path::new("SAGE.app/Contents/MacOS/sage-shell")),
            None
        );
    }

    #[test]
    fn handoff_skips_when_on_disk_executable_has_same_inode() {
        let root = temp_root("same-inode");
        let home = make_private_home(&root);
        let app = write_fake_bundle(&root, "com.sage.brain", "12.0.0-rc.10");
        let identity = LaunchIdentity::from_executable(&app.join("Contents/MacOS/sage-shell"))
            .expect("valid identity");
        let mut last_checked = None;
        let result = check_and_record_handoff_with_verifier(
            &home,
            &identity,
            "12.0.0-rc.7",
            "com.sage.brain",
            true,
            "12.0.0-rc.10",
            "gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA",
            DaemonState::Ready,
            &mut last_checked,
            |_, _, _, _, _| panic!("verifier must not run when inode is unchanged"),
        );
        assert_eq!(result, HandoffCheck::NotUpgraded);
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn handoff_rejects_symlinks_and_writable_executables() {
        let root = temp_root("unsafe-files");
        let home = make_private_home(&root);
        let app = write_fake_bundle(&root, "com.sage.brain", "12.0.0-rc.10");
        let fake_identity = LaunchIdentity {
            bundle_root: app.clone(),
            exe_dev: 0,
            exe_ino: 0,
        };
        // World-writable shell binary must be rejected.
        let shell_exe = app.join("Contents/MacOS/sage-shell");
        fs::set_permissions(&shell_exe, fs::Permissions::from_mode(0o777)).unwrap();
        let mut last_checked = None;
        assert_eq!(
            check_and_record_handoff_with_verifier(
                &home,
                &fake_identity,
                "12.0.0-rc.7",
                "com.sage.brain",
                false,
                "12.0.0-rc.10",
                "gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA",
                DaemonState::Ready,
                &mut last_checked,
                |_, _, _, _, _| Ok(()),
            ),
            HandoffCheck::Rejected("unsafe shell executable")
        );

        // Symlinked Info.plist must be rejected.
        fs::set_permissions(&shell_exe, fs::Permissions::from_mode(0o755)).unwrap();
        let plist_real = root.join("other.plist");
        fs::rename(app.join("Contents/Info.plist"), &plist_real).unwrap();
        symlink(&plist_real, app.join("Contents/Info.plist")).unwrap();
        assert_eq!(
            check_and_record_handoff_with_verifier(
                &home,
                &fake_identity,
                "12.0.0-rc.7",
                "com.sage.brain",
                false,
                "12.0.0-rc.10",
                "gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA",
                DaemonState::Ready,
                &mut last_checked,
                |_, _, _, _, _| Ok(()),
            ),
            HandoffCheck::Rejected("unsafe bundle layout")
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn handoff_rejects_mismatched_plist_version_identifier_or_non_v12_daemon() {
        let root = temp_root("mismatched");
        let home = make_private_home(&root);
        let app = write_fake_bundle(&root, "com.sage.brain", "12.0.0-rc.10");
        let identity = LaunchIdentity {
            bundle_root: app.clone(),
            exe_dev: 0,
            exe_ino: 0,
        };
        let mut last_checked = None;
        for bad_daemon in ["99.0.0", "11.26.10", "dev", "12.0.0-rc.7"] {
            assert_eq!(
                check_and_record_handoff_with_verifier(
                    &home,
                    &identity,
                    "12.0.0-rc.7",
                    "com.sage.brain",
                    false,
                    bad_daemon,
                    "gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA",
                    DaemonState::Ready,
                    &mut last_checked,
                    |_, _, _, _, _| Ok(()),
                ),
                HandoffCheck::NotEligible,
                "expected {bad_daemon} to be ineligible"
            );
        }
        assert_eq!(
            check_and_record_handoff_with_verifier(
                &home,
                &identity,
                "12.0.0-rc.7",
                "com.sage.brain",
                false,
                "12.0.0-rc.10",
                "gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA",
                DaemonState::Draining,
                &mut last_checked,
                |_, _, _, _, _| Ok(()),
            ),
            HandoffCheck::NotEligible
        );
        assert_eq!(
            check_and_record_handoff_with_verifier(
                &home,
                &identity,
                "12.0.0-rc.7",
                "com.other.app",
                false,
                "12.0.0-rc.10",
                "gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA",
                DaemonState::Ready,
                &mut last_checked,
                |_, _, _, _, _| Ok(()),
            ),
            HandoffCheck::Rejected("bundle identifier mismatch")
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn handoff_stamp_prevents_cross_process_loops_and_allows_next_generation() {
        let root = temp_root("stamp");
        let home = make_private_home(&root);
        let app = write_fake_bundle(&root, "com.sage.brain", "12.0.0-rc.10");
        let identity = LaunchIdentity {
            bundle_root: app.clone(),
            exe_dev: 0,
            exe_ino: 0,
        };
        let mut last_checked = None;
        let first = check_and_record_handoff_with_verifier(
            &home,
            &identity,
            "12.0.0-rc.7",
            "com.sage.brain",
            true,
            "12.0.0-rc.10",
            "gD-4TTFUwkwhDaCViUyjTC8CQD0LMErnxItv_ADZ1FA",
            DaemonState::Starting,
            &mut last_checked,
            |_, _, _, _, _| Ok(()),
        );
        assert!(matches!(first, HandoffCheck::Ready { .. }));

        // Second process seeing the same (generation, version) or (version, dev, ino) is blocked.
        let mut fresh_checked = None;
        let second = check_and_record_handoff_with_verifier(
            &home,
            &identity,
            "12.0.0-rc.7",
            "com.sage.brain",
            true,
            "12.0.0-rc.10",
            "OsaHJwKSOo-lOiNLPYnvvcwoG3VrXS4nB78DYs_mGZ0",
            DaemonState::Ready,
            &mut fresh_checked,
            |_, _, _, _, _| Ok(()),
        );
        assert_eq!(
            second,
            HandoffCheck::Rejected("handoff already attempted for this target")
        );

        // Clearing stamp on healthy attach unlocks the next legitimate upgrade.
        clear_handoff_stamp(&home);
        let mut next_checked = None;
        let third = check_and_record_handoff_with_verifier(
            &home,
            &identity,
            "12.0.0-rc.7",
            "com.sage.brain",
            true,
            "12.0.0-rc.10",
            "Z4t4seMiM55L6kwibiwsNWLxGGG59lOkc1t4Ks4jkbI",
            DaemonState::Ready,
            &mut next_checked,
            |_, _, _, _, _| Ok(()),
        );
        assert!(matches!(third, HandoffCheck::Ready { .. }));

        // Symlinked stamp must fail closed.
        clear_handoff_stamp(&home);
        let decoy = root.join("decoy");
        fs::write(&decoy, "decoy").unwrap();
        symlink(&decoy, home.join("run").join(HANDOFF_STAMP_FILE)).unwrap();
        let mut symlink_checked = None;
        assert_eq!(
            check_and_record_handoff_with_verifier(
                &home,
                &identity,
                "12.0.0-rc.7",
                "com.sage.brain",
                true,
                "12.0.0-rc.10",
                "Z4t4seMiM55L6kwibiwsNWLxGGG59lOkc1t4Ks4jkbI",
                DaemonState::Ready,
                &mut symlink_checked,
                |_, _, _, _, _| Ok(()),
            ),
            HandoffCheck::Rejected("unsafe handoff stamp path")
        );
        let _ = fs::remove_dir_all(&root);
    }

    #[test]
    fn developer_id_requirement_pins_apple_root_oids_and_exact_team() {
        let req = developer_id_requirement("com.sage.brain", "2N7GKZ8D8Z");
        assert!(req.starts_with("=anchor apple generic"));
        assert!(req.contains("identifier \"com.sage.brain\""));
        assert!(req.contains("certificate 1[field.1.2.840.113635.100.6.2.6]"));
        assert!(req.contains("certificate leaf[field.1.2.840.113635.100.6.1.13]"));
        assert!(req.contains("certificate leaf[subject.OU] = \"2N7GKZ8D8Z\""));
    }

    #[test]
    fn open_command_builder_uses_new_instance_and_forwards_only_explicit_sage_home() {
        let cmd = build_open_command(
            Path::new("/Applications/SAGE.app"),
            Some(OsStr::new("/tmp/custom-sage")),
        );
        assert_eq!(cmd.get_program(), OsStr::new("/usr/bin/open"));
        let args: Vec<&OsStr> = cmd.get_args().collect();
        assert_eq!(
            args,
            vec![
                OsStr::new("-n"),
                OsStr::new("-a"),
                OsStr::new("/Applications/SAGE.app"),
                OsStr::new("--env"),
                OsStr::new("SAGE_HOME=/tmp/custom-sage"),
            ]
        );

        let default_cmd = build_open_command(Path::new("/Applications/SAGE.app"), None);
        let default_args: Vec<&OsStr> = default_cmd.get_args().collect();
        assert_eq!(
            default_args,
            vec![
                OsStr::new("-n"),
                OsStr::new("-a"),
                OsStr::new("/Applications/SAGE.app"),
            ]
        );
    }
}
