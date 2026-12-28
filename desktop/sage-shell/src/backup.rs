//! WebKit streams the response directly to a new user-selected file.
//! Do not copy the backup into the renderer or open a second HTTP session.
use super::{SharedSession, url_matches_pin};
use objc2_app_kit::{NSAlert, NSModalResponseOK, NSSavePanel};
use objc2_foundation::{MainThreadMarker, NSArray, NSString};
use std::path::PathBuf;
use tauri::webview::DownloadEvent;
use url::Url;

fn generation(session: &SharedSession, url: &Url) -> Option<String> {
    let state = session.lock().ok()?;
    if !state.attached
        || !url_matches_pin(url, state.pin.as_ref()?)
        || url.path() != "/v1/dashboard/export"
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return None;
    }
    state.generation.clone()
}

fn choose_path() -> Option<PathBuf> {
    let panel = NSSavePanel::savePanel(MainThreadMarker::new()?);
    panel.setNameFieldStringValue(&NSString::from_str("sage-backup.jsonl"));
    panel.setMessage(Some(&NSString::from_str(
        "Choose a private location for this unencrypted memory backup. Use a new file name.",
    )));
    // Support macOS versions that predate UTType.
    #[allow(deprecated)]
    panel.setAllowedFileTypes(Some(&NSArray::from_retained_slice(&[NSString::from_str(
        "jsonl",
    )])));
    loop {
        if panel.runModal() != NSModalResponseOK {
            return None;
        }
        let path = panel.URL()?.to_file_path()?;
        if new_backup(&path) {
            return Some(path);
        }
        panel.setMessage(Some(&NSString::from_str(
            "Choose a new .jsonl file. Existing files won’t be replaced.",
        )));
    }
}

fn new_backup(path: &std::path::Path) -> bool {
    path.is_absolute()
        && path.to_str().is_some()
        && path.extension().is_some_and(|ext| ext == "jsonl")
        && path
            .symlink_metadata()
            .is_err_and(|err| err.kind() == std::io::ErrorKind::NotFound)
}

fn select(
    session: &SharedSession,
    url: &Url,
    choose: impl FnOnce() -> Option<PathBuf>,
) -> Option<PathBuf> {
    let original = generation(session, url)?;
    // The modal runs a nested event loop. Never hold the session lock across it.
    let path = choose()?;
    (generation(session, url)? == original && new_backup(&path)).then_some(path)
}

pub(super) fn handle(session: &SharedSession, event: DownloadEvent<'_>) -> bool {
    match event {
        DownloadEvent::Requested { url, destination } => {
            let Some(path) = select(session, &url, choose_path) else {
                return false;
            };
            *destination = path;
            true
        }
        DownloadEvent::Finished {
            url,
            path: Some(dest),
            success: true,
        } if generation(session, &url).is_some() => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if let Ok(meta) = dest.symlink_metadata()
                    && !meta.file_type().is_symlink()
                    && meta.is_file()
                {
                    let _ = std::fs::set_permissions(&dest, std::fs::Permissions::from_mode(0o600));
                }
            }
            true
        }
        DownloadEvent::Finished {
            url,
            success: false,
            ..
        } if generation(session, &url).is_some() => {
            if let Some(main) = MainThreadMarker::new() {
                let alert = NSAlert::new(main);
                alert.setMessageText(&NSString::from_str("Memory backup didn’t finish"));
                alert.setInformativeText(&NSString::from_str(
                    "Check your connection and access to this node, then choose a new destination. Don’t restore a partial file.",
                ));
                alert.runModal();
            }
            false
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{OriginPin, ShellSession};
    use std::sync::{Arc, Mutex};

    fn connected() -> (SharedSession, Url) {
        let url = Url::parse("http://127.0.0.1:12456/v1/dashboard/export").unwrap();
        let state = ShellSession {
            pin: Some(OriginPin::from_url(&url)),
            attached: true,
            generation: Some("first".into()),
            ..Default::default()
        };
        (Arc::new(Mutex::new(state)), url)
    }

    #[test]
    fn only_exact_pinned_backup_can_prompt() {
        let (session, url) = connected();
        for other in [
            "http://127.0.0.1:12457/v1/dashboard/export",
            "http://127.0.0.1:12456/v1/dashboard/export?other",
            "http://127.0.0.1:12456/v1/dashboard/export#other",
            "http://127.0.0.1:12456/v1/dashboard/settings",
            "https://example.org/v1/dashboard/export",
        ] {
            assert!(
                select(&session, &Url::parse(other).unwrap(), || panic!(
                    "unexpected panel"
                ))
                .is_none()
            );
        }
        session.lock().unwrap().attached = false;
        assert!(select(&session, &url, || panic!("detached")).is_none());
    }

    #[test]
    fn cancelled_replaced_or_existing_destination_is_not_written() {
        let (session, url) = connected();
        let path =
            std::env::temp_dir().join(format!("sage-backup-test-{}.jsonl", std::process::id()));
        assert_eq!(
            select(&session, &url, || Some(path.clone())),
            Some(path.clone())
        );
        assert!(select(&session, &url, || None).is_none());
        assert!(select(&session, &url, || Some(path.with_extension("txt"))).is_none());
        assert!(
            select(&session, &url, || {
                session.lock().unwrap().generation = Some("replacement".into());
                Some(path.clone())
            })
            .is_none()
        );
        let _file = std::fs::File::create_new(&path).unwrap();
        assert!(!new_backup(&path));
        std::fs::remove_file(path).unwrap();
    }
}
