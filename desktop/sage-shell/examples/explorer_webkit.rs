//! The web package supplies the temporary dashboard. This example never starts
//! the daemon, installs plugins, or uses the desktop app's browsing data.
#[cfg(target_os = "macos")]
#[path = "../src/window.rs"]
mod window;

#[cfg(not(target_os = "macos"))]
fn main() {}

#[cfg(target_os = "macos")]
fn main() {
    use objc2_app_kit::NSWindow;
    use std::{sync::mpsc, thread, time::Duration};
    use tauri::{WebviewUrl, WebviewWindowBuilder};
    use url::Url;

    let dashboard = Url::parse(&std::env::args().nth(1).unwrap()).unwrap();
    assert_eq!(dashboard.scheme(), "http");
    assert_eq!(dashboard.host_str(), Some("127.0.0.1"));
    assert!(dashboard.port().is_some());
    assert_eq!(dashboard.path(), "/ui/");
    let origin = dashboard.origin();
    let (tx, rx) = mpsc::channel();
    tauri::Builder::default()
        .setup(move |app| {
            app.set_activation_policy(tauri::ActivationPolicy::Accessory);
            let view = window::dashboard(WebviewWindowBuilder::new(
                app, "journey", WebviewUrl::App("index.html#locked".into()),
            ))
            .title("SAGE Explorer test")
            .focused(false)
            .decorations(false)
            .incognito(true)
            .on_navigation(move |url| {
                (url.scheme() == "tauri" && url.host_str() == Some("localhost"))
                    || (url.origin() == origin && url.path() == "/ui/")
            })
            .initialization_script(concat!(
                r#"
                if (location.protocol === 'tauri:') {
                    window.reportRecovery = text => {
                        if (!text.startsWith('Checking:'))
                            document.title = 'journey: ' + (text.startsWith('PASS:') ? 'recovered' : text);
                    };
                "#,
                include_str!("../../../web/testdata/recovery.js"),
                r#"
                } else if (location.protocol === 'http:') {
                    localStorage.setItem('sage-help-dismissed','1');
                    window.reportTauri = text => { document.title = 'journey: ' + text; };
                    addEventListener('error', e => { if (e.message) reportTauri('FAIL: ' + e.message); });
                    document.addEventListener('DOMContentLoaded', () => {
                "#,
                include_str!("../../../web/testdata/explorer.js"),
                "}, {once:true}); }"
            ))
            .on_document_title_changed(move |_, title| {
                if let Some(step) = title.strip_prefix("journey: ") {
                    let _ = tx.send(step.to_owned());
                }
            })
            .build()?;
            // Fully transparent or covered views stop receiving animation frames.
            // Keep the test surface faint, click-through and unfocused.
            // SAFETY: setup runs on the AppKit main thread; the live webview
            // owns this NSWindow for the duration of these calls.
            unsafe {
                let native = &*view.ns_window()?.cast::<NSWindow>();
                native.setHidesOnDeactivate(false);
                native.setIgnoresMouseEvents(true);
                native.setAlphaValue(0.02);
                native.setLevel(objc2_app_kit::NSFloatingWindowLevel);
                native.center();
                native.orderFrontRegardless();
            }
            let handle = app.handle().clone();
            thread::spawn(move || {
                let mut opened = false;
                while let Ok(step) = rx.recv_timeout(Duration::from_secs(18)) {
                    println!("{step}");
                    match step.as_str() {
                        "recovered" if !opened => {
                            opened = true;
                            if view.navigate(dashboard.clone()).is_err() {
                                break;
                            }
                        }
                        "PASS: Explorer Tauri" if opened => {
                            handle.exit(0);
                            return;
                        }
                        _ if step.starts_with("Checking: ") || step.starts_with("Retention: ") => {}
                        _ => break,
                    }
                }
                eprintln!("Native Explorer journey failed or stopped reporting progress");
                std::process::exit(1);
            });
            Ok(())
        })
        .run(tauri::generate_context!())
        .unwrap();
}
