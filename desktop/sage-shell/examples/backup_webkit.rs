//! Mac-only integration smoke. Use a hidden WebKit window and a private
//! loopback fixture. Substitute deterministic choices for the modal panel.
#[cfg(not(target_os = "macos"))]
fn main() {}

#[cfg(target_os = "macos")]
fn main() {
    use std::{
        io::{BufRead, BufReader, Write},
        net::TcpListener,
        sync::mpsc,
        thread,
        time::Duration,
    };
    use tauri::{WebviewUrl, WebviewWindowBuilder, webview::DownloadEvent};
    use url::Url;
    const DATA: &str =
        "{\"memory_id\":\"example\",\"domain_tag\":\"test\",\"content\":\"Calendar\"}\n";
    let server = TcpListener::bind("127.0.0.1:0").unwrap();
    let base = Url::parse(&format!("http://{}/", server.local_addr().unwrap())).unwrap();
    let export = base.join("v1/dashboard/export").unwrap();
    let responses = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    thread::spawn(move || {
        for stream in server.incoming() {
            let responses = responses.clone();
            thread::spawn(move || {
                let mut stream = stream.unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(15)))
                    .unwrap();
                let mut line = String::new();
                let mut reader = BufReader::new(&stream);
                if reader.read_line(&mut line).is_err() || line.is_empty() {
                    return;
                }
                eprintln!("Fixture request: {}", line.trim());
                let backup = line.starts_with("GET /v1/dashboard/export ");
                while {
                    line.clear();
                    reader.read_line(&mut line).unwrap() > 0 && line != "\r\n"
                } {}
                if backup && responses.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0 {
                    let _=stream.write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}");
                    return;
                }
                let (mime, body) = if backup {
                    (
                        "application/x-ndjson\r\nContent-Disposition: attachment; filename=\"test.jsonl\"",
                        DATA,
                    )
                } else {
                    (
                        "text/html",
                        "<a href='/v1/dashboard/export'>Export</a><script>document.querySelector('a').click()</script>",
                    )
                };
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: {mime}\r\nCache-Control: no-store\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            });
        }
    });
    let dir = std::env::temp_dir().join(format!("sage-webkit-smoke-{}", std::process::id()));
    std::fs::create_dir(&dir).unwrap();
    let file = dir.join("sample.jsonl");
    let output = file.clone();
    let (tx, rx) = mpsc::channel();
    let mut attempt = 0;
    tauri::Builder::default()
        .setup(move |app| {
            app.set_activation_policy(tauri::ActivationPolicy::Prohibited);
            let count = std::sync::atomic::AtomicUsize::new(0);
            let window = WebviewWindowBuilder::new(app, "smoke", WebviewUrl::External(base))
                .visible(false)
                .focused(false)
                .incognito(true)
                .on_navigation(|url| {
                    eprintln!("Fixture navigation: {}", url.path());
                    true
                })
                .on_download(move |_, event| match event {
                    DownloadEvent::Requested { url, destination } if url == export => {
                        let index = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                        if index == 0 {
                            let _ = tx.send("cancel");
                            return false;
                        }
                        if index != 1 {
                            return false;
                        }
                        *destination = output.clone();
                        let _ = tx.send("save");
                        true
                    }
                    DownloadEvent::Finished { success: false, .. } => {
                        let _ = tx.send("refused");
                        false
                    }
                    DownloadEvent::Finished { success: true, .. } => {
                        let _ = tx.send("finished");
                        true
                    }
                    _ => false,
                })
                .build()?;
            let handle = app.handle().clone();
            thread::spawn(move || {
                let mut passed = false;
                while let Ok(event) = rx.recv_timeout(Duration::from_secs(12)) {
                    println!("WebKit attachment: {event}");
                    match (attempt, event) {
                        (0, "refused") | (1, "cancel") if !file.exists() => {
                            if window.eval("document.querySelector('a').click()").is_err() {
                                break;
                            }
                        }
                        (2, "save") => {}
                        (3, "finished") => {
                            passed = std::fs::read_to_string(&file).is_ok_and(|s| s == DATA);
                            break;
                        }
                        _ => break,
                    }
                    attempt += 1;
                }
                let _ = std::fs::remove_dir_all(dir);
                if !passed {
                    eprintln!("WebKit attachment failed at step {attempt}");
                    std::process::exit(1);
                }
                println!("Verified saved JSONL bytes");
                handle.exit(0);
            });
            Ok(())
        })
        .run(tauri::generate_context!())
        .unwrap();
}
