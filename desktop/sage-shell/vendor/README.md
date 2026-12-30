# Wry nullable URL backport

`wry-0.55.1/` is the complete published Wry 0.55.1 crate, including its
Apache-2.0 and MIT licenses. The source archive is:

https://static.crates.io/crates/wry/wry-0.55.1.crate

Its SHA-256, verified against the original Cargo.lock and the official crates.io
index, is:

`186f9871daa55fd9c016578b810d149de58367113db7fb72b462d2323ce19514`

Only these source files differ from that archive:

- `src/wkwebview/mod.rs`: return `Error::Io` when `WKWebView.URL` or its
  `absoluteString` is nil, and pass `has_new_window_handler` to
  `WryNavigationDelegate`.
- `src/wkwebview/navigation.rs` and `src/wkwebview/class/wry_navigation_delegate.rs`:
  cancel a navigation with a nil request URL or `absoluteString`, invoking its
  decision handler once before returning; defer non-download new-window requests
  (`action.targetFrame().is_none()`, e.g. `target="_blank"`) to
  `WKUIDelegate`'s `new_window_req_handler` on macOS using
  `_WKNavigationActionPolicyAllowWithoutTryingAppLink` (`Allow + 2`) so
  Universal Links cannot bypass `on_new_window` (and failing closed when no
  handler is installed or on iOS); enforce `navigation_policy_function` before
  permitting `shouldPerformDownload` actions; and guard `/v1/dashboard/export`
  response policy handling.
- `src/wkwebview/class/wry_web_view_ui_delegate.rs`: return `None` instead of
  panicking across FFI when `request.URL`, `absoluteString`, `webview.window`,
  or `current_window.screen` is nil in `create_web_view_for_navigation_action`
  (resolving `webview.window()` / `screen()` lazily only on
  `NewWindowResponse::Allow` so `Deny` handlers work offscreen); and restrict
  `request_media_capture_permission` to prompt only for
  `WKMediaCaptureType::Camera` on loopback `http` origins (`127.0.0.1`,
  `localhost`, `::1`, `[::1]`) while denying microphone and remote origins.
- `src/wkwebview/download.rs` and `src/wkwebview/class/wry_download_delegate.rs`:
  route verified `/v1/dashboard/export` backup downloads through the macOS
  WebKit download delegate with native Save panel destination handling.

These guards backport the nullable-URL changes from the official Wry PR
[tauri-apps/wry#1857](https://github.com/tauri-apps/wry/pull/1857), commit
`3fc2e2f75881d332fa5aec7c64544793ddca8ffa`, plus SAGE's download-policy and
UI-delegate nil-safety hardening. That PR is unmerged as of 2026-11-01. No
other crate code, metadata, examples, or licenses have changed.

Tauri installs a page-load delegate that calls the same URL getter used by
`WebviewWindow::url`. Guarding only SAGE's calls cannot protect that delegate.
Returning an error also matters: returning an empty successful URL would reach
Tauri's URL parser and panic there.

`Cargo.toml` patches crates.io Wry to this local directory. The application lock
file changes only Wry's source identity; every package version stays pinned.
Remove this backport after a compatible upstream release contains these guards
and passes the native runtime, offline startup, and performance gates.

To audit the baseline, verify the archive digest above, extract it, and compare
its complete file tree with `wry-0.55.1/`. Only the files listed above should
differ.
