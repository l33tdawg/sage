use objc2::DeclaredClass;
use objc2_foundation::{NSObjectProtocol, NSString};
use objc2_web_kit::{
  WKNavigation, WKNavigationAction, WKNavigationActionPolicy, WKNavigationResponse,
  WKNavigationResponsePolicy,
};

#[cfg(target_os = "ios")]
use crate::wkwebview::ios::WKWebView::WKWebView;
#[cfg(target_os = "macos")]
use objc2_web_kit::WKWebView;

use crate::PageLoadEvent;

use super::class::wry_navigation_delegate::WryNavigationDelegate;

pub(crate) fn did_commit_navigation(
  this: &WryNavigationDelegate,
  webview: &WKWebView,
  _navigation: &WKNavigation,
) {
  unsafe {
    // Call on_load_handler
    if let Some(on_page_load) = &this.ivars().on_page_load_handler {
      on_page_load(PageLoadEvent::Started);
    }

    // Inject scripts
    let mut pending_scripts = this.ivars().pending_scripts.lock().unwrap();
    if let Some(scripts) = &*pending_scripts {
      for script in scripts {
        webview.evaluateJavaScript_completionHandler(&NSString::from_str(script), None);
      }
      *pending_scripts = None;
    }
  }
}

pub(crate) fn did_finish_navigation(
  this: &WryNavigationDelegate,
  _webview: &WKWebView,
  _navigation: &WKNavigation,
) {
  if let Some(on_page_load) = &this.ivars().on_page_load_handler {
    on_page_load(PageLoadEvent::Finished);
  }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PolicyDecision {
  Allow,
  AllowNewWindow,
  Cancel,
  Download,
}

pub(crate) fn decide_navigation_policy(
  url: Option<&str>,
  is_new_window: bool,
  should_download: bool,
  has_download_handler: bool,
  has_new_window_handler: bool,
  navigation_allowed: impl FnOnce(&str) -> bool,
) -> PolicyDecision {
  let Some(url) = url else {
    return PolicyDecision::Cancel;
  };
  // A non-download navigation with no targetFrame (e.g. target="_blank") is a
  // new-window request; defer policy enforcement to WKUIDelegate's
  // createWebViewWithConfiguration (new_window_req_handler), matching WebKitGTK
  // and WebView2. Fail closed if no new-window handler is installed.
  if is_new_window && !should_download {
    return if has_new_window_handler {
      PolicyDecision::AllowNewWindow
    } else {
      PolicyDecision::Cancel
    };
  }
  if !navigation_allowed(url) {
    return PolicyDecision::Cancel;
  }
  if should_download {
    if has_download_handler {
      PolicyDecision::Download
    } else {
      PolicyDecision::Cancel
    }
  } else {
    PolicyDecision::Allow
  }
}

// Navigation handler
pub(crate) fn navigation_policy(
  this: &WryNavigationDelegate,
  _webview: &WKWebView,
  action: &WKNavigationAction,
  handler: &block2::Block<dyn Fn(WKNavigationActionPolicy)>,
) {
  unsafe {
    // <https://developer.apple.com/documentation/webkit/wknavigationaction/shouldperformdownload>
    // Available: macOS 11.3+, iOS 14.5+
    let can_download = action.respondsToSelector(objc2::sel!(shouldPerformDownload));
    let should_download: bool = if can_download {
      action.shouldPerformDownload()
    } else {
      false
    };
    let is_new_window = action.targetFrame().is_none();
    let request = action.request();
    // The request URL is nullable: a navigation with no URL cannot be
    // evaluated against the navigation policy, so cancel it.
    let url = request
      .URL()
      .and_then(|url| url.absoluteString())
      .map(|url| url.to_string());

    let function = &this.ivars().navigation_policy_function;
    let decision = decide_navigation_policy(
      url.as_deref(),
      is_new_window,
      should_download,
      this.ivars().has_download_handler,
      this.ivars().has_new_window_handler,
      |candidate| function(candidate.to_string()),
    );
    let policy = match decision {
      PolicyDecision::Allow => WKNavigationActionPolicy::Allow,
      // _WKNavigationActionPolicyAllowWithoutTryingAppLink (rawValue = Allow + 2):
      // skip macOS LSAppLink / Universal Link interception so untrusted https://
      // links with target="_blank" always reach createWebViewWithConfiguration
      // (new_window_req_handler) instead of launching a native app directly.
      PolicyDecision::AllowNewWindow => {
        WKNavigationActionPolicy(WKNavigationActionPolicy::Allow.0 + 2)
      }
      PolicyDecision::Cancel => WKNavigationActionPolicy::Cancel,
      PolicyDecision::Download => WKNavigationActionPolicy::Download,
    };
    (*handler).call((policy,));
  }
}

// Navigation handler
pub(crate) fn navigation_policy_response(
  this: &WryNavigationDelegate,
  _webview: &WKWebView,
  response: &WKNavigationResponse,
  handler: &block2::Block<dyn Fn(WKNavigationResponsePolicy)>,
) {
  unsafe {
    if this.ivars().has_download_handler {
      let resource = response.response();
      // A refused export must leave the operator in Maintenance, not
      // navigate the dashboard to an HTTP error document.
      if let Some(url) = resource.URL() {
        if url.path().is_some_and(|path| path.to_string() == "/v1/dashboard/export") {
          if super::download::backup_response(&resource) {
            (*handler).call((WKNavigationResponsePolicy::Download,));
          } else {
            (*handler).call((WKNavigationResponsePolicy::Cancel,));
            if let (Some(delegate), Some(url)) = (&this.ivars().download_delegate, url.absoluteString()) {
              if let Some(callback) = delegate.ivars().completed.clone() {
                callback(url.to_string(), None, false);
              }
            }
          }
          return;
        }
      }
      if !response.canShowMIMEType() {
        (*handler).call((WKNavigationResponsePolicy::Download,));
        return;
      }
    }

    (*handler).call((WKNavigationResponsePolicy::Allow,));
  }
}

pub(crate) fn web_content_process_did_terminate(
  this: &WryNavigationDelegate,
  _webview: &WKWebView,
) {
  if let Some(on_web_content_process_terminate) =
    &this.ivars().on_web_content_process_terminate_handler
  {
    on_web_content_process_terminate();
  }
}

#[cfg(test)]
mod tests {
  use super::{decide_navigation_policy, PolicyDecision};

  #[test]
  fn nil_url_always_cancels_even_for_new_window() {
    assert_eq!(
      decide_navigation_policy(None, true, false, true, true, |_| true),
      PolicyDecision::Cancel
    );
    assert_eq!(
      decide_navigation_policy(None, false, false, true, true, |_| true),
      PolicyDecision::Cancel
    );
  }

  #[test]
  fn non_download_new_window_defers_to_ui_delegate_when_handler_present() {
    let mut nav_called = false;
    let decision = decide_navigation_policy(
      Some("http://127.0.0.1:8080/ui/"),
      true,
      false,
      true,
      true,
      |_| {
        nav_called = true;
        false
      },
    );
    assert_eq!(decision, PolicyDecision::AllowNewWindow);
    assert!(!nav_called, "new-window click should defer to new_window_req_handler");
  }

  #[test]
  fn non_download_new_window_fails_closed_without_ui_delegate_handler() {
    assert_eq!(
      decide_navigation_policy(Some("http://127.0.0.1:8080/ui/"), true, false, true, false, |_| true),
      PolicyDecision::Cancel
    );
  }

  #[test]
  fn download_action_still_enforces_navigation_policy_even_for_target_blank() {
    assert_eq!(
      decide_navigation_policy(Some("https://evil.example/a"), true, true, true, true, |_| false),
      PolicyDecision::Cancel
    );
    assert_eq!(
      decide_navigation_policy(Some("http://127.0.0.1:8080/v1/dashboard/export"), true, true, true, true, |_| true),
      PolicyDecision::Download
    );
    assert_eq!(
      decide_navigation_policy(Some("http://127.0.0.1:8080/v1/dashboard/export"), true, true, false, true, |_| true),
      PolicyDecision::Cancel
    );
  }

  #[test]
  fn same_frame_navigation_enforces_navigation_policy() {
    assert_eq!(
      decide_navigation_policy(Some("http://127.0.0.1:8080/ui/"), false, false, true, true, |_| false),
      PolicyDecision::Cancel
    );
    assert_eq!(
      decide_navigation_policy(Some("tauri://localhost/index.html"), false, false, true, true, |_| true),
      PolicyDecision::Allow
    );
  }
}
