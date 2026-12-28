use std::{path::PathBuf, ptr::null};

use objc2::{rc::Retained, runtime::ProtocolObject, DeclaredClass};
use objc2_foundation::{NSHTTPURLResponse, NSData, NSError, NSString, NSURLResponse, NSURL};
use objc2_web_kit::{WKDownload, WKNavigationAction, WKNavigationResponse};

#[cfg(target_os = "ios")]
use crate::wkwebview::ios::WKWebView::WKWebView;
#[cfg(target_os = "macos")]
use objc2_web_kit::WKWebView;

use super::class::{
  wry_download_delegate::WryDownloadDelegate, wry_navigation_delegate::WryNavigationDelegate,
};

// Download action handler
pub(crate) fn navigation_download_action(
  this: &WryNavigationDelegate,
  _webview: &WKWebView,
  _action: &WKNavigationAction,
  download: &WKDownload,
) {
  unsafe {
    if let Some(delegate) = &this.ivars().download_delegate {
      let proto_delegate = ProtocolObject::from_ref(&**delegate);
      download.setDelegate(Some(proto_delegate));
    }
  }
}

// Download response handler
pub(crate) fn navigation_download_response(
  this: &WryNavigationDelegate,
  _webview: &WKWebView,
  _response: &WKNavigationResponse,
  download: &WKDownload,
) {
  unsafe {
    if let Some(delegate) = &this.ivars().download_delegate {
      let proto_delegate = ProtocolObject::from_ref(&**delegate);
      download.setDelegate(Some(proto_delegate));
    }
  }
}

// SAGE shell: the only supported attachment is a sealed dashboard backup.
// An HTTP error or redirected response must never be offered as a backup.
pub(crate) fn backup_response(response: &NSURLResponse) -> bool {
  let Some(http) = response.downcast_ref::<NSHTTPURLResponse>() else { return false };
  http.statusCode() == 200
    && http.MIMEType().is_some_and(|v| v.to_string() == "application/x-ndjson")
    && http.valueForHTTPHeaderField(&NSString::from_str("Content-Disposition"))
      .is_some_and(|v| v.to_string().split(';').next().is_some_and(|kind| kind.trim().eq_ignore_ascii_case("attachment")))
}

fn original_url(download: &WKDownload) -> Option<String> {
  unsafe { Some(download.originalRequest()?.URL()?.absoluteString()?.to_string()) }
}

pub(crate) fn download_policy(
  this: &WryDownloadDelegate,
  download: &WKDownload,
  response: &NSURLResponse,
  _suggested_filename: &NSString,
  completion_handler: &block2::Block<dyn Fn(*const NSURL)>,
) {
  let destination = (|| {
    let url = original_url(download)?;
    if !backup_response(response) || response.URL()?.absoluteString()?.to_string() != url {
      return None;
    }
    // A save panel can run the event loop again before this callback returns.
    let mut started = this.ivars().started.as_ref()?.try_borrow_mut().ok()?;
    let mut path = PathBuf::new();
    if !started(url, &mut path) || !path.is_absolute() {
      return None;
    }
    NSURL::from_file_path(path)
  })();
  if destination.is_none() {
    // WebKit can send didFail after a nil destination. A deliberate cancel
    // must not generate the same alert as a failed write.
    unsafe { download.setDelegate(None) };
  }
  let ptr = destination.as_ref().map_or(null(), Retained::as_ptr);
  completion_handler.call((ptr,));
}

pub(crate) fn download_did_finish(this: &WryDownloadDelegate, download: &WKDownload) {
  if let (Some(url), Some(callback)) = (original_url(download), this.ivars().completed.clone()) {
    callback(url, None, true);
  }
}

pub(crate) fn download_did_fail(
  this: &WryDownloadDelegate,
  download: &WKDownload,
  _error: &NSError,
  _resume_data: Option<&NSData>,
) {
  if let (Some(url), Some(callback)) = (original_url(download), this.ivars().completed.clone()) {
    callback(url, None, false);
  }
}
