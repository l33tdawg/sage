import Cocoa
import WebKit

// An offscreen window keeps layout and animation frames active without taking
// focus from the operator. Do not reuse the installed application's web data.
final class Result: NSObject, WKScriptMessageHandler {
    func userContentController(_ controller: WKUserContentController, didReceive message: WKScriptMessage) {
        guard let result = message.body as? String else { exit(1) }
        print(result)
        if result.hasPrefix("Checking: ") { return }
        exit(result == "PASS: Explorer WebKit" ? 0 : 1)
    }
}

let app = NSApplication.shared
app.setActivationPolicy(.prohibited)
let config = WKWebViewConfiguration()
config.websiteDataStore = .nonPersistent()
let scripts = config.userContentController
scripts.add(Result(), name: "result")
scripts.addUserScript(WKUserScript(source: """
    localStorage.setItem("sage-help-dismissed","1");
    window.addEventListener("error", e => {
        if (e.message) webkit.messageHandlers.result.postMessage("Error: " + e.message);
    });
    """, injectionTime: .atDocumentStart, forMainFrameOnly: true))
let test = try String(contentsOfFile: "testdata/explorer.js", encoding: .utf8)
scripts.addUserScript(WKUserScript(source: test, injectionTime: .atDocumentEnd, forMainFrameOnly: true))
let rect = NSRect(x: 0, y: 0, width: 1180, height: 780)
let window = NSWindow(contentRect: rect, styleMask: [.borderless], backing: .buffered, defer: false)
window.alphaValue = 0
let view = WKWebView(frame: rect, configuration: config)
view.pageZoom = 2
window.contentView = view
window.orderBack(nil)
view.load(URLRequest(url: URL(string: CommandLine.arguments[1])!))
DispatchQueue.main.asyncAfter(deadline: .now() + 35) {
    print("FAIL: WebKit timed out")
    exit(1)
}
app.run()
