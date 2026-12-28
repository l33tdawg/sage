// Raise only the disposable profiling window before a visible-desktop
// measurement. This does not read window content or operate other apps.
import AppKit
import ApplicationServices
import CoreGraphics
import Darwin
import Foundation

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    Darwin.exit(1)
}

guard CommandLine.arguments.count == 2,
      let pid = pid_t(CommandLine.arguments[1]), pid > 0
else {
    fail("usage: raise-window <pid>")
}
let targetPID = pid

func hasOnScreenWindow() -> Bool {
    let rows = CGWindowListCopyWindowInfo(
        [.optionOnScreenOnly, .excludeDesktopElements], kCGNullWindowID
    ) as? [[String: Any]] ?? []
    return rows.contains { row in
        guard (row[kCGWindowOwnerPID as String] as? NSNumber)?.int32Value == targetPID,
              (row[kCGWindowLayer as String] as? NSNumber)?.intValue == 0,
              let bounds = row[kCGWindowBounds as String] as? [String: Any],
              (bounds["Width"] as? NSNumber)?.doubleValue ?? 0 >= 100,
              (bounds["Height"] as? NSNumber)?.doubleValue ?? 0 >= 100
        else { return false }
        return true
    }
}

let deadline = Date().addingTimeInterval(10)
while Date() < deadline {
    if hasOnScreenWindow()
        && NSWorkspace.shared.frontmostApplication?.processIdentifier == targetPID {
        Darwin.exit(0)
    }
    if hasOnScreenWindow() {
        guard AXIsProcessTrusted() else {
            fail("Profiling window is not frontmost and Accessibility is unavailable")
        }
        let app = AXUIElementCreateApplication(targetPID)
        _ = AXUIElementSetAttributeValue(
            app, kAXFrontmostAttribute as CFString, kCFBooleanTrue
        )
        var raw: CFTypeRef?
        if AXUIElementCopyAttributeValue(
            app, kAXWindowsAttribute as CFString, &raw
        ) == .success,
           let windows = raw as? [AXUIElement],
           let window = windows.first {
            _ = AXUIElementPerformAction(window, kAXRaiseAction as CFString)
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.1))
        if NSWorkspace.shared.frontmostApplication?.processIdentifier == targetPID {
            Darwin.exit(0)
        }
    }
    RunLoop.current.run(until: Date().addingTimeInterval(0.1))
}
fail("Could not bring the disposable profiling window to the front")
