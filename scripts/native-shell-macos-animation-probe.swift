// Standalone AppKit diagnostic for the warm-focus restore floor. Run from an
// Accessibility-trusted terminal. It never changes system animation settings
// and only minimizes/restores disposable child windows it owns.
import AppKit
import ApplicationServices

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(1)
}

let arguments = CommandLine.arguments
if arguments.count == 3, arguments[1] == "child", let raw = Int(arguments[2]),
   let behavior = NSWindow.AnimationBehavior(rawValue: raw) {
    let parent = getppid()
    let app = NSApplication.shared
    app.setActivationPolicy(.regular)
    let frame = NSRect(x: 0, y: 0, width: 1180, height: 800)
    let window = NSWindow(
        contentRect: frame,
        styleMask: [.titled, .miniaturizable, .resizable, .closable],
        backing: .buffered,
        defer: false
    )
    window.animationBehavior = behavior
    window.setFrame(frame, display: false)
    window.center()
    window.title = "SAGE animation probe \(raw)"
    window.makeKeyAndOrderFront(nil)
    app.activate(ignoringOtherApps: true)
    let deadline = Date().addingTimeInterval(120)
    Timer.scheduledTimer(withTimeInterval: 0.5, repeats: true) { _ in
        if getppid() != parent || Date() > deadline { exit(0) }
    }
    app.run()
    exit(0)
}

guard arguments.count <= 2, AXIsProcessTrusted() else {
    fail("usage: native-shell-macos-animation-probe [trials] (requires Accessibility trust)")
}
let trials = arguments.count == 2 ? (Int(arguments[1]) ?? 0) : 8
guard (1...20).contains(trials) else {
    fail("trials must be between 1 and 20")
}

func now() -> Double { ProcessInfo.processInfo.systemUptime }

func attribute(_ element: AXUIElement, _ key: String) -> AnyObject? {
    var value: CFTypeRef?
    guard AXUIElementCopyAttributeValue(element, key as CFString, &value) == .success else {
        return nil
    }
    return value
}

func spin(_ condition: () -> Bool, timeout: Double = 5) -> Bool {
    let deadline = now() + timeout
    repeat {
        if condition() { return true }
        RunLoop.current.run(until: Date().addingTimeInterval(0.005))
    } while now() < deadline
    return false
}

func percentile(_ samples: [Double], _ fraction: Double) -> Double {
    let sorted = samples.sorted()
    let index = Int((Double(sorted.count - 1) * fraction).rounded())
    return sorted[index]
}

let cases: [(String, NSWindow.AnimationBehavior)] = [
    ("default", .default),
    ("documentWindow", .documentWindow),
    ("utilityWindow", .utilityWindow),
    ("alertPanel", .alertPanel),
    ("none", .none),
]
var modes = [[String: Any]]()

for (name, behavior) in cases {
    let child = Process()
    child.executableURL = URL(fileURLWithPath: arguments[0])
    child.arguments = ["child", String(behavior.rawValue)]
    try child.run()
    let pid = child.processIdentifier
    let application = AXUIElementCreateApplication(pid)
    AXUIElementSetMessagingTimeout(application, 2)
    _ = NSRunningApplication(processIdentifier: pid)?.activate(options: [])
    guard spin({ attribute(application, kAXFocusedWindowAttribute) != nil }),
          let rawWindow = attribute(application, kAXFocusedWindowAttribute),
          CFGetTypeID(rawWindow) == AXUIElementGetTypeID()
    else {
        child.terminate()
        child.waitUntilExit()
        fail("child window unavailable for \(name)")
    }
    let window = rawWindow as! AXUIElement
    var samples = [Double]()
    for _ in 0..<trials {
        guard AXUIElementSetAttributeValue(
            window,
            kAXMinimizedAttribute as CFString,
            kCFBooleanTrue
        ) == .success,
        spin({ attribute(window, kAXMinimizedAttribute) as? Bool == true })
        else {
            child.terminate()
            child.waitUntilExit()
            fail("minimize failed for \(name)")
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.3))
        let start = now()
        guard AXUIElementSetAttributeValue(
            window,
            kAXMinimizedAttribute as CFString,
            kCFBooleanFalse
        ) == .success,
        spin({ attribute(window, kAXMinimizedAttribute) as? Bool == false })
        else {
            child.terminate()
            child.waitUntilExit()
            fail("restore failed for \(name)")
        }
        samples.append((now() - start) * 1000)
        RunLoop.current.run(until: Date().addingTimeInterval(0.15))
    }
    child.terminate()
    child.waitUntilExit()
    modes.append([
        "name": name,
        "raw_animation_behavior": behavior.rawValue,
        "samples_ms": samples,
        "p50_ms": percentile(samples, 0.5),
        "p95_ms": percentile(samples, 0.95),
        "min_ms": samples.min() ?? 0,
        "max_ms": samples.max() ?? 0,
    ])
}

let report: [String: Any] = [
    "schema": "dev.sage.native-shell.macos-animation-probe/v1",
    "recorded_at": ISO8601DateFormatter().string(from: Date()),
    "os_version": ProcessInfo.processInfo.operatingSystemVersionString,
    "trials_per_mode": trials,
    "modes": modes,
    "limits": "Plain AppKit NSWindow diagnostic only. It does not modify system animation settings, does not launch SAGE, and does not qualify the signed candidate.",
]
let output = try JSONSerialization.data(
    withJSONObject: report,
    options: [.prettyPrinted, .sortedKeys]
)
FileHandle.standardOutput.write(output)
FileHandle.standardOutput.write(Data("\n".utf8))
