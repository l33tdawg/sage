// Run only from the disposable installed-app harness. Do not request access,
// send global keystrokes or inspect any window outside the launched process.
import AppKit
import ApplicationServices

func fail(_ message: String) -> Never {
    FileHandle.standardError.write(Data((message + "\n").utf8))
    exit(1)
}

let args = CommandLine.arguments
guard args.count == 3, let pid = pid_t(args[1]), pid > 0,
      args[2].contains("/sage-native-shell-macos-runtime."),
      args[2].hasSuffix(".app/Contents/MacOS/sage-shell")
else { fail("Expected the temporary installed shell process") }
let expected = URL(fileURLWithPath: args[2]).resolvingSymlinksInPath()
let registration = Date().addingTimeInterval(5)
while NSRunningApplication(processIdentifier: pid)?.executableURL == nil && Date() < registration {
    RunLoop.current.run(until: Date().addingTimeInterval(0.1))
}
guard let app = NSRunningApplication(processIdentifier: pid),
      app.executableURL?.resolvingSymlinksInPath().path == expected.path
else { fail("Could not confirm the temporary app executable") }
guard AXIsProcessTrusted() else { fail("Accessibility inspection unavailable") }
_ = app.activate(options: [])
let root = AXUIElementCreateApplication(pid)
AXUIElementSetMessagingTimeout(root, 2)
// Ask only this disposable app to expose its full WebKit accessibility tree.
AXUIElementSetAttributeValue(root, "AXEnhancedUserInterface" as CFString, kCFBooleanTrue)

func attribute(_ element: AXUIElement, _ key: String) -> AnyObject? {
    var result: CFTypeRef?
    guard AXUIElementCopyAttributeValue(element, key as CFString, &result) == .success else { return nil }
    return result
}

var roles = Set<String>()
func find(_ names: [String]) -> (String, AXUIElement)? {
    var matches = [String: AXUIElement]()
    var visited = 0
    func visit(_ item: AXUIElement, depth: Int) {
        guard depth < 45, visited < 1500 else { return }
        visited += 1
        let role = attribute(item, kAXRoleAttribute) as? String ?? "unknown"
        roles.insert(role)
        if role == kAXMenuBarRole { return }
        if role == kAXButtonRole || role == kAXDisclosureTriangleRole || role == "AXSummary" {
            for key in [kAXTitleAttribute, kAXDescriptionAttribute] {
                if let name = attribute(item, key) as? String, names.contains(name) {
                    matches[name] = item
                }
            }
        }
        var children: CFArray?
        if AXUIElementCopyAttributeValues(item, kAXChildrenAttribute as CFString, 0, 1500, &children) == .success,
           let elements = children as? [AXUIElement] {
            for child in elements { visit(child, depth: depth + 1) }
        }
    }
    if let windows = attribute(root, kAXWindowsAttribute) as? [AXUIElement] {
        for window in windows {
            if !app.isActive { AXUIElementPerformAction(window, kAXRaiseAction as CFString) }
            visit(window, depth: 0)
        }
    }
    if let focused = attribute(root, kAXFocusedWindowAttribute), CFGetTypeID(focused) == AXUIElementGetTypeID() {
        visit(focused as! AXUIElement, depth: 0)
    }
    for name in names {
        if let match = matches[name] { return (name, match) }
    }
    return nil
}

func press(_ name: String, dismissWelcome: Bool = false) {
    let deadline = Date().addingTimeInterval(16)
    let names = dismissWelcome ? ["Close setup", "Close guide", name] : [name]
    while !app.isTerminated && Date() < deadline {
        if let (label, element) = find(names),
           AXUIElementPerformAction(element, kAXPressAction as CFString) == .success {
            print("Installed app: " + label)
            if label == name { return }
        }
        RunLoop.current.run(until: Date().addingTimeInterval(0.25))
    }
    print("Test shell active:", app.isActive, "launched:", app.isFinishedLaunching, "hidden:", app.isHidden)
    print("Windows:", (attribute(root, "AXWindows") as? [AXUIElement])?.count ?? -1)
    print("Observed roles:", roles.sorted())
    fail("Could not operate installed app control: " + name)
}

press("Try v12", dismissWelcome: true)
press("Live activity", dismissWelcome: true)
press("Pause display")
press("Resume display")
press("Quick tour")
press("Next")
press("End tour")
press("Home")
