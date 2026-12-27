// Appended to a temporary copy of the Dock delegate by recovery-outage.mjs.
// Use the profile's daemon and menu actions, without opening a real browser.
final class ProfileDock: SAGEApp {
    override var sageBinary: String { CommandLine.arguments[1] }

    override func applicationDidFinishLaunching(_ notification: Notification) {
        NSApp.setActivationPolicy(.prohibited)
        DispatchQueue.global().async {
            while let command = readLine() {
                DispatchQueue.main.async { self.select(command) }
            }
            // The runner closes stdin even when a scenario fails. Quit through
            // the owner so an attached service is left to its actual launcher.
            // Follow earlier menu commands, but let this dispatch block return.
            // AppKit waits inside terminate() for the delegate's main-queue reply.
            DispatchQueue.main.async {
                RunLoop.main.perform {
                    MainActor.assumeIsolated { NSApp.terminate(nil) }
                }
            }
        }
    }

    override func applicationWillTerminate(_ notification: Notification) {
        let owned = serverProcess
        super.applicationWillTerminate(notification)
        // The delegate may reply just after its final signal. Wait for exit,
        // including consensus log flushes, before the runner removes the home.
        owned?.waitUntilExit()
    }

    private func select(_ title: String) {
        let menu = applicationDockMenu(NSApp)!
        menu.update()
        let index = menu.indexOfItem(withTitle: title)
        precondition(index >= 0 && menu.items[index].isEnabled)
        menu.performActionForItem(at: index)
        if title == "Quit Dock App Only" { return }
        let expected = title == "Stop SAGE" ? "Start SAGE" :
            (CommandLine.arguments[2] == "dock-first" ? "Stop SAGE" : "Quit Dock App Only")
        awaitMenu(expected)
    }

    private func awaitMenu(_ expected: String) {
        let menu = applicationDockMenu(NSApp)!
        if menu.item(withTitle: expected)?.isEnabled == true {
            if expected == "Quit Dock App Only" {
                precondition(menu.item(withTitle: "Stop SAGE") == nil)
                precondition(menu.item(withTitle: "Restart SAGE") == nil)
                precondition(menu.item(withTitle: "SAGE is running outside this app") != nil)
            }
            print("MENU:" + expected)
            fflush(stdout)
        } else {
            DispatchQueue.main.asyncAfter(deadline: .now() + 0.05) {
                self.awaitMenu(expected)
            }
        }
    }
}

let app = NSApplication.shared
let delegate = ProfileDock()
app.delegate = delegate
app.run()
