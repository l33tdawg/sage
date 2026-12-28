import Cocoa
import Darwin

private enum ServerStopIntent {
    case none
    case supervisedRestart
    case operatorRestart
    case operatorStop
}

// SAGE Dock App — launches the SAGE server and manages it from the dock.
// Double-click: starts SAGE, opens CEREBRUM dashboard
// Right-click dock icon: Start/Stop or restart SAGE, Open CEREBRUM, Show Log, Quit

class SAGEApp: NSObject, NSApplicationDelegate {
    var serverProcess: Process?
    var vaultPassphrase: String?
    private let dashboardOpenQueue = DispatchQueue(label: "com.sage.dashboard-open", qos: .userInitiated)
    private let serverLogQueue = DispatchQueue(label: "com.sage.server-log", qos: .utility)
    private var serverLogHandle: FileHandle?
    private var serverStartedAt: Date?
    private var healthTimer: Timer?
    private var healthProbeInFlight = false
    private var unhealthySince: Date?
    private var cpuTimer: Timer?
    private var cpuProbeInFlight = false
    private var cpuHighSince: Date?
    private var cpuPeakPercent = 0.0
    private var cpuLastSpikeLogAt: Date?
    private var cpuIncidentLogged = false
    private var lastCPUTimeSeconds: Double?
    private var lastCPUWallSample: Date?
    private var serverStopIntent: ServerStopIntent = .none
    private var checkingForServer = false
    private var terminationRequestedPID: Int32?
    private var pendingServerRestart: DispatchWorkItem?
    private var stableServerReset: DispatchWorkItem?
    private var consecutiveServerFailures = 0
    private var adoptedExternalServer = false
    private var adoptedExternalServerPID: Int32?
    private var awaitingExternalServer = false
    private var recoveringInstanceLock = false
    private var conflictAlertShown = false
    private var isTerminating = false

    private let healthCheckInterval: TimeInterval = 5
    private let serverStartupGrace: TimeInterval = 45
    private let externalServerAdoptionGrace: TimeInterval = 60
    private let unhealthyRestartGrace: TimeInterval = 90
    private let terminationGrace: TimeInterval = 45
    private let forcedTerminationGrace: TimeInterval = 15
    private let cpuCheckInterval: TimeInterval = 10
    private let cpuSpikePercent = 200.0
    private let cpuSustainedPercent = 150.0
    private let cpuSustainedGrace: TimeInterval = 60
    private let cpuSpikeLogCooldown: TimeInterval = 300
    private let maximumAutomaticRestarts = 5
    private let restartDelays: [TimeInterval] = [2, 5, 15, 30, 60]
    private let stableServerResetGrace: TimeInterval = 300

    let sageHome: String = {
        ProcessInfo.processInfo.environment["SAGE_HOME"] ?? NSHomeDirectory() + "/.sage"
    }()
    var logPath: String { sageHome + "/sage.log" }
    var sageBinary: String {
        let myDir = (Bundle.main.executablePath! as NSString).deletingLastPathComponent
        let sibling = myDir + "/sage-gui"
        if FileManager.default.fileExists(atPath: sibling) { return sibling }
        return "/usr/local/bin/sage-gui"
    }
    var vaultKeyPath: String { sageHome + "/vault.key" }

    func applicationDidFinishLaunching(_ notification: Notification) {
        startOrAdoptServer()
        startHealthMonitor()
        startCPUMonitor()

        // Open dashboard after server has a moment to start
        DispatchQueue.main.asyncAfter(deadline: .now() + 3) {
            // Browser tabs outlive app restarts and upgrades. Run the same
            // reuse/presence checks on initial launch as on later dock clicks.
            self.openDashboard()
        }
    }

    private enum DockState {
        case stopped, running, external, checking, stopping, restarting
    }

    private var dockState: DockState {
        if isTerminating || serverStopIntent == .operatorStop { return .stopping }
        if recoveringInstanceLock || pendingServerRestart != nil || serverStopIntent != .none {
            return .restarting
        }
        if checkingForServer || awaitingExternalServer { return .checking }
        if adoptedExternalServer { return .external }
        guard let process = serverProcess else { return .stopped }
        // Wait for serverDidExit to decide whether a retry is due.
        return process.isRunning ? .running : .checking
    }

    func applicationShouldHandleReopen(_ sender: NSApplication, hasVisibleWindows flag: Bool) -> Bool {
        switch dockState {
        case .running, .external:
            openDashboard()
        case .stopped:
            let alert = NSAlert()
            alert.messageText = "SAGE is stopped"
            alert.informativeText = "Start SAGE to use CEREBRUM on this Mac."
            alert.addButton(withTitle: "Start SAGE")
            alert.addButton(withTitle: "Cancel")
            if alert.runModal() == .alertFirstButtonReturn { startServerFromMenu() }
        default:
            break
        }
        return false
    }

    @objc func applicationDockMenu(_ sender: NSApplication) -> NSMenu? {
        let menu = NSMenu()
        menu.autoenablesItems = false
        let state = dockState

        func add(_ title: String, _ action: Selector? = nil, process: Process? = nil, help: String? = nil) {
            let item = NSMenuItem(title: title, action: action, keyEquivalent: "")
            item.target = self
            item.representedObject = process
            item.isEnabled = action != nil
            item.toolTip = help
            menu.addItem(item)
        }

        let available = state == .running || state == .external
        add("Open CEREBRUM", available ? #selector(openDashboard) : nil)
        switch state {
        case .stopped:
            add("Start SAGE", #selector(startServerFromMenu))
        case .running:
            add("Stop SAGE", #selector(stopServerFromMenu(_:)), process: serverProcess,
                help: "Agents using this SAGE will lose access until you start it again.")
            add("Restart SAGE", #selector(restartServerFromMenu(_:)), process: serverProcess,
                help: "Briefly interrupt access for agents using this SAGE.")
        case .external:
            add("SAGE is running outside this app", help: "To stop or restart SAGE, use the app that started it.")
        case .checking: add("Checking for SAGE…")
        case .stopping: add("Stopping SAGE…")
        case .restarting: add("Restarting SAGE…")
        }

        menu.addItem(NSMenuItem.separator())

        add("Show Log", #selector(showLog))
        if state == .external {
            add("Quit Dock App Only", #selector(quitDockOnly))
        } else {
            add("Quit SAGE", #selector(quitFromMenu))
        }
        return menu
    }

    func applicationWillTerminate(_ notification: Notification) {
        isTerminating = true
        pendingServerRestart?.cancel()
        pendingServerRestart = nil
        stableServerReset?.cancel()
        stableServerReset = nil
        healthTimer?.invalidate()
        healthTimer = nil
        cpuTimer?.invalidate()
        cpuTimer = nil
        vaultPassphrase = nil
        serverProcess?.terminate()
    }

    func applicationShouldTerminate(_ sender: NSApplication) -> NSApplication.TerminateReply {
        isTerminating = true
        pendingServerRestart?.cancel()
        pendingServerRestart = nil
        guard let process = serverProcess, process.isRunning else {
            return .terminateNow
        }

        appendServerLog("application quitting; asking daemon pid \(process.processIdentifier) to stop")
        process.terminate()
        let pid = process.processIdentifier
        let grace = terminationGrace
        DispatchQueue.global(qos: .utility).async { [weak self] in
            let deadline = Date().addingTimeInterval(grace)
            while process.isRunning && Date() < deadline {
                Thread.sleep(forTimeInterval: 0.1)
            }
            if process.isRunning {
                self?.appendServerLog(
                    "daemon pid \(pid) did not stop within \(Int(grace))s; sending SIGKILL"
                )
                kill(pid, SIGKILL)
            }
            DispatchQueue.main.async {
                sender.reply(toApplicationShouldTerminate: true)
            }
        }
        return .terminateLater
    }

    // MARK: - Server Management

    private func startOrAdoptServer() {
        guard dockState == .stopped else { return }
        checkingForServer = true
        probeServerHealth { [weak self] healthy in
            DispatchQueue.main.async {
                guard let self, !self.isTerminating else { return }
                if healthy {
                    self.dashboardAuthRequired { [weak self] required, authenticated in
                        DispatchQueue.main.async {
                            guard let self, !self.isTerminating else { return }
                            if required && !authenticated {
                                self.promptForPassphraseIfNeeded()
                            }
                            self.adoptExternalServer()
                        }
                    }
                } else {
                    self.promptForPassphraseIfNeeded()
                    self.startServer()
                }
            }
        }
    }

    private func promptForPassphraseIfNeeded() {
        guard vaultPassphrase == nil,
              FileManager.default.fileExists(atPath: vaultKeyPath) else {
            return
        }
        vaultPassphrase = promptPassphrase()
    }

    func startServer() {
        checkingForServer = false
        pendingServerRestart?.cancel()
        pendingServerRestart = nil
        stableServerReset?.cancel()
        stableServerReset = nil
        adoptedExternalServer = false
        adoptedExternalServerPID = nil
        awaitingExternalServer = false
        conflictAlertShown = false
        serverStopIntent = .none
        terminationRequestedPID = nil
        resetCPUTracking()

        let process = Process()
        process.executableURL = URL(fileURLWithPath: sageBinary)
        process.arguments = ["serve"]

        var env = ProcessInfo.processInfo.environment
        env["SAGE_NO_BROWSER"] = "1"
        // Force Quit skips the tray termination callbacks. The daemon observes
        // this parent relationship and shuts down if its launching tray exits.
        env["SAGE_PARENT_PID"] = String(ProcessInfo.processInfo.processIdentifier)
        if let passphrase = vaultPassphrase {
            env["SAGE_PASSPHRASE"] = passphrase
        }
        process.environment = env
        process.terminationHandler = { [weak self] terminated in
            DispatchQueue.main.async {
                self?.serverDidExit(terminated)
            }
        }

        if let logHandle = openAppendLogHandle() {
            process.standardOutput = logHandle
            process.standardError = logHandle
            serverLogHandle = logHandle
        }

        do {
            appendServerLog("starting daemon \(sageBinary)")
            try process.run()
            serverProcess = process
            serverStartedAt = Date()
            unhealthySince = nil
            scheduleStableServerReset(for: process)
        } catch {
            NSLog("Failed to start SAGE server: \(error)")
            appendServerLog("failed to start daemon: \(error)")
            serverProcess = nil
            serverStartedAt = nil
            scheduleServerRestart(afterFailure: true)
        }
    }

    private func serverDidExit(_ process: Process) {
        guard serverProcess === process else { return }
        let exitIntent = serverStopIntent
        serverStopIntent = .none
        let reason = process.terminationReason == .uncaughtSignal ? "signal" : "exit"
        appendServerLog(
            "daemon pid \(process.processIdentifier) ended (\(reason) \(process.terminationStatus))"
        )
        serverLogHandle?.closeFile()
        serverLogHandle = nil
        serverProcess = nil
        serverStartedAt = nil
        unhealthySince = nil
        terminationRequestedPID = nil
        resetCPUTracking()
        stableServerReset?.cancel()
        stableServerReset = nil

        guard !isTerminating else { return }
        if exitIntent == .operatorStop {
            appendServerLog("daemon stopped by operator; automatic restart is disabled")
            return
        }
        if exitIntent == .none &&
            process.terminationReason == .uncaughtSignal &&
            (process.terminationStatus == SIGTERM || process.terminationStatus == SIGINT) {
            appendServerLog(
                "daemon received an external stop signal; leaving it stopped instead of respawning"
            )
            return
        }
        if process.terminationStatus == 73 {
            appendServerLog("another SAGE daemon already owns the instance lock; checking whether it can be adopted")
            beginAdoptionPolling()
            return
        }
        scheduleServerRestart(afterFailure: exitIntent != .operatorRestart)
    }

    @objc private func startServerFromMenu() {
        guard dockState == .stopped else { return }
        consecutiveServerFailures = 0
        startOrAdoptServer()
    }

    @objc private func stopServerFromMenu(_ item: NSMenuItem) {
        guard let process = item.representedObject as? Process else { return }
        requestTermination(of: process, intent: .operatorStop, reason: "operator stop")
    }

    @objc private func restartServerFromMenu(_ item: NSMenuItem) {
        guard let process = item.representedObject as? Process else { return }
        requestTermination(of: process, intent: .operatorRestart, reason: "operator restart")
    }

    @objc private func quitDockOnly() {
        guard dockState == .external else { return }
        NSApp.terminate(nil)
    }

    @objc private func quitFromMenu() {
        NSApp.terminate(nil)
    }

    private func beginAdoptionPolling() {
        guard !awaitingExternalServer else { return }
        awaitingExternalServer = true
        pollForAdoptableServer(deadline: Date().addingTimeInterval(externalServerAdoptionGrace))
    }

    private func pollForAdoptableServer(deadline: Date) {
        guard !isTerminating else { return }
        guard Date() < deadline else {
            awaitingExternalServer = false
            appendServerLog(
                "existing SAGE daemon still owns the instance lock but did not become healthy within \(Int(externalServerAdoptionGrace))s"
            )
            recoverUnresponsiveInstanceLock(reason: "startup lock arbitration timed out")
            return
        }

        probeServerHealth { [weak self] healthy in
            DispatchQueue.main.async {
                guard let self, !self.isTerminating, self.awaitingExternalServer else { return }
                if healthy {
                    self.adoptExternalServer()
                } else {
                    DispatchQueue.main.asyncAfter(deadline: .now() + 1) { [weak self] in
                        self?.pollForAdoptableServer(deadline: deadline)
                    }
                }
            }
        }
    }

    private func adoptExternalServer() {
        checkingForServer = false
        awaitingExternalServer = false
        adoptedExternalServer = true
        adoptedExternalServerPID = nil
        serverProcess = nil
        serverStartedAt = Date()
        unhealthySince = nil
        resetCPUTracking()
        conflictAlertShown = false
        appendServerLog("adopted healthy existing SAGE daemon after startup lock arbitration")
        findInstanceLockOwner { [weak self] ownerPID in
            DispatchQueue.main.async {
                guard let self, self.adoptedExternalServer else { return }
                self.adoptedExternalServerPID = ownerPID
                if let ownerPID {
                    self.appendServerLog("adopted daemon pid \(ownerPID) for CPU and health supervision")
                } else {
                    self.appendServerLog("could not identify adopted daemon PID; health supervision remains active")
                }
            }
        }
        unlockAdoptedServerIfNeeded()
    }

    private func unlockAdoptedServerIfNeeded() {
        guard let passphrase = vaultPassphrase else { return }
        dashboardAuthRequired { [weak self] required, authenticated in
            DispatchQueue.main.async {
                guard let self, !self.isTerminating, self.adoptedExternalServer else { return }
                guard required, !authenticated else {
                    self.vaultPassphrase = nil
                    return
                }
                self.loginAdoptedServer(passphrase)
            }
        }
    }

    private func loginAdoptedServer(_ passphrase: String) {
        guard let url = URL(string: "http://127.0.0.1:8080/v1/dashboard/auth/login") else { return }
        var request = URLRequest(url: url)
        request.httpMethod = "POST"
        request.timeoutInterval = 10
        request.setValue("application/json", forHTTPHeaderField: "Content-Type")
        request.httpBody = try? JSONSerialization.data(withJSONObject: ["passphrase": passphrase])

        URLSession.shared.dataTask(with: request) { [weak self] data, response, _ in
            DispatchQueue.main.async {
                guard let self else { return }
                self.vaultPassphrase = nil
                let status = (response as? HTTPURLResponse)?.statusCode ?? 0
                let payload = data.flatMap {
                    try? JSONSerialization.jsonObject(with: $0) as? [String: Any]
                }
                let ok = (payload?["ok"] as? Bool) == true
                if (200..<300).contains(status), ok {
                    self.appendServerLog("unlocked adopted SAGE daemon with the startup passphrase")
                    return
                }
                self.appendServerLog("could not unlock adopted SAGE daemon (HTTP \(status)); open CEREBRUM to retry")
                self.showAdoptedUnlockFailureAlert()
            }
        }.resume()
    }

    private func dashboardAuthRequired(completion: @escaping (Bool, Bool) -> Void) {
        guard let url = URL(string: "http://127.0.0.1:8080/v1/dashboard/auth/check") else {
            completion(true, false)
            return
        }
        var request = URLRequest(url: url)
        request.timeoutInterval = 5
        URLSession.shared.dataTask(with: request) { data, response, _ in
            guard let http = response as? HTTPURLResponse, (200..<300).contains(http.statusCode),
                  let data,
                  let payload = try? JSONSerialization.jsonObject(with: data) as? [String: Any] else {
                completion(true, false)
                return
            }
            guard let required = payload["auth_required"] as? Bool,
                  let authenticated = payload["authenticated"] as? Bool else {
                completion(true, false)
                return
            }
            completion(required, authenticated)
        }.resume()
    }

    private func probeServerHealth(completion: @escaping (Bool) -> Void) {
        guard let url = URL(string: "http://127.0.0.1:8080/health") else {
            completion(false)
            return
        }
        var request = URLRequest(url: url)
        request.timeoutInterval = 2
        URLSession.shared.dataTask(with: request) { _, response, _ in
            completion((response as? HTTPURLResponse).map { (200..<300).contains($0.statusCode) } ?? false)
        }.resume()
    }

    private func showAdoptedUnlockFailureAlert() {
        let alert = NSAlert()
        alert.messageText = "SAGE could not unlock the existing node"
        alert.informativeText = "Open CEREBRUM and enter the vault passphrase to try again."
        alert.alertStyle = .warning
        alert.addButton(withTitle: "OK")
        alert.runModal()
    }

    private func scheduleServerRestart(afterFailure: Bool) {
        guard !isTerminating else { return }
        pendingServerRestart?.cancel()
        pendingServerRestart = nil
        if afterFailure {
            consecutiveServerFailures += 1
        }
        guard consecutiveServerFailures <= maximumAutomaticRestarts else {
            appendServerLog(
                "daemon restart budget exhausted after \(maximumAutomaticRestarts) attempts; leaving SAGE stopped"
            )
            return
        }
        let index = min(max(consecutiveServerFailures - 1, 0), restartDelays.count - 1)
        let delay = restartDelays[index]
        appendServerLog("restarting daemon in \(delay)s (attempt \(consecutiveServerFailures)/\(maximumAutomaticRestarts))")
        let work = DispatchWorkItem { [weak self] in
            guard let self, !self.isTerminating else { return }
            self.startServer()
        }
        pendingServerRestart = work
        DispatchQueue.main.asyncAfter(deadline: .now() + delay, execute: work)
    }

    private func scheduleStableServerReset(for process: Process) {
        stableServerReset?.cancel()
        let work = DispatchWorkItem { [weak self, weak process] in
            guard let self, let process, self.serverProcess === process else { return }
            self.consecutiveServerFailures = 0
            self.appendServerLog(
                "daemon remained running for \(Int(self.stableServerResetGrace))s; automatic restart budget reset"
            )
        }
        stableServerReset = work
        DispatchQueue.main.asyncAfter(deadline: .now() + stableServerResetGrace, execute: work)
    }

    private func startHealthMonitor() {
        healthTimer?.invalidate()
        let timer = Timer(timeInterval: healthCheckInterval, repeats: true) { [weak self] _ in
            self?.checkServerHealth()
        }
        RunLoop.main.add(timer, forMode: .common)
        healthTimer = timer
    }

    private func checkServerHealth() {
        guard !isTerminating,
              !healthProbeInFlight,
              adoptedExternalServer || serverProcess?.isRunning == true,
              let startedAt = serverStartedAt,
              let url = URL(string: "http://127.0.0.1:8080/health") else {
            return
        }
        let process = serverProcess
        let startupGrace = adoptedExternalServer ? 0 : serverStartupGrace
        guard Date().timeIntervalSince(startedAt) >= startupGrace else { return }

        healthProbeInFlight = true
        var request = URLRequest(url: url)
        request.timeoutInterval = 2
        URLSession.shared.dataTask(with: request) { [weak self] _, response, _ in
            DispatchQueue.main.async {
                guard let self else { return }
                self.healthProbeInFlight = false
                let localServerStillOwned = process != nil &&
                    self.serverProcess === process &&
                    process?.isRunning == true
                guard self.adoptedExternalServer || localServerStillOwned, !self.isTerminating else {
                    return
                }
                if let http = response as? HTTPURLResponse, (200..<300).contains(http.statusCode) {
                    self.unhealthySince = nil
                    return
                }

                if self.unhealthySince == nil {
                    self.unhealthySince = Date()
                    if let process {
                        self.appendServerLog("daemon pid \(process.processIdentifier) stopped answering health checks")
                    } else {
                        self.appendServerLog("adopted SAGE daemon stopped answering health checks")
                    }
                    return
                }
                if let since = self.unhealthySince,
                   Date().timeIntervalSince(since) >= self.unhealthyRestartGrace {
                    if let process, !self.adoptedExternalServer {
                        self.recoverUnresponsiveServer(process)
                    } else {
                        self.reportUnresponsiveAdoptedServer()
                    }
                }
            }
        }.resume()
    }

    private func startCPUMonitor() {
        cpuTimer?.invalidate()
        let timer = Timer(timeInterval: cpuCheckInterval, repeats: true) { [weak self] _ in
            self?.sampleServerCPU()
        }
        RunLoop.main.add(timer, forMode: .common)
        cpuTimer = timer
        appendServerLog(
            "CPU watchdog armed: sample=\(Int(cpuCheckInterval))s spike=\(Int(cpuSpikePercent))% sustained=\(Int(cpuSustainedPercent))% for \(Int(cpuSustainedGrace))s"
        )
    }

    private func sampleServerCPU() {
        guard !isTerminating,
              !cpuProbeInFlight else {
            return
        }
        let process = serverProcess
        let adopted = adoptedExternalServer
        let pid: Int32
        if adopted {
            guard let adoptedPID = adoptedExternalServerPID else { return }
            pid = adoptedPID
        } else {
            guard let process, process.isRunning else { return }
            pid = process.processIdentifier
        }
        cpuProbeInFlight = true

        let probe = Process()
        probe.executableURL = URL(fileURLWithPath: "/bin/ps")
        probe.arguments = ["-o", "time=,rss=", "-p", "\(pid)"]
        let output = Pipe()
        probe.standardOutput = output
        probe.standardError = FileHandle.nullDevice
        probe.terminationHandler = { [weak self, weak process] probe in
            let data = output.fileHandleForReading.readDataToEndOfFile()
            let fields = String(data: data, encoding: .utf8)?
                .split(whereSeparator: { $0.isWhitespace }) ?? []
            DispatchQueue.main.async {
                guard let self else { return }
                self.cpuProbeInFlight = false
                guard probe.terminationStatus == 0,
                      fields.count >= 2,
                      let cpuTimeSeconds = self.parseCPUTime(fields[0]),
                      let rssKB = Int(fields[1]),
                      (adopted
                        ? self.adoptedExternalServer && self.adoptedExternalServerPID == pid
                        : process != nil && self.serverProcess === process && process?.isRunning == true),
                      !self.isTerminating else {
                    return
                }
                self.recordCPUSample(
                    cpuTimeSeconds: cpuTimeSeconds,
                    rssKB: rssKB,
                    pid: pid,
                    process: process,
                    sampledAt: Date()
                )
            }
        }
        do {
            try probe.run()
        } catch {
            cpuProbeInFlight = false
        }
    }

    private func recordCPUSample(
        cpuTimeSeconds: Double,
        rssKB: Int,
        pid: Int32,
        process: Process?,
        sampledAt: Date
    ) {
        defer {
            lastCPUTimeSeconds = cpuTimeSeconds
            lastCPUWallSample = sampledAt
        }
        guard let previousCPU = lastCPUTimeSeconds,
              let previousWall = lastCPUWallSample else {
            return
        }
        let wallSeconds = sampledAt.timeIntervalSince(previousWall)
        guard wallSeconds > 0, cpuTimeSeconds >= previousCPU else {
            return
        }
        let cpuPercent = (cpuTimeSeconds - previousCPU) / wallSeconds * 100
        let rssMiB = Double(rssKB) / 1024
        if cpuPercent >= cpuSustainedPercent {
            if cpuHighSince == nil {
                cpuHighSince = sampledAt
                cpuPeakPercent = cpuPercent
            } else {
                cpuPeakPercent = max(cpuPeakPercent, cpuPercent)
            }

            if cpuPercent >= cpuSpikePercent {
                let now = sampledAt
                if cpuLastSpikeLogAt == nil ||
                    now.timeIntervalSince(cpuLastSpikeLogAt!) >= cpuSpikeLogCooldown {
                    cpuLastSpikeLogAt = now
                    cpuIncidentLogged = true
                    appendServerLog(
                        String(
                            format: "daemon pid %d CPU spike %.1f%% (rss %.0f MiB); monitoring for sustained load",
                            pid, cpuPercent, rssMiB
                        )
                    )
                }
            }

            guard let highSince = cpuHighSince else { return }
            let duration = sampledAt.timeIntervalSince(highSince)
            if duration >= cpuSustainedGrace {
                appendServerLog(
                    String(
                        format: "daemon pid %d stayed above %.0f%% CPU for %.0fs (peak %.1f%%, rss %.0f MiB); restarting",
                        pid,
                        cpuSustainedPercent,
                        duration,
                        cpuPeakPercent,
                        rssMiB
                    )
                )
                cpuHighSince = nil
                cpuPeakPercent = 0
                if adoptedExternalServer {
                    recoverUnresponsiveInstanceLock(reason: "sustained CPU on adopted daemon")
                } else if let process, serverProcess === process, process.isRunning {
                    requestTermination(of: process, intent: .supervisedRestart, reason: "sustained CPU")
                }
            }
            return
        }

        if let highSince = cpuHighSince, cpuIncidentLogged {
            let duration = sampledAt.timeIntervalSince(highSince)
            appendServerLog(
                String(
                    format: "daemon pid %d CPU recovered below %.0f%% after %.0fs (peak %.1f%%); no restart",
                    pid,
                    cpuSustainedPercent,
                    duration,
                    cpuPeakPercent
                )
            )
        }
        cpuHighSince = nil
        cpuPeakPercent = 0
        cpuIncidentLogged = false
    }

    private func parseCPUTime<S: StringProtocol>(_ value: S) -> Double? {
        var text = String(value)
        var days = 0.0
        if let separator = text.firstIndex(of: "-") {
            guard let parsedDays = Double(text[..<separator]) else { return nil }
            days = parsedDays
            text = String(text[text.index(after: separator)...])
        }
        let parts = text.split(separator: ":")
        guard let seconds = parts.last.flatMap({ Double($0) }) else { return nil }
        switch parts.count {
        case 2:
            guard let minutes = Double(parts[0]) else { return nil }
            return days * 86_400 + minutes * 60 + seconds
        case 3:
            guard let hours = Double(parts[0]),
                  let minutes = Double(parts[1]) else { return nil }
            return days * 86_400 + hours * 3_600 + minutes * 60 + seconds
        default:
            return nil
        }
    }

    private func resetCPUTracking() {
        cpuHighSince = nil
        cpuPeakPercent = 0
        cpuIncidentLogged = false
        lastCPUTimeSeconds = nil
        lastCPUWallSample = nil
    }

    private func requestTermination(of process: Process, intent: ServerStopIntent, reason: String) {
        guard serverProcess === process, dockState == .running else { return }
        let pid = process.processIdentifier
        guard terminationRequestedPID != pid else { return }
        serverStopIntent = intent
        terminationRequestedPID = pid
        unhealthySince = nil
        appendServerLog("asking daemon pid \(pid) to stop (\(reason))")
        process.terminate()
        DispatchQueue.global(qos: .utility).asyncAfter(deadline: .now() + forcedTerminationGrace) {
            [weak self, weak process] in
            guard let process, process.isRunning else { return }
            self?.appendServerLog("daemon pid \(pid) ignored SIGTERM for \(Int(self?.forcedTerminationGrace ?? 0))s; sending SIGKILL")
            kill(pid, SIGKILL)
        }
    }

    private func reportUnresponsiveAdoptedServer() {
        appendServerLog("adopted SAGE daemon did not recover; attempting automatic lock-owner recovery")
        adoptedExternalServer = false
        unhealthySince = nil
        recoverUnresponsiveInstanceLock(reason: "adopted daemon health timeout")
    }

    private func recoverUnresponsiveInstanceLock(reason: String) {
        guard !isTerminating, !recoveringInstanceLock else { return }
        recoveringInstanceLock = true
        awaitingExternalServer = false
        appendServerLog("looking up the SAGE daemon that owns \(sageHome)/sage.instance.lock")

        findInstanceLockOwner { [weak self] ownerPID in
            DispatchQueue.main.async {
                guard let self, !self.isTerminating else { return }
                guard let ownerPID else {
                    self.recoveringInstanceLock = false
                    self.showLockRecoveryFailureAlert()
                    return
                }

                self.appendServerLog(
                    "daemon pid \(ownerPID) owns the instance lock; stopping it for \(reason)"
                )
                self.adoptedExternalServer = false
                self.adoptedExternalServerPID = nil
                self.serverStartedAt = nil
                self.unhealthySince = nil
                self.resetCPUTracking()
                self.requestTermination(
                    ofPID: ownerPID,
                    reason: reason
                ) { [weak self] stopped in
                    DispatchQueue.main.async {
                        guard let self else { return }
                        guard stopped else {
                            self.recoveringInstanceLock = false
                            self.showLockRecoveryFailureAlert()
                            return
                        }
                        self.consecutiveServerFailures = 0
                        self.appendServerLog("instance lock released; starting a fresh SAGE daemon")
                        DispatchQueue.main.asyncAfter(deadline: .now() + 1) { [weak self] in
                            guard let self, !self.isTerminating else { return }
                            self.recoveringInstanceLock = false
                            self.startServer()
                        }
                    }
                }
            }
        }
    }

    private func findInstanceLockOwner(completion: @escaping (Int32?) -> Void) {
        let probe = Process()
        probe.executableURL = URL(fileURLWithPath: "/usr/sbin/lsof")
        probe.arguments = ["-t", "--", sageHome + "/sage.instance.lock"]
        let output = Pipe()
        probe.standardOutput = output
        probe.standardError = FileHandle.nullDevice
        probe.terminationHandler = { [weak self] probe in
            let data = output.fileHandleForReading.readDataToEndOfFile()
            guard probe.terminationStatus == 0,
                  let text = String(data: data, encoding: .utf8) else {
                completion(nil)
                return
            }
            let pids = Set(
                text.split(whereSeparator: { $0.isWhitespace })
                    .compactMap { Int32($0) }
            )
            guard pids.count == 1, let pid = pids.first else {
                completion(nil)
                return
            }
            self?.validateInstanceLockOwner(pid: pid, completion: completion) ?? completion(nil)
        }
        do {
            try probe.run()
        } catch {
            completion(nil)
        }
    }

    private func validateInstanceLockOwner(
        pid: Int32,
        completion: @escaping (Int32?) -> Void
    ) {
        let probe = Process()
        probe.executableURL = URL(fileURLWithPath: "/bin/ps")
        probe.arguments = ["-p", "\(pid)", "-o", "command="]
        let output = Pipe()
        probe.standardOutput = output
        probe.standardError = FileHandle.nullDevice
        probe.terminationHandler = { [weak self] probe in
            let data = output.fileHandleForReading.readDataToEndOfFile()
            guard probe.terminationStatus == 0,
                  let command = String(data: data, encoding: .utf8)?
                    .trimmingCharacters(in: .whitespacesAndNewlines),
                  let self,
                  command == self.sageBinary || command.hasPrefix(self.sageBinary + " ") else {
                completion(nil)
                return
            }
            let arguments = command.dropFirst(self.sageBinary.count)
                .split(whereSeparator: { $0.isWhitespace })
            guard arguments.first == "serve" else {
                completion(nil)
                return
            }
            completion(pid)
        }
        do {
            try probe.run()
        } catch {
            completion(nil)
        }
    }

    private func requestTermination(
        ofPID pid: Int32,
        reason: String,
        completion: @escaping (Bool) -> Void
    ) {
        guard pid > 0, pid != getpid(), terminationRequestedPID != pid else {
            completion(false)
            return
        }
        terminationRequestedPID = pid
        appendServerLog("asking daemon pid \(pid) to stop (\(reason))")
        if kill(pid, SIGTERM) != 0 && errno == ESRCH {
            terminationRequestedPID = nil
            completion(true)
            return
        }

        DispatchQueue.global(qos: .utility).async { [weak self] in
            let gracefulDeadline = Date().addingTimeInterval(self?.forcedTerminationGrace ?? 15)
            while self?.processExists(pid: pid) == true && Date() < gracefulDeadline {
                Thread.sleep(forTimeInterval: 0.2)
            }
            if self?.processExists(pid: pid) == true {
                self?.appendServerLog(
                    "daemon pid \(pid) ignored SIGTERM for \(Int(self?.forcedTerminationGrace ?? 0))s; sending SIGKILL"
                )
                kill(pid, SIGKILL)
                let forcedDeadline = Date().addingTimeInterval(5)
                while self?.processExists(pid: pid) == true && Date() < forcedDeadline {
                    Thread.sleep(forTimeInterval: 0.2)
                }
            }
            DispatchQueue.main.async {
                self?.terminationRequestedPID = nil
                completion(self?.processExists(pid: pid) != true)
            }
        }
    }

    private func processExists(pid: Int32) -> Bool {
        if kill(pid, 0) == 0 {
            return true
        }
        return errno == EPERM
    }

    private func showLockRecoveryFailureAlert() {
        guard !conflictAlertShown else { return }
        conflictAlertShown = true
        let alert = NSAlert()
        alert.messageText = "SAGE could not recover the local data lock"
        alert.informativeText = """
        The lock owner is not the installed SAGE daemon or could not be stopped safely.
        Open the log for details, then quit that process and reopen SAGE.
        """
        alert.alertStyle = .warning
        alert.addButton(withTitle: "OK")
        alert.runModal()
    }

    private func recoverUnresponsiveServer(_ process: Process) {
        guard serverProcess === process, process.isRunning, !isTerminating else { return }
        unhealthySince = nil
        appendServerLog(
            "daemon pid \(process.processIdentifier) did not recover after \(Int(unhealthyRestartGrace))s; terminating it so the supervisor can restart"
        )
        requestTermination(of: process, intent: .supervisedRestart, reason: "unresponsive health probe")
    }

    private func appendServerLog(_ message: String) {
        let line = "[\(ISO8601DateFormatter().string(from: Date()))] [sage-tray] \(message)\n"
        serverLogQueue.async { [weak self] in
            guard let self, let handle = self.openAppendLogHandle() else { return }
            defer { try? handle.close() }
            if let data = line.data(using: .utf8) {
                try? handle.write(contentsOf: data)
            }
        }
    }

    private func openAppendLogHandle() -> FileHandle? {
        let descriptor = open(logPath, O_WRONLY | O_CREAT | O_APPEND, S_IRUSR | S_IWUSR)
        guard descriptor >= 0 else { return nil }
        return FileHandle(fileDescriptor: descriptor, closeOnDealloc: true)
    }

    /// Show a native macOS dialog to collect the vault passphrase.
    /// Returns the passphrase string, or nil if the user cancels.
    func promptPassphrase() -> String? {
        let alert = NSAlert()
        alert.messageText = "SAGE — Unlock Encrypted Memory"
        alert.informativeText = "Your memory vault is encrypted. Enter your passphrase to unlock."
        alert.alertStyle = .informational
        alert.addButton(withTitle: "Unlock")
        alert.addButton(withTitle: "Skip")

        let input = NSSecureTextField(frame: NSRect(x: 0, y: 0, width: 300, height: 24))
        input.placeholderString = "Vault passphrase"
        alert.accessoryView = input
        alert.window.initialFirstResponder = input

        let response = alert.runModal()
        if response == .alertFirstButtonReturn {
            let value = input.stringValue
            if !value.isEmpty { return value }
        }
        return nil
    }

    @objc func openDashboard() {
        guard dockState != .stopped && dockState != .stopping else { return }
        dashboardOpenQueue.async { [weak self] in
            self?.openDashboardOnce()
        }
    }

    private func openDashboardOnce() {
        // NSWorkspace.open always asks the browser to open a URL, which creates a
        // fresh tab on every dock-icon click. Focus a matching tab first; only
        // open /ui/launch when no supported running browser already has CEREBRUM.
        if focusExistingDashboardTab() { return }

        // Firefox does not expose tab URLs through AppleScript. CEREBRUM keeps
        // an SSE stream alive for the lifetime of an unlocked dashboard tab, so
        // use that browser-independent signal and activate the default browser
        // instead of blindly creating a duplicate tab. If the user closed every
        // dashboard tab, the count falls to zero and the normal open path runs.
        if hasActiveDashboard(), activateDefaultBrowser() { return }

        _ = DispatchQueue.main.sync {
            NSWorkspace.shared.open(URL(string: "http://localhost:8080/ui/launch")!)
        }
    }

    private func hasActiveDashboard() -> Bool {
        guard let url = URL(string: "http://localhost:8080/ui/presence") else { return false }
        var request = URLRequest(url: url)
        request.timeoutInterval = 2

        let finished = DispatchSemaphore(value: 0)
        var active = false
        let task = URLSession.shared.dataTask(with: request) { data, _, _ in
            defer { finished.signal() }
            guard let data,
                  let payload = try? JSONSerialization.jsonObject(with: data) as? [String: Any],
                  let value = payload["active"] as? Bool else { return }
            active = value
        }
        task.resume()
        if finished.wait(timeout: .now() + 2.5) == .timedOut {
            task.cancel()
            return false
        }
        return active
    }

    private func activateDefaultBrowser() -> Bool {
        guard let dashboardURL = URL(string: "http://localhost:8080/ui/"),
              let appURL = NSWorkspace.shared.urlForApplication(toOpen: dashboardURL),
              let bundleID = Bundle(url: appURL)?.bundleIdentifier,
              let browser = NSRunningApplication.runningApplications(withBundleIdentifier: bundleID).first
        else { return false }
        return browser.activate(options: [.activateAllWindows, .activateIgnoringOtherApps])
    }

    /// Focus an existing CEREBRUM tab without launching a browser that is not
    /// already running. The browser list is keyed by bundle id so localized app
    /// names do not break detection. AppleScript failures (unsupported browser,
    /// denied Automation permission, browser update) safely fall back to opening
    /// the dashboard normally.
    func focusExistingDashboardTab() -> Bool {
        let runningIDs = Set(NSWorkspace.shared.runningApplications.compactMap { $0.bundleIdentifier })
        let chromiumIDs = [
            "com.google.Chrome",
            "com.google.Chrome.canary",
            "com.brave.Browser",
            "com.microsoft.edgemac",
            "company.thebrowser.Browser",
            "com.vivaldi.Vivaldi",
            "org.chromium.Chromium",
        ]

        for bundleID in chromiumIDs where runningIDs.contains(bundleID) {
            let script = """
            tell application id "\(bundleID)"
                repeat with w in windows
                    set tabIndex to 0
                    repeat with t in tabs of w
                        set tabIndex to tabIndex + 1
                        if (URL of t) contains "localhost:8080" or (URL of t) contains "127.0.0.1:8080" then
                            set active tab index of w to tabIndex
                            set index of w to 1
                            activate
                            return "focused"
                        end if
                    end repeat
                end repeat
            end tell
            return "none"
            """
            if runAppleScript(script) == "focused" { return true }
        }

        if runningIDs.contains("com.apple.Safari") {
            let script = """
            tell application id "com.apple.Safari"
                repeat with w in windows
                    repeat with t in tabs of w
                        if (URL of t) contains "localhost:8080" or (URL of t) contains "127.0.0.1:8080" then
                            set current tab of w to t
                            set index of w to 1
                            activate
                            return "focused"
                        end if
                    end repeat
                end repeat
            end tell
            return "none"
            """
            if runAppleScript(script) == "focused" { return true }
        }
        return false
    }

    private func runAppleScript(_ source: String) -> String? {
        let process = Process()
        let output = Pipe()
        process.executableURL = URL(fileURLWithPath: "/usr/bin/osascript")
        process.arguments = ["-e", source]
        process.standardOutput = output
        process.standardError = FileHandle.nullDevice
        let finished = DispatchSemaphore(value: 0)
        process.terminationHandler = { _ in finished.signal() }
        do {
            try process.run()
        } catch {
            return nil
        }
        if finished.wait(timeout: .now() + 5) == .timedOut {
            process.terminate()
            return nil
        }
        guard process.terminationStatus == 0 else { return nil }
        let data = output.fileHandleForReading.readDataToEndOfFile()
        return String(data: data, encoding: .utf8)?.trimmingCharacters(in: .whitespacesAndNewlines)
    }

    @objc func showLog() {
        let script = """
            tell application "Terminal"
                activate
                do script "tail -f '\(logPath)'"
            end tell
        """
        if let appleScript = NSAppleScript(source: script) {
            appleScript.executeAndReturnError(nil)
        }
    }
}

let app = NSApplication.shared
let delegate = SAGEApp()
app.delegate = delegate
app.run()
