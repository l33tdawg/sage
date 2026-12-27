// Only run against the instrumented, disposable macOS build.
import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import {
  chmod,
  mkdir,
  mkdtemp,
  open,
  readFile,
  rm,
  stat,
  writeFile,
} from "node:fs/promises";
import { createServer as createHttpServer } from "node:http";
import { createServer as createNetServer } from "node:net";
import { resolve } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as delay } from "node:timers/promises";
import { stopRecoveryGroups, verifyDockShutdown } from "./recovery-cleanup.mjs";
import { controlStatus, observeReady } from "./atlas-startup.mjs";

// Disposable-build diagnostics only. mainUs is relative to Rust main,
// runnerUs to the existing pre-spawn clock. Neither measures presentation.
function startupTrace() {
  const missing = new Set([
    "main", "context", "menu", "supervisorReady", "configuration",
    "compile", "compiled", "confined", "windowBuild", "windowBuilt",
    "documentStarted", "documentFinished", "focusedHelp",
  ]);
  const milestones = [];
  let invalid = false;
  return {
    record(line, runnerUs) {
      const match = /^QA_STAGE:([a-zA-Z]{1,20}):([0-9]{1,8})$/.exec(line);
      const phase = match?.[1];
      const mainUs = Number(match?.[2]);
      const last = milestones.at(-1);
      // The first load can overlap window creation. Require monotonic clocks,
      // not a fixed order between the two independent callbacks.
      if (
        !missing.has(phase) ||
        !Number.isSafeInteger(runnerUs) ||
        runnerUs < 0 || runnerUs > 50_000_000 ||
        mainUs > runnerUs ||
        (last && (mainUs < last.mainUs || runnerUs < last.runnerUs))
      ) {
        invalid = true;
        return;
      }
      missing.delete(phase);
      milestones.push({ phase, mainUs, runnerUs });
    },
    snapshot() {
      return { milestones, missing: [...missing], incomplete: invalid || missing.size > 0 };
    },
  };
}

const scenario = process.argv[3] || "automatic";
const dockFirst = scenario === "dock-first";
const shellFirst = scenario === "shell-first";
const staleControl = scenario === "stale-control";
const interruptedStartup = scenario === "interrupted-startup";
const versionSkew = scenario === "version-skew";
const incompatible = scenario === "incompatible";
const locked = scenario === "locked";
const draining = scenario === "draining";
const dashboardDelayed = scenario === "dashboard-delayed";
const realLocked = scenario === "real-locked";
const diskFull = scenario === "disk-full";
if (
  !dockFirst &&
  !shellFirst &&
  !staleControl &&
  !interruptedStartup &&
  !versionSkew &&
  !incompatible &&
  !locked &&
  !draining &&
  !dashboardDelayed &&
  !realLocked &&
  !diskFull &&
  !["automatic", "stop", "exhaust", "handoff", "coordinated"].includes(
    scenario,
  )
)
  throw Error("Unknown recovery scenario");
const contents = resolve(process.argv[2] || "", "Contents");
const daemon = contents + "/Resources/binaries/sage-gui";
if (
  process.platform !== "darwin" ||
  execFileSync(
    "plutil",
    ["-extract", "CFBundleIdentifier", "raw", contents + "/Info.plist"],
    { encoding: "utf8" },
  ).trim() !== "com.sage.recovery.profile"
)
  throw Error("Expected the dedicated recovery profile build");
const bundleVersion = execFileSync(
  "plutil",
  ["-extract", "CFBundleShortVersionString", "raw", contents + "/Info.plist"],
  { encoding: "utf8" },
).trim();
const fakeView = versionSkew
  ? "version-mismatch"
  : incompatible
    ? "incompatible"
    : locked
      ? "locked"
      : draining
        ? "draining"
        : dashboardDelayed
          ? "dashboard-delayed"
          : null;
let home, diskWork, diskMount;
const sockets = [],
  groups = [];
let fakeControl;
let fakeControlRequests = 0;
let blackHole;
let setupDaemon, dock;
const controller = new AbortController();
const stopped = Promise.withResolvers();
stopped.promise.catch(() => {});
const cancel = () => stopped.reject(Error("Interrupted"));
let last = "launch",
  timer;
const runStarted = performance.now();
let lastProfileAt = runStarted,
  phase = "setup",
  dockMenuState = "",
  heartbeat = null,
  heartbeatAt = null,
  initialService = null,
  restartedService = null,
  diagnosticSnapshot;
const profileStates = [];
const quitting = new Set();
const stderrTails = new WeakMap();
function launch(path, args, env, stdin = "ignore") {
  const child = spawn(path, args, {
    env,
    detached: true,
    stdio: [stdin, "pipe", "pipe"],
  });
  groups.push(child);
  let stderrTail = "";
  child.stderr.on("data", (chunk) => {
    stderrTail = (stderrTail + chunk).slice(-2000);
  });
  child.stderr.on("error", () => {});
  stderrTails.set(child, () => stderrTail.trim());
  child.once("error", stopped.reject);
  child.once("exit", (code, signal) => {
    if (!quitting.has(child) || code !== 0) {
      const stderr = stderrTails.get(child)?.();
      stopped.reject(
        Error(
          `Unexpected exit after ${last} (code ${code ?? signal})` +
            (stderr ? ": " + stderr : ""),
        ),
      );
    }
  });
  return child;
}
const ownUID = typeof process.getuid === "function" ? process.getuid() : null;
function processGroupMembers(pgid) {
  try {
    return execFileSync("ps", ["-axo", "pid=,pgid=,uid=,stat="], {
      encoding: "utf8",
    })
      .split("\n")
      .map((line) => line.trim().split(/\s+/))
      .filter(
        (columns) =>
          columns.length === 4 &&
          Number(columns[1]) === pgid &&
          !columns[3].startsWith("Z"),
      )
      .map(([pid, _, uid, stat]) => ({
        pid: Number(pid),
        uid: Number(uid),
        stat,
      }));
  } catch {
    return null;
  }
}
async function stop(child) {
  for (const signal of ["SIGTERM", "SIGKILL"]) {
    try {
      process.kill(-child.pid, signal);
    } catch (error) {
      if (error.code === "ESRCH") return;
      if (error.code !== "EPERM" || ownUID === null) throw error;
      const members = processGroupMembers(child.pid);
      if (!members) throw error;
      if (!members.length) return;
      if (members.some((member) => member.uid !== ownUID))
        throw Error(
          "Refusing to signal a process group with another user's process: " +
            JSON.stringify(members),
        );
      for (const member of members) {
        try {
          process.kill(member.pid, signal);
        } catch (memberError) {
          if (memberError.code !== "ESRCH") throw memberError;
        }
      }
    }
    for (let i = 0; i < 50; i++) {
      await delay(100);
      try {
        process.kill(-child.pid, 0);
      } catch (error) {
        if (error.code === "ESRCH") return;
        if (error.code !== "EPERM" || ownUID === null) throw error;
        const members = processGroupMembers(child.pid);
        if (!members) throw error;
        if (!members.length) return;
        if (members.some((member) => member.uid !== ownUID))
          throw Error(
            "Cannot verify a process group with another user's process: " +
              JSON.stringify(members),
          );
      }
    }
  }
  throw Error("Profiling process group still running");
}
let scenarioFailure;
try {
  if (diskFull) {
    diskWork = await mkdtemp("/private/tmp/sage-diskfull-");
    const image = diskWork + "/disk.dmg";
    try {
      execFileSync("diskutil", [
        "image",
        "create",
        "blank",
        "--format",
        "RAW",
        "--fs",
        "ExFAT",
        "--size",
        "64M",
        "--volumeName",
        "SAGEDF",
        image,
      ]);
    } catch {
      execFileSync("hdiutil", [
        "create",
        "-size",
        "64m",
        "-fs",
        "ExFAT",
        "-volname",
        "SAGEDF",
        "-type",
        "UDIF",
        "-ov",
        image,
      ]);
    }
    diskMount = diskWork + "/mnt";
    await mkdir(diskMount, { recursive: true });
    try {
      execFileSync("diskutil", [
        "image",
        "attach",
        "--nobrowse",
        "--mountPoint",
        diskMount,
        image,
      ]);
    } catch {
      execFileSync("hdiutil", [
        "attach",
        image,
        "-nobrowse",
        "-mountpoint",
        diskMount,
      ]);
    }
    home = diskMount + "/home";
    await mkdir(home, { mode: 0o700 });
    await writeFile(home + "/preserve.sentinel", "disk-full-preservation\n");
    const filler = await open(home + "/fill.bin", "w");
    const chunk = Buffer.alloc(1024 * 1024);
    let filled = 0;
    try {
      for (;;) {
        try {
          const { bytesWritten } = await filler.write(chunk);
          filled += bytesWritten;
        } catch (error) {
          if (error.code === "ENOSPC") break;
          throw error;
        }
      }
    } finally {
      await filler.close();
    }
    if (filled < 16 * 1024 * 1024)
      throw Error("Disk-full fixture filled fewer than 16 MiB");
  } else {
    home = await mkdtemp("/private/tmp/sage-loss-");
  }
  for (let i = 0; i < 4; i++) {
    const socket = createNetServer();
    sockets.push(socket);
    socket.listen(0, "127.0.0.1");
    await once(socket, "listening");
  }
  const [rest, rpc, p2p, tls] = sockets.map(
    (s) => "127.0.0.1:" + s.address().port,
  );
  const env = {
    SAGE_HOME: home,
    SAGE_RECOVERY_TEST: scenario,
    SAGE_NO_BROWSER: "1",
    REST_ADDR: rest,
    SAGE_TLS_ADDR: tls,
    SAGE_CMT_RPC_ADDR: "tcp://" + rpc,
    SAGE_CMT_P2P_ADDR: "tcp://" + p2p,
  };
  sockets.forEach((s) => s.close());
  if (staleControl) {
    // Python leaves the bound path behind after close, unlike a normal Unix
    // listener. This is the exact stale-endpoint shape the shell must recover.
    execFileSync("python3", [
      "-c",
      `import os, socket, sys
run = os.path.join(sys.argv[1], "run")
os.makedirs(run, mode=0o700, exist_ok=True)
os.chmod(run, 0o700)
endpoint = os.path.join(run, "shell-control.sock")
sock = socket.socket(socket.AF_UNIX)
sock.bind(endpoint)
os.chmod(endpoint, 0o600)
sock.close()`,
      home,
    ]);
    if (!(await stat(home + "/run/shell-control.sock")).isSocket())
      throw Error("Expected a stale control socket fixture");
  }
  if (fakeView) {
    await mkdir(home + "/run", { recursive: true, mode: 0o700 });
    await chmod(home + "/run", 0o700);
    const status = {
      control_protocol: incompatible ? 2 : 1,
      daemon_version: versionSkew ? "99.0.0" : bundleVersion,
      api_schema: incompatible ? 2 : 1,
      min_shell_protocol: 1,
      max_shell_protocol: 1,
      instance_generation: "A".repeat(43),
      state: locked
        ? "locked"
        : draining
          ? "draining"
          : "ready",
      ...(locked || draining ? {} : { ui_origin: "http://" + rest }),
    };
    const response = Buffer.from(
      JSON.stringify(status),
    );
    fakeControl = createNetServer((socket) => {
      let request = Buffer.alloc(0);
      let replied = false;
      socket.on("error", () => {});
      socket.on("data", (chunk) => {
        if (replied) return;
        request = Buffer.concat([request, chunk]);
        if (request.length < 4) return;
        const size = request.readUInt32BE(0);
        if (!size || size > 16384 || request.length < size + 4) return;
        let payload;
        try {
          payload = JSON.parse(
            request.subarray(4, size + 4).toString("utf8"),
          );
        } catch {
          socket.destroy();
          return;
        }
        if (
          payload.control_protocol !== 1 ||
          payload.shell_protocol !== 1 ||
          payload.operation !== "status"
        ) {
          socket.destroy();
          return;
        }
        replied = true;
        fakeControlRequests += 1;
        const header = Buffer.alloc(4);
        header.writeUInt32BE(response.length);
        socket.end(Buffer.concat([header, response]));
      });
    });
    await new Promise((resolve, reject) => {
      fakeControl.once("error", reject);
      fakeControl.listen(home + "/run/shell-control.sock", resolve);
    });
    await chmod(home + "/run/shell-control.sock", 0o600);
    if (dashboardDelayed) {
      const port = Number(new URL("http://" + rest).port);
      blackHole = createHttpServer(() => {});
      await new Promise((resolve, reject) => {
        blackHole.once("error", reject);
        blackHole.listen(port, "127.0.0.1", resolve);
      });
    }
  }
  if (realLocked) {
    const setupStart = performance.now();
    setupDaemon = spawn(daemon, ["serve"], {
      env,
      detached: true,
      stdio: ["ignore", "ignore", "pipe"],
    });
    setupDaemon.stderr.on("data", () => {});
    setupDaemon.once("error", stopped.reject);
    await Promise.race([
      observeReady(home, "http://" + rest, setupStart, controller.signal),
      stopped.promise,
    ]);
    const passphrase = randomBytes(24).toString("hex");
    const origin = "http://" + rest;
    const enabled = await fetch(
      origin + "/v1/dashboard/settings/ledger/enable",
      {
        method: "POST",
        headers: {
          "content-type": "application/json",
          origin,
          "sec-fetch-site": "same-origin",
        },
        body: JSON.stringify({ passphrase }),
        signal: controller.signal,
      },
    );
    if (!enabled.ok)
      throw Error(
        `Enable isolated vault failed (${enabled.status}): ${await enabled.text()}`,
      );
    const result = await enabled.json();
    if (!result.ok || !result.recovery_key)
      throw Error("Isolated vault enablement did not return a recovery key");
    const auth = await fetch(origin + "/v1/dashboard/auth/check", {
      signal: controller.signal,
    });
    const state = await auth.json();
    if (!state.auth_required || state.authenticated)
      throw Error("Enabled vault did not require a fresh session");
    await stop(setupDaemon);
    setupDaemon = null;
  }
  if (interruptedStartup) {
    await writeFile(home + "/preserve.sentinel", "interrupted-startup\n");
  }
  const ready = (since) =>
    observeReady(home, "http://" + rest, since, controller.signal);
  const dockPath = home + "/profile-dock";
  if (dockFirst || shellFirst) {
    const [tray, driver] = await Promise.all([
      readFile(new URL("../../cmd/sage-tray/main.swift", import.meta.url), "utf8"),
      readFile(new URL("./recovery-dock.swift", import.meta.url), "utf8"),
    ]);
    const parts = tray.split("let app = NSApplication.shared");
    if (parts.length !== 2 || !parts[0].includes("127.0.0.1:8080/health"))
      throw Error("Unexpected Dock entry point");
    await writeFile(
      home + "/main.swift",
      parts[0].replaceAll("127.0.0.1:8080", rest) + driver,
    );
    execFileSync("swiftc", [
      "-framework", "Cocoa", home + "/main.swift", "-o", dockPath,
    ]);
  }
  let menuLines;
  const select = async (action, expected) => {
    const result = once(menuLines, "line");
    phase = "dock:" + action;
    dock.stdin.write(action + "\n");
    const [line] = await Promise.race([result, stopped.promise]);
    dockMenuState = line;
    if (line !== "MENU:" + expected) throw Error("Unexpected Dock response");
  };
  const openDock = async () => {
    phase = "dock-launch";
    dock = launch(dockPath, [daemon, scenario], env, "pipe");
    dock.stdin.on("error", stopped.reject);
    menuLines = createInterface({ input: dock.stdout });
    await select("Start SAGE", dockFirst ? "Stop SAGE" : "Quit Dock App Only");
  };
  const measurements = {};
  const startup = startupTrace();
  const signals = new Map(
    [
      "starting",
      "explorer",
      "unavailable",
      "restored",
      "retrying",
      "exhausted",
      "settings",
      "failed",
      "version-mismatch",
      "incompatible",
      "locked",
      "slow-start",
      "draining",
      "dashboard-delayed",
      "locked-vault",
    ].map((name) => [name, Promise.withResolvers()]),
  );
  process.once("SIGINT", cancel);
  process.once("SIGTERM", cancel);
  const timeout = async () => {
    let snapshot = { scenario, phase, lastProfile: last };
    try {
      if (diagnosticSnapshot) snapshot = await diagnosticSnapshot();
    } catch (error) {
      snapshot.diagnosticError = String(
        error?.code || error?.message || error,
      ).slice(0, 160);
    }
    stopped.reject(
      Error("Timed out after " + last + ": " + JSON.stringify(snapshot)),
    );
  };
  const armTimer = (ms) => {
    clearTimeout(timer);
    timer = setTimeout(() => void timeout(), ms);
  };
  armTimer(50000);
  if (dockFirst) {
    phase = "dock-start";
    await openDock();
    phase = "awaiting-dock-service";
    const dockService = await Promise.race([
      ready(performance.now()),
      stopped.promise,
    ]);
    initialService = {
      observedMs: Math.ceil(dockService.observed - runStarted),
      generation: dockService.generation,
    };
  }
  const start = performance.now();
  phase = "launch-shell";
  const shell = launch(contents + "/MacOS/sage-shell", [], env);
  createInterface({ input: shell.stdout }).on("line", (line) => {
    if (line.startsWith("QA_STAGE:")) {
      // A later daemon interruption can load Starting for the first time.
      // Once another view has reported, it cannot supply a cold-start sample.
      if (profileStates.length && line.startsWith("QA_STAGE:focusedHelp:")) return;
      startup.record(line, Math.round((performance.now() - start) * 1000));
      return;
    }
    if (line.startsWith("PROFILE:heartbeat ")) {
      heartbeatAt = performance.now();
      try {
        const beat = JSON.parse(line.slice("PROFILE:heartbeat ".length));
        if (
          beat &&
          typeof beat === "object" &&
          (beat.state === "unreported" || signals.has(beat.state)) &&
          typeof beat.hidden === "boolean" &&
          ["visible", "hidden", "prerender"].includes(beat.visibility)
        )
          heartbeat = {
            state: beat.state,
            hidden: beat.hidden,
            visibility: beat.visibility,
          };
      } catch {}
      return;
    }
    if (!line.startsWith("PROFILE:")) return;
    if (line !== "PROFILE:failed restart" && !signals.has(line.slice(8))) return;
    last = line.slice(8);
    const time = performance.now();
    lastProfileAt = time;
    if (profileStates.length === 64) profileStates.shift();
    profileStates.push({
      state: last,
      atMs: Math.ceil(time - start),
    });
    if (scenario === "coordinated" || dockFirst || shellFirst)
      console.error("Window:", last);
    if (last.startsWith("failed ")) stopped.reject(Error(last));
    if (last === "starting" && profileStates.length === 1)
      measurements.startingMs = Math.ceil(time - start);
    signals.get(last)?.resolve(time);
  });
  const wait = (name) =>
    Promise.race([signals.get(name).promise, stopped.promise]);
  // Only interrupt the exact bundled child of this run's detached shell.
  const children = () =>
    execFileSync("ps", ["-axo", "pid=,ppid=,pgid=,comm="], {
      encoding: "utf8",
    })
      .split("\n")
      .map((line) => line.match(/^\s*(\d+)\s+(\d+)\s+(\d+)\s+(.+)$/))
      .filter(
        (m) =>
          m && +m[2] === shell.pid && +m[3] === shell.pid && m[4] === daemon,
      );
  const onlyChild = () => {
    const matches = children();
    if (matches.length !== 1) throw Error("Expected exactly one test daemon");
    return Number(matches[0][1]);
  };
  const waitForChild = async () => {
    for (let i = 0; i < 100; i++) {
      const matches = children();
      if (matches.length > 1)
        throw Error("Expected at most one test daemon");
      if (matches.length === 1) return Number(matches[0][1]);
      await Promise.race([delay(10), stopped.promise]);
    }
    throw Error("Expected exactly one test daemon");
  };
  const stoppedCheck = async (ms) => {
    await Promise.race([delay(ms), stopped.promise]);
    if (children().length || last === "restored" || last === "starting")
      throw Error("Unexpected relaunch");
  };
  const countMarkers = async (path, marker) => {
    try {
      return (await readFile(path, "utf8")).split(marker).length - 1;
    } catch (error) {
      return error.code || "unreadable";
    }
  };
  const alive = (child) =>
    !!child && child.exitCode === null && child.signalCode === null;
  diagnosticSnapshot = async () => {
    let control = null,
      controlError = null,
      childPids = [];
    try {
      const status = await controlStatus(
        home + "/run/shell-control.sock",
        500,
      );
      control = {
        state:
          typeof status.state === "string"
            ? status.state.slice(0, 32)
            : null,
        version:
          typeof status.daemon_version === "string"
            ? status.daemon_version.slice(0, 40)
            : null,
        generationChanged: !!(
          initialService?.generation &&
          status.instance_generation !== initialService.generation
        ),
      };
    } catch (error) {
      controlError = String(error?.code || error?.message || error).slice(
        0,
        120,
      );
    }
    try {
      childPids = children().map((match) => Number(match[1]));
    } catch {}
    return {
      scenario,
      phase,
      elapsedMs: Math.ceil(performance.now() - runStarted),
      lastProfile: last,
      startup: startup.snapshot(),
      profileAgeMs: Math.ceil(performance.now() - lastProfileAt),
      profileStates,
      heartbeat:
        heartbeatAt === null
          ? null
          : {
              ...heartbeat,
              ageMs: Math.ceil(performance.now() - heartbeatAt),
            },
      dock:
        dockFirst || shellFirst
          ? {
              alive: alive(dock),
              lastMenu: dockMenuState || null,
            }
          : null,
      processes: {
        shellAlive: alive(shell),
        childPids,
      },
      service: {
        initialReadyMs: initialService?.observedMs ?? null,
        initialGenerationRecorded: !!initialService?.generation,
        restartReadyMs: restartedService?.observedMs ?? null,
        restartedGenerationChanged:
          restartedService?.generationChanged ?? null,
        control,
        controlError,
      },
      launches: {
        dock: await countMarkers(
          home + "/sage.log",
          "[sage-tray] starting daemon ",
        ),
        shell: await countMarkers(
          home + "/logs/sage.log",
          "--- SAGE native shell daemon launch ---",
        ),
      },
    };
  };
  measurements.scenario = scenario;
  if (fakeView) {
    phase = "awaiting-" + fakeView;
    const shown = await wait(fakeView);
    if (children().length)
      throw Error("Shell launched a daemon despite a staged live service");
    if (!fakeControlRequests)
      throw Error("Shell did not query the staged control endpoint");
    await stoppedCheck(dashboardDelayed ? 1000 : 3000);
    measurements.interruptions = [
      versionSkew
        ? {
            state: fakeView,
            startToMismatchMs: Math.ceil(shown - start),
          }
        : {
            state: fakeView,
            startToHelpMs: Math.ceil(shown - start),
          },
    ];
  } else if (interruptedStartup) {
    phase = "waiting-for-child";
    const pid = await waitForChild();
    // Hold the exact bundled child before it can become renderable, then kill
    // it. The shell must explain the failed startup without starting another
    // daemon.
    process.kill(pid, "SIGSTOP");
    phase = "awaiting-starting";
    await wait("starting");
    const lost = performance.now();
    process.kill(pid, "SIGKILL");
    phase = "awaiting-failed";
    const shown = await wait("failed");
    measurements.interruptions = [
      { state: "failed", lossToHelpMs: Math.ceil(shown - lost) },
    ];
    await stoppedCheck(3500);
    if (
      (await readFile(home + "/preserve.sentinel", "utf8")) !==
      "interrupted-startup\n"
    )
      throw Error("Interrupted startup changed the data directory");
  } else if (realLocked) {
    phase = "awaiting-initial-ready";
    const initial = await Promise.race([ready(start), stopped.promise]);
    phase = "awaiting-locked-vault";
    const shown = await wait("locked-vault");
    const pid = onlyChild();
    const auth = await fetch("http://" + rest + "/v1/dashboard/auth/check", {
      signal: controller.signal,
    });
    const state = await auth.json();
    if (!state.auth_required || state.authenticated)
      throw Error("Native shell did not reach the real locked vault");
    await Promise.race([delay(3000), stopped.promise]);
    if (onlyChild() !== pid || last !== "locked-vault")
      throw Error("Locked vault state changed or launched a duplicate daemon");
    measurements.readyMs = Math.ceil(initial.observed - start);
    measurements.lockedScreenMs = Math.ceil(shown - start);
    measurements.interruptions = [];
  } else if (diskFull) {
    phase = "awaiting-disk-full-failure";
    const shown = await wait("failed");
    await Promise.race([delay(3000), stopped.promise]);
    if (children().length)
      throw Error("Disk-full recovery left a failed daemon running");
    if (
      (await readFile(home + "/preserve.sentinel", "utf8")) !==
      "disk-full-preservation\n"
    )
      throw Error("Disk-full recovery changed the preserved data directory");
    measurements.interruptions = [
      { state: "failed", startToHelpMs: Math.ceil(shown - start) },
    ];
  } else {
    phase = "awaiting-initial-ready";
    const initial = await Promise.race([ready(start), stopped.promise]);
    if (!initialService)
      initialService = {
        observedMs: Math.ceil(initial.observed - start),
        generation: initial.generation,
      };
    phase = "awaiting-explorer";
    measurements.explorerMs = Math.ceil((await wait("explorer")) - start);
    phase = "explorer-ready";
    if (scenario === "coordinated") {
      const before = onlyChild();
      phase = "awaiting-settings";
      const settings = await wait("settings");
      phase = "awaiting-coordinated-restore";
      const after = await wait("restored");
      const current = await Promise.race([ready(settings), stopped.promise]);
      if (
        !initial.generation ||
        !current.generation ||
        initial.generation === current.generation ||
        before !== onlyChild() ||
        after < settings
      )
        throw Error("Expected a new session in the same process");
      measurements.settingsReturnedMs =
        Math.ceil(settings - start) - measurements.explorerMs;
      console.error("Verified in-place restart");
      phase = "explorer-ready";
    }
    measurements.interruptions = [];
    if (dockFirst) {
      phase = "confirming-no-shell-daemon";
      if (children().length)
        throw Error("Shell launched against a ready Dock service");
      for (const key of ["unavailable", "restored"])
        signals.set(key, Promise.withResolvers());
      const lost = performance.now();
      await select("Stop SAGE", "Start SAGE");
      console.error("Dock stopped");
      phase = "awaiting-unavailable";
      const shown = await wait("unavailable");
      phase = "confirming-stopped";
      await stoppedCheck(3000);
      const restart = performance.now();
      phase = "starting-dock-service";
      await select("Start SAGE", "Stop SAGE");
      phase = "awaiting-restarted-service";
      const current = await Promise.race([ready(restart), stopped.promise]);
      restartedService = {
        observedMs: Math.ceil(current.observed - restart),
        generationChanged: !!(
          initial.generation && current.generation !== initial.generation
        ),
      };
      console.error("Dock ready again");
      phase = "awaiting-restored-explorer";
      const restored = await wait("restored");
      phase = "ready";
      if (
        !initial.generation ||
        !current.generation ||
        current.generation === initial.generation ||
        restored < restart ||
        children().length
      )
        throw Error("Expected a fresh Dock service and direct Explorer return");
      measurements.interruptions.push({
        state: "unavailable",
        lossToHelpMs: Math.ceil(shown - lost),
        startToExplorerMs: Math.ceil(restored - restart),
      });
    }
    if (shellFirst) {
      const pid = onlyChild();
      phase = "opening-attached-dock";
      await openDock();
      quitting.add(dock);
      const exit = once(dock, "exit");
      phase = "awaiting-dock-exit";
      dock.stdin.write("Quit Dock App Only\n");
      await Promise.race([exit, stopped.promise]);
      await Promise.race([delay(3000), stopped.promise]);
      phase = "confirming-shell-service";
      const current = await Promise.race([ready(start), stopped.promise]);
      phase = "ready";
      if (
        onlyChild() !== pid ||
        !initial.generation ||
        initial.generation !== current.generation ||
        last !== "explorer"
      )
        throw Error("Quitting Dock interrupted the shell service");
    }
    if (dockFirst || shellFirst) {
      // Catch a short-lived competing launch even if lock arbitration hid it.
      const trayLog = await readFile(home + "/sage.log", "utf8");
      measurements.dockLaunches =
        trayLog.split("[sage-tray] starting daemon ").length - 1;
      if (measurements.dockLaunches !== (dockFirst ? 2 : 0))
        throw Error("Unexpected Dock launch count");
    }
    const count =
      dockFirst || shellFirst || staleControl
        ? 0
        : scenario === "exhaust"
          ? 4
          : 1;
    for (let i = 0; i < count; i++) {
      const pid = onlyChild();
      for (const key of ["retrying", "unavailable", "restored", "exhausted"])
        signals.set(key, Promise.withResolvers());
      const lost = performance.now();
      phase = "interrupting-service";
      process.kill(pid, scenario === "stop" ? "SIGTERM" : "SIGKILL");
      const state =
        scenario === "stop" ? "unavailable" : i === 3 ? "exhausted" : "retrying";
      phase = "awaiting-" + state;
      const shown = await wait(state);
      const row = { state, lossToHelpMs: Math.ceil(shown - lost) };
      measurements.interruptions.push(row);
      if (state !== "retrying") {
        await stoppedCheck(state === "exhausted" ? 9000 : 3000);
        break;
      }
      if (scenario === "handoff") launch(daemon, ["serve"], env).stdout.resume();
      phase = "awaiting-replacement-service";
      await Promise.race([ready(shown), stopped.promise]);
      phase = "awaiting-restored-explorer";
      const restored = await wait("restored");
      phase = "explorer-ready";
      row.lossToExplorerMs = Math.ceil(restored - lost);
      if (scenario === "handoff") {
        await delay(3000);
        if (children().length)
          throw Error("Competed with an external replacement");
      } else if (onlyChild() === pid || restored - lost < 2000 * 2 ** i)
        throw Error("Expected replacement after backoff");
    }
  }
  const log = await readFile(home + "/logs/sage.log", "utf8").catch((error) => {
    if ((dockFirst || fakeView || diskFull) && error.code === "ENOENT")
      return "";
    throw error;
  });
  measurements.launches =
    log.split("--- SAGE native shell daemon launch ---").length - 1;
  // Keep the original stdout record and gates independent of this trace.
  // Navigation can legitimately preempt the initial recovery document.
  console.error(JSON.stringify({
    scenario,
    ...startup.snapshot(),
    startingMs: measurements.startingMs,
    interruptions: measurements.interruptions
      .filter((row) => row.lossToHelpMs !== undefined)
      .map(({ lossToHelpMs }) => ({ lossToHelpMs })),
  }));
  console.log(JSON.stringify(measurements));
  const expectedLaunches = {
    "dock-first": 0,
    "shell-first": 1,
    automatic: 2,
    coordinated: 2,
    handoff: 1,
    stop: 1,
    exhaust: 4,
    "stale-control": 1,
    "interrupted-startup": 1,
    "version-skew": 0,
    incompatible: 0,
    locked: 0,
    draining: 0,
    "dashboard-delayed": 0,
    "real-locked": 1,
    "disk-full": 1,
  };
  if (
    diskFull
      ? measurements.launches > 1
      : measurements.launches !== expectedLaunches[scenario]
  )
    throw Error("Unexpected shell launch count");
  if (
    scenario !== "stop" &&
    measurements.interruptions.some((r) => r.lossToHelpMs > 2000)
  )
    throw Error("Recovery exceeded two seconds");
} catch (error) {
  scenarioFailure = error;
  throw error;
} finally {
  try {
    await cleanup();
  } catch (error) {
    if (!scenarioFailure) throw error;
    throw new AggregateError(
      [scenarioFailure, error],
      "Recovery scenario and cleanup both failed",
    );
  }
}

async function cleanup() {
  controller.abort();
  clearTimeout(timer);
  for (const s of sockets) if (s.listening) s.close();
  if (setupDaemon) groups.push(setupDaemon);
  await stopRecoveryGroups(groups, dock, quitting, stop);
  if (blackHole?.listening) {
    blackHole.closeAllConnections?.();
    await new Promise((resolve) => blackHole.close(resolve));
  }
  if (fakeControl?.listening)
    await new Promise((resolve) => fakeControl.close(resolve));
  if (diskFull) {
    if (diskMount) {
      try {
        execFileSync("hdiutil", ["detach", diskMount, "-quiet"], {
          stdio: "ignore",
        });
      } catch {
        try {
          execFileSync("hdiutil", ["detach", diskMount, "-force", "-quiet"], {
            stdio: "ignore",
          });
        } catch {}
      }
    }
    if (diskWork) await rm(diskWork, { recursive: true, force: true });
  } else if (home) {
    if (dock?.pid) verifyDockShutdown(home);
    await rm(home, { recursive: true, force: true });
  }
}
