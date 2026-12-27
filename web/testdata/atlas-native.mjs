// Run a dedicated profiling build only. No changes to the installed SAGE app.
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { cp, mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { fileURLToPath } from "node:url";
import { denseScene, fixture } from "./explorer-scene.mjs";
import {
  appendBoundedTail,
  closeReservedServers,
  observeReady,
  probe,
  readBoundedBody,
  trackAtlasProgress,
} from "./atlas-startup.mjs";

const [, , bundle, count, option, output] = process.argv;
const frameTrace = option === "--frames" && !!output;
const presented = option === "--presented" && !!output;
const trace = frameTrace || presented;
const activity = ["activity", "browser-activity"].includes(count);
const headless = ["browser-contact", "browser-activity"].includes(count);
const cycles = ["navigation", "browser-navigation"].includes(count) ? 25 : 0;
const browserMode = headless || count === "browser-navigation";
let browser;
const contact = activity || headless || count === "contact";
const guide = contact || count === "guide";
const populated = count === "populated";
const profileRecords = populated ? 250 : 2;
const returning = count === "returning" || populated;
const startup = count === "startup" || returning || guide || !!cycles;
const size = Number(count);
const dense = !startup && [250, 500].includes(size);
const controller = new AbortController();
const stages = cycles
  ? ["setup", "explorer", ...Array(cycles).fill(["domains", "return"]).flat()]
  : returning
    ? ["map", "ownership", "back"]
    : ["setup", "explorer", guide ? "guide" : "domains"];
const seeded = Promise.withResolvers();
let expectedID;
let progress = "waiting for document";
let progressAt = performance.now();
let denseProgress;
let gate = "waiting for page";
function setProgress(value) {
  progress = value;
  progressAt = performance.now();
}
const samples = [];
if (
  process.platform !== "darwin" ||
  !bundle ||
  (option !== undefined && (!trace || startup || process.argv.length !== 6)) ||
  (!startup && ![250, 500].includes(size))
)
  throw Error(
    "Expected profiling .app path and startup, navigation, browser-navigation, guide, contact, browser-contact, activity, browser-activity, returning, populated, 250 or 500 on macOS; --frames or --presented also require an output path",
  );
const contents = resolve(bundle, "Contents");
const field = (key) =>
  execFileSync(
    "plutil",
    ["-extract", key, "raw", "-o", "-", contents + "/Info.plist"],
    { encoding: "utf8" },
  ).trim();
if (
  field("CFBundleIdentifier") !== "com.sage.explorer.profile" ||
  field("CFBundleExecutable") !== "sage-shell"
)
  throw Error("Use a dedicated Explorer profiling build");
const root = await mkdtemp("/private/tmp/sage-atlas-");
const ui = root + "/ui";
const servers = [];
const visibilityReady = dense ? Promise.withResolvers() : null;
if (visibilityReady) visibilityReady.promise.catch(() => {});
const captureReady = presented ? Promise.withResolvers() : null;
if (captureReady) captureReady.promise.catch(() => {});
let visibilityHelper, visibilityProcess;
let captureProcess, captureFile, captureHelper, captureStopping = false;
async function reserve(handler) {
  const s = createServer(handler);
  servers.push(s);
  s.listen(0, "127.0.0.1");
  await once(s, "listening");
  return "127.0.0.1:" + s.address().port;
}
const round = (value, places = 2) => +value.toFixed(places);
const median = (values) => {
  const sorted = values.toSorted((a, b) => a - b);
  const middle = Math.floor(sorted.length / 2);
  return sorted.length % 2
    ? sorted[middle]
    : (sorted[middle - 1] + sorted[middle]) / 2;
};
function summarizePresented(metrics, text) {
  const records = text
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line));
  const header = records.find((row) => row.event === "header");
  const captureSummary = records.find((row) => row.event === "summary");
  if (!header || !captureSummary)
    throw Error("Incomplete presented-frame capture");
  const frames = records.filter((row) => row.event === "frame");
  const phases = ["flow", "focus", "spin", "drag", "zoom", "playback"];
  const allGaps = [];
  const allFps = [];
  let capturedFrames = 0;
  const interactions = {};
  for (const name of phases) {
    const phase = metrics[name];
    if (!phase?.window) throw Error("Missing interaction window: " + name);
    const [start, end] = phase.window;
    const rows = frames
      .filter((row) => row.wall_ms >= start && row.wall_ms < end)
      .toSorted((a, b) => a.wall_ms - b.wall_ms);
    const gaps = rows.slice(1).map((row, i) => row.wall_ms - rows[i].wall_ms);
    const sorted = gaps.toSorted((a, b) => a - b);
    const span = rows.length > 1 ? rows.at(-1).wall_ms - rows[0].wall_ms : 0;
    const fps = span > 0 ? ((rows.length - 1) * 1000) / span : 0;
    capturedFrames += rows.length;
    allGaps.push(...gaps);
    allFps.push(fps);
    interactions[name] = {
      rafFrames: phase.frames,
      frames: rows.length,
      fps: round(fps),
      firstDelayMs: rows.length ? round(rows[0].wall_ms - start) : null,
      medianGapMs: sorted.length ? round(median(sorted)) : null,
      p95GapMs: sorted.length
        ? round(
            sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * 0.95))],
          )
        : null,
      maxGapMs: sorted.length ? round(sorted.at(-1)) : null,
      over100: gaps.filter((gap) => gap > 100).length,
      tailMs: rows.length ? round(end - rows.at(-1).wall_ms) : null,
      windowMs: round(end - start),
      frameOffsetsMs: rows.map((row) => round(row.wall_ms - start, 6)),
    };
  }
  const sortedGaps = allGaps.toSorted((a, b) => a - b);
  const medianFps = median(allFps);
  const gapsOver100 = allGaps.filter((gap) => gap > 100).length;
  const aggregate = {
    windows: phases.length,
    capturedFrames,
    medianFps,
    minFps: round(Math.min(...allFps)),
    p95GapMs: round(
      sortedGaps[
        Math.min(sortedGaps.length - 1, Math.floor(sortedGaps.length * 0.95))
      ],
    ),
    maxGapMs: round(sortedGaps.at(-1)),
    gapsOver100,
    pass: medianFps >= 55 && gapsOver100 === 0,
  };
  return {
    schema: "dev.sage.native-shell.presented-frames/v1",
    host: { arch: execFileSync("uname", ["-m"], { encoding: "utf8" }).trim() },
    capture: { header, summary: captureSummary },
    aggregate,
    interactions,
    draws: metrics,
  };
}
async function stopCapture() {
  if (!captureProcess) return;
  captureStopping = true;
  const helper = captureProcess;
  captureProcess = null;
  const exited =
    helper.exitCode === null ? once(helper, "exit") : Promise.resolve();
  helper.kill("SIGTERM");
  await Promise.race([exited, delay(5000)]);
  if (helper.exitCode === null) {
    helper.kill("SIGKILL");
    await once(helper, "exit");
  }
}
let child, timer;
const done = Promise.withResolvers();
const cancel = () => done.reject(Error("Interrupted"));
try {
  if (dense) {
    visibilityHelper = root + "/raise-window";
    execFileSync("swiftc", [
      "-O",
      "-framework",
      "AppKit",
      "-framework",
      "ApplicationServices",
      "-framework",
      "CoreGraphics",
      fileURLToPath(new URL("./raise-window.swift", import.meta.url)),
      "-o",
      visibilityHelper,
    ]);
  }
  if (presented) {
    captureFile = root + "/window-frames.jsonl";
    captureHelper = root + "/window-frames";
    execFileSync("swiftc", [
      "-O",
      "-framework",
      "AppKit",
      "-framework",
      "CoreMedia",
      "-framework",
      "CoreVideo",
      "-framework",
      "ScreenCaptureKit",
      fileURLToPath(new URL("./window-frames.swift", import.meta.url)),
      "-o",
      captureHelper,
    ]);
  }
  // Hold all four listeners until launch, including MCP TLS (normally 8443).
  const rest = await reserve(),
    rpc = await reserve(),
    p2p = await reserve(),
    tls = await reserve();
  async function checkConfig() {
    // Only inspect the file in this run's new temporary project. Never
    // execute a command from the generated config or launch Cursor.
    const file = JSON.parse(
      await readFile(project + "/.cursor/mcp.json", "utf8"),
    );
    const client = file.mcpServers?.sage;
    if (
      client?.env?.SAGE_PROVIDER !== "cursor" ||
      client.env.SAGE_HOME !== root + "/home" ||
      client.env.SAGE_API_URL !== "http://" + rest ||
      client.env.SAGE_PROJECT !== "Test Project" ||
      resolve(client.env.SAGE_IDENTITY_PATH) !==
        client.env.SAGE_IDENTITY_PATH ||
      !client.env.SAGE_IDENTITY_PATH.startsWith(root + "/home/agents/") ||
      client.command !== contents + "/Resources/binaries/sage-gui" ||
      client.args?.length !== 1 ||
      client.args[0] !== "mcp"
    )
      throw Error(
        "Generated project configuration does not target this profile",
      );
    return client.env;
  }
  let expectedCall = "first",
    registeredID;
  const report = await reserve(async (req, res) => {
    if (req.method === "GET" && req.url === "/ready" && dense) {
      if (req.headers.origin !== "http://" + rest)
        return res.writeHead(403).end();
      try {
        gate = "waiting for visible window";
        await visibilityReady.promise;
        gate = "waiting for capture";
        if (presented) await captureReady.promise;
        gate = "released";
        return res
          .writeHead(200, { "Access-Control-Allow-Origin": "http://" + rest })
          .end("ready");
      } catch (error) {
        return res
          .writeHead(503, { "Access-Control-Allow-Origin": "http://" + rest })
          .end(error.message);
      }
    }
    if (
      req.method !== "POST" ||
      req.url !== "/result" ||
      req.headers.origin !== "http://" + rest
    )
      return res.writeHead(403).end();
    try {
      const body = await readBoundedBody(req, trace ? 131072 : 4096);
      if (body === "document") {
        setProgress("document loaded");
        return res
          .writeHead(204, { "Access-Control-Allow-Origin": "http://" + rest })
          .end();
      }
      if (contact && expectedCall && body === expectedCall) {
        expectedCall = null;
        setProgress("MCP " + body);
        const {
          SAGE_PROVIDER,
          SAGE_HOME,
          SAGE_API_URL,
          SAGE_PROJECT,
          SAGE_IDENTITY_PATH,
        } = await checkConfig();
        const { runStdio } = await import("./explorer-live-flow.mjs");

        const result = await runStdio(
          contents + "/Resources/binaries/sage-gui",
          project,
          {
            HOME: root,
            SAGE_PROVIDER,
            SAGE_HOME,
            SAGE_API_URL,
            SAGE_PROJECT,
            SAGE_IDENTITY_PATH,
          },
          body === "first" ? "sage_inception" : "sage_recall",
          body === "first" ? {} : { query: "inventory", scope: "local" },
          controller.signal,
          body === "first"
            ? undefined
            : (boot) => {
                if (
                  boot.agent_id !== registeredID ||
                  !["awakened", "inception_complete"].includes(boot.status) ||
                  boot.memory_access === "temporarily_unavailable"
                )
                  throw Error("Unconfirmed identity");
              },
        ).catch(() => {
          throw Error("MCP call failed: " + body);
        });
        if (body === "first") {
          if (
            result.error ||
            typeof result.agent_id !== "string" ||
            !result.agent_id ||
            result.status !== "pending_review" ||
            result.approval_required !== true
          )
            throw Error("Expected a pending registration on the fresh profile");
          registeredID = result.agent_id;
          if (activity) expectedCall = "recall";
        } else if (
          result.error ||
          !Array.isArray(result.memories) ||
          !result.recall_mode
        )
          throw Error("Recall failed");
        return res
          .writeHead(200, { "Access-Control-Allow-Origin": "http://" + rest })
          .end(JSON.stringify({ id: registeredID }));
      }
      res
        .writeHead(204, { "Access-Control-Allow-Origin": "http://" + rest })
        .end();
      if (dense && body.startsWith("PHASE ")) {
        denseProgress.report(body.slice(6));
        return;
      }
      if (startup) {
        const { stage, ms, id, display } = JSON.parse(body);
        if (cycles && JSON.stringify(display) !== "[1180,768,2]")
          throw Error(
            "Mismatched viewport or scale: " + JSON.stringify(display),
          );
        if (
          populated &&
          !expectedID &&
          stage === "committed" &&
          Number.isInteger(ms)
        ) {
          setProgress("verified tasks: " + ms);
          console.log(progress);
          return;
        }
        if (
          returning &&
          !expectedID &&
          stage === "seeded" &&
          typeof id === "string" &&
          /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/.test(id)
        ) {
          setProgress("restarting");
          seeded.resolve(id);
          return;
        }
        if (stage !== stages[samples.length] || !Number.isFinite(ms) || ms < 0)
          throw Error("Failed native interaction: " + stage);
        setProgress(stage);
        samples.push({ stage, ms, received: performance.now() });
        if (samples.length === stages.length) done.resolve(samples);
        return;
      }
      if (!body.startsWith("ATLAS ")) throw Error(body);
      const metrics = JSON.parse(body.slice(6));
      if (metrics.size !== size) throw Error("Unexpected graph");
      done.resolve(metrics);
    } catch (err) {
      const status = err?.code === "PAYLOAD_TOO_LARGE" ? 413 : 500;
      if (!res.headersSent)
        res
          .writeHead(status, { "Access-Control-Allow-Origin": "http://" + rest })
          .end();
      done.reject(err);
    }
  });
  await mkdir(root + "/home");
  await cp(new URL("../static/", import.meta.url), ui, { recursive: true });
  const project = guide ? root + "/Test Project" : null;
  if (project) await mkdir(project);
  async function installProbe(mode) {
    const source = await readFile(
      new URL("../static/index.html", import.meta.url),
      "utf8",
    );
    await writeFile(
      ui + "/index.html",
      source.replace(
        "</body>",
        () =>
          `<script>(${probe})("http://${report}/result",${JSON.stringify(mode)},${profileRecords},${JSON.stringify(project)},${contact},${activity},${cycles})</script></body>`,
      ),
    );
  }
  if (startup) {
    await installProbe(returning ? "seed" : "startup");
  } else {
    await cp(new URL("atlas-profile.js", import.meta.url), ui + "/profile.js");
    await writeFile(ui + "/graph.json", JSON.stringify(denseScene(size)));
    await writeFile(
      ui + "/index.html",
      fixture.replace(
        "<head>",
        `<head>
 <script>
 window.atlasSize=${size};
 window.atlasTrace=${trace};
 const originalFetch=window.fetch.bind(window);
 window.fetch=(url,opts)=>new URL(url,location.href).pathname==="/v1/dashboard/memory/graph"
 ? originalFetch("/ui/graph.json"):originalFetch(url,opts);
 window.atlasGate=${dense ? `fetch("http://${report}/ready").then(async r=>{if(!r.ok)throw Error("Visible profiling window unavailable: "+await r.text());return true;})` : "null"};
 window.atlasReport=text=>{
 if(text.startsWith("PASS"))return;
 originalFetch("http://${report}/result",{method:"POST",mode:"cors",credentials:"omit",referrerPolicy:"no-referrer",body:text});
 };
 window.atlasPhase=phase=>window.atlasReport("PHASE "+phase+" "+document.visibilityState+" draws="+(window.framesDrawn||0));
 window.addEventListener("error",e=>window.atlasReport("FAIL: "+(e.error?.message||e.message||"Page error")));
 window.addEventListener("unhandledrejection",e=>window.atlasReport("FAIL: "+(e.reason?.message||String(e.reason||"Unhandled rejection"))));
 document.addEventListener("visibilitychange",()=>window.atlasPhase("visibility"));
 window.atlasPhase("document");
 setInterval(()=>window.atlasPhase("heartbeat"),2000);
 </script><script src="/ui/profile.js"></script>`,
      ),
    );
  }
  await closeReservedServers(servers.splice(0, 4));
  function startVisibility(pid) {
    visibilityProcess = spawn(visibilityHelper, [String(pid)], {
      stdio: ["ignore", "ignore", "pipe"],
    });
    let stderr = "";
    visibilityProcess.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
    });
    visibilityProcess.once("error", (error) => {
      visibilityReady.reject(error);
      done.reject(error);
    });
    visibilityProcess.once("exit", (code, signal) => {
      if (code === 0) return visibilityReady.resolve();
      const error = Error(
        `Could not raise profiling window (${code ?? signal}): ${stderr.trim()}`,
      );
      visibilityReady.reject(error);
      done.reject(error);
    });
  }
  function startCapture(pid) {
    captureProcess = spawn(captureHelper, [String(pid), captureFile], {
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "",
      stderr = "";
    captureProcess.stdout.on("data", (chunk) => {
      stdout += chunk.toString();
      for (;;) {
        const index = stdout.indexOf("\n");
        if (index < 0) break;
        const line = stdout.slice(0, index).trim();
        stdout = stdout.slice(index + 1);
        if (!line) continue;
        try {
          const event = JSON.parse(line);
          if (event.event === "ready") captureReady.resolve(event);
        } catch (error) {
          captureReady.reject(error);
          done.reject(error);
        }
      }
    });
    captureProcess.stderr.on("data", (chunk) => {
      stderr += chunk.toString();
    });
    captureProcess.once("error", (error) => {
      captureReady.reject(error);
      done.reject(error);
    });
    captureProcess.once("exit", (code, signal) => {
      if (captureStopping) return;
      const error = Error(
        `Presented-frame capture exited (${code ?? signal}): ${stderr.trim()}`,
      );
      captureReady.reject(error);
      done.reject(error);
    });
  }
  let shellStderr = "";
  function openShell() {
    shellStderr = "";
    child = spawn(
      browserMode
        ? contents + "/Resources/binaries/sage-gui"
        : contents + "/MacOS/sage-shell",
      browserMode ? ["serve"] : [],
      {
        detached: true,
        stdio: ["ignore", "ignore", "pipe"],
        env: {
          SAGE_HOME: root + "/home",
          SAGE_UI_DIR: ui,
          SAGE_NO_BROWSER: "1",
          REST_ADDR: rest,
          SAGE_TLS_ADDR: tls,
          SAGE_CMT_RPC_ADDR: "tcp://" + rpc,
          SAGE_CMT_P2P_ADDR: "tcp://" + p2p,
        },
      },
    );
    child.stderr?.on("data", (chunk) => {
      shellStderr = appendBoundedTail(shellStderr, chunk);
    });
    child.on("error", done.reject);
    child.once("exit", unexpectedExit);
    if (dense) startVisibility(child.pid);
    if (presented) startCapture(child.pid);
    (cycles ? console.error : console.log)("Profiling process PID", child.pid);
  }
  const stderrNote = () => {
    const text = shellStderr.trim();
    return text ? `; stderr: ${text}` : "";
  };
  function unexpectedExit(code) {
    done.reject(Error("Shell exited: " + code + stderrNote()));
  }
  process.once("SIGINT", cancel);
  process.once("SIGTERM", cancel);
  const timeout = () =>
    done.reject(
      Error(
        (dense
          ? `Native profile timeout: gate ${gate}; ${denseProgress.describe()}`
          : `Native profile timeout: ${progress} (last report ${Math.ceil(performance.now() - progressAt)} ms ago)`) +
          stderrNote(),
      ),
    );
  if (dense) denseProgress = trackAtlasProgress();
  timer = setTimeout(timeout, populated ? 900000 : activity ? 90000 : 45000);
  if (returning) {
    openShell();
    expectedID = await Promise.race([seeded.promise, done.promise]);
    child.off("exit", unexpectedExit);
    await stopShell();
    await installProbe(expectedID);
    // Ledger commits can take minutes. Do not extend the measured launch.
    if (populated) {
      clearTimeout(timer);
      timer = setTimeout(timeout, 45000);
    }
  }
  const launch = performance.now();
  openShell();
  function reportNavigation(result) {
    const times = (name) =>
      result.filter(({ stage }) => stage === name).map(({ ms }) => ms);
    console.log(
      JSON.stringify({
        engine: browserMode ? "Chromium " + browser.version() : "WKWebView",
        domains: times("domains"),
        back: times("return"),
      }),
    );
  }
  if (browserMode) {
    const { chromium } = await import("@playwright/test");
    browser = await chromium.launch({ headless });
    const page = await browser.newPage({
      viewport: cycles
        ? { width: 1180, height: 768 }
        : { width: 1300, height: 850 },
      deviceScaleFactor: cycles ? 2 : 1,
    });
    const origin = "http://" + rest;
    while (!controller.signal.aborted) {
      if (
        await fetch(origin + "/health", {
          signal: AbortSignal.timeout(1500),
        }).then(
          (r) => r.ok,
          () => false,
        )
      )
        break;
      await Promise.race([delay(200), done.promise]);
    }
    await page.goto(origin + "/ui/");
    const result = await done.promise;
    if (cycles) reportNavigation(result);
    else {
      if (!registeredID || expectedCall) throw Error("Missing MCP contact");
      console.log(
        activity
          ? "Chromium approval and activity verified"
          : "Chromium pending registration verified",
      );
    }
  } else if (startup) {
    // Never wait indefinitely for an SSCP transition after the page has
    // finished reporting. A late observation cannot measure this run.
    let ready;
    observeReady(
      root + "/home",
      "http://" + rest,
      launch,
      controller.signal,
    ).then((value) => {
      if (progress === "waiting for document") setProgress("daemon ready");
      ready = value;
    }, done.reject);
    const result = await done.promise;
    if (guide) await checkConfig();
    if (contact && (!registeredID || expectedCall))
      throw Error("Missing MCP contact");
    const received = result[0].received;
    if (!ready || ready.observed > received)
      throw Error("Missed daemon readiness");
    const { earliest, observed } = ready;
    if (cycles) reportNavigation(result);
    else
      console.log(
        JSON.stringify({
          ...(returning && {
            schema: "dev.sage.native-shell.macos-map-startup/v1",
            version: ready.version,
            run_id: ready.generation,
            store_records: profileRecords,
            // Hash outside the timed interval, after the map, task and Back.
            daemon_sha256: createHash("sha256")
              .update(await readFile(contents + "/Resources/binaries/sage-gui"))
              .digest("hex"),
          }),
          launchToReadyMs: Math.ceil(observed - launch),
          readyObservationWidthMs: Math.ceil(observed - earliest),
          [returning ? "readyToMapUpperMs" : "readyToSetupResponseUpperMs"]:
            Math.ceil(received - earliest),
          interactionsMs: Object.fromEntries(
            result.map(({ stage, ms }) => [stage, Math.ceil(ms)]),
          ),
        }),
      );
  } else {
    const metrics = await done.promise;
    if (presented) {
      await stopCapture();
      const report = summarizePresented(
        metrics,
        await readFile(captureFile, "utf8"),
      );
      await writeFile(output, JSON.stringify(report) + "\n", { flag: "wx" });
      console.log(JSON.stringify({ mode: "presented", ...report.aggregate }));
      if (!report.aggregate.pass)
        throw Error(
          `Presented frame pacing failed: median ${report.aggregate.medianFps} FPS, ${report.aggregate.gapsOver100} gaps over 100 ms`,
        );
    } else if (frameTrace) {
      await writeFile(output, JSON.stringify(metrics) + "\n", { flag: "wx" });
      for (const phase of Object.values(metrics))
        if (phase?.draws) delete phase.draws;
      console.log(metrics);
    } else {
      console.log(metrics);
    }
  }
} finally {
  controller.abort();
  await browser?.close();
  clearTimeout(timer);
  if (visibilityProcess?.exitCode === null) visibilityProcess.kill("SIGKILL");
  await stopCapture().catch(() => {});
  await stopShell();
  for (const server of servers) {
    server.close();
    server.closeAllConnections();
  }
  await rm(root, { recursive: true, force: true });
}

async function stopShell() {
  if (child?.pid) {
    // Detached spawn creates a private process group shared by this shell and its daemon.
    const signal = (s) => {
      try {
        process.kill(-child.pid, s);
        return true;
      } catch (e) {
        if (e.code !== "ESRCH") throw e;
        return false;
      }
    };
    signal("SIGTERM");
    for (let i = 0; i < 50 && signal(0); i++) await delay(100);
    if (signal(0)) {
      signal("SIGKILL");
      if (returning && expectedID && progress === "restarting")
        throw Error("Seed daemon failed to stop cleanly");
    }
  }

  child = null;
}
