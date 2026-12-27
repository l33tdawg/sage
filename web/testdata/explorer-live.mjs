// Run against fresh personal nodes, never a developer's running SAGE.
import {
  mkdtempSync,
  mkdirSync,
  writeFileSync,
  rmSync,
  openSync,
  closeSync,
} from "node:fs";
import { resolve, join } from "node:path";
import { tmpdir } from "node:os";
import { createServer } from "node:net";
import { createHash } from "node:crypto";
import { once } from "node:events";
import { readFile, rename } from "node:fs/promises";
import { promisify } from "node:util";
import assert from "node:assert/strict";
import { execFile, spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { exercise } from "./explorer-live-flow.mjs";
import { chromium } from "@playwright/test";
const sdk = process.argv[3] === "--message-sdk";
const mixed = process.argv[3] === "--mixed";
const upgradeBoard = process.argv[3] === "--upgrade-board";
const upgradePeers = process.argv[3] === "--upgrade-peers";
const sources = process.argv[3] === "--sources";
const overlap = process.argv[3] === "--overlap";
const locking = process.argv[3] === "--lock";
const encrypted = process.argv[3] === "--encrypted-search";
const ranked = process.argv[3] === "--search";
const backup = process.argv[3] === "--backup";
const cleanup = process.argv[3] === "--cleanup";
const activity = process.argv[3] === "--activity";
const health = process.argv[3] === "--health";
const handoff = process.argv[3] === "--handoff";
const messages = process.argv[3] === "--messages";
const a11y = process.argv[3] === "--a11y";
if (
  process.argv.length !==
  (sdk || mixed || upgradeBoard || upgradePeers || (messages && process.argv[4])
    ? 5
    : locking ||
        encrypted ||
        ranked ||
        sources ||
        overlap ||
        messages ||
        handoff ||
        activity ||
        health ||
        a11y ||
        cleanup ||
        backup
      ? 4
      : 3)
)
  throw Error(
    "Pass a built sage-gui path and optional --mixed <older-binary>, --upgrade-board <older-binary>, --upgrade-peers <older-binary>, --lock, --search, --encrypted-search, --overlap, --sources, --messages [older-client], --handoff, --message-sdk <v11-python-src>, --cleanup, --backup, --activity, --health or --a11y",
  );
const binary = resolve(process.argv[2]);
// A newer consensus version is a failed v11 -> v12 rehearsal, not a newer
// daemon successfully warming up. Check every launch, including restarts.
const expectedAppVersion = 30;
const root = mkdtempSync(join(tmpdir(), "sage-live-"));
const nodes = [];
let browser;
const shutdown = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.once(signal, () => shutdown.abort(new Error(signal)));
}

async function launch(home, env, executable = binary) {
  const log = openSync(join(home, "node.log"), "a", 0o600);
  const child = spawn(executable, ["serve"], {
    cwd: home,
    env,
    stdio: ["ignore", log, log],
  });
  closeSync(log);
  await once(child, "spawn");
  return child;
}
async function stop(n) {
  if (n.child.exitCode !== null || n.child.signalCode) return;
  const done = once(n.child, "exit");
  n.child.kill("SIGTERM");
  const timer = setTimeout(() => n.child.kill("SIGKILL"), 10000);
  await done;
  clearTimeout(timer);
}
async function restart(n, offline, { keepPage = false } = {}) {
  if (!keepPage) await n.page.context().close();
  await stop(n);
  if (n.child.exitCode !== 0) throw Error("Node did not shut down cleanly");
  if (offline) await offline();
  n.child = await launch(n.home, n.env);
  await warm(n);
  if (!keepPage) await openPage(n);
}
// Recover the same disposable node, never run a second copy of its chain.
async function recover(n, backupBinary = binary) {
  const archive = join(root, n.name + ".tar.gz");
  const cli = (args) =>
    promisify(execFile)(args[0] === "backup" ? backupBinary : binary, args, {
      cwd: root,
      env: n.env,
      timeout: 60000,
      signal: shutdown.signal,
    });
  const block = async (height = "") => {
    const res = await fetch(
      n.rpc + "/block" + (height ? "?height=" + height : ""),
      {
        signal: AbortSignal.timeout(5000),
      },
    );
    const { result } = await res.json();
    assert.ok(result?.block_id?.hash && result.block.header.height);
    return result;
  };
  const version = Number(
    (
      await (
        await fetch(n.rpc + "/abci_info", {
          signal: AbortSignal.timeout(5000),
        })
      ).json()
    ).result.response.app_version,
  );
  assert.equal(version, expectedAppVersion);
  const anchor = await block();
  const height = anchor.block.header.height;
  let persistedHeight;
  await restart(n, async () => {
    await cli(["backup", "--full", "--out", archive]);
    const manifest = JSON.parse(
      await readFile(archive + ".manifest.json", "utf8"),
    );
    assert.equal(manifest.kind, "sage-complete-stopped-node-backup-v1");
    assert.equal(manifest.sage_home, n.home);
    assert.equal(manifest.data_dir_nested, true);
    // A clean macOS shutdown must report the fresh genesis version even
    // when this node has never applied a single upgrade.
    // v11.26.1 omits the version for a fresh genesis without upgrade votes.
    // Check the live version on both sides of the restore in either case.
    if (backupBinary === binary || manifest.app_version !== undefined)
      assert.equal(manifest.app_version, version);
    persistedHeight = manifest.persisted_height;
    assert.ok(
      Number.isSafeInteger(persistedHeight) && persistedHeight >= Number(height),
    );
    await rename(n.home, join(root, n.name + "-original"));
    await cli(["restore", "--from", archive]);
  });
  const restored = await block(height);
  assert.deepEqual(restored.block_id, anchor.block_id);
  assert.equal(restored.block.header.chain_id, anchor.block.header.chain_id);
  const info = await (
    await fetch(n.rpc + "/abci_info", { signal: AbortSignal.timeout(5000) })
  ).json();
  assert.equal(Number(info.result.response.app_version), version);
  assert.ok(
    Number(info.result.response.last_block_height) >= persistedHeight,
    "Restored application must replay through the stopped backup height",
  );
  console.log("Recovered full archive and matched the pre-backup block");
}
async function openPage(n) {
  n.page = await browser.newPage();
  await n.page.goto(n.origin + "/ui/#/explore", {
    waitUntil: "domcontentloaded",
  });
}
async function start(name, identity = name) {
  const home = join(root, name);
  mkdirSync(home);
  const sockets = [];
  try {
    for (let i = 0; i < 5; i++) {
      const s = createServer().listen(0, "127.0.0.1");
      sockets.push(s);
      await once(s, "listening");
    }
    const [rest, fed, rpc, p2p, tls] = sockets.map(
      (s) => "127.0.0.1:" + s.address().port,
    );
    const domain = "mynah-" + identity + "-home";
    const env = {
      PATH: process.env.PATH,
      SAGE_HOME: home,
      SAGE_NO_BROWSER: "1",
      REST_ADDR: rest,
      SAGE_API_URL: "http://" + rest,
      SAGE_TLS_ADDR: tls,
      SAGE_CMT_RPC_ADDR: "tcp://" + rpc,
      SAGE_CMT_P2P_ADDR: "tcp://" + p2p,
      SAGE_VENDORED_AGENT_KEY_FILE: join(home, "agents/mynah/agent.key"),
      SAGE_VENDORED_AGENT_HOME_DOMAIN: domain,
      SAGE_VENDORED_AGENT_CLEARANCE: "1",
    };
    writeFileSync(
      join(home, "config.yaml"),
      `embedding:
  provider: hash
  dimension: 64
encryption:
  enabled: false
quorum:
  enabled: false
federation:
  enabled: true
  listen_addr: ${fed}
  p2p_enabled: false
voter:
  enabled: true
  required: true
  poll_interval: 500ms
data_dir: ${home}/data
rest_addr: ${rest}
agent_key_file: ${home}/agent.key
block_time: ${encrypted || ranked ? "100ms" : "500ms"}
network_name: explorer-${identity}
`,
    );
    for (const s of sockets.splice(0)) s.close();
    const child = await launch(
      home,
      env,
      upgradeBoard || upgradePeers || (mixed && name === "b")
        ? resolve(process.argv[4])
        : binary,
    );
    const node = {
      name,
      domain,
      env,
      home,
      child,
      origin: env.SAGE_API_URL,
      endpoint: "https://" + fed,
      rpc: "http://" + rpc,
    };
    nodes.push(node);
    return node;
  } finally {
    for (const s of sockets) s.close();
  }
}
async function warm(n) {
  let last;
  for (let i = 0; i < 60; i++) {
    shutdown.signal.throwIfAborted();
    if (n.child.exitCode !== null || n.child.signalCode)
      throw Error(n.name + " stopped");
    const data = await fetch(n.rpc + "/abci_info", {
      signal: AbortSignal.timeout(2000),
    })
      .then((r) => r.json())
      .catch(() => null);
    const version = Number(data?.result?.response?.app_version || 0);
    if (last !== version) {
      console.log(n.name, "app version", version);
      last = version;
    }
    if (version > expectedAppVersion)
      throw Error(`${n.name} unexpectedly advanced to app-v${version}`);
    if (
      version === expectedAppVersion &&
      (await fetch(n.origin + "/health", { signal: AbortSignal.timeout(2000) })
        .then((r) => r.ok)
        .catch(() => false))
    )
      return;
    await delay(2000);
  }
  throw Error("Timed out waiting for app-v30");
}
try {
  console.log("Temporary homes:", root);
  const a = await start("a");
  await warm(a);
  browser = await chromium.launch();
  if (!a11y) await openPage(a);
  shutdown.signal.throwIfAborted();
  if (activity) {
    const { exerciseActivity } = await import("./explorer-live-activity.mjs");
    await exerciseActivity(a, binary, restart);
  } else if (upgradeBoard) {
    const { exerciseBoardUpgrade } = await import("./explorer-live-board.mjs");
    await exerciseBoardUpgrade(
      a,
      resolve(process.argv[4]),
      binary,
      recover,
      restart,
    );
  } else if (locking) {
    const { exerciseLock } = await import("./explorer-live-encrypted.mjs");
    await exerciseLock(a, restart);
  } else if (encrypted || ranked) {
    const { exerciseSearch } = await import("./explorer-live-search.mjs");
    await exerciseSearch(a, restart, encrypted);
  } else if (backup) {
    const { exerciseBackup } = await import("./explorer-live-backup.mjs");
    const b = await start("restored");
    await warm(b);
    await openPage(b);
    await exerciseBackup(a, b, binary, restart);
  } else if (cleanup) {
    const { exerciseCleanup } = await import("./explorer-live-cleanup.mjs");
    await exerciseCleanup(a, binary, restart);
  } else if (health) {
    const { exerciseHealth } = await import("./explorer-live-health.mjs");
    await exerciseHealth(a, restart);
  } else if (a11y) {
    const health = await fetch(a.origin + "/v1/dashboard/health", {
      signal: AbortSignal.timeout(5000),
    }).then((response) => {
      if (!response.ok) throw Error("Accessibility daemon health request failed");
      return response.json();
    });
    if (typeof health.version !== "string" || !health.version)
      throw Error("Accessibility daemon health did not report a build version");
    const daemonSha256 = createHash("sha256")
      .update(await readFile(binary))
      .digest("hex");
    const { exerciseA11y } = await import("./dashboard-axe.mjs");
    await exerciseA11y(a, browser, {
      version: health.version,
      daemon_sha256: daemonSha256,
    });
  } else if (messages || sdk) {
    const { exerciseMessages } = await import("./explorer-live-messages.mjs");
    await exerciseMessages(
      a,
      binary,
      restart,
      !sdk && process.argv[4] && resolve(process.argv[4]),
      sdk && resolve(process.argv[4]),
    );
  } else if (handoff) {
    const { exerciseHandoff } = await import("./explorer-live-handoff.mjs");
    await exerciseHandoff(a, binary, restart, recover);
  } else {
    const b = await start("b");
    await warm(b);
    await openPage(b);
    if (upgradePeers) {
      const { exercisePeerUpgrade } = await import("./explorer-live-peers.mjs");
      await exercisePeerUpgrade(
        a,
        b,
        resolve(process.argv[4]),
        binary,
        recover,
        restart,
      );
    } else if (mixed) {
      const { exerciseMixed } = await import("./explorer-live-flow.mjs");
      await exerciseMixed(a, b, binary, restart);
    } else if (sources) {
      const c = await start("c", "a");
      await warm(c);
      await openPage(c);
      const { exerciseSources } = await import("./explorer-live-sources.mjs");
      await exerciseSources(a, b, c, binary, restart);
    } else if (overlap) {
      const { exerciseOverlap } = await import("./explorer-live-flow.mjs");
      await exerciseOverlap(a, b, binary);
    } else {
      await exercise(a, b, binary, shutdown.signal, restart);
    }
  }
} finally {
  shutdown.abort();
  await browser?.close().catch(() => {});
  for (const n of nodes) await stop(n);
  rmSync(root, { recursive: true, force: true });
}
