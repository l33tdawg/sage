// Run against two fresh personal nodes, never a developer's running SAGE.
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
import { once } from "node:events";
import { spawn } from "node:child_process";
import { setTimeout as delay } from "node:timers/promises";
import { exercise } from "./explorer-live-flow.mjs";
import { chromium } from "@playwright/test";
if (process.argv.length !== 3) throw Error("Pass the path to a built sage-gui");
const binary = resolve(process.argv[2]);
const root = mkdtempSync(join(tmpdir(), "sage-live-"));
const nodes = [];
let browser;
const shutdown = new AbortController();
for (const signal of ["SIGINT", "SIGTERM"]) {
  process.once(signal, () => shutdown.abort(new Error(signal)));
}

async function start(name) {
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
    const domain = "mynah-" + name + "-home";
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
block_time: 500ms
network_name: explorer-${name}
`,
    );
    for (const s of sockets.splice(0)) s.close();
    const log = openSync(join(home, "node.log"), "w", 0o600);
    const child = spawn(binary, ["serve"], {
      cwd: home,
      env,
      stdio: ["ignore", log, log],
    });
    closeSync(log);
    await once(child, "spawn");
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
    if (
      version >= 30 &&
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
  const b = await start("b");
  await warm(b);
  browser = await chromium.launch();
  for (const n of nodes) {
    n.page = await browser.newPage();
    await n.page.goto(n.origin + "/ui/#/explore", {
      waitUntil: "domcontentloaded",
    });
  }
  shutdown.signal.throwIfAborted();
  await exercise(a, b, binary, shutdown.signal);
} finally {
  shutdown.abort();
  await browser?.close().catch(() => {});
  for (const n of nodes) {
    if (n.child.exitCode !== null || n.child.signalCode) continue;
    const done = once(n.child, "exit");
    n.child.kill("SIGTERM");
    const timer = setTimeout(() => n.child.kill("SIGKILL"), 10000);
    await done;
    clearTimeout(timer);
  }
  rmSync(root, { recursive: true, force: true });
}
