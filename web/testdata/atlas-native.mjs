// Run a dedicated profiling build only. No changes to the installed SAGE app.
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { cp, mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { resolve } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { denseScene, fixture } from "./explorer-scene.mjs";

const [, , bundle, count] = process.argv;
const size = Number(count);
if (process.platform !== "darwin" || !bundle || ![250, 500].includes(size))
  throw Error("Expected profiling .app path and 250 or 500 on macOS");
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
async function reserve(handler) {
  const s = createServer(handler);
  servers.push(s);
  s.listen(0, "127.0.0.1");
  await once(s, "listening");
  return "127.0.0.1:" + s.address().port;
}
let child, timer;
const done = Promise.withResolvers();
const cancel = () => done.reject(Error("Interrupted"));
try {
  // Hold all four listeners until launch, including MCP TLS (normally 8443).
  const rest = await reserve(),
    rpc = await reserve(),
    p2p = await reserve(),
    tls = await reserve();
  const report = await reserve(async (req, res) => {
    if (
      req.method !== "POST" ||
      req.url !== "/result" ||
      req.headers.origin !== "http://" + rest ||
      !(Number(req.headers["content-length"]) < 4096)
    )
      return res.writeHead(403).end();
    try {
      let body = "";
      for await (const chunk of req) body += chunk;
      res
        .writeHead(204, { "Access-Control-Allow-Origin": "http://" + rest })
        .end();
      if (!body.startsWith("ATLAS ")) throw Error(body);
      const metrics = JSON.parse(body.slice(6));
      if (metrics.size !== size) throw Error("Unexpected graph");
      done.resolve(metrics);
    } catch (err) {
      done.reject(err);
    }
  });
  await mkdir(root + "/home");
  await cp(new URL("../static/", import.meta.url), ui, { recursive: true });
  await cp(new URL("atlas-profile.js", import.meta.url), ui + "/profile.js");
  await writeFile(ui + "/graph.json", JSON.stringify(denseScene(size)));
  await writeFile(
    ui + "/index.html",
    fixture.replace(
      "<head>",
      `<head>
 <script>
 window.atlasSize=${size};
 const originalFetch=window.fetch.bind(window);
 window.fetch=(url,opts)=>new URL(url,location.href).pathname==="/v1/dashboard/memory/graph"
 ? originalFetch("/ui/graph.json"):originalFetch(url,opts);
 window.atlasReport=text=>{
 if(text.startsWith("PASS"))return;
 originalFetch("http://${report}/result",{method:"POST",mode:"cors",credentials:"omit",referrerPolicy:"no-referrer",body:text});
 };
 </script><script src="/ui/profile.js"></script>`,
    ),
  );
  servers.slice(0, 4).forEach((s) => s.close());
  child = spawn(contents + "/MacOS/sage-shell", [], {
    detached: true,
    stdio: "ignore",
    env: {
      SAGE_HOME: root + "/home",
      SAGE_UI_DIR: ui,
      SAGE_NO_BROWSER: "1",
      REST_ADDR: rest,
      SAGE_TLS_ADDR: tls,
      SAGE_CMT_RPC_ADDR: "tcp://" + rpc,
      SAGE_CMT_P2P_ADDR: "tcp://" + p2p,
    },
  });
  child.on("error", done.reject);
  child.on("exit", (code) => done.reject(Error("Shell exited: " + code)));
  console.log("Profiling shell PID", child.pid);
  process.once("SIGINT", cancel);
  process.once("SIGTERM", cancel);
  timer = setTimeout(() => done.reject(Error("Native profile timeout")), 45000);
  console.log(await done.promise);
} finally {
  clearTimeout(timer);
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
    if (signal(0)) signal("SIGKILL");
  }
  for (const server of servers) {
    server.close();
    server.closeAllConnections();
  }
  await rm(root, { recursive: true, force: true });
}
