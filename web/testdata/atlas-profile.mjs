// Run from the checkout, without connecting to a running SAGE node.
import { createServer } from "node:http";
import { readFile } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { spawn } from "node:child_process";
import { once } from "node:events";
import { denseScene, fixture } from "./explorer-scene.mjs";

const engine = process.argv[2];
if (!["webkit", "chromium"].includes(engine))
  throw Error("Choose webkit or chromium");
const root = new URL("../", import.meta.url);
const serve = async (req, res) => {
  const { pathname } = new URL(req.url, "http://localhost");
  const send = (type, body) => {
    res.setHeader("content-type", type);
    res.end(body);
  };
  if (pathname === "/") return send("text/html; charset=utf-8", fixture);
  if (pathname === "/v1/dashboard/memory/graph")
    return send("application/json", graph);
  if (
    /^\/ui\/(js\/(vendor\/)?[\w.-]+\.js|css\/[\w.-]+\.css|assets\/brain\.obj)$/.test(
      pathname,
    )
  ) {
    const file = await readFile(new URL("static/" + pathname.slice(4), root));
    return send(
      pathname.endsWith(".js")
        ? "text/javascript"
        : pathname.endsWith(".css")
          ? "text/css"
          : "text/plain",
      file,
    );
  }
  res.writeHead(404).end();
};
let graph;
const server = createServer((req, res) =>
  serve(req, res).catch(() => res.writeHead(500).end()),
);
server.listen(0, "127.0.0.1");
await once(server, "listening");
const url = "http://127.0.0.1:" + server.address().port;
try {
  for (const size of [250, 500]) {
    graph = JSON.stringify(denseScene(size));
    const pageURL = url + "/?size=" + size;
    if (engine === "webkit") {
      const child = spawn(
        "swift",
        ["testdata/explorer.swift", pageURL, "--atlas-profile"],
        { cwd: fileURLToPath(root), stdio: "inherit", timeout: 50000 },
      );
      const [code] = await once(child, "exit");
      if (code !== 0) throw Error("WebKit profile failed");
    } else {
      const { chromium } = await import("@playwright/test");
      const browser = await chromium.launch();
      try {
        const page = await browser.newPage({
          viewport: { width: 1440, height: 960 },
          deviceScaleFactor: 2,
        });
        console.log("Chromium", browser.version());
        page.on("console", (m) => console.log(m.text()));
        await page.addInitScript({
          path: fileURLToPath(new URL("atlas-profile.js", import.meta.url)),
        });
        await page.goto(pageURL);
        await page.waitForFunction(() => window.profileEnd);
        const result = await page.evaluate(() => window.profileEnd);
        if (result !== "PASS") throw Error(result);
      } finally {
        await browser.close();
      }
    }
  }
} finally {
  server.close();
}
