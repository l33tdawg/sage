// Observe the same local status transition as the shell. Keep this clock
// outside WebKit: only the runner knows when the daemon became renderable.
import { createConnection } from "node:net";
import { setTimeout as delay } from "node:timers/promises";

const request = Buffer.from(
  JSON.stringify({
    control_protocol: 1,
    shell_protocol: 1,
    operation: "status",
  }),
);
const frame = Buffer.alloc(4 + request.length);
frame.writeUInt32BE(request.length);
request.copy(frame, 4);

async function status(path) {
  const socket = createConnection(path);
  socket.setTimeout(1000, () => socket.destroy(Error("SSCP timeout")));
  socket.once("connect", () => socket.write(frame));
  let data = Buffer.alloc(0);
  try {
    for await (const chunk of socket) {
      data = Buffer.concat([data, chunk]);
      if (data.length < 4) continue;
      const length = data.readUInt32BE();
      if (!length || length > 16384) throw Error("Unexpected status size");
      if (data.length >= length + 4)
        return JSON.parse(data.subarray(4, length + 4).toString());
    }
    throw Error("Incomplete status");
  } finally {
    socket.destroy();
  }
}

export async function observeReady(home, origin, start, signal) {
  let last = start;
  while (!signal.aborted) {
    const sent = performance.now();
    let reply;
    try {
      reply = await status(home + "/run/shell-control.sock");
    } catch (e) {
      if (!["ENOENT", "ECONNREFUSED"].includes(e.code)) throw e;
    }
    if (reply && ["ready", "degraded"].includes(reply.state)) {
      if (
        reply.control_protocol !== 1 ||
        reply.api_schema !== 1 ||
        reply.ui_origin !== origin ||
        reply.state !== "ready"
      )
        throw Error("Expected ready daemon on the isolated listener");
      return { earliest: last, observed: performance.now() };
    }
    if (reply && reply.state !== "starting")
      throw Error("Unexpected startup state");
    last = sent;
    await delay(10);
  }
}

// Serialized into a temporary dashboard entry page. No application imports,
// endpoint overrides, or production timing hooks.
export async function probe(report) {
  const post = (stage, ms) =>
    fetch(report, {
      method: "POST",
      credentials: "omit",
      referrerPolicy: "no-referrer",
      body: JSON.stringify({ stage, ms }),
    }).then((r) => {
      if (!r.ok) throw Error("report");
    });
  const frame = () => new Promise((resolve) => requestAnimationFrame(resolve));
  const find = (selector) => document.querySelector(selector);
  async function wait(check) {
    const end = performance.now() + 10000;
    do {
      await frame();
      const el = check();
      if (!el || el.disabled || document.hidden) continue;
      const b = el.getBoundingClientRect();
      if (
        b.width &&
        b.height &&
        el.contains(
          document.elementFromPoint(b.left + b.width / 2, b.top + b.height / 2),
        )
      )
        return el;
    } while (performance.now() < end);
    throw Error("timeout");
  }
  let stage = "setup";
  try {
    const start = await wait(() => find(".onboarding-choice"));
    if (!start.textContent.includes("Start my own SAGE")) throw Error("setup");
    const clicked = performance.now();
    start.click();
    await wait(
      () =>
        find("#onboarding-title")?.textContent === "Smart search" &&
        find('[aria-label="Close setup"]'),
    );
    await post(stage, performance.now() - clicked);
    stage = "home";
    find('[aria-label="Close setup"]').click();
    const open = await wait(() => find(".mx-switch"));
    if (open.textContent.trim() !== "Try v12") throw Error("home");
    stage = "explorer";
    const switched = performance.now();
    open.click();
    const domains = await wait(() =>
      [...document.querySelectorAll(".memory-explorer button")].find(
        (b) => b.textContent.trim() === "Browse domains",
      ),
    );
    await post(stage, performance.now() - switched);
    stage = "domains";
    const action = performance.now();
    domains.click();
    await wait(
      () =>
        find(".mx-domains[open] input") === document.activeElement &&
        document.activeElement,
    );
    await post(stage, performance.now() - action);
  } catch {
    await post(stage, -1);
  }
}
