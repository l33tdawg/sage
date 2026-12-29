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

// The dense-scene heartbeat is evidence the page is still responding. It
// does not mean the outstanding map operation has made progress.
export function trackAtlasProgress(now = () => performance.now()) {
  const start = now();
  let phase, last;
  return {
    report(text) {
      last = { text, at: now() };
      if (!/^(heartbeat|visibility) /.test(text)) phase = last;
    },
    describe() {
      const end = now();
      const age = (at) => Math.ceil(end - at) + " ms";
      if (!last) return "no page reports in " + age(start);
      const step = phase
        ? `${phase.text} (${age(phase.at)} ago)`
        : "no workload phase";
      return `phase: ${step}; last report: ${last.text} (${age(last.at)} ago)`;
    },
  };
}

// Serialized into the profiling page. If the receiver disappears during
// teardown, its failed POST must not trigger another unhandledrejection.
export function installAtlasReporter(page, post) {
  page.atlasReport = async (text) => {
    if (text.startsWith("PASS")) return;
    try {
      await post(text);
    } catch {
      // A missing report still fails the runner's original deadline.
      page.console.warn("Atlas report receiver unavailable");
    }
  };
  page.addEventListener("error", (event) =>
    page.atlasReport("FAIL: " + (event.error?.message || event.message || "Page error")),
  );
  page.addEventListener("unhandledrejection", ({ reason }) =>
    page.atlasReport("FAIL: " + (reason?.message || String(reason || "Unhandled rejection"))),
  );
}

// Await socket teardown on every reserved loopback port before spawning the
// shell or daemon. Calling server.close() without waiting can race bind().
export async function closeReservedServers(list) {
  await Promise.all(
    list.map(
      (server) =>
        new Promise((resolve) => {
          server.close(() => resolve());
          server.closeAllConnections?.();
        }),
    ),
  );
}

// Enforce the /result byte cap on streamed bytes rather than requiring a
// Content-Length header, so chunked requests are accepted while oversized
// payloads fail fast instead of being silently dropped.
export async function readBoundedBody(req, maxBytes) {
  const declared = req.headers?.["content-length"];
  if (declared !== undefined) {
    const length = Number(declared);
    if (!Number.isFinite(length) || length < 0 || length >= maxBytes) {
      const error = Error(`Atlas report exceeds ${maxBytes} bytes (${declared})`);
      error.code = "PAYLOAD_TOO_LARGE";
      throw error;
    }
  }
  const chunks = [];
  let total = 0;
  for await (const chunk of req) {
    const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    total += buf.length;
    if (total >= maxBytes) {
      const error = Error(`Atlas report exceeds ${maxBytes} bytes`);
      error.code = "PAYLOAD_TOO_LARGE";
      throw error;
    }
    chunks.push(buf);
  }
  return Buffer.concat(chunks, total).toString("utf8");
}

export function appendBoundedTail(current, chunk, limit = 2048) {
  const combined = current + String(chunk);
  return combined.length > limit ? combined.slice(combined.length - limit) : combined;
}

export async function controlStatus(path, timeoutMs = 1000) {
  const socket = createConnection(path);
  socket.setTimeout(timeoutMs, () => socket.destroy(Error("SSCP timeout")));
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
      reply = await controlStatus(home + "/run/shell-control.sock");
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
      return {
        earliest: last,
        observed: performance.now(),
        generation: reply.instance_generation,
        version: reply.daemon_version,
      };
    }
    if (reply && reply.state !== "starting")
      throw Error("Unexpected startup state");
    last = sent;
    await delay(10);
  }
}

// Serialized into a temporary dashboard entry page. The returning-user
// fixture uses the app's own submission and receipt checks in the first
// launch. No endpoint overrides or production timing hooks.
export async function probe(
  report,
  mode,
  count,
  project,
  contact,
  activity,
  cycles,
) {
  fetch(report, { method: "POST", credentials: "omit", body: "document" });
  const post = (stage, ms, id) =>
    fetch(report, {
      method: "POST",
      credentials: "omit",
      referrerPolicy: "no-referrer",
      body: JSON.stringify({
        stage,
        ms,
        id,
        ...(cycles && { display: [innerWidth, innerHeight, devicePixelRatio] }),
      }),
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
  const title = "Check the December inventory";
  const button = (name, parent = document) =>
    [...parent.querySelectorAll("button")].find(
      (b) => b.textContent.trim() === name,
    );
  let stage = "setup";
  async function seed() {
    const { submitTask } = await import("/ui/js/create-task.js");
    const { taskSnapshot } = await import("/ui/js/memory-evidence.js");
    const { fetchOnboarding } = await import("/ui/js/api.js");
    await wait(() => find('[aria-label="Close setup"]')).then((b) => b.click());
    await wait(() => find('[aria-label="Memory explorer"]') || find(".mx-menu"));
    if (!(await fetchOnboarding()).done) throw Error("setup");
    const ids = new Set();
    async function create(content, domain) {
      stage = "create";
      const result = await submitTask(content, domain);
      if (result.step !== "checking") {
        stage = result.step;
        throw Error(stage);
      }
      stage = "commit";
      for (let i = 0; ; i++) {
        try {
          await taskSnapshot(result.record, true);
          break;
        } catch (err) {
          if (i >= 20) throw err;
          await new Promise((r) => setTimeout(r, 250));
        }
      }
      if (ids.has(result.record.id)) throw Error("Duplicate commitment");
      ids.add(result.record.id);
      return result.record.id;
    }
    // Commit the target first so that a lookup cannot pass by defaulting
    // to the latest task. Never retry a submission on an ambiguous result.
    const id = await create(title, "general");
    const domains = ["operations", "support", "inventory", "planning"];
    for (let i = 1; i < count; i += 5) {
      await Promise.all(
        Array.from({ length: Math.min(5, count - i) }, (_, j) => {
          const n = i + j;
          return create(
            "Review the January forecast for location " + n,
            count === 2 ? "general" : domains[n % domains.length],
          );
        }),
      );
      if (count > 2 && (ids.size % 25 === 1 || ids.size === count))
        await post("committed", ids.size);
    }
    await post("seeded", 0, id);
  }

  async function reopen(id) {
    stage = "home";
    const open = await wait(() => {
      const btn = find('[aria-label="Memory explorer"]');
      if (btn) return btn;
      find(".mx-menu")?.click();
      return null;
    });
    const ctx = CanvasRenderingContext2D.prototype;
    let drawn;
    const original = ctx.drawImage;
    ctx.drawImage = function (...args) {
      const result = original.apply(this, args);
      if (this.canvas.matches(".memory-explorer .mx-map canvas"))
        drawn = this.canvas;
      return result;
    };
    stage = "map";
    const start = performance.now();
    open.click();
    const record = await wait(() => {
      const rows = [...document.querySelectorAll(".mx-list button")];
      const row = rows.find((b) => b.textContent.includes(title));
      stage =
        "map " +
        JSON.stringify({
          rows: rows.length,
          found: !!row,
          canvas: !!find(".mx-map canvas"),
          drawn: !!drawn?.isConnected,
          alert: !!find("[role=alert]"),
          modal: !!find("[aria-modal=true]"),
        });
      if (!drawn?.isConnected || !row || rows.length !== count) return;
      row.scrollIntoView({ block: "nearest" });
      return row;
    });
    stage = "map";
    ctx.drawImage = original;
    await post(stage, performance.now() - start);
    stage = "selection";
    record.click();
    const source = await wait(() => {
      const b = button("View source trail");
      if (b) b.scrollIntoView({ block: "center" });
      return b;
    });
    const began = performance.now();
    stage = "trail";
    source.click();
    const task = await wait(() => {
      const trail = find(".mx-trail[open]");
      if (!trail?.querySelector(".mx-full-record")?.textContent.includes(title))
        return;
      const b = button("Task ownership", trail);
      b?.scrollIntoView({ block: "center" });
      return b;
    });
    stage = "ownership";
    task.click();
    const back = await wait(() => {
      const d = find(".mx-trail[open]");
      return (
        d?.textContent.includes(id) &&
        d.querySelector("dd")?.textContent === "Planned" &&
        button("Back to source trail", d)
      );
    });
    await post(stage, performance.now() - began);
    stage = "back";
    const before = performance.now();
    back.click();
    await wait(
      () =>
        document.activeElement ===
          button("Task ownership", find(".mx-trail")) && document.activeElement,
    );
    await post(stage, performance.now() - before);
  }
  async function setupGuide() {
    stage = "tour";
    const input = await wait(() => find('[data-tour="search"]'));
    const type = (el, value) => {
      el.value = value;
      el.dispatchEvent(new Event("input", { bubbles: true }));
    };
    type(input, "inventory");
    const began = performance.now();
    (await wait(() => button("Quick tour"))).click();
    for (let i = 0; i < 12; i++) {
      const next = await wait(() => find(".mx-tour[open] .mx-primary"));
      if (find("#mx-coach-title").textContent === "Connect an agent") break;
      if (next.textContent.trim() !== "Next") throw Error("Missing setup");
      next.click();
    }
    stage = "open setup";
    (
      await wait(
        () =>
          find(".mx-tour .mx-try")?.textContent.includes("Open setup") &&
          find(".mx-tour .mx-try"),
      )
    ).click();
    const choose = async (selector) => {
      const target = await wait(() => {
        const el = find(selector);
        el?.scrollIntoView({ block: "nearest" });
        return el;
      });
      target.click();
    };
    stage = "local";
    await choose(".mx-setup .setup-choice[data-setup='flow1']");
    stage = "Cursor review";
    await choose(".mx-setup .setup-providers [data-provider='cursor']");
    const folder = await wait(() => find("#setup-project"));
    if (document.activeElement?.textContent !== "Set up Cursor")
      throw Error("review focus");
    type(folder, project);
    stage = "save";
    const connect = await wait(() => button("Connect Cursor"));
    connect.click();
    stage = "receipt";
    await wait(() => {
      const receipt = find(".setup-receipt");
      return (
        receipt === document.activeElement &&
        receipt?.querySelector("code")?.textContent ===
          project + "/.cursor/mcp.json" &&
        receipt.querySelector('[role="status"]') &&
        button("Done")
      );
    });
    if (contact) {
      stage = "first contact";
      const { id } = await fetch(report, {
        method: "POST",
        credentials: "omit",
        referrerPolicy: "no-referrer",
        body: "first",
      }).then((r) => r.json());
      stage = "pending review link";
      button("Review pending registrations").click();
      const link = await wait(() => {
        const el = [...document.querySelectorAll(".mx-pending a")].find(
          (a) => a.querySelector("code")?.textContent === id,
        );
        el?.scrollIntoView({ block: "nearest" });
        return el;
      });
      if (link.hash !== "#/network?review=" + encodeURIComponent(id))
        throw Error("identity");
      link.click();
      stage = "pending agent ID";
      await wait(() => {
        const q = find(".review-queue-only");
        return q?.textContent.includes(id) && q.querySelector("h3");
      });
      if (activity) {
        stage = "approve exact registration";
        const visible = (el) => {
          el?.scrollIntoView({ block: "center" });
          return el;
        };
        const approve = await wait(() =>
          visible(button("Approve & activate", find(".review-queue-only"))),
        );
        if (
          !find("#v23-agent-name-identity")?.textContent.includes(
            " · " + id + ".",
          )
        )
          throw Error("identity");
        approve.click();
        stage = "activity baseline";
        await wait(
          () =>
            find(".mx-registration code")?.textContent === id &&
            visible(find(".mx-registration .mx-contact details")),
        );
        stage = "recall";
        const response = await fetch(report, {
          method: "POST",
          credentials: "omit",
          referrerPolicy: "no-referrer",
          body: "recall",
        }).then((r) => r.json());
        if (response.id !== id) throw Error("identity");
        stage = "later activity";
        (
          await wait(() =>
            visible(button("Check again", find(".mx-registration"))),
          )
        ).click();
        await wait(
          () =>
            find(".mx-registration code")?.textContent === id &&
            find(".mx-registration .mx-contact strong")?.textContent ===
              "New activity recorded" &&
            visible(find(".mx-registration .mx-contact strong")),
        );
      }
      return post("guide", performance.now() - began);
    } else button("Done").click();
    stage = "return";
    await wait(
      () =>
        find('[data-tour="connect"]') === document.activeElement &&
        find('[data-tour="search"]') === input &&
        input.value === "inventory" &&
        document.activeElement,
    );
    await post("guide", performance.now() - began);
  }

  try {
    if (mode === "seed") return await seed();
    if (mode !== "startup") return await reopen(mode);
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
    const open = await wait(() => {
      const btn = find('[aria-label="Memory explorer"]');
      if (btn) return btn;
      find(".mx-menu")?.click();
      return null;
    });
    stage = "explorer";
    const switched = performance.now();
    open.click();
    const domains = await wait(() =>
      [...document.querySelectorAll(".memory-explorer button")].find(
        (b) => b.textContent.trim() === "Browse domains",
      ),
    );
    await post(stage, performance.now() - switched);
    if (project) return await setupGuide();
    for (let i = 0; i < (cycles || 1); i++) {
      stage = "domains";
      // Start each measured action from a visible target on a fresh frame.
      const trigger = cycles
        ? await wait(() => find('[data-tour="domains"]'))
        : domains;
      const action = performance.now();
      trigger.click();
      await wait(
        () =>
          find(".mx-domains[open] input") === document.activeElement &&
          document.activeElement,
      );
      await post(stage, performance.now() - action);
      if (!cycles) return;
      stage = "return";
      const close = await wait(() =>
        button("Close", find(".mx-domains[open]")),
      );
      const before = performance.now();
      close.click();
      await wait(
        () =>
          !find(".mx-domains") && document.activeElement === trigger && trigger,
      );
      await post(stage, performance.now() - before);
    }
  } catch {
    await post(stage, -1);
  }
}
