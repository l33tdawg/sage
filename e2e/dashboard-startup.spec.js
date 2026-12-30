import { test, expect } from "@playwright/test";
import { graph } from "../web/testdata/explorer-scene.mjs";

async function open(page, hash, onboarding, check, allowGuide = false, health = null) {
  await page.addInitScript((allowGuide) => {
    if (!allowGuide) localStorage.setItem("sage-help-dismissed", "1");
    window.homeMounts = 0;
    new MutationObserver((records) => {
      for (const record of records)
        for (const node of record.addedNodes)
          if (node.matches?.(".mrib")) window.homeMounts++;
    }).observe(document, { childList: true, subtree: true });
  }, allowGuide);
  await page.route("**/*", (route) => {
    const { pathname } = new URL(route.request().url());
    if (pathname.startsWith("/ui/"))
      return route.fulfill({
        path: "web/static/" + (pathname.slice(4) || "index.html"),
      });
    const json = (value) => route.fulfill({ json: value });
    switch (pathname) {
      case "/v1/dashboard/auth/check":
        return check
          ? check(route)
          : json({ auth_required: false, authenticated: true });
      case "/v1/dashboard/settings/onboarding":
        return route.request().method() === "GET"
          ? onboarding(route)
          : json({});
      case "/v1/dashboard/health":
        return health ? json(health) : route.abort();
      case "/v1/dashboard/stats":
        return json({ total_memories: 0, by_domain: {} });
      case "/v1/dashboard/memory/graph":
        return json(graph);
      default:
        return route.abort();
    }
  });
  await page.goto("http://startup.test/ui/" + hash, {
    waitUntil: "domcontentloaded",
  });
}

test("setup pauses the uptime display and closing it restores elapsed time", async ({ page }) => {
  await page.clock.install();
  await open(page, "", r => r.fulfill({ json: { done: false } }), null, false, { uptime: "1h0m0s" });
  const close = page.getByRole("button", { name: "Close setup" });
  const uptime = page.locator(".health-bar .health-item").filter({ hasText: "uptime" });
  await expect(close).toBeVisible();
  await expect(uptime).toContainText("01:00:00");
  await page.clock.fastForward(6000);
  await expect(uptime).toContainText("01:00:00");
  await close.click();
  await expect(uptime).toContainText(/01:00:0[67]/);
  await page.clock.fastForward(3000);
  await expect(uptime).toContainText(/01:00:(09|10)/);
});

test("first setup leaves Home dormant until the wizard closes", async ({
  page,
}) => {
  const renderer = [];
  page.on("request", r => {
    if (new URL(r.url()).pathname.endsWith("/sage-graph.bundle.js")) renderer.push(r.url());
  });
  await open(page, "#/brain", (route) => route.fulfill({ json: { done: false } }));
  const close = page.getByRole("button", { name: "Close setup" });
  await expect(close).toBeVisible();
  expect(await page.evaluate(() => window.homeMounts)).toBe(0);
  expect(renderer).toHaveLength(0);
  await close.click();
  await expect(page.locator(".mrib")).toBeVisible();
  expect(renderer).toHaveLength(1);
  expect(await page.evaluate(() => window.homeMounts)).toBe(1);
});

test("a failed renderer leaves Home navigation and Explorer usable", async ({ page }) => {
  await open(page, "#/brain", r => r.fulfill({ json: { done: false } }));
  await page.route("**/vendor/sage-graph.bundle.js*", route => route.abort());
  await page.getByRole("button", { name: "Close setup" }).click();
  const alert = page.locator(".brain-empty-overlay[role=alert]");
  await expect(alert).toContainText("Memory view temporarily unavailable");
  await expect(alert.getByRole("button", { name: "Reload CEREBRUM" })).toBeVisible();
  await page.getByRole("button", { name: "Memory explorer" }).press("Enter");
  await expect(page.getByLabel("Search loaded memories")).toBeEditable();
});

test("Home starts the first graph with the latest domain selected during loading", async ({ page }) => {
  await open(page, "#/settings", r => r.fulfill({ json: { done: true } }));
  const loading = Promise.withResolvers();
  await page.route("**/vendor/sage-graph.bundle.js*", route => loading.resolve(route));
  await page.route("**/dashboard/stats", route => route.fulfill({
    json: { total_memories: 3, by_domain: { "one.team": 1, "two.team": 2 } },
  }));
  const filters = [];
  await page.route("**/dashboard/memory/graph?**", route => {
    filters.push(new URL(route.request().url()).searchParams.get("domain"));
    return route.fulfill({ json: graph });
  });
  await page.goto("http://startup.test/ui/#/brain");
  const inventory = page.locator(".brain-domain-inventory");
  await inventory.getByRole("button", { name: /one\.team/ }).click();
  await inventory.getByRole("button", { name: /two\.team/ }).click();
  expect(filters).toEqual([]);
  await (await loading.promise).fulfill({ path: "web/static/js/vendor/sage-graph.bundle.js" });
  await expect.poll(() => filters).toEqual(["two.team"]);
  await expect(inventory.getByRole("button", { name: /two\.team/ })).toHaveAttribute("aria-pressed", "true");
});

async function holdHomeRenderer(page, total) {
  await page.setViewportSize({ width: 720, height: 520 });
  await page.clock.install();
  await open(page, "#/settings", r => r.fulfill({ json: { done: true } }));
  const loading = Promise.withResolvers();
  await page.route("**/vendor/sage-graph.bundle.js*", route => loading.resolve(route));
  await page.route("**/dashboard/stats", route => route.fulfill({
    json: { total_memories: total, by_domain: total ? { alpha: 1, beta: 1 } : {} },
  }));
  await page.goto("http://startup.test/ui/#/brain");
  const request = await loading.promise;
  return () => request.fulfill({ path: "web/static/js/vendor/sage-graph.bundle.js" });
}

test("Home keeps a focused Import action throughout a renderer timeout", async ({ page }) => {
  const release = await holdHomeRenderer(page, 0);
  const action = page.getByRole("button", { name: "Import memories", exact: true });
  await action.focus();
  await page.clock.fastForward(10001);
  await expect(page.getByRole("button", { name: "Reload CEREBRUM" })).toBeVisible();
  await expect(action).toBeFocused();
  await release();
  await expect(page.locator(".mrib")).toBeVisible();
  await expect(action).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page).toHaveURL(/#\/import$/);
});

for (const moved of [false, true]) {
  test("late graph after timeout " + (moved ? "respects the new focus" : "returns focus from Reload to graph controls"), async ({ page }) => {
    const release = await holdHomeRenderer(page, 2);
    const sharing = page.getByRole("button", { name: /Manage sharing/ });
    await expect(sharing).toBeVisible();
    await page.clock.fastForward(10001);
    const reload = page.getByRole("button", { name: "Reload CEREBRUM" });
    await reload.focus();
    if (moved) await sharing.focus();
    await release();
    await expect(reload).toHaveCount(0);
    const target = moved ? sharing : page.locator(".mrib .b-rot");
    await expect(target).toBeFocused();
    await expect(target).toBeInViewport({ ratio: 1 });
  });
}

test("leaving Connectome cancels its retry and clears the old memory filter", async ({ page }) => {
  const release = await holdHomeRenderer(page, 2);
  const inventory = page.locator(".brain-domain-inventory");
  const filter = inventory.getByRole("button", { name: /alpha/ });
  const toggle = page.getByRole("button", { name: "Connectome view" });
  const reads = [];
  await page.route("**/dashboard/memory/graph?**", route => { reads.push(route); });
  await page.route("**/dashboard/network/synapses**", route => route.fulfill({ status: 503, json: {} }));
  await filter.press("Enter");
  await release();
  await expect.poll(() => reads.length).toBe(1);
  expect(new URL(reads[0].request().url()).searchParams.get("domain")).toBe("alpha");
  await toggle.press("Enter");
  await expect(page.locator(".mrib .boot")).toContainText("UNAVAILABLE");
  await expect(inventory).toBeHidden();
  await toggle.press("Enter");
  await expect.poll(() => reads.length).toBe(2);
  expect(new URL(reads[1].request().url()).searchParams.has("domain")).toBe(false);
  await expect(page.locator(".mrib .boot")).toContainText("LOADING MEMORY GRAPH");
  await inventory.getByRole("button", { name: "Show domain sources" }).click();
  await expect(filter).toHaveAttribute("aria-pressed", "false");
  await expect(inventory.getByText("Show whole brain")).toHaveCount(0);
  await page.clock.fastForward(2500);
  await reads[1].fulfill({ status: 503, json: {} });
  await expect(page.locator(".brain-empty-overlay")).toContainText("temporarily unavailable");
  expect(reads).toHaveLength(2);
  await reads[0].fulfill({ json: graph });
});

for (const pending of [true, false]) {
  test("a failed domain read never displays the " + (pending ? "delayed" : "rendered") + " previous domain", async ({ page }) => {
    const release = await holdHomeRenderer(page, 2);
    const inventory = page.locator(".brain-domain-inventory");
    const alpha = Promise.withResolvers();
    const beta = Promise.withResolvers();
    const snapshot = domain => ({
      nodes: [{ id: domain, domain, content: domain, status: "committed" }], edges: [], total: 1,
    });
    await page.route("**/dashboard/memory/graph?**", route => {
      const domain = new URL(route.request().url()).searchParams.get("domain");
      if (domain === "alpha") return alpha.resolve(route);
      if (domain === "beta") return beta.resolve(route);
      return route.fulfill({ json: graph });
    });
    await release();
    await expect(page.locator(".mrib-graph canvas")).toBeVisible();
    const flag = page.locator(".mrib .flag");
    await inventory.getByRole("button", { name: "Show domain sources" }).click();
    await inventory.getByRole("button", { name: /alpha/ }).press("Enter");
    const first = await alpha.promise;
    if (!pending) {
      await first.fulfill({ json: snapshot("alpha") });
      await expect(flag).toContainText("alpha · showing 1");
    }
    const selected = inventory.getByRole("button", { name: /beta/ });
    await selected.press("Enter");
    if (pending) await first.fulfill({ json: snapshot("alpha") });
    const second = await beta.promise;
    await second.fulfill({ status: 503, json: {} });
    await expect(page.locator(".brain-empty-overlay")).toContainText("temporarily unavailable");
    await expect(selected).toHaveAttribute("aria-pressed", "true");
    await expect(flag).not.toContainText("showing 1");
    await expect(page.locator(".mrib .nn")).not.toHaveText("1");
    await page.unroute("**/dashboard/memory/graph?**");
    await page.route("**/dashboard/memory/graph?**", route => route.fulfill({ json: snapshot("beta") }));
    await page.clock.fastForward(2200);
    await expect(flag).toContainText("beta · showing 1");
    await expect(page.locator(".brain-empty-overlay")).toHaveCount(0);
  });
}

test("a partial graph setup still clears the old graph when access changes", async ({ page }) => {
  await page.addInitScript(() => {
    window.EventSource = class extends EventTarget {
      constructor() { super(); window.stream = this; }
      close() {}
    };
    const observe = ResizeObserver.prototype.observe;
    ResizeObserver.prototype.observe = function (element, ...args) {
      if (!window.failedLayout && element.classList.contains("mrib-graph")) {
        window.failedLayout = true;
        throw new Error("Simulated optional observer failure");
      }
      return observe.call(this, element, ...args);
    };
  });
  const release = await holdHomeRenderer(page, 2);
  await release();
  await expect.poll(() => page.evaluate(() => window.failedLayout)).toBe(true);
  const count = page.locator(".mrib .nn");
  await expect(count).toHaveText(String(graph.nodes.length));
  const canvas = await page.locator(".mrib-graph canvas").elementHandle();
  const refetch = Promise.withResolvers();
  await page.route("**/dashboard/memory/graph?**", route => refetch.resolve(route));
  await page.evaluate(() => window.stream.dispatchEvent(new MessageEvent("access", { data: "{}" })));
  const fresh = await refetch.promise;
  await expect(count).toHaveText("—");
  await fresh.fulfill({ status: 503, json: {} });
  await expect(page.locator(".brain-empty-overlay")).toContainText("temporarily unavailable");
  await expect(count).toHaveText("—");
  await page.route("**/dashboard/memory/graph?**", route => route.fulfill({ json: { nodes: [], edges: [] } }));
  await page.clock.fastForward(2200);
  await expect(count).toHaveText("0");
  expect(await canvas.evaluate(el => el.isConnected)).toBe(true);
});

test("a failed first graph draw cannot report ready or leave an extra canvas", async ({ page }) => {
  await page.clock.install();
  await page.addInitScript(() => {
    window.graphStates = [];
    document.addEventListener("sage:mri-graph-availability", event => {
      window.graphStates.push(event.detail.state);
    }, true);
  });
  await open(page, "#/settings", r => r.fulfill({ json: { done: true } }));
  await page.route("**/ui/js/vendor/sage-graph.bundle.js", route => route.fulfill({
    contentType: "text/javascript",
    body: `
      import { ForceGraph3D as create } from "./sage-graph.bundle.js?original";
      export { THREE, UnrealBloomPass } from "./sage-graph.bundle.js?original";
      let first = true;
      export const ForceGraph3D = options => element => {
        const graph = create(options)(element);
        if (first) {
          first = false;
          const original = graph.graphData;
          graph.graphData = function (...args) {
            if (args.length) throw new Error("Simulated first draw failure");
            return original.apply(this, args);
          };
        }
        return graph;
      };
    `,
  }));
  await page.goto("http://startup.test/ui/#/brain");
  await expect(page.locator(".brain-empty-overlay")).toContainText("temporarily unavailable");
  expect(await page.evaluate(() => window.graphStates)).not.toContain("ready");
  await expect(page.locator(".mrib-graph canvas")).toHaveCount(0);
  await page.clock.fastForward(2200);
  await expect(page.locator(".mrib-graph canvas")).toHaveCount(1);
  await expect(page.locator(".mrib .nn")).toHaveText(String(graph.nodes.length));
  await expect.poll(() => page.evaluate(() => window.graphStates.at(-1))).toBe("ready");
});

test("zoomed Home keeps graph failure and mode controls in reach", async ({ page }) => {
  await page.addInitScript(() => localStorage.setItem("sage-text-size", "large"));
  const release = await holdHomeRenderer(page, 2);
  await page.setViewportSize({ width: 360, height: 260 });
  await page.clock.fastForward(10001);

  async function focusedAndReachable(control) {
    await expect(control).toBeFocused();
    await expect(control).toBeInViewport({ ratio: 1 });
    await expect.poll(() => control.evaluate(el => {
      const { x, y, width, height } = el.getBoundingClientRect();
      return el.contains(document.elementFromPoint(x + width / 2, y + height / 2));
    })).toBe(true);
  }

  const reload = page.getByRole("button", { name: "Reload CEREBRUM" });
  await reload.focus();
  await focusedAndReachable(reload);
  await expect(page.locator(".brain-empty-overlay .empty-state-headline")).toBeInViewport({ ratio: 1 });
  await release();
  const controls = page.locator(".mrib .hud");
  await focusedAndReachable(controls.locator(".b-rot"));
  for (const button of [".b-flow", ".b-typed", ".b-mode"]) {
    await page.keyboard.press("Tab");
    await focusedAndReachable(controls.locator(button));
  }
  const toggle = controls.locator(".b-mode");
  for (const pressed of ["true", "false"]) {
    await page.keyboard.press("Enter");
    await expect(toggle).toHaveAttribute("aria-pressed", pressed);
    await focusedAndReachable(toggle);
  }
});

test("leaving Home while its renderer loads does not start a hidden graph", async ({ page }) => {
  await open(page, "#/settings", r => r.fulfill({ json: { done: true } }));
  const loading = Promise.withResolvers();
  await page.route("**/ui/js/mri-brain.js*", route => loading.resolve(route));
  const reads = [];
  page.on("request", r => {
    if (new URL(r.url()).pathname === "/v1/dashboard/memory/graph") reads.push(r.url());
  });
  await page.goto("http://startup.test/ui/#/brain");
  const request = await loading.promise;
  await page.getByRole("button", { name: /^Settings -/ }).click();
  await expect(page.getByRole("button", { name: "Maintenance" })).toBeVisible();
  await request.fulfill({ path: "web/static/js/mri-brain.js" });
  // Wait for that exact module to finish evaluating, even in slow WebKit.
  await page.evaluate(async url => { await import(url); }, request.request().url());
  expect(reads).toEqual([]);
  await page.goto("http://startup.test/ui/#/brain");
  await expect(page.locator(".mrib")).toBeVisible();
  await expect.poll(() => reads.length).toBe(1);
});

test("compact Home and the first tour step leave their actions in view", async ({ page }) => {
  await page.setViewportSize({ width: 720, height: 520 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await open(page, "#/brain", (r) => r.fulfill({ json: { done: true } }));
  const card = page.locator(".brain-empty-overlay .empty-state");
  await expect(card.getByRole("button", { name: "Import memories" })).toBeInViewport({ ratio: 1 });
  const bounds = (locator) => locator.evaluate(el => {
    const { left, top, right, bottom } = el.getBoundingClientRect();
    return { left, top, right, bottom };
  });
  const domains = await bounds(page.locator(".brain-domain-inventory"));
  const notice = await bounds(card);
  const hud = await bounds(page.locator(".mrib .hud"));
  expect(domains.right).toBeLessThanOrEqual(notice.left);
  expect(Math.max(domains.bottom, notice.bottom)).toBeLessThanOrEqual(hud.top);
  expect(hud.right).toBeLessThanOrEqual(720);
  await page.getByRole("button", { name: "Menu", exact: true }).click();
  await page.getByRole("button", { name: "Memory explorer" }).click();
  await page.getByRole("button", { name: "Quick tour" }).click();
  const next = page.getByRole("dialog").getByRole("button", { name: "Next", exact: true });
  await expect(next).toBeInViewport({ ratio: 1 });
  await next.click();
  await expect(page.locator(".mx-coach")).toContainText("2 of");
});

test("resizing Chain Activity leaves Home and Import usable at large text", async ({ page }) => {
  await page.setViewportSize({ width: 1180, height: 800 });
  await open(page, "#/brain", (r) => r.fulfill({ json: { done: true } }));
  await page.getByRole("button", { name: "Large text" }).click();
  await page.locator(".chain-activity-toggle").click();
  const splitter = page.getByRole("separator", { name: "Resize Chain Activity" });
  const height = () => page.locator(".chain-activity-log").evaluate(el => el.clientHeight);
  const initial = await height();
  await splitter.press("ArrowDown");
  await expect.poll(height).toBeGreaterThan(initial);
  await splitter.press("ArrowUp");
  await expect.poll(height).toBe(initial);

  await page.setViewportSize({ width: 720, height: 520 });
  const action = page.getByRole("button", { name: "Import memories", exact: true });
  await expect(action).toBeInViewport({ ratio: 1 });
  // Wider fallback fonts wrap the hint onto another line on some platforms.
  // Assert the full button fits before Playwright can scroll it into view.
  await page.addStyleTag({ content: ".brain-empty-overlay { font-family: monospace }" });
  await expect(action).toBeInViewport({ ratio: 1 });
  await page.getByRole("button", { name: "Hide domain sources" }).click({ trial: true });
  await action.click();
  const imports = page.locator(".import-page");
  await expect(imports).toBeVisible();
  expect(await imports.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
  await imports.locator(".import-guides-disclosure summary").click();
  const instructions = imports.locator(".provider-card").filter({ hasText: "Grok" });
  await instructions.scrollIntoViewIfNeeded();
  expect(await instructions.evaluate(el => {
    const { left, right } = el.getBoundingClientRect();
    return left >= 0 && right <= innerWidth;
  })).toBe(true);
});

async function homeImport(page, progressID = "this-file") {
  await page.setViewportSize({ width: 720, height: 520 });
  await page.addInitScript(() => {
    localStorage.setItem("sage-text-size", "large");
    window.EventSource = class extends EventTarget {
      constructor() {
        super();
        window.stream = this;
        setTimeout(() => this.onopen?.(), 0);
      }
      close() {}
    };
  });
  await open(page, "#/brain", (route) => route.fulfill({ json: { done: true } }));
  await page.getByRole("button", { name: "Import memories", exact: true }).click();
  await page.route("**/import/preview", route => route.fulfill({ json: {
    import_id: "one-use", ...(progressID && { progress_id: progressID }),
    source: "markdown", total: 1, previews: [{ domain: "work", content: "Example" }],
  } }));
  const emit = (name, data, fields = {}) => page.evaluate(({ name, data, fields }) => {
    window.stream.dispatchEvent(new MessageEvent(name, { data: JSON.stringify({ ...fields, type: name, data }) }));
  }, { name, data, fields });
  const button = name => page.getByRole("button", { name, exact: true });
  const scan = async (filename = "notes.md") => {
    const chooser = page.waitForEvent("filechooser");
    await button("Choose file").press("Enter");
    await (await chooser).setFiles({ name: filename, mimeType: "text/markdown", buffer: Buffer.from("Example") });
    await button("Scan File").press("Enter");
    await expect(page.getByRole("region", { name: "Review import" })).toBeFocused();
  };
  return { button, scan, emit };
}

test("Home import accepts only its own progress and waits for a receipt", async ({ page }) => {
  const { button, scan, emit } = await homeImport(page);
  const confirm = Promise.withResolvers();
  await page.route("**/import/confirm", route => confirm.resolve(route));
  await scan();
  const complete = { phase: "complete", total: 1, current: 1, imported: 1, skipped: 0 };
  await emit("import", { ...complete, progress_id: "other-file" });
  await page.keyboard.press("Tab");
  await expect(button("Confirm Import (1)")).toBeFocused();
  await page.keyboard.press("Enter");
  const pending = await confirm.promise;
  expect(pending.request().postDataJSON()).toEqual({ import_id: "one-use" });
  await emit("import", { ...complete, progress_id: "this-file" });
  await expect(page.locator(".import-progress-count")).toHaveText("1 / 1");
  await expect(page.locator(".import-results")).toHaveCount(0);
  await pending.abort();
  await expect(page.locator(".import-error")).toContainText("Check the library");
  await emit("import", { ...complete, progress_id: "this-file" });
  await expect(page.locator(".import-results")).toHaveCount(0);
  await expect(button("Confirm Import (1)")).toHaveCount(0);
  await expect(button("Scan File")).toBeEnabled();
});

test("Home verifies the submission breakdown before announcing an import", async ({ page }) => {
  const { scan, button } = await homeImport(page);
  const receipt = { source: "markdown", progress_id: "this-file", imported: 1, skipped: 0 };
  const outcomes = { local: 0, committed: 0, proposed: 1, other: 0, rejected: 0, unknown: 0 };
  const replies = [
    { ...receipt, progress_id: "different" },
    { ...receipt, outcomes: { ...outcomes, committed: 1 } },
    { ...receipt, outcomes },
  ];
  await page.route("**/import/confirm", route => route.fulfill({ json: replies.shift() }));
  await scan();
  for (let i = 0; i < 2; i++) {
    await button("Confirm Import (1)").press("Enter");
    await expect(page.locator(".import-error")).toContainText("Check the library");
    await expect(page.locator(".import-results")).toHaveCount(0);
    await button("Scan File").press("Enter");
  }
  await button("Confirm Import (1)").press("Enter");
  const results = page.getByRole("region", { name: "Import results" });
  await expect(results).toContainText("Awaiting a vote");
  await expect(results).not.toContainText("Committed");
});

test("Home import keeps restored task IDs and long labels readable at large text", async ({ page }) => {
  const { scan, button } = await homeImport(page);
  await page.setViewportSize({ width: 390, height: 520 });
  const link = { file_id: "A".repeat(128), observation_id: "b".repeat(32), content_hash: "c".repeat(64) };
  await page.route("**/import/preview", route => route.fulfill({ json: {
    import_id: "one-use", source: "sage-backup", progress_id: "this-file", total: 1,
    restore: { facts: 0, inferences: 0, observations: 1, tasks_as_observations: 1 },
    previews: [{ domain: "work".repeat(30), content: "Check invoices" }],
  } }));
  await page.route("**/import/confirm", route => route.fulfill({ json: {
    source: "sage-backup", progress_id: "this-file", imported: 1, skipped: 0,
    task_restores: [link],
    errors: ["Skipped blank items.", "Earlier warnings. ".repeat(30)],
    outcomes: { local: 0, committed: 0, proposed: 1, other: 0, rejected: 0, unknown: 0 },
  } }));
  await scan("a".repeat(150) + ".jsonl");
  const main = page.getByRole("region", { name: "Import memories" });
  // A fast scan can finish before the file area and card finish animating.
  const settled = () => main.evaluate(async el => {
    const animations = el.getAnimations({ subtree: true }).filter(a => a.effect.getTiming().iterations !== Infinity);
    await Promise.allSettled(animations.map(a => a.finished));
  });
  await settled();
  const header = page.locator(".import-preview-header");
  await expect(header).toBeInViewport({ ratio: 1 });
  await page.setViewportSize({ width: 720, height: 520 });
  await expect(header).toBeInViewport({ ratio: 1 });
  await page.setViewportSize({ width: 390, height: 520 });
  await expect(header).toBeInViewport({ ratio: 1 });
  // Widening the window after scrolling down must not jump back to the top.
  await main.evaluate(el => el.scrollBy(0, 190));
  await expect(header).not.toBeInViewport();
  await page.setViewportSize({ width: 400, height: 520 });
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  await expect(header).not.toBeInViewport();
  await page.setViewportSize({ width: 390, height: 520 });
  const fits = el => el.scrollWidth <= el.clientWidth;
  expect(await main.evaluate(fits)).toBe(true);
  expect(await page.locator(".import-preview-samples").evaluate(fits)).toBe(true);
  await button("Confirm Import (1)").press("Enter");
  await settled();
  await expect(page.locator(".import-results-header")).toBeInViewport({ ratio: 1 });
  await expect(page.getByText("Awaiting a vote", { exact: true })).toBeInViewport({ ratio: 1 });
  const receipt = page.locator(".mi-task-ids");
  await receipt.locator("summary").press("Enter");
  await expect(receipt.locator("dd")).toHaveText([link.file_id, link.observation_id]);
  await expect(button("Check restored memory 1")).toBeVisible();
  expect(await receipt.evaluate(fits)).toBe(true);
  expect(await main.evaluate(fits)).toBe(true);
});

test("Home import keeps focused actions visible through reflow until the reader scrolls away", async ({ page }) => {
  const { scan, button } = await homeImport(page);
  await page.setViewportSize({ width: 720, height: 760 });
  await page.route("**/import/preview", route => route.fulfill({ json: {
    import_id: "one-use", source: "sage-backup", progress_id: "this-file", total: 2,
    restore: { facts: 1, inferences: 0, observations: 1, tasks_as_observations: 1 },
    errors: [
      "Skipped 12 blank backup record(s).",
      "Synchronized copies stayed in the file. To recover them, sync with that network or restore the full node.",
      "Skipped one forgotten record. Forgotten memories stay forgotten.",
    ],
    previews: [{ domain: "work", content: "Check invoices" }, { domain: "work", content: "Pay by Friday" }],
  } }));
  await scan("a".repeat(150) + ".jsonl");
  const confirm = button("Confirm Import (2)");
  // Pass the notes disclosure and its scrollable region using the keyboard.
  for (let i = 0; i < 4 && !await confirm.evaluate(el => el === document.activeElement); i++) {
    await page.keyboard.press("Tab");
  }
  const main = page.getByRole("region", { name: "Import memories" });
  const ringVisible = el => {
    const view = el.closest(".import-page").getBoundingClientRect();
    const rect = el.getBoundingClientRect();
    return rect.top >= view.top + 2 && rect.bottom <= view.bottom - 2;
  };
  await expect(confirm).toBeFocused();
  await expect(confirm).toBeInViewport({ ratio: 1 });
  await page.setViewportSize({ width: 720, height: 520 });
  await expect(confirm).toBeInViewport({ ratio: 1 });
  await expect(confirm).toBeFocused();
  await expect.poll(() => confirm.evaluate(ringVisible)).toBe(true);
  await main.evaluate(el => el.scrollBy(0, -240));
  await expect(confirm).not.toBeInViewport();
  await page.setViewportSize({ width: 730, height: 520 });
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  await expect(confirm).not.toBeInViewport();
  await page.keyboard.press("Tab");
  await expect(button("Cancel")).toBeFocused();
  await page.setViewportSize({ width: 390, height: 520 });
  await expect(button("Cancel")).toBeInViewport({ ratio: 1 });
  await page.keyboard.press("Enter");
  await expect(button("Scan File")).toBeFocused();
});

test("Home import shows why a batch stopped before earlier review notes", async ({ page }) => {
  const { scan, button } = await homeImport(page);
  await page.setViewportSize({ width: 390, height: 520 });
  const warnings = Array.from({ length: 12 }, (_, i) => "Skipped preview item " + (i + 1) + ".");
  const stopped = "Import stopped: the signing key is waiting for confirmation. Check earlier records before retrying.";
  await page.route("**/import/confirm", route => route.fulfill({ json: {
    source: "markdown", progress_id: "this-file", imported: 0, skipped: 1,
    errors: [...warnings, stopped],
    outcomes: { local: 0, committed: 0, proposed: 0, other: 0, rejected: 0, unknown: 0 },
  } }));
  await scan();
  await button("Confirm Import (1)").press("Enter");
  const notes = page.getByRole("region", { name: "Review notes" });
  await expect(notes.locator("p").first()).toHaveText(stopped);
  await expect(page.locator(".import-results-header")).toBeInViewport({ ratio: 1 });
  await expect(page.getByText("Skipped or not attempted")).toBeVisible();
  await button("Show more notes").press("Enter");
  await expect(notes.locator("p")).toHaveText([stopped, ...warnings.reverse()]);
  expect(await notes.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
});

for (const width of [720, 390]) {
  test(`Home import reads paged notes, samples and restored task IDs by keyboard at ${width}px`, async ({ page }) => {
    const { scan, button } = await homeImport(page);
    await page.setViewportSize({ width, height: 520 });
    const errors = Array.from({ length: 22 }, (_, i) => `Skipped item ${i + 1}: the record was empty.`);
    const previews = Array.from({ length: 10 }, (_, i) => ({
      domain: "work", content: "Sample " + (i + 1) + ": " + "A longer memory. ".repeat(6),
    }));
    const tasks = Array.from({ length: 21 }, (_, i) => ({
      file_id: "task-" + (i + 1), observation_id: String(i + 1).padStart(32, "0"), content_hash: "c".repeat(64),
    }));
    const shared = { source: "sage-backup", progress_id: "this-file", errors };
    await page.route("**/import/preview", route => route.fulfill({ json: {
      ...shared, import_id: "one-use", total: 21, previews,
      restore: { facts: 0, inferences: 0, observations: 21, tasks_as_observations: 21 },
    } }));
    await page.route("**/import/confirm", route => route.fulfill({ json: {
      ...shared, imported: 21, skipped: 0, task_restores: tasks,
      outcomes: { local: 21, committed: 0, proposed: 0, other: 0, rejected: 0, unknown: 0 },
    } }));
    await scan("backup.jsonl");

    const tab = () => page.keyboard.press("Tab");
    const enter = () => page.keyboard.press("Enter");
    const readNotes = async () => {
      const notes = page.getByRole("region", { name: "Review notes" });
      await tab(); // Disclosure
      await tab();
      await expect(notes).toBeFocused();
      for (const start of [10, 20]) {
        await tab();
        await expect(button("Show more notes")).toBeFocused();
        await enter();
        const firstNew = notes.locator("p").nth(start);
        await expect(firstNew).toBeFocused();
        await expect(firstNew).toBeInViewport({ ratio: 1 });
      }
      await tab();
      // WebKit may also stop on the scroll region when leaving its last child.
      if (await notes.evaluate(el => el === document.activeElement)) await tab();
    };

    await readNotes();
    const samples = page.getByRole("region", { name: "Memory samples" });
    await expect(samples).toBeFocused();
    const last = samples.getByText(/^Sample 10:/);
    await expect(last).not.toBeInViewport();
    await page.keyboard.press("End");
    await expect(last).toBeInViewport({ ratio: 1 });
    await tab();
    await expect(button("Confirm Import (21)")).toBeFocused();
    await enter();
    await expect(page.getByRole("region", { name: "Import results" })).toBeFocused();
    await tab();
    await expect(page.locator(".mi-task-ids summary")).toBeFocused();
    await enter();
    await button("Check restored memory 20").press("Tab");
    await expect(button("Show more task IDs")).toBeFocused();
    await enter();
    const next = page.getByText("task-21", { exact: true });
    await expect(page.locator(".mi-task-ids :focus")).toContainText("task-21");
    await expect(next).toBeInViewport({ ratio: 1 });
    await tab();
    await expect(button("Check restored memory 21")).toBeFocused();
    await readNotes();
    await expect(button("View in Brain")).toBeFocused();
  });
}

test("Home import brings document guidance into view and respects later focus changes", async ({ page }) => {
  const { scan, button } = await homeImport(page);
  await page.setViewportSize({ width: 390, height: 520 });
  await scan();
  await button("Cancel").press("Enter");
  await page.route("**/import/preview", route => route.fulfill({ status: 422, json: {
    error: "unstructured_document", suggestion: "Choose a file of memories instead.",
  } }), { times: 1 });
  await button("Scan File").press("Enter");
  const guidance = page.getByRole("region", { name: "Import guidance" });
  await expect(guidance).toBeFocused();
  await expect(guidance.getByRole("heading")).toBeInViewport({ ratio: 1 });

  const delayed = Promise.withResolvers();
  await page.route("**/import/preview", route => delayed.resolve(route), { times: 1 });
  await button("Scan File").press("Enter");
  const pending = await delayed.promise;
  const activity = page.locator(".chain-activity-toggle");
  await activity.focus();
  await pending.fulfill({ status: 400, json: { error: "Can't read this file" } });
  await expect(page.locator(".import-error")).toContainText("Can't read this file");
  await expect(activity).toBeFocused();
});

test("Home import drops expired previews and works without progress IDs", async ({ page }) => {
  const { button, scan } = await homeImport(page, null);
  let calls = 0;
  await page.route("**/import/confirm", route => ++calls === 1
    ? route.fulfill({ status: 410, json: { error: "preview expired" } })
    : route.fulfill({ json: { source: "markdown", imported: 1, skipped: 0 } }));
  await scan();
  await button("Cancel").press("Enter");
  await expect(button("Scan File")).toBeFocused();
  await button("Scan File").press("Enter");
  await button("Confirm Import (1)").press("Enter");
  await expect(page.locator(".import-error")).toContainText("Preview expired");
  await expect(button("Confirm Import (1)")).toHaveCount(0);
  await button("Scan File").press("Enter");
  await expect(page.locator(".import-error")).toHaveCount(0);
  await button("Confirm Import (1)").press("Enter");
  await expect(page.getByRole("region", { name: "Import results" })).toBeFocused();
});

test("Home import keeps the reviewed file through busy drops and HTTP failures", async ({ page }) => {
  const { button, scan } = await homeImport(page);
  await page.setViewportSize({ width: 390, height: 520 });
  const preview = Promise.withResolvers();
  const confirm = Promise.withResolvers();
  await page.route("**/import/preview", route => preview.resolve(route), { times: 1 });
  await page.route("**/import/confirm", route => confirm.resolve(route));
  const dropOther = async () => {
    const zone = page.locator(".drop-zone");
    await zone.scrollIntoViewIfNeeded();
    expect(await zone.evaluate(el => {
      const rect = el.getBoundingClientRect();
      const target = document.elementFromPoint(rect.left + 10, rect.top + 10);
      if (!el.contains(target)) return false;
      const dataTransfer = new DataTransfer();
      dataTransfer.items.add(new File(["other"], "other.md"));
      return !target.dispatchEvent(new DragEvent("drop", { bubbles: true, cancelable: true, dataTransfer }));
    })).toBe(true);
    await expect(page.locator(".drop-zone-filename")).toHaveText("notes.md");
  };
  const reading = scan();
  const first = await preview.promise;
  await dropOther();
  await first.fulfill({ json: {
    import_id: "one-use", progress_id: "this-file", source: "markdown", total: 1,
    previews: [{ domain: "work", content: "Example" }],
    errors: ["Repeated content in this file: " + "x".repeat(500)],
  } });
  await reading;
  const notes = page.getByRole("region", { name: "Review notes" });
  await expect(notes).toContainText("Repeated content");
  expect(await notes.evaluate(el => el.scrollWidth <= el.clientWidth && el.scrollHeight > el.clientHeight)).toBe(true);
  await notes.focus();
  await page.keyboard.press("End");
  await expect.poll(() => notes.evaluate(el => el.scrollTop)).toBeGreaterThan(0);
  for (const key of ["Confirm Import (1)", "Cancel"]) {
    await page.keyboard.press("Tab");
    await expect(button(key)).toBeFocused();
    await expect(button(key)).toBeInViewport({ ratio: 1 });
  }
  await button("Confirm Import (1)").press("Enter");
  const posting = await confirm.promise;
  await dropOther();
  await posting.fulfill({ status: 502, json: { progress_id: "this-file", source: "markdown", imported: 1, skipped: 0 } });
  await expect(page.locator(".import-error")).toContainText("Check the library");
  await expect(page.locator(".import-results")).toHaveCount(0);
});

test("Chain Activity opens and closes stored memory details by keyboard", async ({ page }) => {
  const { emit } = await homeImport(page);
  const memory_id = "new-memory-01-short-identifier";
  await emit("remember", {
    memory_type: "fact", confidence: 0, full_content: "Complete event text",
  }, { memory_id, domain: "work", content: "Legacy preview" });
  await page.locator(".chain-activity-toggle").press("Enter");
  await page.keyboard.press("Tab");
  const details = page.getByRole("button", { name: /^Details for Memory Stored/ });
  await expect(details).toBeFocused();
  await page.keyboard.press("Space");
  await expect(details).toHaveAttribute("aria-expanded", "true");
  const expanded = page.locator(".chain-event-expand");
  await expect(expanded).toContainText(memory_id);
  await expect(expanded).toContainText("Type: fact");
  await expect(expanded).toContainText("Confidence: 0");
  await expect(page.locator(".chain-event")).not.toContainText(/Complete event text|Legacy preview/);
  await page.keyboard.press("Enter");
  await expect(details).toHaveAttribute("aria-expanded", "false");
  await expect(expanded).toHaveCount(0);
  await emit("forget", {}, { memory_id });
  await expect(details).toHaveCount(0);
});

// The navigation element stays in the DOM while a parent makes it inert.
// Check actual focusability rather than the presence of a role in markup.
async function sidebarAcceptsFocus(page) {
  return page.locator("nav[aria-label='Dashboard'] button").first().evaluate((button) => {
    button.focus({ preventScroll: true });
    return document.activeElement === button;
  });
}

test("closing the AI tool chooser preserves setup, then unlocks Home and Explorer", async ({ page }) => {
  await open(page, "", (r) => r.fulfill({ json: { done: false } }));
  const button = (name) => page.getByRole("button", { name, exact: typeof name === "string" });
  const main = page.locator("main.main-content");
  await button(/Start my own SAGE/).click();
  await button("Skip this step").click();
  await button("Connect an AI tool").click();
  await expect(button("Close AI tool setup")).toBeVisible();
  await expect(main).toHaveJSProperty("inert", true);
  expect(await sidebarAcceptsFocus(page)).toBe(false);
  expect(await page.evaluate(() => document.body.style.overflow)).toBe("hidden");
  await button("Close AI tool setup").click();
  await expect(button("Next")).toBeVisible();
  await expect(page.getByRole("dialog")).toBeFocused();
  await expect(main).toHaveJSProperty("inert", true);
  expect(await sidebarAcceptsFocus(page)).toBe(false);
  await button("Next").click();
  await button("Continue").click();
  await button("Continue").click();
  await button("Finish").click();
  await expect(main).toHaveJSProperty("inert", false);
  expect(await sidebarAcceptsFocus(page)).toBe(true);
  expect(await page.evaluate(() => document.body.style.overflow)).toBe("");
  await button("Memory explorer").click();
  await expect(page.locator(".mx-list button")).toHaveCount(graph.nodes.length);
});

async function openNetworkHost(page, replies = {}) {
  await page.setViewportSize({ width: 720, height: 520 });
  await open(page, "#/explore", r => r.fulfill({ json: { done: true } }));
  const calls = [];
  const lan_ip = "192.0.2.9", session_id = "host-1";
  const session = { lan_ip, session_id, expires_at: new Date(Date.now() + 120000).toISOString() };
  const guest = { guest_node_id: "other-node", sas: "043211" };
  const responses = {
    interfaces: { network_mode: true, candidates: [{ iface: "en0", ip: lan_ip, is_private: true }] },
    start: { ...session, token: "fixture-code" },
    status: { ...session, ...guest, state: "connected", guest_name: "Guest" },
    approve: { session_id, state: "approved" },
    abort: { session_id, state: "aborted" },
  };
  await page.route("**/network/join/host/**", route => {
    const request = route.request(), url = new URL(request.url());
    const action = url.pathname.split("/").pop(), method = request.method();
    const data = method === "GET" ? Object.fromEntries(url.searchParams) : request.postDataJSON();
    calls.push({ action, method, ...data });
    if (replies[action]) return replies[action](route, responses[action]);
    return route.fulfill({ json: responses[action] });
  });
  const dialog = page.getByRole("dialog", { name: "Connect an AI tool" });
  const button = name => dialog.getByRole("button", { name, exact: typeof name === "string" });
  const show = async () => {
    await page.getByRole("button", { name: "Connect agent", exact: true }).first().press("Enter");
    await button(/Add a SAGE node/).press("Enter");
    await expect(button("Start")).toBeVisible();
  };
  await show();
  return { calls, dialog, show, button, session_id, lan_ip, guest };
}

test("network host closing an unused panel never aborts another pairing", async ({ page }) => {
  const { calls, show } = await openNetworkHost(page);
  await page.keyboard.press("Escape");
  await show();
  expect(calls.map(c => c.action)).toEqual(["interfaces", "interfaces"]);
});

test("network host approval stays scoped and a late poll cannot invite another approval", async ({ page }) => {
  const pending = Promise.withResolvers();
  let polls = 0;
  const { button, calls, dialog, session_id, lan_ip, guest } = await openNetworkHost(page, {
    status: (route, json) => ++polls === 2 ? pending.resolve({ route, json }) : route.fulfill({ json }),
  });
  await button("Start").press("Enter");
  const copy = button("Copy Pairing code");
  await expect(dialog.getByRole("heading", { name: "On the other computer" })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(button("Show")).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(copy).toBeFocused();
  const approve = button(/the codes match/);
  await expect(dialog).toContainText(guest.sas);
  await expect(copy).toBeFocused();
  const { route, json } = await pending.promise;
  await page.keyboard.press("Tab");
  await expect(approve).toBeFocused();
  await page.keyboard.press("Enter");
  const approved = dialog.getByRole("status");
  await expect(approved).toContainText("Keep this window open until the other computer shows Approved");
  await expect(approved).toBeFocused();
  await expect(approved.getByRole("heading", { name: /Approved on this computer/ })).toBeInViewport({ ratio: 1 });
  await expect(approved).toContainText("Restart & finish joining");
  await expect(dialog).not.toContainText(/You can close this|will restart to sync/i);
  await expect(copy).toHaveCount(0);
  expect(calls.filter(c => c.action !== "interfaces")).toEqual([
    { action: "start", method: "POST", lan_ip, scoped: true },
    { action: "status", method: "GET", session_id },
    { action: "status", method: "GET", session_id },
    { action: "approve", method: "POST", session_id, ...guest },
  ]);
  // Deliver the old connected state after approval; give it a chance to render.
  const stale = page.waitForResponse(r => r.request() === route.request());
  await route.fulfill({ json });
  await (await stale).finished();
  await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
  await expect(approved).toContainText("Approved on this computer");
  await expect(approve).toHaveCount(0);
  await page.keyboard.press("Escape");
  await expect.poll(() => calls.filter(c => c.action === "abort")).toEqual([
    { action: "abort", method: "POST", session_id },
  ]);
});

for (const result of ["expired", "replaced"]) {
  test(`network host clears an obsolete pairing code when the session is ${result}`, async ({ page }) => {
    const { dialog, button } = await openNetworkHost(page, {
      status: (r, { session_id }) => result === "expired"
        ? r.fulfill({ json: { state: "none", session_id } })
        : r.fulfill({ status: 409, json: { error: "This pairing is no longer active." } }),
    });
    await button("Start").press("Enter");
    const copy = button("Copy Pairing code");
    await expect(copy).toBeVisible();
    const alert = dialog.getByRole("alert");
    await expect(alert).toContainText(/start again/i);
    await expect(alert).toBeFocused();
    await expect(copy).toHaveCount(0);
    await expect(button("Start")).toBeEnabled();
  });
}

test("network host cleans up only the pairing returned after leaving during Start", async ({ page }) => {
  const start = Promise.withResolvers();
  const { calls, button, session_id } = await openNetworkHost(page, {
    start: (route, json) => start.resolve({ route, json }),
  });
  await button("Start").press("Enter");
  const { route, json } = await start.promise;
  await button(/Back/).press("Enter");
  await expect(button(/Add a SAGE node/)).toBeVisible();
  await route.fulfill({ json });
  await expect.poll(() => calls.filter(c => c.action === "abort")).toEqual([
    { action: "abort", method: "POST", session_id },
  ]);
});

async function freshJoin(page, respond) {
  await page.setViewportSize({ width: 390, height: 520 });
  await open(page, "", r => r.fulfill({ json: { done: false } }));
  const calls = [];
  await page.route("**/network/join/guest/**", route => {
    const request = route.request();
    const url = new URL(request.url());
    const action = url.pathname.split("/").pop();
    const body = request.method() === "GET" ? Object.fromEntries(url.searchParams) : request.postDataJSON();
    calls.push({ action, ...body });
    return respond(action, route, body.attempt_id);
  });
  await page.getByRole("button", { name: /Join an existing SAGE network/ }).press("Enter");
  const join = page.getByRole("dialog", { name: "Join a SAGE network", exact: true });
  const button = name => join.getByRole("button", { name, exact: true });
  const submit = async () => {
    await join.getByLabel("Pairing code from the host").fill("fixture-token");
    await page.keyboard.press("Tab");
    await expect(button("Join")).toBeFocused();
    await page.keyboard.press("Enter");
  };
  return { calls, join, button, submit };
}

test("setup keeps an approved network join open until cancellation is confirmed for that attempt", async ({ page }) => {
  let cancellations = 0;
  const { calls, join, button, submit } = await freshJoin(page, (op, route, attempt_id) => {
    if (op === "start") return route.fulfill({ json: { attempt_id, sas: "012345" } });
    if (op === "status") return route.fulfill({ json: { attempt_id, state: "ready", armed: false, sas: "012345", chain_id: "family" } });
    if (op !== "cancel") return route.abort();
    if (++cancellations === 1) return route.fulfill({ status: 503, json: { error: "unavailable" } });
    return route.fulfill({ json: { state: "cancelled", attempt_id: cancellations === 2 ? "different" : attempt_id } });
  });
  await submit();
  const restart = button("Restart & finish joining");
  await expect(restart).toBeVisible();
  await expect(join.getByRole("status")).toBeFocused();
  await expect(join.getByRole("status")).toContainText("Nothing is queued yet");
  await page.keyboard.press("Escape");
  const alert = join.getByRole("alert");
  await expect(alert).toBeFocused();
  await expect(alert).toContainText("Do not restart SAGE");
  await expect(restart).toHaveCount(0);
  await page.keyboard.press("Tab");
  await expect(button("Retry cancellation")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect.poll(() => cancellations).toBe(2);
  await expect(alert).toBeFocused();
  await button("Retry cancellation").press("Enter");
  await expect(join).toHaveCount(0);
  await expect(page.getByRole("dialog", { name: "How do you want to start?" })).toBeFocused();
  const { attempt_id } = calls[0];
  expect(attempt_id).toMatch(/^[0-9a-f]{32}$/);
  expect(calls.slice(1)).toEqual(["status", "cancel", "cancel", "cancel"].map(action => ({ action, attempt_id })));
});

test("setup cancels a pending network join once and ignores a late successful hello", async ({ page }) => {
  await page.clock.install();
  const start = Promise.withResolvers(), cancel = Promise.withResolvers();
  const { calls, join, submit } = await freshJoin(page, (op, route) => {
    if (op === "start") return start.resolve(route);
    if (op === "cancel") return cancel.resolve(route);
    return route.abort();
  });
  await submit();
  const hello = await start.promise;
  const { attempt_id } = calls[0];
  await expect(join.getByRole("status")).toBeFocused();
  await page.keyboard.press("Escape");
  const cancellation = await cancel.promise;
  await page.keyboard.press("Escape");
  await cancellation.fulfill({ json: { attempt_id, state: "cancelled" } });
  await expect(join).toHaveCount(0);
  const replied = page.waitForResponse("**/network/join/guest/start");
  await hello.fulfill({ json: { attempt_id, sas: "482913" } });
  await replied;
  await page.clock.fastForward(5000);
  await expect(page.getByRole("dialog", { name: "How do you want to start?" })).toBeFocused();
  expect(calls).toEqual([{ action: "start", token: "fixture-token", attempt_id }, { action: "cancel", attempt_id }]);
});

test("setup ignores a late network join approval after a dropped cancellation reply", async ({ page }) => {
  const status = Promise.withResolvers();
  let cancelled = false;
  const { join, button, submit } = await freshJoin(page, (op, route, attempt_id) => {
    if (op === "start") return route.fulfill({ json: { attempt_id, sas: "012345" } });
    if (op === "status") return status.resolve({ route, attempt_id });
    if (op !== "cancel") return route.abort();
    if (cancelled) return route.fulfill({ json: { state: "cancelled", attempt_id } });
    cancelled = true;
    return route.abort();
  });
  await submit();
  const { route, attempt_id } = await status.promise;
  await button("Cancel join").press("Enter");
  const alert = join.getByRole("alert");
  await expect(alert).toContainText("Cancellation not confirmed");
  const reply = page.waitForResponse("**/network/join/guest/status?*");
  await route.fulfill({ json: { attempt_id, sas: "012345", state: "ready", armed: false } });
  await reply;
  await expect(alert).toBeFocused();
  await expect(button("Restart & finish joining")).toHaveCount(0);
  await button("Retry cancellation").press("Enter");
  await expect(join).toHaveCount(0);
});

test("setup rejects a different network join after a lost hello, then verifies the matching restart", async ({ page }) => {
  let checks = 0;
  const { calls, join, button, submit } = await freshJoin(page, (op, route, attempt_id) => {
    if (op === "start") return route.abort();
    if (op === "status") return route.fulfill({ json: {
      attempt_id: ++checks === 1 ? "a".repeat(32) : attempt_id, sas: "123456", state: "ready", armed: false, chain_id: "home",
    } });
    if (op === "restart") return route.fulfill({ status: 202, json: { attempt_id, status: "draining", ok: true, armed: true } });
    return route.abort();
  });
  await submit();
  const check = button("Check join status");
  await check.press("Enter");
  await expect.poll(() => checks).toBe(1);
  await expect(join.getByRole("alert")).toBeFocused();
  const restart = button("Restart & finish joining");
  await expect(restart).toHaveCount(0);
  await check.press("Enter");
  await expect(join.getByRole("status")).toContainText("123456");
  await restart.press("Enter");
  await expect(join.getByRole("status")).toContainText("Restart requested");
  await page.keyboard.press("Escape");
  await expect(join).toHaveCount(0);
  const { attempt_id } = calls[0];
  expect(calls.slice(1)).toEqual(["status", "status", "restart"].map(action => ({ action, attempt_id })));
});

test("network join expiry withdraws the restart action and focuses the explanation", async ({ page }) => {
  const attempt_id = "c".repeat(32);
  let reads = 0;
  const { calls, join, button } = await freshJoin(page, (op, route) => {
    if (op !== "status") return route.abort();
    return route.fulfill({ json: {
      attempt_id, sas: "123456", armed: false, ...(++reads === 1
        ? { state: "ready" }
        : { state: "error", error: "This join approval expired. Cancel it and start again." }),
    } });
  });
  await button("Resume pending join").press("Enter");
  const restart = button("Restart & finish joining");
  await expect(restart).toBeVisible();
  await expect(join.getByRole("status")).toContainText("five minutes");
  await expect(join.getByRole("alert")).toContainText("approval expired");
  await expect(join.getByRole("alert")).toBeFocused();
  await expect(restart).toHaveCount(0);
  expect(calls).toEqual([{ action: "status" }, { action: "status", attempt_id }]);
});

test("network join rechecks a blocked restart and a later veto without resubmitting", async ({ page }) => {
  const attempt_id = "b".repeat(32);
  let restarts = 0;
  const { calls, join, button } = await freshJoin(page, (op, route) => {
    if (op === "status") return route.fulfill({ json: restarts === 3
      ? { state: "error", attempt_id, armed: true, cancel_failed: true, sas: "123456" }
      : { state: "ready", attempt_id, armed: false, sas: "123456" } });
    if (op !== "restart") return route.abort();
    if (++restarts === 1) return route.fulfill({ status: 503, json: { error: "Restart temporarily blocked" } });
    if (restarts === 3) return route.fulfill({ status: 500, json: { error: "Failed to remove pending join" } });
    return route.fulfill({ status: 202, json: { ok: true, status: "draining", armed: true, attempt_id } });
  });
  await button("Resume pending join").press("Enter");
  const restart = button("Restart & finish joining");
  await restart.press("Enter");
  const status = join.getByRole("status");
  await expect(status).toContainText("Restart temporarily blocked");
  await expect(status).toBeFocused();
  await restart.press("Enter");
  await expect(status).toContainText("Restart requested");
  await expect(restart).toHaveCount(0);
  await button("Check join status").press("Enter");
  await expect(status).toContainText("SAGE did not restart");
  await expect(status).toContainText("Nothing is queued yet");
  await expect(restart).toBeVisible();
  expect(calls.filter(call => call.action === "restart")).toEqual([
    { action: "restart", attempt_id }, { action: "restart", attempt_id },
  ]);
  // A failed rollback after the operator tries again must not offer another restart.
  await restart.press("Enter");
  await expect(join.getByRole("alert")).toContainText("Do not restart SAGE");
  await expect(join.getByRole("alert")).toBeFocused();
  await expect(restart).toHaveCount(0);
  await expect(button("Retry cancellation")).toBeVisible();
});

test("network join distinguishes a queued legacy or manual restart from a temporary approval", async ({ page }) => {
  const attempt_id = "d".repeat(32);
  const { calls, join, button } = await freshJoin(page, (op, route) =>
    route.fulfill({ json: op === "status"
      ? { state: "ready", armed: true, attempt_id, sas: "012345" }
      : { ok: false, armed: true, attempt_id, restart_required: true, message: "Fully quit SAGE and open it again to finish." } }));
  await button("Resume pending join").press("Enter");
  const status = join.getByRole("status");
  await expect(status).toContainText("This join is queued");
  await button("Restart & finish joining").press("Enter");
  await expect(status).toContainText("This join is queued");
  await expect(status).toContainText("Fully quit SAGE");
  await expect(status).toBeFocused();
  await button("Keep join for next restart").press("Enter");
  await expect(join).toHaveCount(0);
  expect(calls).toEqual([{ action: "status" }, { action: "restart", attempt_id }]);
});

test("setup can resume a failed network join cancellation without starting a new join", async ({ page }) => {
  const attempt_id = "f".repeat(32);
  const { calls, join, button } = await freshJoin(page, (op, route) =>
    route.fulfill({ json: op === "status"
      ? { state: "error", attempt_id, cancel_failed: true }
      : { state: "cancelled", attempt_id } }));
  await button("Resume pending join").press("Enter");
  await expect(join.getByRole("alert")).toContainText("Cancellation not confirmed");
  await button("Retry cancellation").press("Enter");
  await expect(join).toHaveCount(0);
  expect(calls).toEqual([{ action: "status" }, { action: "cancel", attempt_id }]);
});

test("fresh setup keeps keyboard focus through a step change and Escape closes it", async ({ page }) => {
  await open(page, "#/brain", (r) => r.fulfill({ json: { done: false } }));
  await page.getByRole("button", { name: /Start my own SAGE/ }).press("Enter");
  await expect(page.getByRole("dialog", { name: "Smart search" })).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(page.locator(".mrib")).toBeVisible();
});

test("leaving setup by keyboard keeps focus visible through compact Explorer and back", async ({ page }) => {
  await page.setViewportSize({ width: 720, height: 520 });
  await open(page, "", (r) => r.fulfill({ json: { done: false } }));
  await expect(page.getByRole("dialog")).toBeFocused();
  await page.keyboard.press("Escape");
  const menu = page.getByRole("button", { name: "Menu", exact: true });
  await expect(menu).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("button", { name: "Close menu" })).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(menu).toBeFocused();
  await menu.press("Enter");
  await page.getByRole("button", { name: "Cerebrum - your brain home" }).press("Enter");
  await expect(menu).toBeFocused();
  // At 200% zoom the Menu button remains visible and focused on navigation back.
  await page.setViewportSize({ width: 360, height: 260 });
  await page.goBack();
  await expect(menu).toBeFocused();
  await expect(menu).toBeInViewport({ ratio: 1 });
});

test("a short window keeps the empty Explorer tour heading above its navigation", async ({ page }) => {
  await page.setViewportSize({ width: 480, height: 310 });
  await page.emulateMedia({ reducedMotion: "reduce" });
  await open(page, "#/brain", (r) => r.fulfill({ json: { done: true } }));
  await page.route("**/dashboard/memory/graph?*", (r) => r.fulfill({ json: { nodes: [], edges: [] } }));
  await page.getByRole("button", { name: "Menu", exact: true }).click();
  await page.getByRole("button", { name: "Memory explorer" }).press("Enter");
  await expect(page.getByRole("heading", { name: "No committed memories loaded" })).toBeVisible();
  const tour = page.getByRole("button", { name: "Quick tour" });
  await tour.press("Enter");
  const dialog = page.getByRole("dialog");
  await expect(dialog).toHaveAccessibleName("Start with a memory");
  const heading = dialog.getByRole("heading");
  const next = dialog.getByRole("button", { name: "Next", exact: true });
  for (let step = 0; step < 10 && (await heading.innerText()) !== "Watch this SAGE"; step++)
    await page.keyboard.press("ArrowRight");
  await expect(dialog).toHaveAccessibleName("Watch this SAGE");
  await expect(heading).toBeFocused();
  await expect(next).toBeInViewport({ ratio: 1 });
  // A sticky navigation row can cover text even inside the viewport.
  const title = await heading.boundingBox();
  expect(title.y + title.height).toBeLessThanOrEqual((await next.boundingBox()).y);
  await page.keyboard.press("PageDown");
  await expect.poll(() => dialog.locator(".mx-coach").evaluate((card) => card.scrollTop)).toBeGreaterThan(0);
  await expect(next).toBeInViewport({ ratio: 1 });
  await page.keyboard.press("Escape");
  await expect(tour).toBeFocused();
});

test("rerunning setup offers a Federation shortcut without changing access", async ({ page }) => {
  await page.setViewportSize({ width: 720, height: 520 });
  const pending = Promise.withResolvers();
  await open(page, "#/settings", (r) => pending.resolve(r));
  const button = (name) => page.getByRole("button", { name, exact: typeof name === "string" });
  await button("Maintenance").press("Enter");
  await button("Run setup").press("Enter");
  await expect(button(/Review this SAGE/)).toBeVisible();
  const writes = [];
  page.on("request", (r) => {
    if (!["GET", "HEAD"].includes(r.method())) writes.push(new URL(r.url()).pathname);
  });
  // A stale automatic check arriving after Run setup must not replace the
  // review or mark first-run setup complete while we're still choosing.
  const response = page.waitForResponse("**/dashboard/settings/onboarding");
  await (await pending.promise).fulfill({ json: { done: false } });
  await response;
  const step = async (choice, title) => {
    await button(choice).press("Enter");
    const dialog = page.getByRole("dialog", { name: title, exact: true });
    await expect(dialog).toBeFocused();
    await expect(dialog.getByRole("heading", { name: title })).toBeInViewport();
  };
  await step(/Review this SAGE/, "Smart search");
  await step("Skip this step", "Connect an AI tool");
  await step("Next", "Review sharing?");
  await expect(page.getByRole("dialog")).toContainText("Existing sharing stays in place");
  await expect(button(/Skip sharing setup/)).toHaveAttribute("aria-pressed", "true");
  await button(/Review sharing after setup/).press("Space");
  await step("Continue", "Protect and recover");
  await step("Back", "Review sharing?");
  await expect(button(/Review sharing after setup/)).toHaveAttribute("aria-pressed", "true");
  await step("Continue", "Protect and recover");
  await step("Continue", "You're set");
  expect(writes).toEqual([]);
  await button("Review sharing in Federation").press("Enter");
  await expect(page).toHaveURL(/#\/federation$/);
});

test("a direct Explorer link skips the Home renderer", async ({ page }) => {
  await open(page, "#/explore", (route) =>
    route.fulfill({ json: { done: true } }),
  );
  await expect(page.locator(".mx-list button")).toHaveCount(graph.nodes.length);
  expect(await page.evaluate(() => window.homeMounts)).toBe(0);
});

test("task board can lock without closing the dialog first", async ({ page }) => {
  await open(page, "#/explore",
    r => r.fulfill({ json: { done: true } }),
    r => r.fulfill({ json: { auth_required: true, authenticated: true } }),
  );
  const pending = Promise.withResolvers();
  await page.route("**/dashboard/auth/lock", r => pending.resolve(r));
  await page.getByRole("button", { name: "Task board", exact: true }).click();
  const board = page.locator(".mx-task-board");
  await board.getByRole("button", { name: "Lock CEREBRUM" }).press("Enter");
  const request = await pending.promise;
  await expect(board).toHaveCount(0);
  await expect(page.locator(".memory-explorer")).toHaveCount(0);
  await expect(page.getByRole("status")).toContainText("dashboard is hidden");
  await request.fulfill({ json: { ok: true, locked: true } });
  await expect(page.getByLabel("Vault passphrase")).toBeFocused();
});

test("lock hides the workspace before confirmation and keeps retry separate from unlock", async ({
  page,
}) => {
  await open(
    page,
    "#/explore",
    (r) => r.fulfill({ json: { done: true } }),
    (r) => r.fulfill({ json: { auth_required: true, authenticated: true } }),
  );
  const pending = Promise.withResolvers();
  let locks = 0;
  await page.route("**/dashboard/auth/lock", (r) => {
    locks++;
    if (locks === 1) return pending.resolve(r);
    return r.fulfill({ json: { ok: true, locked: locks === 3 } });
  });
  const search = page.getByRole("searchbox");
  await search.fill("private draft");
  await page.getByRole("button", { name: "Lock CEREBRUM" }).press("Enter");
  const request = await pending.promise;
  await expect(search).toHaveCount(0);
  await expect(page.getByRole("status")).toContainText("dashboard is hidden");
  await request.abort();
  const retry = page.getByRole("button", { name: "Try locking again" });
  await expect(retry).toBeFocused();
  await retry.press("Enter");
  await expect(page.getByRole("alert")).toContainText("Lock not confirmed");
  await expect(retry).toBeFocused();
  await expect(search).toHaveCount(0);
  await retry.press("Enter");
  await expect(page.getByLabel("Vault passphrase")).toBeFocused();
  expect(locks).toBe(3);
});

test("inactivity hides the dashboard and a stalled lock never reports success", async ({
  page,
}) => {
  await page.clock.install();
  await open(
    page,
    "#/explore",
    (r) => r.fulfill({ json: { done: true } }),
    (r) => r.fulfill({ json: { auth_required: true, authenticated: true } }),
  );
  const pending = Promise.withResolvers();
  await page.route("**/dashboard/auth/lock", (r) => pending.resolve(r));
  const search = page.getByRole("searchbox");
  await expect(search).toBeVisible();
  await page.clock.fastForward("29:00");
  await search.press("a");
  await page.clock.fastForward("02:00");
  await expect(search).toHaveValue("a");
  await page.clock.fastForward("28:01");
  const request = await pending.promise;
  await expect(search).toHaveCount(0);
  await page.clock.fastForward(11000);
  await expect(
    page.getByRole("button", { name: "Try locking again" }),
  ).toBeFocused();
  await request.fulfill({ json: { ok: true, locked: true } });
  await expect(page.getByRole("alert")).toContainText("Lock not confirmed");
  await expect(page.getByLabel("Vault passphrase")).toHaveCount(0);
});

test("narrow unlock and recovery forms keep keyboard focus and discard abandoned inputs", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 340 });
  await open(
    page,
    "#/explore",
    (r) => r.fulfill({ json: { done: true } }),
    (r) => r.fulfill({ json: { auth_required: true, authenticated: false } }),
  );
  const vaultPage = name => page.getByRole("main", { name }).getByRole("heading", { name, level: 1 });
  await expect(vaultPage("SAGE is Encrypted")).toBeVisible();
  const field = page.getByLabel("Vault passphrase");
  await expect(field).toBeFocused();
  const recover = page.getByRole("button", { name: /Use recovery key/ });
  await page.keyboard.press("Tab");
  await expect(recover).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(field).toBeFocused();
  await field.fill("example");
  await page.keyboard.press("Tab");
  await expect(page.getByRole("button", { name: "Unlock", exact: true })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(recover).toBeFocused();
  await recover.press("Enter");
  await expect(vaultPage("Vault Recovery")).toBeVisible();
  const key = page.getByLabel("Recovery key", { exact: true });
  await expect(key).toBeFocused();
  await key.fill("sample");
  const next = page.getByLabel(/New passphrase/);
  await next.fill("short");
  await next.press("Enter");
  await expect(page.getByRole("alert")).toContainText("at least 8");
  const back = page.getByRole("button", { name: "Back to login" });
  await page.keyboard.press("Tab");
  await expect(page.getByRole("button", { name: "Reset Passphrase" })).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(back).toBeFocused();
  await expect(back).toBeInViewport();
  await back.press("Enter");
  await expect(field).toBeFocused();
  await expect(field).toHaveValue("");
  await recover.press("Enter");
  await expect(key).toHaveValue("");
  await expect(next).toHaveValue("");
});

async function openCompactVault(page) {
  await page.setViewportSize({ width: 360, height: 260 });
  await open(page, "", null, (r) => r.fulfill({ json: { auth_required: true, authenticated: false } }));
}

test("at 200% a failed unlock keeps the field, error and retry in view", async ({ page }) => {
  await openCompactVault(page);
  await page.route("**/auth/login", r => r.fulfill({
    status: 401, json: { ok: false, error: "wrong passphrase" },
  }));
  const field = page.getByLabel("Vault passphrase");
  const unlock = page.getByRole("button", { name: "Unlock", exact: true });
  const error = page.getByRole("alert");
  await expect(field).toBeFocused();
  await expect(field).toBeInViewport({ ratio: 1 });
  await expect(unlock).toBeInViewport({ ratio: 1 });
  await page.keyboard.type("fixture passphrase");
  await page.keyboard.press("Enter");
  await expect(error).toHaveText("wrong passphrase");
  await expect(error).toBeInViewport({ ratio: 1 });
  await expect(field).toBeInViewport({ ratio: 1 });
  await expect(unlock).toBeInViewport({ ratio: 1 });
  await expect(field).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(unlock).toBeFocused();
  const retry = page.waitForResponse("**/auth/login");
  await page.keyboard.press("Enter");
  await retry;
  await expect(error).toHaveText("wrong passphrase");
  await expect(field).toBeFocused();
  await expect(error).toBeInViewport({ ratio: 1 });
});

test("at 200% vault recovery shows validation beside the focused new passphrase", async ({ page }) => {
  await openCompactVault(page);
  const key = page.getByLabel("Recovery key", { exact: true });
  const next = page.getByLabel(/New passphrase/);
  await expect(page.getByLabel("Vault passphrase")).toBeFocused();
  await page.keyboard.press("Tab");
  await page.keyboard.press("Enter");
  await expect(key).toBeFocused();
  await page.keyboard.type("synthetic");
  await page.keyboard.press("Tab");
  await expect(next).toBeFocused();
  await page.keyboard.type("short");
  await page.keyboard.press("Enter");
  const error = page.getByRole("alert");
  await expect(error).toContainText("at least 8");
  await expect(error).toBeInViewport({ ratio: 1 });
  await expect(next).toBeFocused();
  await expect(next).toBeInViewport({ ratio: 1 });
  await expect(page.getByRole("button", { name: "Reset Passphrase" })).toBeInViewport({ ratio: 1 });
});

test("a delayed recovery error leaves the active key and alert visible at large text", async ({ page }) => {
  await openCompactVault(page);
  await page.addStyleTag({ content: "html { font-size: 20px }" });
  const pending = Promise.withResolvers();
  await page.route("**/settings/ledger/recover", r => pending.resolve(r));
  await expect(page.getByLabel("Vault passphrase")).toBeFocused();
  await page.keyboard.press("Tab");
  await page.keyboard.press("Enter");
  const key = page.getByLabel("Recovery key", { exact: true });
  await expect(key).toBeFocused();
  await page.keyboard.type("synthetic");
  await page.keyboard.press("Tab");
  await page.keyboard.type("example passphrase");
  await page.keyboard.press("Enter");
  const request = await pending.promise;
  await page.keyboard.press("Shift+Tab");
  await expect(key).toBeFocused();
  await request.fulfill({ status: 401, json: { error: "recovery key does not match this vault" } });
  const error = page.getByRole("alert");
  await expect(error).toContainText("does not match");
  await expect(key).toBeFocused();
  await expect(key).toBeInViewport({ ratio: 1 });
  await expect(error).toBeInViewport({ ratio: 1 });
});

test("Home opens even if first-run status stalls", async ({ page }) => {
  const pending = Promise.withResolvers();
  await open(page, "#/brain", (route) => pending.resolve(route));
  const route = await pending.promise;
  await expect(page.locator(".mrib")).toBeVisible();
  await route.fulfill({ json: { done: false } });
  await expect(page.getByRole("button", { name: "Close setup" })).toBeVisible();
  await expect(page.locator(".mrib")).toHaveCount(0);
});

test("compact Explorer keeps Menu focus when navigation starts before the inspector jump", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 600 });
  await open(page, "#/explore", (route) =>
    route.fulfill({ json: { done: true } }),
  );
  const row = page.locator(".mx-list button").filter({ hasText: "Independent review" });
  // Move focus in the same frame as selection, before the inspector can run.
  await row.evaluate(async (button) => {
    button.focus();
    button.click();
    document.querySelector(".mx-menu").focus();
    await new Promise(requestAnimationFrame);
  });
  await expect(page.locator("aside blockquote")).toHaveText("Independent review");
  await expect(page.getByRole("button", { name: "Menu", exact: true })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("button", { name: "Close menu" })).toBeFocused();
});

test("compact Explorer preserves the reading across navigation, size and theme changes", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 600 });
  await open(page, "#/explore", (route) =>
    route.fulfill({ json: { done: true } }),
  );
  const button = (name) => page.getByRole("button", { name, exact: true });
  await button("Large text").click();
  await button("Switch to light theme").click();
  await page
    .locator(".mx-list button")
    .filter({ hasText: "Independent review" })
    .click();
  const record = page.locator("aside blockquote");
  await expect(record).toHaveText("Independent review");
  for (const selector of [
    ".top-bar",
    ".health-bar-unavailable",
    ".memory-explorer",
  ]) {
    const el = page.locator(selector);
    await expect(el).toBeVisible();
    expect(await el.evaluate((e) => e.scrollWidth <= e.clientWidth)).toBe(true);
  }
  const menu = button("Menu");
  await menu.press("Enter");
  const nav = page.getByRole("dialog", { name: "Navigation" });
  await expect(nav).toBeVisible();
  await expect(button("Close menu")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(menu).toBeFocused();
  await menu.press("Space");
  await nav.getByRole("button", { name: /^Import/ }).press("Enter");
  await expect(page.locator(".mi-pick")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(menu).toBeFocused();
  await menu.press("Enter");
  await page.setViewportSize({ width: 1280, height: 800 });
  await expect(nav).toHaveCount(0);
  await expect(button("Node health")).toBeVisible();
  await expect(record).toHaveText("Independent review");
  await button("Switch to dark theme").click();
  await expect(button("Large text")).toHaveAttribute("aria-pressed", "true");
  await expect(record).toHaveText("Independent review");
});

test("narrowing Explorer moves focus only when Home disappears", async ({ page }) => {
  await page.setViewportSize({ width: 1200, height: 520 });
  await open(page, "#/explore", (r) => r.fulfill({ json: { done: true } }));
  const navBtn = page.getByRole("button", { name: "Memory explorer", exact: true });
  const menu = page.getByRole("button", { name: "Menu", exact: true });
  await navBtn.focus();
  await expect(navBtn).toBeFocused();
  await page.setViewportSize({ width: 720, height: 520 });
  await expect(menu).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("button", { name: "Close menu" })).toBeFocused();
  await page.keyboard.press("Escape");
  await page.setViewportSize({ width: 1200, height: 520 });
  const search = page.getByLabel("Search loaded memories");
  await search.fill("Atlas");
  await page.setViewportSize({ width: 720, height: 520 });
  await expect(search).toBeFocused();
  await expect(search).toHaveValue("Atlas");
});

test("Explorer recovery leaves focus on Menu when the user has moved on", async ({ page }) => {
  await page.setViewportSize({ width: 720, height: 520 });
  await open(page, "#/brain", (r) => r.fulfill({ json: { done: true } }));
  const pending = Promise.withResolvers();
  // Home may also be loading its own graph when the user opens Explorer.
  const projection = "**/dashboard/memory/graph?limit=250&status=committed";
  await page.route(projection, (r) => pending.resolve(r));
  await page.route(projection, (r) => r.abort(), { times: 1 });
  const menu = page.getByRole("button", { name: "Menu", exact: true });
  await menu.click();
  await page.getByRole("button", { name: "Memory explorer" }).press("Enter");
  await page.getByRole("button", { name: "Try again" }).press("Enter");
  const request = await pending.promise;
  await menu.focus();
  await request.fulfill({ json: graph });
  await expect(page.getByRole("button", { name: "Quick tour" })).toBeVisible();
  await expect(menu).toBeFocused();
});

test("resizing an active chooser cannot expose the replacement sidebar", async ({ page }) => {
  await page.setViewportSize({ width: 720, height: 520 });
  await open(page, "#/explore", (r) => r.fulfill({ json: { done: true } }));
  const trigger = page.getByRole("button", { name: "Connect agent", exact: true }).first();
  await trigger.press("Enter");
  await expect(page.getByRole("dialog")).toBeFocused();
  await page.setViewportSize({ width: 1180, height: 800 });
  await expect(page.locator(".mx-nav")).toHaveCount(0);
  expect(await sidebarAcceptsFocus(page)).toBe(false);
  await page.keyboard.press("Escape");
  await expect(trigger).toBeFocused();
  expect(await sidebarAcceptsFocus(page)).toBe(true);
});

async function rerankerFixture(page, enabled = false, health = null) {
  await open(page, "#/settings", r => r.fulfill({ json: { done: true } }), null, false, health);
  const status = {
    available: true, binary_found: true, engine_installed: true, model_ready: true,
    running: enabled, managed: enabled, model_name: "Local ranker", url: "http://127.0.0.1:8082",
  };
  const routes = {
    status: r => r.fulfill({ json: status }),
    start: r => r.fulfill({ json: { ok: true, url: status.url } }),
    stop: r => r.fulfill({ json: { ok: true } }),
  };
  await page.route("**/settings/reranker", r => r.fulfill({ json: {
    enabled: status.managed, kind: "llamacpp", url: status.url, model: status.model_name,
  } }));
  await page.route("**/reranker/setup/*", r => routes[r.request().url().split("/").pop()](r));
  const button = name => page.getByRole("button", { name, exact: true });
  await button("Recall").click();
  const dialog = page.getByRole("dialog", { name: "Set up the reranker" });
  const row = page.locator(".settings-row").filter({ has: page.getByLabel("Enable reranker") });
  return { status, routes, dialog, row, button };
}

test("the compact health strip can be scrolled and exited from the keyboard", async ({ page }) => {
  await page.setViewportSize({ width: 360, height: 260 });
  await open(page, "#/settings", r => r.fulfill({ json: { done: true } }), null, false, {
    embedder: { provider: "openai-compatible", online: true, reranker: { enabled: true } },
  });
  await page.getByRole("button", { name: "Large text" }).click();
  const bar = page.locator(".health-bar");
  await expect(bar).toContainText("Reranker configured");
  expect(await bar.evaluate(node => node.scrollWidth > node.clientWidth)).toBe(true);
  await bar.locator("button").first().focus();
  await page.keyboard.press("Shift+Tab");
  await expect(bar).toBeFocused();
  await bar.evaluate(node => node.scrollLeft = 0);
  await page.keyboard.press("ArrowRight");
  await expect.poll(() => bar.evaluate(node => node.scrollLeft)).toBeGreaterThan(0);
  await page.keyboard.press("End");
  expect(await bar.evaluate(node => node.scrollWidth - node.scrollLeft - node.clientWidth)).toBeLessThanOrEqual(1);
  await page.keyboard.press("Home");
  expect(await bar.evaluate(node => node.scrollLeft)).toBe(0);
  await page.keyboard.press("Tab");
  await expect(bar.locator("button").first()).toBeFocused();
  await page.setViewportSize({ width: 1200, height: 800 });
  await expect(bar).not.toHaveAttribute("tabindex", "0");
});

test("Overview returns keyboard focus to Embeddings after the setup shortcut disappears", async ({ page }) => {
  const reranker = { enabled: false, model: "Local ranker" };
  const health = { embedder: { provider: "ollama", online: true, reranker } };
  await open(page, "#/overview", r => r.fulfill({ json: { done: true } }), null, false, health);
  const url = "http://127.0.0.1:8082";
  await page.route("**/reranker/setup/status", r => r.fulfill({ json: {
    available: true, binary_found: true, model_ready: true, url, model_name: reranker.model,
    running: reranker.enabled, managed: reranker.enabled,
  } }));
  await page.route("**/reranker/setup/start", r => {
    reranker.enabled = true;
    return r.fulfill({ json: { ok: true, url } });
  });
  const launch = page.getByRole("button", { name: /Set up the reranker/ });
  await expect(launch).toBeVisible();
  await launch.press("Enter");
  await page.getByRole("button", { name: "Set it all up" }).press("Enter");
  await expect(page.getByRole("button", { name: "Done", exact: true })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(launch).toHaveCount(0);
  await expect(page.getByRole("heading", { name: "Embeddings", exact: true })).toBeFocused();
});

test("an old stop reply cannot replace a newer setup after changing tabs", async ({ page }) => {
  const { status, routes, row, button } = await rerankerFixture(page, true, {
    embedder: { reranker: { enabled: true, model: "Local ranker" } },
  });
  const old = Promise.withResolvers();
  routes.stop = r => {
    status.managed = status.running = false;
    old.resolve(r);
  };
  await button("Turn off & stop the sidecar").click();
  const stopped = await old.promise;
  await button("Overview").click();
  await button("Recall").click();
  await expect(row).toContainText("Off");
  await button("Set up for me (recommended)").click();
  routes.start = r => {
    status.running = status.managed = true;
    return r.fulfill({ json: { ok: true, url: status.url } });
  };
  await button("Set it all up").click();
  await button("Done").click();
  await expect(row).toContainText("On");
  const reply = page.waitForResponse("**/reranker/setup/stop");
  await stopped.fulfill({ json: { ok: true } });
  await (await reply).finished();
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  await expect(page.locator(".health-bar")).toContainText("Reranker configured");
  await button("Overview").click();
  await expect(page.locator(".settings-row").filter({ has: button("Manage"), hasText: "Reranker" })).toContainText(status.model_name);
});

test("missing reranker settings never offer to replace a live service", async ({ page }) => {
  const { row, button } = await rerankerFixture(page, true, {
    embedder: { reranker: { enabled: true, model: "Local ranker" } },
  });
  await expect(row).toContainText("On");
  await button("Overview").click();
  await page.route("**/settings/reranker", r => r.fulfill({ status: 503 }), { times: 1 });
  await button("Recall").click();
  const retry = button("Retry reranker settings");
  await expect(retry).toBeVisible();
  await expect(page.getByRole("alert")).toContainText("Could not read reranker settings");
  await expect(button("Set up for me (recommended)")).toHaveCount(0);
  await expect(button("Save & enable")).toHaveCount(0);
  await retry.press("Enter");
  await expect(row).toContainText("On");
  await expect(row.getByLabel("Enable reranker")).toBeFocused();
  await expect(button("Turn off & stop the sidecar")).toBeEnabled();
});

test("configured does not claim availability, and failed stops keep the existing configuration", async ({ page }) => {
  const { status, routes, row, button } = await rerankerFixture(page, true, {
    embedder: { reranker: { enabled: true, model: "Local ranker" } },
  });
  const bar = page.locator(".health-bar");
  await expect(row).toContainText("On");
  routes.stop = r => {
    status.running = false;
    return r.fulfill({ status: 502, json: { error: "Still stopping" } });
  };
  await button("Turn off & stop the sidecar").press("Enter");
  await expect(row).toContainText("Unavailable");
  await expect(bar).toContainText("Reranker configured");
  await button("Overview").click();
  const summary = page.locator(".settings-row").filter({ has: button("Manage"), hasText: "Reranker" });
  await expect(summary).toContainText("Reranker configuration");
  await expect(summary).toContainText(status.model_name);
  await expect(summary.locator(".status-dot.active")).toHaveCount(0);
});

test("a missing configuration stays unknown until a manual setting is confirmed", async ({ page }) => {
  const { button } = await rerankerFixture(page, false, { embedder: {} });
  const bar = page.locator(".health-bar");
  await expect(bar).toContainText("Reranker unknown");
  const model = "Manual model";
  const url = "http://localhost:18081";
  await page.getByPlaceholder(/Reranker URL/).fill(url);
  await page.getByPlaceholder(/Model \(default BAAI/).fill(model);
  await page.route("**/settings/reranker", r => r.fulfill({ json: { enabled: true, url, model } }));
  await button("Save & enable").click();
  await expect(bar).toContainText("Reranker configured");
  await expect(bar).not.toContainText(url);
  await button("Overview").click();
  await expect(page.locator(".settings-row").filter({ has: button("Manage"), hasText: "Reranker" })).toContainText(model);
});

test("late health reads preserve newer changes and let later polls supersede them", async ({ page }) => {
  const health = (enabled, model, total) => ({
    embedder: { reranker: { enabled, model } }, memories: { total_memories: total },
  });
  const { status, routes, row, button } = await rerankerFixture(page, false, health(false, "", 1));
  const poll = async () => {
    const pending = Promise.withResolvers();
    await page.route("**/dashboard/health", r => pending.resolve(r), { times: 1 });
    await page.evaluate(() => document.dispatchEvent(new Event("visibilitychange")));
    return pending.promise;
  };
  const before = await poll();
  await button("Set up for me (recommended)").click();
  routes.start = r => {
    status.running = status.managed = true;
    return r.fulfill({ json: { ok: true, url: status.url } });
  };
  await button("Set it all up").click();
  await button("Done").click();
  await expect(row).toContainText("On");
  await button("Overview").click();
  const total = page.locator(".settings-row").filter({ hasText: "Total Memories" });
  const config = page.locator(".settings-row").filter({ has: button("Manage"), hasText: "Reranker" });
  await before.fulfill({ json: health(false, "", 12) });
  await expect(total).toContainText("12");
  await expect(config).toContainText(status.model_name);

  const late = await poll();
  const fresh = await poll();
  await fresh.fulfill({ json: health(true, "New model", 34) });
  await expect(config).toContainText("New model");
  const reply = page.waitForResponse("**/dashboard/health");
  await late.fulfill({ json: health(false, "", 23) });
  await (await reply).finished();
  await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
  await expect(total).toContainText("34");
  await expect(config).toContainText("New model");
});

test("health summaries follow a confirmed local start and stop without waiting for a poll", async ({ page }) => {
  const { status, routes, row, button } = await rerankerFixture(page, false, {
    embedder: { reranker: { enabled: false } },
  });
  const bar = page.locator(".health-bar");
  const overview = page.locator(".settings-row").filter({ has: button("Manage"), hasText: "Reranker" });
  await expect(bar).toContainText("Reranker off");
  await button("Set up for me (recommended)").click();
  routes.start = r => {
    status.running = status.managed = true;
    return r.fulfill({ json: { ok: true, url: status.url } });
  };
  await button("Set it all up").click();
  await expect(button("Done")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(row).toContainText("On");
  await expect(bar).toContainText("Reranker configured");
  await button("Overview").click();
  await expect(overview).toContainText(status.model_name);
  await button("Recall").click();
  routes.stop = r => {
    status.running = status.managed = false;
    return r.fulfill({ json: { ok: true } });
  };
  await button("Turn off & stop the sidecar").click();
  await expect(row).toContainText("Off");
  await expect(bar).toContainText("Reranker off");
  await button("Overview").click();
  await expect(overview).toContainText("Off");
  await expect(overview).not.toContainText(status.model_name);
});

// The translucent error background can make axe report "incomplete". Use
// the browser's composited colors to check the small text on the actual dialog.
test("setup failure text meets 4.5 to 1 contrast in both themes", async ({ page }) => {
  const { routes, dialog, button } = await rerankerFixture(page);
  routes.start = r => r.fulfill({ status: 409, json: { error: "Setup already in progress" } });
  await button("Set up for me (recommended)").click();
  await button("Set it all up").click();
  const alert = dialog.getByRole("alert");
  await expect(alert).toContainText("Setup already in progress");
  for (const contrast of ["no-preference", "more"]) {
    await page.emulateMedia({ contrast });
    for (const theme of ["light", "dark"]) {
      await page.evaluate(mode => document.documentElement.dataset.theme = mode, theme);
      await expect.poll(() => alert.evaluate(el => {
        const ctx = document.createElement("canvas").getContext("2d");
        const luminance = color => {
          ctx.fillStyle = color;
          ctx.fillRect(0, 0, 1, 1);
          const [r, g, b, a] = ctx.getImageData(0, 0, 1, 1).data;
          if (a !== 255) throw new Error("Missing opaque background");
          const linear = c => c <= 10 ? c / 3294.6 : ((c / 255 + 0.055) / 1.055) ** 2.4;
          return 0.2126 * linear(r) + 0.7152 * linear(g) + 0.0722 * linear(b);
        };
        const backgrounds = [];
        for (let node = el; node; node = node.parentElement) {
          backgrounds.unshift(getComputedStyle(node).backgroundColor);
        }
        for (const color of backgrounds.slice(0, -1)) {
          ctx.fillStyle = color;
          ctx.fillRect(0, 0, 1, 1);
        }
        const bg = luminance(backgrounds.at(-1));
        const fg = luminance(getComputedStyle(el).color);
        return (Math.max(fg, bg) + 0.05) / (Math.min(fg, bg) + 0.05);
      }), { message: theme + " theme, contrast: " + contrast }).toBeGreaterThanOrEqual(4.5);
    }
  }
});

test("managed reranker availability in first setup follows the running service", async ({ page }) => {
  const pending = Promise.withResolvers();
  await open(page, "", r => pending.resolve(r));
  const status = {
    available: true, managed: true, running: false, binary_found: true,
    model_ready: true, url: "http://127.0.0.1:8082",
  };
  await page.route("**/dashboard/embeddings/status", r => r.fulfill({ json: { is_semantic: true } }));
  await page.route("**/settings/reranker", r => r.fulfill({ json: {
    enabled: true, kind: "llamacpp", url: status.url,
  } }));
  await page.route("**/reranker/setup/status", r => r.fulfill({ json: status }));
  await page.route("**/reranker/setup/start", r => {
    status.running = true;
    return r.fulfill({ json: { ok: true, url: status.url } });
  });
  await (await pending.promise).fulfill({ json: { done: false } });
  await page.getByRole("button", { name: /Start my own SAGE/ }).press("Enter");
  const setup = page.getByRole("dialog", { name: "Smart search" });
  await setup.getByRole("button", { name: /Set up the reranker/ }).click({ timeout: 5000 });
  await page.getByRole("button", { name: "Set it all up" }).click();
  await page.getByRole("button", { name: "Done", exact: true }).click();
  await expect(setup).toContainText("reranker is on too");
});

test("managed reranker only reports success after a working rank probe", async ({ page }) => {
  const { status, routes, dialog, row, button } = await rerankerFixture(page);
  await button("Set up for me (recommended)").click();
  await expect(button("Set it all up")).toBeVisible();
  status.managed = true;
  await button("Set it all up").press("Enter");
  await expect(dialog.getByRole("alert")).toContainText(/not running|could not be verified/i);
  await expect(button("Retry")).toBeFocused();
  await expect(dialog).not.toContainText("Reranker is on");
  await page.keyboard.press("Escape");
  await expect(row).toContainText("Unavailable");
  await button("Retry setup").click();
  await expect(button("Set it all up")).toBeVisible();
  routes.start = r => {
    status.running = true;
    return r.fulfill({ json: { ok: true, url: status.url } });
  };
  await button("Set it all up").press("Enter");
  await expect(dialog.getByRole("heading", { name: "Reranker is on" })).toBeVisible();
  await expect(button("Done")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(row).toContainText("On");
  await expect(row.getByLabel("Enable reranker")).toBeFocused();
});

test("managed reranker rejects unsuccessful and unverified starts without losing manual settings", async ({ page }) => {
  const { status, routes, dialog, row, button } = await rerankerFixture(page);
  const url = page.getByPlaceholder(/Reranker URL/);
  const model = page.getByPlaceholder(/Model \(default BAAI/);
  await url.fill("http://localhost:18081");
  await model.fill("Custom model");
  await button("Set up for me (recommended)").click();
  routes.start = r => r.fulfill({ status: 409, json: { error: "A transition is already in progress" } });
  await button("Set it all up").click();
  await expect(dialog.getByRole("alert")).toContainText("A transition is already in progress");
  routes.start = r => r.fulfill({ json: { ok: false, error: "Could not launch" } });
  await button("Retry").click();
  await expect(dialog.getByRole("alert")).toContainText("Could not launch");
  routes.start = r => {
    status.managed = true;
    return r.fulfill({ json: { ok: true, url: status.url } });
  };
  routes.status = r => r.abort();
  await button("Retry").click();
  await expect(dialog.getByRole("alert")).toContainText(/could not be verified/i);
  await expect(dialog).not.toContainText("Reranker is on");
  await button("Close").click();
  await expect(row).toContainText("Unavailable");
  await expect(url).toHaveValue("http://localhost:18081");
  await expect(model).toHaveValue("Custom model");
});

test("managed reranker returns to the enabled toggle when the opener goes away", async ({ page }) => {
  const { status, routes, button, row } = await rerankerFixture(page);
  await button("Set up for me (recommended)").press("Enter");
  const starting = Promise.withResolvers();
  routes.start = r => starting.resolve(r);
  await button("Set it all up").press("Enter");
  await expect(page.getByRole("dialog", { name: "Set up the reranker" })).toBeFocused();
  status.running = status.managed = true;
  await (await starting.promise).fulfill({ json: { ok: true, url: status.url } });
  await expect(button("Done")).toHaveAccessibleDescription("Reranker is on");
  await expect(button("Done")).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(row).toContainText("On");
  await expect(row.getByLabel("Enable reranker")).toBeFocused();
});

test("managed reranker status refresh respects a new keyboard target after Done", async ({ page }) => {
  const { status, routes, row, button } = await rerankerFixture(page);
  await button("Set up for me (recommended)").press("Enter");
  await expect(button("Set it all up")).toBeVisible();
  status.managed = status.running = true;
  await button("Set it all up").press("Enter");
  await expect(button("Done")).toBeFocused();
  const refreshing = Promise.withResolvers();
  routes.status = r => refreshing.resolve(r);
  await page.keyboard.press("Enter");
  await expect(button("Set up for me (recommended)")).toBeFocused();
  const recall = button("Recall");
  await recall.focus();
  await (await refreshing.promise).fulfill({ json: status });
  await expect(row).toContainText("On");
  await expect(recall).toBeFocused();
});

test("managed reranker preserves a failed stop and lets the user retry", async ({ page }) => {
  const { status, routes, row, button } = await rerankerFixture(page, true);
  const stop = button("Turn off & stop the sidecar");
  const stopping = Promise.withResolvers();
  routes.stop = route => stopping.resolve(route);
  await stop.press("Enter");
  await expect(stop).toBeDisabled();
  await (await stopping.promise).fulfill({ status: 502, json: { error: "Still stopping" } });
  const message = row.locator("..").getByRole("alert");
  await expect(message).toContainText("Still stopping");
  await expect(row.getByLabel("Enable reranker")).toBeChecked();
  routes.stop = r => r.fulfill({ json: { ok: false, error: "Stop rejected" } });
  await expect(stop).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(message).toContainText("Stop rejected");
  routes.stop = r => {
    status.managed = status.running = false;
    return r.fulfill({ json: { ok: true } });
  };
  await expect(stop).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(row).toContainText("Off");
  await expect(button("Set up for me (recommended)")).toBeEnabled();
  await expect(button("Set up for me (recommended)")).toBeFocused();
});

test("managed reranker toggle keeps keyboard focus for a retry and a confirmed stop", async ({ page }) => {
  const { routes, row, button } = await rerankerFixture(page, true);
  const toggle = row.getByLabel("Enable reranker");
  routes.stop = r => r.fulfill({ status: 502, json: { error: "Still stopping" } });
  await toggle.press("Space");
  await expect(row.locator("..").getByRole("alert")).toContainText("Still stopping");
  await expect(toggle).toBeChecked();
  await expect(toggle).toBeFocused();
  routes.stop = r => r.fulfill({ json: { ok: true } });
  await page.keyboard.press("Space");
  await expect(button("Set up for me (recommended)")).toBeEnabled();
  await expect(toggle).not.toBeChecked();
  await expect(toggle).toBeFocused();
});

test("managed reranker leaves focus alone if the user moved during Stop", async ({ page }) => {
  const { routes, button } = await rerankerFixture(page, true);
  const request = Promise.withResolvers();
  routes.stop = r => request.resolve(r);
  const stop = button("Turn off & stop the sidecar");
  await stop.press("Enter");
  await expect(stop).toBeDisabled();
  const recall = button("Recall");
  await recall.focus();
  await (await request.promise).fulfill({ status: 502, json: { error: "Still stopping" } });
  await expect(stop).toBeEnabled();
  await expect(recall).toBeFocused();
});

test("managed reranker closes a detached download without polling the closed wizard", async ({ page }) => {
  await page.clock.install();
  const { routes, status, dialog, button } = await rerankerFixture(page);
  const launch = button("Set up for me (recommended)");
  await expect(launch).toBeVisible();
  status.downloading = true;
  await launch.click();
  await expect(dialog).toContainText("started earlier");
  status.downloading = false;
  const refresh = page.waitForResponse("**/reranker/setup/status");
  await page.keyboard.press("Escape");
  await refresh;
  await expect(dialog).not.toBeAttached();
  let checks = 0;
  routes.status = r => { checks++; return r.fulfill({ json: status }); };
  await page.clock.fastForward(2500);
  await launch.click();
  await expect(dialog).toContainText("Set it all up");
  expect(checks).toBe(1);
});

test("compact navigation and history keep enlarged Settings controls on screen", async ({ page }) => {
  await page.setViewportSize({ width: 720, height: 520 });
  await open(page, "#/explore", (r) => r.fulfill({ json: { done: true } }));
  const button = (name) => page.getByRole("button", { name, exact: true });
  const menu = button("Menu");
  await button("Large text").click();
  await menu.press("Enter");
  await page.getByRole("button", { name: /^Settings -/ }).press("Enter");
  await expect(menu).toBeFocused();
  const settings = page.locator(".settings-page");
  for (const width of [720, 320]) {
    await page.setViewportSize({ width, height: 520 });
    for (const tab of await settings.locator(".settings-tab").all()) {
      await tab.press("Enter");
      await expect(tab).toHaveAttribute("aria-pressed", "true");
      expect(await settings.evaluate((el) => el.scrollWidth <= el.clientWidth + 1 && el.scrollLeft === 0)).toBe(true);
    }
  }
  await page.goBack();
  await expect(menu).toBeFocused();
  await page.goForward();
  await expect(menu).toBeFocused();
});

test("the returning guide and setup chooser give keyboard focus back to Settings", async ({ page }) => {
  await open(page, "#/settings", (r) => r.fulfill({ json: { done: true } }), undefined, true);
  const button = (name) => page.getByRole("button", { name, exact: typeof name === "string" });
  await expect(button("Close guide")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(page.locator(".top-bar h1")).toBeFocused();
  await button("Maintenance").press("Enter");
  await button("Run setup").press("Enter");
  await button(/Review this SAGE/).press("Enter");
  await button("Skip this step").press("Enter");
  await button("Connect an AI tool").press("Enter");
  await expect(button("Close AI tool setup")).toBeVisible();
  await expect(page.getByRole("dialog")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(button("Next")).toBeVisible();
  await expect(page.getByRole("dialog")).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(button("Run setup")).toBeFocused();
  await page.reload();
  await expect(button("Maintenance")).toBeVisible();
  await expect(page.locator(".help-overlay")).toHaveCount(0);
  await button(/^Help -/).press("Enter");
  await expect(button("Close guide")).toBeFocused();
  await button("Got it").press("Enter");
  await expect(button(/^Help -/)).toBeFocused();
});

test("a late guide cannot steal Enter from the focused Help button", async ({ page }) => {
  await page.setViewportSize({ width: 1200, height: 720 });
  const pending = Promise.withResolvers();
  await open(page, "#/brain", r => pending.resolve(r), undefined, true);
  await expect(page.locator(".mrib")).toBeVisible();
  const help = page.getByRole("button", { name: /^Help -/ });
  await page.getByRole("button", { name: /^Settings -/ }).focus();
  await page.keyboard.press("Tab");
  await expect(help).toBeFocused();

  const response = page.waitForResponse("**/dashboard/settings/onboarding");
  await (await pending.promise).fulfill({ json: { done: true } });
  await (await response).finished();
  await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
  await expect(help).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(page.getByRole("button", { name: "Close guide" })).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(help).toBeFocused();
});

test("a late empty-node check cannot replace a Help click with setup", async ({ page }) => {
  const pending = Promise.withResolvers();
  const empty = Promise.withResolvers();
  const writes = [];
  page.on("request", r => {
    if (r.method() === "POST" && r.url().endsWith("/settings/onboarding")) writes.push(r.url());
  });
  await open(page, "#/brain", r => pending.resolve(r), undefined, true);
  await expect(page.locator(".mrib")).toBeVisible();
  await page.route("**/dashboard/stats", r => empty.resolve(r), { times: 1 });
  await (await pending.promise).fulfill({ json: { done: false } });
  const stats = await empty.promise;
  await page.getByRole("button", { name: /^Help -/ }).hover();
  await page.mouse.down();
  const response = page.waitForResponse(r => r.request() === stats.request());
  await stats.fulfill({ json: { total_memories: 0 } });
  await (await response).finished();
  await page.evaluate(() => new Promise(done => requestAnimationFrame(() => requestAnimationFrame(done))));
  await page.mouse.up();
  await expect(page.getByRole("button", { name: "Close guide" })).toBeFocused();
  await expect(page.getByRole("button", { name: "Close setup" })).toHaveCount(0);
  expect(writes).toEqual([]);
  expect(await page.evaluate(() => localStorage.getItem("sage-help-dismissed"))).toBeNull();
});

for (const done of [false, true]) {
  test(`late ${done ? "guide" : "setup"} leaves an active Explorer search alone`, async ({ page }) => {
    const pending = Promise.withResolvers();
    const writes = [];
    page.on("request", (r) => {
      if (r.method() !== "GET" && r.url().endsWith("/settings/onboarding")) writes.push(r.url());
    });
    await open(page, "#/explore", (r) => pending.resolve(r), undefined, true);
    const search = page.getByLabel("Search loaded memories");
    await expect(search).toBeEditable();
    let last = await pending.promise;
    if (!done) {
      // Focus can change between the initial check and the empty-node check.
      const stats = Promise.withResolvers();
      await page.route("**/dashboard/stats", (r) => stats.resolve(r), { times: 1 });
      await last.fulfill({ json: { done: false } });
      last = await stats.promise;
    }
    await search.fill("Atl");
    const response = page.waitForResponse((r) => r.request() === last.request());
    await last.fulfill({ json: done ? { done } : { total_memories: 0 } });
    await (await response).finished();
    await page.keyboard.type("as");
    await expect(search).toBeFocused();
    await expect(search).toHaveValue("Atlas");
    await expect(page.getByRole("dialog")).toHaveCount(0);
    expect(writes).toEqual([]);
    expect(await page.evaluate(() => localStorage.getItem("sage-help-dismissed"))).toBeNull();
  });

  test(`late ${done ? "guide" : "setup"} cannot cover an active Connect agent dialog`, async ({ page }) => {
    const pending = Promise.withResolvers();
    const writes = [];
    page.on("request", (r) => {
      if (r.method() !== "GET" && r.url().endsWith("/settings/onboarding")) writes.push(r.url());
    });
    await open(page, "#/explore", (r) => pending.resolve(r), undefined, true);
    const trigger = page.getByRole("button", { name: "Connect agent", exact: true }).first();
    await trigger.press("Enter");
    await expect(page.getByRole("dialog")).toBeFocused();
    const response = page.waitForResponse("**/dashboard/settings/onboarding");
    await (await pending.promise).fulfill({ json: { done } });
    await (await response).finished();
    await expect(page.getByRole("dialog")).toHaveCount(1);
    await page.keyboard.press("Escape");
    await expect(trigger).toBeFocused();
    await expect(page.getByRole("dialog")).toHaveCount(0);
    expect(writes).toEqual([]);
    expect(await page.evaluate(() => localStorage.getItem("sage-help-dismissed"))).toBeNull();
  });
}

test("invalid preferences fall back and failed saves stay visible until resolved", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 640 });
  await page.addInitScript(() => {
    if (sessionStorage.getItem("seeded")) return;
    sessionStorage.setItem("seeded", "1");
    localStorage.setItem("sage-text-size", "large hidden");
    localStorage.setItem("sage-theme", "sepia");
    const write = Storage.prototype.setItem;
    Storage.prototype.setItem = function (key, value) {
      if (key === "sage-text-size" || key === "sage-theme")
        throw new DOMException("Storage unavailable", "QuotaExceededError");
      return write.call(this, key, value);
    };
    window.allowWrites = () => {
      Storage.prototype.setItem = write;
    };
  });
  await open(page, "#/explore", (route) =>
    route.fulfill({ json: { done: true } }),
  );
  const control = (name) => page.getByRole("button", { name, exact: true });
  await expect(control("Medium text")).toHaveAttribute("aria-pressed", "true");
  await expect(page.locator(".mx-list button")).toHaveCount(graph.nodes.length);
  await control("Switch to light theme").click();
  await control("Large text").click();
  const status = page.locator(".display-save-status");
  await expect(status).toContainText("reset on reload");
  await expect(page.locator("html")).toHaveAttribute("data-theme", "light");
  await expect(control("Large text")).toHaveAttribute("aria-pressed", "true");
  expect(
    await status.evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBeTruthy();
  await page.evaluate(() => window.allowWrites());
  await control("Switch to dark theme").click();
  await expect(status).toBeVisible();
  await control("Large text").click();
  await expect(status).toHaveCount(0);
  await page.reload();
  await expect(control("Large text")).toHaveAttribute("aria-pressed", "true");
});

test("guide opens on memory evidence and stays usable with keyboard, zoom and reduced motion", async ({
  page,
}) => {
  await page.emulateMedia({ reducedMotion: "reduce" });
  await open(page, "#/explore", (route) =>
    route.fulfill({ json: { done: true } }),
  );
  await expect(page.locator(".mx-list button")).toHaveCount(4);
  const help = page.getByRole("button", { name: /^Help -/ });
  const dialog = page.getByRole("dialog", { name: "CEREBRUM Guide" });
  const close = dialog.getByRole("button", { name: "Close guide" });
  await help.press("Enter");
  await expect(close).toBeFocused();
  await expect(
    dialog.getByRole("region", { name: "Trace a memory" }),
  ).toContainText("Task ownership");
  const topic = dialog.getByRole("button", { name: "Find anything" });
  await page.keyboard.press("Tab");
  await expect(dialog.locator(".guide-tab").first()).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(close).toBeFocused();
  await topic.press("Enter");
  await expect(topic).toHaveAttribute("aria-current", "true");
  await expect(
    dialog.getByRole("region", { name: "Find anything" }),
  ).toBeVisible();
  await expect(dialog.locator(".guide-section-content")).toHaveCSS(
    "animation-name",
    "none",
  );
  await page.keyboard.press("Escape");
  await expect(help).toBeFocused();
  await page.setViewportSize({ width: 320, height: 540 });
  await page.getByRole("button", { name: "Large text" }).click();
  const menu = page.getByRole("button", { name: "Menu", exact: true });
  await menu.press("Enter");
  await help.press("Enter");
  await expect(close).toBeFocused();
  const select = dialog.getByLabel("Guide topic", { exact: true });
  await expect(select).toHaveValue("explore");
  await page.keyboard.press("Tab");
  await expect(select).toBeFocused();
  const region = dialog.getByRole("region");
  await region.evaluate((el) => (el.scrollTop = el.scrollHeight));
  for (const key of await select
    .locator("option")
    .evaluateAll((opts) => opts.map((o) => o.value))) {
    await select.selectOption(key);
    const title = await select.locator("option:checked").textContent();
    await expect(region).toHaveAccessibleName(title);
    if (key === "sharing") {
      for (const label of ["Create a connection code", "I have a connection code",
        "Manage sharing", "What I share", "What I receive", "Save here"]) {
        await expect(region.getByText(label, { exact: true })).toBeVisible();
      }
      await expect(region).toContainText("You own the originals");
      await expect(region).toContainText("Stopping sharing won’t erase them");
    }
    expect(
      await region.evaluate(
        (el) => el.scrollTop === 0 && el.scrollWidth <= el.clientWidth + 1,
      ),
      title,
    ).toBe(true);
  }
  await select.focus();
  await page.keyboard.press("Tab");
  await expect(region).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(dialog.getByRole("button", { name: "Got it" })).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(menu).toBeFocused();
});

test("keyboard help fits compact menus and clears when its control changes", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 540 });
  await open(page, "#/explore", (r) => r.fulfill({ json: { done: true } }));
  const menu = page.getByRole("button", { name: "Menu", exact: true });
  const tip = page.getByRole("tooltip");
  const inside = async () => {
    await expect(tip).toBeVisible();
    expect(
      await tip.evaluate((el) => {
        const r = el.getBoundingClientRect();
        return (
          r.left >= 0 &&
          r.top >= 0 &&
          r.right <= innerWidth &&
          r.bottom <= innerHeight
        );
      }),
    ).toBe(true);
  };
  await menu.press("Enter");
  const health = page.getByRole("button", { name: "Node health", exact: true });
  await health.focus();
  await expect(health).toHaveAccessibleDescription(/consensus/);
  await inside();
  await page.keyboard.press("Escape");
  await expect(tip).toHaveCount(0);
  await expect(health).toBeFocused();
  await page.keyboard.press("Escape");
  await expect(menu).toBeFocused();
  const theme = page.getByRole("button", { name: "Switch to light theme" });
  await theme.evaluate((el) => {
    const hint = document.createElement("span");
    hint.id = "theme-scope";
    hint.hidden = true;
    hint.textContent = "Applies to this device";
    document.body.append(hint);
    el.setAttribute("aria-describedby", hint.id);
  });
  await theme.focus();
  await inside();
  await expect(theme).toHaveAccessibleDescription(
    /Applies to this device.*Switch to light theme/,
  );
  await theme.press("Enter");
  await expect(tip).toHaveCount(0);
  const dark = page.getByRole("button", { name: "Switch to dark theme" });
  await expect(dark).toBeFocused();
  await expect(dark).toHaveAccessibleDescription("Applies to this device");
});

test("question mark help and the Settings switch work by keyboard across reload", async ({
  page,
}) => {
  await open(page, "#/settings", (r) => r.fulfill({ json: { done: true } }));
  const trigger = page.locator(".settings-page .help-tip-trigger").first();
  await trigger.focus();
  const tip = page.getByRole("tooltip");
  await expect(tip).toHaveCount(1);
  await expect(trigger).toHaveAccessibleDescription(/consensus chain/);
  await page.keyboard.press("Escape");
  await expect(tip).toHaveCount(0);
  await trigger.press("Space");
  await expect(tip).toBeVisible();
  const maintenance = page.getByRole("button", {
    name: "Maintenance",
    exact: true,
  });
  await maintenance.press("Enter");
  const toggle = page.getByLabel("Enable contextual tooltips");
  await toggle.press("Space");
  await expect(toggle).not.toBeChecked();
  await expect(page.locator(".help-tip-trigger")).toHaveCount(0);
  await page.reload();
  await maintenance.press("Enter");
  await expect(toggle).not.toBeChecked();
  await expect(page.locator(".help-tip-trigger")).toHaveCount(0);
  await toggle.press("Space");
  await expect(toggle).toBeChecked();
  await expect(trigger).toBeVisible();
});

test("offline startup retries in place and opens the requested Explorer route", async ({
  page,
}) => {
  await page.setViewportSize({ width: 320, height: 300 });
  let attempts = 0,
    documents = 0,
    graphs = 0;
  page.on("request", (r) => {
    if (r.resourceType() === "document") documents++;
    if (r.url().includes("/memory/graph")) graphs++;
  });
  await open(
    page,
    "#/explore",
    (r) => r.fulfill({ json: { done: true } }),
    (route) => {
      attempts++;
      if (attempts === 1) return route.abort("connectionrefused");
      if (attempts === 2) return route.fulfill({ status: 503 });
      return route.fulfill({
        json: { auth_required: false, authenticated: true },
      });
    },
  );
  const retry = page.getByRole("button", { name: "Try again" });
  await expect(retry).toBeFocused();
  await expect(page.getByRole("alert")).toContainText(
    "Check that SAGE is running",
  );
  expect(
    await page
      .getByRole("main")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBe(true);
  await retry.press("Enter");
  await expect.poll(() => attempts).toBe(2);
  await expect(retry).toBeFocused();
  await expect(page.locator(".memory-explorer")).toHaveCount(0);
  expect(graphs).toBe(0);
  await retry.press("Space");
  await expect(page.locator(".mx-list button")).toHaveCount(graph.nodes.length);
  await expect(page).toHaveURL(/#\/explore$/);
  expect(documents).toBe(1);
  expect(attempts).toBe(3);
  expect(await page.evaluate(() => window.homeMounts)).toBe(0);
});

test("stalled startup times out and retry respects the locked node", async ({
  page,
}) => {
  const pending = Promise.withResolvers();
  let attempts = 0;
  const before = Date.now();
  await open(
    page,
    "#/explore",
    (r) => r.fulfill({ json: { done: true } }),
    (route) => {
      if (++attempts === 1) return pending.resolve(route);
      return route.fulfill({
        json: { auth_required: true, authenticated: false },
      });
    },
  );
  const stalled = await pending.promise;
  await expect(page.getByRole("status")).toContainText("Connecting to SAGE");
  const retry = page.getByRole("button", { name: "Try again" });
  await expect(retry).toBeFocused({ timeout: 15000 });
  expect(Date.now() - before).toBeGreaterThanOrEqual(9500);
  await retry.press("Enter");
  const locked = page.getByRole("heading", { name: "SAGE is Encrypted" });
  await expect(locked).toBeVisible();
  await stalled.fulfill({
    json: { auth_required: false, authenticated: true },
  });
  await expect(locked).toBeVisible();
  await expect(page.locator(".memory-explorer")).toHaveCount(0);
  expect(attempts).toBe(2);
});

test("Home brain controls follow document order in both directions", async ({ page }) => {
  await open(page, "#/brain", (r) => r.fulfill({ json: { done: true } }));
  const controls = page.locator(".mrib .hud");
  const rotation = controls.locator(".b-rot");
  const flow = controls.locator(".b-flow");
  const links = controls.locator(".b-typed");
  await rotation.press("Tab");
  await expect(flow).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(links).toBeFocused();
  await page.keyboard.press("Enter");
  await expect(links).toHaveAttribute("aria-pressed", "true");
  await page.keyboard.press("Shift+Tab");
  await expect(flow).toBeFocused();
  await page.keyboard.press("Shift+Tab");
  await expect(rotation).toBeFocused();
});

test("Home drops the old domain and pending graph when access changes", async ({ page }) => {
  await page.addInitScript(() => {
    window.EventSource = class extends EventTarget {
      constructor() {
        super();
        window.stream = this;
        setTimeout(() => this.onopen?.(), 0);
      }
      close() {}
    };
  });
  await open(page, "#/settings", r => r.fulfill({ json: { done: true } }));
  const initialGraph = Promise.withResolvers();
  const filteredGraph = Promise.withResolvers();
  let revoked = false;
  const filters = [];
  await page.route("**/dashboard/stats", route => revoked
    ? route.fulfill({ status: 403, json: { error: "No longer available" } })
    : route.fulfill({ json: { total_memories: 3, by_domain: { "old.team": 3 } } }));
  await page.route("**/dashboard/memory/graph?**", route => {
    const domain = new URL(route.request().url()).searchParams.get("domain");
    if (!revoked) return (domain ? filteredGraph : initialGraph).resolve(route);
    filters.push(domain);
    return route.fulfill({ status: 503, json: { error: "Unavailable" } });
  });
  await page.goto("http://startup.test/ui/#/brain");
  const first = await initialGraph.promise;
  const inventory = page.locator(".brain-domain-inventory");
  await inventory.getByRole("button", { name: "Show domain sources" }).click();
  await inventory.getByRole("button", { name: /old\.team/ }).click();
  await expect(inventory.getByRole("button", { name: "Show whole brain" })).toBeVisible();
  const filtered = await filteredGraph.promise;
  expect(new URL(filtered.request().url()).searchParams.get("domain")).toBe("old.team");

  revoked = true;
  await page.evaluate(() => window.stream.dispatchEvent(
    new MessageEvent("access", { data: JSON.stringify({ by_domain: { "injected.team": 5 } }) }),
  ));
  await expect(inventory).toContainText("Memory view temporarily unavailable");
  await expect(page.locator(".brain-empty-overlay")).toContainText("Memory view temporarily unavailable");
  for (const stale of [filtered, first]) {
    const complete = page.waitForResponse(r => r.request() === stale.request() && r.status() === 200);
    await stale.fulfill({ json: graph });
    await (await complete).finished();
  }
  // Wait for the native refresh retry, not an arbitrary delay.
  await expect.poll(() => filters.length).toBeGreaterThanOrEqual(2);
  expect(filters.every(filter => filter === null)).toBe(true);
  await expect(page.locator(".mri-wrap")).not.toContainText(/old\.team|injected\.team/);
  await expect(page.locator(".brain-empty-overlay")).toContainText("Memory view temporarily unavailable");
});

test("3D Brain starts unobstructed with live SSE pulse, mode switcher, and ⌘K Spotlight", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  await page.addInitScript(() => {
    window.EventSource = class extends EventTarget {
      constructor() {
        super();
        window.stream = this;
        setTimeout(() => this.onopen?.(), 0);
      }
      close() {}
    };
  });
  await open(page, "#/brain", r => r.fulfill({ json: { done: true } }));
  await page.route("**/dashboard/stats", route => route.fulfill({
    json: { total_memories: 42, by_domain: { "alpha.team": 20, "beta.team": 22 } },
  }));
  await page.route("**/dashboard/memory/graph?**", route => route.fulfill({ json: graph }));
  await page.route("**/dashboard/memory/list?**", route => route.fulfill({
    json: { memories: [{ memory_id: "m1", domain: "alpha.team", memory_type: "fact", content: "Spotlight verified memory" }] },
  }));
  await page.route("**/dashboard/agents", route => route.fulfill({
    json: { agents: [{ id: "ag1", name: "codex/sage", display_name: "Rivet", role: "member" }] },
  }));
  await page.route("**/dashboard/network/synapses**", route => route.fulfill({
    json: { neurons: [], synapses: [] },
  }));
  await page.reload();
  const inventory = page.locator(".brain-domain-inventory");
  await expect(inventory).toHaveClass(/collapsed/);
  await expect(page.locator(".mrib .mode-switcher")).toBeVisible();
  await expect(page.locator(".mrib .live-feed")).toContainText("Live · Brain synced");
  await page.evaluate(() => window.stream.dispatchEvent(
    new MessageEvent("remember", { data: JSON.stringify({ type: "remember", memory_id: "m1", domain: "alpha.team" }) }),
  ));
  await expect(page.locator(".mrib .live-feed")).toContainText("Happening now");
  await expect(page.locator(".mrib .live-feed")).toContainText("Memory saved");
  await page.locator(".mrib .ms-connectome").click();
  await expect(page.locator(".mrib .ms-connectome")).toHaveAttribute("aria-pressed", "true");
  await page.locator(".mrib .ms-memory").click();
  await expect(page.locator(".mrib .ms-memory")).toHaveAttribute("aria-pressed", "true");
  await page.keyboard.press("Control+k");
  const spotlight = page.getByRole("dialog", { name: "Search CEREBRUM" });
  await expect(spotlight).toBeVisible();
  await spotlight.getByRole("searchbox").fill("Spotlight");
  await expect(spotlight.getByRole("option", { name: /Spotlight verified memory/ })).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(spotlight).toHaveCount(0);
});

test("3D Brain paints cached Memories and Agents instantly on toggle and fails closed on 403", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  let memoryReads = 0, synapseReads = 0;
  let holdNextMemory = null, holdNextSynapse = null, failNextMemory403 = false;
  await open(page, "#/brain", r => r.fulfill({ json: { done: true } }));
  await page.route("**/dashboard/stats", route => route.fulfill({
    json: { total_memories: 2, by_domain: { "alpha.team": 2 } },
  }));
  await page.route("**/dashboard/memory/graph?**", async route => {
    memoryReads++;
    if (failNextMemory403) return route.fulfill({ status: 403, json: { error: "revoked" } });
    if (holdNextMemory) {
      const gate = holdNextMemory;
      holdNextMemory = null;
      await gate.promise;
    }
    return route.fulfill({ json: graph });
  });
  await page.route("**/dashboard/network/synapses**", async route => {
    synapseReads++;
    if (holdNextSynapse) {
      const gate = holdNextSynapse;
      holdNextSynapse = null;
      await gate.promise;
    }
    return route.fulfill({
      json: {
        neurons: [
          { agent_id: "ag-1", name: "fulcrum", display_name: "Fulcrum", role: "member", domain: "ops" },
          { agent_id: "ag-2", name: "rivet", display_name: "Rivet", role: "member", domain: "ops" },
        ],
        synapses: [{ from_agent: "ag-1", to_agent: "ag-2", count: 4, last_fired: "2026-12-30T00:00:00Z" }],
      },
    });
  });
  await page.reload();
  // Warm memory cache (shared `graph` fixture has total: 4).
  await expect(page.locator(".mrib .nn")).toHaveText("4");
  // Switch to Agents to warm connectome cache (2 neurons, 1 synapse).
  await page.locator(".mrib .ms-connectome").click();
  await expect(page.locator(".mrib .nn")).toHaveText("2");
  await expect(page.locator(".mrib .ne")).toHaveText("1");
  // Hold the background SWR fetch for Memories — toggle must still paint cached count immediately!
  const memGate = (holdNextMemory = Promise.withResolvers());
  await page.locator(".mrib .ms-memory").click();
  await expect(page.locator(".mrib .nn")).toHaveText("4");
  await expect(page.locator(".mrib .flag")).not.toHaveText("Loading…");
  memGate.resolve();
  // Hold the background SWR fetch for Agents — toggle back must also paint cached neurons & synapses immediately!
  const synGate1 = (holdNextSynapse = Promise.withResolvers());
  await page.locator(".mrib .ms-connectome").click();
  await expect(page.locator(".mrib .nn")).toHaveText("2");
  await expect(page.locator(".mrib .ne")).toHaveText("1");
  synGate1.resolve();
  await expect.poll(() => memoryReads).toBeGreaterThanOrEqual(2);
  await expect.poll(() => synapseReads).toBeGreaterThanOrEqual(2);
  // 403 revocation on background refresh must fail closed, clear cached data, and drop all modes.
  failNextMemory403 = true;
  await page.locator(".mrib .ms-memory").click();
  await expect(page.locator(".mrib .nn")).toHaveText("—");
  await expect(page.locator(".mrib .flag")).toContainText("unavailable");
  // Connectome cache must also be evicted after 403 (unavailable notice exposes .b-mode).
  const synGate2 = (holdNextSynapse = Promise.withResolvers());
  await page.locator(".mrib .b-mode").click();
  await expect(page.locator(".mrib .nn")).toHaveText("—");
  synGate2.resolve();
  await expect(page.locator(".mrib .nn")).toHaveText("2");
});

test("top titlebar displays installed version and clickable SAGE process CPU/RAM telemetry", async ({ page }) => {
  await page.setViewportSize({ width: 1280, height: 800 });
  await open(page, "#/brain", r => r.fulfill({ json: { done: true } }));
  await page.route("**/dashboard/health", route => route.fulfill({
    json: {
      sage: "running",
      version: "12.0.0-rc.10",
      uptime: "12m34s",
      process: { cpu_percent: 2.3, memory_bytes: 157286400, goroutines: 48 },
    },
  }));
  await page.route("**/dashboard/stats", route => route.fulfill({
    json: { total_memories: 4, by_domain: { "alpha.team": 4 } },
  }));
  await page.route("**/dashboard/memory/graph?**", route => route.fulfill({ json: graph }));
  await page.reload();
  const versionBadge = page.locator(".top-bar h1 .sage-version");
  await expect(versionBadge).toBeVisible();
  await expect(versionBadge).toHaveText("v12.0.0-rc.10");
  const telemetry = page.locator(".top-bar .topbar-telemetry");
  await expect(telemetry).toBeVisible();
  await expect(telemetry).toContainText("CPU 2.3%");
  await expect(telemetry).toContainText("RAM 150 MB");
  await telemetry.click();
  await expect(page.locator(".top-bar .topbar-page")).toHaveText("Node health");
  // Narrow viewports hide telemetry (<=1020px) and version pill (<=480px) without clipping.
  await page.setViewportSize({ width: 900, height: 700 });
  await expect(telemetry).toBeHidden();
  await expect(versionBadge).toBeVisible();
  await page.setViewportSize({ width: 480, height: 700 });
  await expect(versionBadge).toBeHidden();
  await expect(telemetry).toBeHidden();
  expect(await page.locator(".top-bar").evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
});

for (const asset of ["/ui/css/sage.css", "/ui/js/vendor/preact.umd.js"]) {
  test("dashboard can reload while a dependency hangs: " + asset, async ({ page }) => {
    await page.setViewportSize({ width: 320, height: 256 });
    await page.clock.install();
    const stalled = Promise.withResolvers();
    let documents = 0;
    await page.route("**/*", route => {
      const { pathname } = new URL(route.request().url());
      if (pathname === "/ui/") documents++;
      if (pathname === asset && documents === 1) return stalled.resolve();
      if (pathname.startsWith("/ui/"))
        return route.fulfill({ path: "web/static/" + (pathname.slice(4) || "index.html") });
      if (pathname === "/v1/dashboard/auth/check")
        return route.fulfill({ json: { auth_required: true, authenticated: false } });
      return route.abort();
    });
    await page.goto("http://startup.test/ui/#/explore", { waitUntil: "commit" });
    await stalled.promise;
    const shell = page.locator("#sage-bootstrap-shell");
    await expect(shell).toBeVisible();
    await page.clock.fastForward(10001);
    await expect(shell).toContainText("ui-bootstrap/timeout");
    const reload = page.getByRole("button", { name: "Reload CEREBRUM" });
    await expect(reload).toBeFocused();
    await expect(shell.getByRole("heading")).toBeInViewport({ ratio: 1 });
    await expect(reload).toBeInViewport({ ratio: 1 });
    expect(await reload.evaluate(el => {
      const rect = el.getBoundingClientRect();
      return el === document.elementFromPoint(rect.x + rect.width / 2, rect.y + rect.height / 2)
        && document.documentElement.scrollWidth <= innerWidth;
    })).toBe(true);
    await page.keyboard.press("Enter");
    await expect(page.getByRole("heading", { name: "SAGE is Encrypted" })).toBeVisible();
    await expect(shell).toHaveCount(0);
    await expect(page).toHaveURL(/#\/explore$/);
    expect(documents).toBe(2);
  });
}

test("opening screen paints while a stylesheet is pending and a failed style keeps Reload usable", async ({ page }) => {
  const pending = Promise.withResolvers();
  let authCalls = 0;
  await page.route("**/*", route => {
    const { pathname } = new URL(route.request().url());
    if (pathname === "/ui/css/memory-explorer.css") return pending.resolve(route);
    if (pathname.startsWith("/ui/"))
      return route.fulfill({ path: "web/static/" + (pathname.slice(4) || "index.html") });
    if (pathname === "/v1/dashboard/auth/check") authCalls++;
    return route.abort();
  });
  await page.goto("http://startup.test/ui/", { waitUntil: "commit" });
  const style = await pending.promise;
  await expect(page.getByRole("heading", { name: "Opening your SAGE brain" })).toBeVisible();
  // A DOM node can be visible to automation while WebKit suspends frames.
  // Keep the native clock: a synthetic requestAnimationFrame masks the hang.
  await page.evaluate(() => {
    requestAnimationFrame(() => requestAnimationFrame(() => { window.framesObserved = true; }));
  });
  await expect.poll(() => page.evaluate(() => window.framesObserved)).toBe(true);
  await style.abort();
  await page.waitForLoadState("load");
  await expect(page.getByRole("alert")).toContainText("ui-bootstrap/style-load");
  await expect(page.getByRole("button", { name: "Reload CEREBRUM" })).toBeFocused();
  expect(authCalls).toBe(0);
});
