// Automated WCAG/axe checks against a disposable daemon and the shell recovery
// page. Run through explorer-live.mjs --a11y; never against a live node.
import { createHash } from "node:crypto";
import { readFile, writeFile } from "node:fs/promises";
import { createRequire } from "node:module";
import { fileURLToPath, pathToFileURL } from "node:url";
import { resolve } from "node:path";

const require = createRequire(import.meta.url);
const axeSource = await readFile(require.resolve("axe-core/axe.min.js"), "utf8");
const axeTags = [
  "wcag2a",
  "wcag2aa",
  "wcag21a",
  "wcag21aa",
  "wcag22aa",
  "best-practice",
];
const manualReview = {
  "guide-modal-token-surface":
    "Solid modal/callout token pairs in both themes; minimum 5.0:1",
  "chain-health-gradient-token-surface":
    "Theme tokens over chain gradient/card stops; minimum 4.9:1",
  "mri-canvas-token-surface":
    "MRI panel, canvas, and pressed-control colors; minimum 4.7:1",
  "brain-domain-inventory-token-surface":
    "Domain inventory panel, buttons, badges, and placeholder; minimum 4.9:1",
  "sidebar-logo-gradient":
    "on-accent against both gradient stops and midpoint; minimum 4.56:1",
  "empty-state-gradient-token-surface":
    "Empty-state overlay colors in both themes; minimum 5.4:1",
  "mx-map-canvas-token-surface":
    "Map hint against both radial-gradient stops; minimum 9.3:1",
  "icon-button-token-surface":
    "Status glyphs and toggle glyphs inherit accessible button colors; minimum 5.2:1",
  "status-glyph-token-surface":
    "Federation check mark on accent-tinted rail; minimum 4.6:1",
  "input-placeholder-token-surface":
    "Input placeholder colors on elevated fields; minimum 5.2:1",
};
const shellStates = [
  "starting",
  "slow-start",
  "dashboard-delayed",
  "unavailable",
  "retrying",
  "exhausted",
  "locked",
  "draining",
  "failed",
  "version-mismatch",
  "incompatible",
];

async function injectAxe(page) {
  // Run the pinned test library through Playwright. An inline script element
  // is correctly rejected by the dashboard's production content policy.
  if (!(await page.evaluate(() => typeof window.axe?.run === "function")))
    await page.evaluate(axeSource);
}

function summarizeNode(node) {
  return {
    target: node.target,
    html: node.html.length > 500 ? node.html.slice(0, 500) + "…" : node.html,
    failureSummary: node.failureSummary || "",
    ...(node.group ? { group: node.group } : {}),
  };
}

async function scan(page, surfaces, name, details = {}) {
  await injectAxe(page);
  const result = await page.evaluate(async (tags) => {
    const classifyIncomplete = (ruleId, node) => {
      if (ruleId !== "color-contrast") return "UNRESOLVED";
      let element;
      try {
        element = document.querySelector(node.target.join(" "));
      } catch {
        return "UNRESOLVED";
      }
      if (!element) return "UNRESOLVED";
      const within = (selector) => !!element.closest(selector);
      if (within(".help-overlay")) return "guide-modal-token-surface";
      if (within(".mrib") || within(".scene-container"))
        return "mri-canvas-token-surface";
      if (within(".brain-domain-inventory"))
        return "brain-domain-inventory-token-surface";
      if (within(".mx-map")) return "mx-map-canvas-token-surface";
      if (within(".sidebar-logo")) return "sidebar-logo-gradient";
      if (within(".empty-state")) return "empty-state-gradient-token-surface";
      if (within(".chain-health-section"))
        return "chain-health-gradient-token-surface";
      if (within(".settings-section")) return "settings-solid-token-surface";
      if (within(".fed-green-rail")) return "status-glyph-token-surface";
      if (element.matches("input, textarea") || within("input, textarea"))
        return "input-placeholder-token-surface";
      if (within("button")) return "icon-button-token-surface";
      return "UNRESOLVED";
    };
    const output = await window.axe.run(document, {
      runOnly: { type: "tag", values: tags },
      resultTypes: ["violations", "incomplete"],
    });
    const slim = (items, label) =>
      items.map((item) => ({
        id: item.id,
        impact: item.impact,
        help: item.help,
        helpUrl: item.helpUrl,
        nodes: item.nodes.map((node) => ({
          target: node.target,
          html: node.html,
          failureSummary: node.failureSummary || "",
          group:
            label === "incomplete"
              ? classifyIncomplete(item.id, node)
              : undefined,
        })),
      }));
    return {
      version: window.axe.version,
      violations: slim(output.violations, "violations"),
      incomplete: slim(output.incomplete, "incomplete"),
    };
  }, axeTags);
  const serialize = (items) =>
    items.map((item) => ({
      ...item,
      nodes: item.nodes.map(summarizeNode),
    }));
  const violations = serialize(result.violations);
  const incomplete = serialize(result.incomplete);
  const count = (items, impacts) =>
    items
      .filter((item) => impacts.includes(item.impact))
      .reduce((total, item) => total + item.nodes.length, 0);
  surfaces.push({
    name,
    ...details,
    axe: result.version,
    counts: {
      critical: count(violations, ["critical"]),
      serious: count(violations, ["serious"]),
      moderate: count(violations, ["moderate"]),
      minor: count(violations, ["minor"]),
      incompleteCritical: count(incomplete, ["critical"]),
      incompleteSerious: count(incomplete, ["serious"]),
    },
    violations,
    seriousIncomplete: incomplete.filter((item) =>
      ["critical", "serious"].includes(item.impact),
    ),
  });
}

async function waitForShellReady(page) {
  await page.waitForFunction(
    () => !document.querySelector("#sage-bootstrap-shell"),
    null,
    { timeout: 20000 },
  );
  await page.waitForTimeout(500);
}

async function visit(page, hash, settleMs = 900) {
  await page.evaluate((next) => {
    window.location.hash = next;
  }, hash);
  await page.waitForTimeout(settleMs);
  const pageLabel = await page.evaluate(
    () =>
      document.querySelector(".topbar-page")?.textContent?.trim() ||
      document.title,
  );
  return pageLabel;
}

async function closeGuide(page, surfaces, theme, viewport) {
  const guide = page.locator("dialog.help-overlay[open]");
  if (!(await guide.count())) return;
  const tabs = page.locator(".guide-tabs .guide-tab");
  const tabCount = await tabs.count();
  if (tabCount) {
    for (let i = 0; i < tabCount; i++) {
      await tabs.nth(i).click();
      await page.waitForTimeout(100);
      const title = (await page.locator("#guide-topic").innerText()).trim();
      await scan(page, surfaces, `dashboard-guide-${title}-${theme}`, {
        kind: "browser",
        route: "/ui/",
        guideTopic: title,
        theme,
        viewport,
      });
    }
  } else {
    await scan(page, surfaces, `dashboard-guide-${theme}`, {
      kind: "browser",
      route: "/ui/",
      theme,
      viewport,
    });
  }
  await page.getByRole("button", { name: "Close guide" }).click();
  await guide.waitFor({ state: "hidden", timeout: 10000 });
  await page.waitForTimeout(300);
}

async function scanShellRecovery(browser, surfaces) {
  const page = await browser.newPage({
    viewport: { width: 1180, height: 800 },
  });
  const shellURL = pathToFileURL(
    fileURLToPath(
      new URL("../../desktop/sage-shell/ui/index.html", import.meta.url),
    ),
  ).href;
  await page.emulateMedia({ colorScheme: "light", reducedMotion: "no-preference" });
  await page.goto(shellURL, { waitUntil: "domcontentloaded" });
  await page.waitForSelector("h1");
  for (const state of shellStates) {
    await page.evaluate((target) => {
      window.location.hash = target;
    }, state);
    await page.waitForTimeout(100);
    await scan(page, surfaces, `shell-${state}-light`, {
      kind: "shell",
      state,
      theme: "light",
      viewport: "1180x800",
    });
  }
  await page.evaluate(() => {
    window.location.hash = "unavailable";
  });
  await page.locator("#support summary").click();
  await scan(page, surfaces, "shell-unavailable-help-open-light", {
    kind: "shell",
    state: "unavailable",
    helpOpen: true,
    theme: "light",
    viewport: "1180x800",
  });

  await page.setViewportSize({ width: 390, height: 844 });
  await page.emulateMedia({ colorScheme: "dark" });
  for (const state of [
    "starting",
    "unavailable",
    "retrying",
    "locked",
    "version-mismatch",
  ]) {
    await page.evaluate((target) => {
      window.location.hash = target;
    }, state);
    await page.waitForTimeout(100);
    const details = page.locator(`#${state} details`);
    if ((await details.count()) && !(await details.first().getAttribute("open")))
      await details.first().locator("summary").click();
    await scan(page, surfaces, `shell-${state}-dark-narrow`, {
      kind: "shell",
      state,
      detailsOpen: (await details.count()) > 0,
      theme: "dark",
      viewport: "390x844",
    });
  }

  await page.setViewportSize({ width: 1180, height: 800 });
  await page.emulateMedia({
    colorScheme: "light",
    contrast: "more",
    reducedMotion: "reduce",
  });
  await page.reload({ waitUntil: "domcontentloaded" });
  await page.evaluate(() => {
    window.location.hash = "starting";
  });
  await page.waitForSelector("#starting-title");
  for (const state of shellStates) {
    await page.evaluate((target) => {
      window.location.hash = target;
    }, state);
    await page.waitForTimeout(100);
    await scan(page, surfaces, `shell-${state}-high-contrast-light`, {
      kind: "shell",
      state,
      theme: "light",
      contrast: "more",
      reducedMotion: "reduce",
      viewport: "1180x800",
    });
  }
  await page.emulateMedia({
    colorScheme: "dark",
    contrast: "more",
    reducedMotion: "reduce",
  });
  for (const state of shellStates) {
    await page.evaluate((target) => {
      window.location.hash = target;
    }, state);
    await page.waitForTimeout(100);
    await scan(page, surfaces, `shell-${state}-high-contrast-dark`, {
      kind: "shell",
      state,
      theme: "dark",
      contrast: "more",
      reducedMotion: "reduce",
      viewport: "1180x800",
    });
  }
  await page.close();
}

export async function exerciseA11y(node, browser, metadata = {}) {
  const surfaces = [];
  await scanShellRecovery(browser, surfaces);

  const context = await browser.newContext({
    viewport: { width: 1440, height: 900 },
    colorScheme: "dark",
  });
  const page = await context.newPage();
  const resetOnboarding = await fetch(
    node.origin + "/v1/dashboard/settings/onboarding",
    {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        Origin: node.origin,
        "Sec-Fetch-Site": "same-origin",
      },
      body: JSON.stringify({ done: false }),
    },
  );
  if (!resetOnboarding.ok)
    throw Error("Could not reset onboarding for the disposable profile");
  await page.goto(node.origin + "/ui/", { waitUntil: "domcontentloaded" });
  await waitForShellReady(page);
  const closeSetup = page.getByRole("button", { name: "Close setup" });
  await closeSetup.waitFor({ state: "visible", timeout: 10000 });
  await scan(page, surfaces, "dashboard-onboarding-dark", {
    kind: "browser",
    route: "/ui/",
    theme: "dark",
    viewport: "1440x900",
  });
  await page.evaluate(() =>
    document.documentElement.setAttribute("data-theme", "light"),
  );
  await page.waitForTimeout(300);
  await scan(page, surfaces, "dashboard-onboarding-light", {
    kind: "browser",
    route: "/ui/",
    theme: "light",
    viewport: "1440x900",
  });
  await page.evaluate(() =>
    document.documentElement.removeAttribute("data-theme"),
  );
  await page.waitForTimeout(300);
  await closeSetup.click();
  await closeSetup.waitFor({ state: "hidden", timeout: 10000 });
  await page.waitForTimeout(500);
  await page.evaluate(() => window.__sageOpenHelp?.("getting-started"));
  await page
    .locator("dialog.help-overlay[open]")
    .waitFor({ state: "visible", timeout: 5000 });
  await closeGuide(page, surfaces, "dark", "1440x900");

  const routes = [
    ["overview", "#/overview", "Overview"],
    ["brain", "#/brain", "Home"],
    ["explore", "#/explore", "Memory explorer"],
    ["search", "#/search", "Search"],
    ["tasks", "#/tasks", "Tasks"],
    ["pipeline", "#/pipeline", "Tasks"],
    ["import", "#/import", "Import"],
    ["network", "#/network", "Agents"],
    ["access", "#/access", "Access Controls"],
    ["federation", "#/federation", "Federation"],
    ["settings", "#/settings", "Settings"],
  ];
  for (const [name, hash, expectedHeading] of routes) {
    const heading = await visit(page, hash);
    if (heading !== expectedHeading)
      throw Error(
        `Route ${hash} rendered heading ${JSON.stringify(heading)}, expected ${JSON.stringify(expectedHeading)}`,
      );
    await scan(page, surfaces, `dashboard-${name}-dark`, {
      kind: "browser",
      route: hash,
      heading,
      theme: "dark",
      viewport: "1440x900",
    });
  }

  await page.evaluate(() => localStorage.setItem("sage-theme", "light"));
  await page.reload({ waitUntil: "domcontentloaded" });
  await waitForShellReady(page);
  await closeGuide(page, surfaces, "light", "1440x900");
  for (const [name, hash] of [
    ["overview", "#/overview"],
    ["brain", "#/brain"],
    ["explore", "#/explore"],
    ["tasks", "#/tasks"],
    ["settings", "#/settings"],
  ]) {
    const heading = await visit(page, hash);
    await scan(page, surfaces, `dashboard-${name}-light`, {
      kind: "browser",
      route: hash,
      heading,
      theme: "light",
      viewport: "1440x900",
    });
  }
  await page.setViewportSize({ width: 720, height: 450 });
  await closeGuide(page, surfaces, "light", "720x450");
  const narrowHeading = await visit(page, "#/explore");
  const overflow = await page.evaluate(
    () => document.documentElement.scrollWidth > window.innerWidth + 1,
  );
  await scan(page, surfaces, "dashboard-explore-light-narrow", {
    kind: "browser",
    route: "#/explore",
    heading: narrowHeading,
    theme: "light",
    viewport: "720x450",
    horizontalOverflow: overflow,
  });

  await page.setViewportSize({ width: 1440, height: 900 });
  await page.evaluate(() => localStorage.setItem("sage-theme", "dark"));
  await page.emulateMedia({
    colorScheme: "dark",
    contrast: "more",
    reducedMotion: "reduce",
  });
  await page.reload({ waitUntil: "domcontentloaded" });
  await waitForShellReady(page);
  if (await page.locator("dialog.help-overlay[open]").count()) {
    await page.getByRole("button", { name: "Close guide" }).click();
    await page.waitForTimeout(300);
  }
  for (const [name, hash] of routes) {
    const heading = await visit(page, hash);
    await scan(page, surfaces, `dashboard-${name}-high-contrast-dark`, {
      kind: "browser",
      route: hash,
      heading,
      theme: "dark",
      contrast: "more",
      reducedMotion: "reduce",
      viewport: "1440x900",
    });
  }
  await page.evaluate(() => {
    localStorage.setItem("sage-theme", "light");
    document.documentElement.setAttribute("data-theme", "light");
  });
  await page.emulateMedia({
    colorScheme: "light",
    contrast: "more",
    reducedMotion: "reduce",
  });
  for (const [name, hash] of [
    ["overview", "#/overview"],
    ["brain", "#/brain"],
    ["explore", "#/explore"],
    ["tasks", "#/tasks"],
    ["settings", "#/settings"],
  ]) {
    const heading = await visit(page, hash);
    await scan(page, surfaces, `dashboard-${name}-high-contrast-light`, {
      kind: "browser",
      route: hash,
      heading,
      theme: "light",
      contrast: "more",
      reducedMotion: "reduce",
      viewport: "1440x900",
    });
  }

  const totals = surfaces.reduce(
    (sum, surface) => {
      for (const impact of [
        "critical",
        "serious",
        "moderate",
        "minor",
        "incompleteCritical",
        "incompleteSerious",
        "incompleteUnresolved",
      ])
        sum[impact] += surface.counts[impact];
      return sum;
    },
    {
      critical: 0,
      serious: 0,
      moderate: 0,
      minor: 0,
      incompleteCritical: 0,
      incompleteSerious: 0,
      incompleteUnresolved: 0,
    },
  );
  totals.incompleteUnresolved = surfaces.reduce(
    (total, surface) =>
      total +
      surface.seriousIncomplete.reduce(
        (count, item) =>
          count +
          item.nodes.filter((node) => node.group === "UNRESOLVED").length,
        0,
      ),
    0,
  );
  const incompleteByGroup = {};
  for (const surface of surfaces)
    for (const item of surface.seriousIncomplete)
      for (const node of item.nodes)
        if (node.group && node.group !== "UNRESOLVED")
          incompleteByGroup[node.group] = (incompleteByGroup[node.group] || 0) + 1;
  for (const group of Object.keys(incompleteByGroup))
    if (!manualReview[group])
      throw Error(`Incomplete serious results need manual review: ${group}`);
  const reviewedIncomplete = Object.fromEntries(
    Object.entries(manualReview).map(([group, method]) => [
      group,
      { nodes: incompleteByGroup[group] || 0, method },
    ]),
  );
  const shellUiSha256 = {};
  const shellUiRoot = new URL("../../desktop/sage-shell/ui/", import.meta.url);
  for (const name of ["index.html", "recovery.css", "recovery.js"])
    shellUiSha256[name] = createHash("sha256")
      .update(await readFile(new URL(name, shellUiRoot)))
      .digest("hex");
  const report = {
    schema: "dev.sage.cerebrum.axe/v1",
    recordedAt: new Date().toISOString(),
    axe: surfaces[0]?.axe || "",
    candidate: {
      version: String(metadata.version || ""),
      daemon_sha256: String(metadata.daemon_sha256 || ""),
      shell_ui_sha256: shellUiSha256,
    },
    tags: axeTags,
    surfaces,
    totals,
    reviewedIncomplete,
    severe: surfaces.flatMap((surface) =>
      surface.violations
        .filter((violation) => ["critical", "serious"].includes(violation.impact))
        .map((violation) => ({
          surface: surface.name,
          id: violation.id,
          impact: violation.impact,
          help: violation.help,
          nodes: violation.nodes,
        })),
    ),
  };
  if (process.env.SAGE_A11Y_REPORT)
    await writeFile(
      resolve(process.env.SAGE_A11Y_REPORT),
      JSON.stringify(report, null, 2) + "\n",
    );
  console.log(
    JSON.stringify({
      surfaces: surfaces.length,
      totals,
      severe: report.severe.map(({ surface, id, impact, nodes }) => ({
        surface,
        id,
        impact,
        nodes: nodes.length,
      })),
    }),
  );
  for (const item of report.severe) {
    console.error(
      `${item.surface}: ${item.impact} ${item.id} (${item.nodes.length}) — ${item.help}`,
    );
    for (const node of item.nodes.slice(0, 3))
      console.error(`  ${node.target.join(" ")}`);
  }
  if (totals.critical || totals.serious || totals.incompleteUnresolved) {
    await page.close();
    await context.close();
    throw Error(
      `Axe found ${totals.critical} critical, ${totals.serious} serious, and ${totals.incompleteUnresolved} unresolved serious incomplete results`,
    );
  }
  await page.close();
  await context.close();
  console.log(
    "PASS: axe found zero critical or serious violations and zero unresolved serious incomplete results",
  );
}
