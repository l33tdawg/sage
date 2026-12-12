import { test, expect } from "@playwright/test";
import { graph } from "../web/testdata/explorer-scene.mjs";

async function open(page, hash, onboarding) {
  await page.addInitScript(() => {
    localStorage.setItem("sage-help-dismissed", "1");
    window.homeMounts = 0;
    new MutationObserver((records) => {
      for (const record of records)
        for (const node of record.addedNodes)
          if (node.matches?.(".mrib")) window.homeMounts++;
    }).observe(document, { childList: true, subtree: true });
  });
  await page.route("**/*", (route) => {
    const { pathname } = new URL(route.request().url());
    if (pathname.startsWith("/ui/"))
      return route.fulfill({
        path: "web/static/" + (pathname.slice(4) || "index.html"),
      });
    const json = (value) => route.fulfill({ json: value });
    switch (pathname) {
      case "/v1/dashboard/auth/check":
        return json({ auth_required: false });
      case "/v1/dashboard/settings/onboarding":
        return route.request().method() === "GET"
          ? onboarding(route)
          : json({});
      case "/v1/dashboard/stats":
        return json({ total_memories: 0 });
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

test("first setup leaves Home dormant until the wizard closes", async ({
  page,
}) => {
  await open(page, "", (route) => route.fulfill({ json: { done: false } }));
  const close = page.getByRole("button", { name: "Close setup" });
  await expect(close).toBeVisible();
  expect(await page.evaluate(() => window.homeMounts)).toBe(0);
  await close.click();
  await expect(page.locator(".mrib")).toBeVisible();
  expect(await page.evaluate(() => window.homeMounts)).toBe(1);
});

test("a direct Explorer link skips the Home renderer", async ({ page }) => {
  await open(page, "#/explore", (route) =>
    route.fulfill({ json: { done: true } }),
  );
  await expect(page.locator(".mx-list button")).toHaveCount(graph.nodes.length);
  expect(await page.evaluate(() => window.homeMounts)).toBe(0);
});

test("Home opens even if first-run status stalls", async ({ page }) => {
  const pending = Promise.withResolvers();
  await open(page, "", (route) => pending.resolve(route));
  const route = await pending.promise;
  await expect(page.locator(".mrib")).toBeVisible();
  await route.fulfill({ json: { done: false } });
  await expect(page.getByRole("button", { name: "Close setup" })).toBeVisible();
  await expect(page.locator(".mrib")).toHaveCount(0);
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
  const region = dialog.getByRole("region");
  await region.evaluate((el) => (el.scrollTop = el.scrollHeight));
  for (const key of await select
    .locator("option")
    .evaluateAll((opts) => opts.map((o) => o.value))) {
    await select.selectOption(key);
    const title = await select.locator("option:checked").textContent();
    await expect(region).toHaveAccessibleName(title);
    expect(
      await region.evaluate(
        (el) => el.scrollTop === 0 && el.scrollWidth <= el.clientWidth + 1,
      ),
      title,
    ).toBe(true);
  }
  await dialog.getByRole("button", { name: "Got it" }).press("Enter");
  await expect(menu).toBeFocused();
});
