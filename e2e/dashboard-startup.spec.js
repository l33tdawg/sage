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
