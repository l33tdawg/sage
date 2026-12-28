import { expect, test } from "@playwright/test";

const author = "a1".repeat(32);

async function agentsFixture(page, retired) {
  const writes = [], searches = [];
  await page.addInitScript(() => localStorage.setItem("sage-help-dismissed", "1"));
  await page.route("**/*", (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin !== "http://agents.test") return route.abort();
    if (url.pathname.startsWith("/ui/"))
      return route.fulfill({ path: "web/static/" + (url.pathname.slice(4) || "index.html") });
    const json = (value) => route.fulfill({ json: value });
    if (request.method() !== "GET") {
      if (url.pathname.includes("/network/")) writes.push(url.pathname);
      return route.abort();
    }
    switch (url.pathname) {
      case "/v1/dashboard/auth/check":
        return json({ auth_required: false, authenticated: true });
      case "/v1/dashboard/settings/onboarding":
        return json({ done: true });
      case "/v1/dashboard/network/agents":
        return json({
          agents: [{ name: "Mira", agent_id: "b2".repeat(32), role: "member", status: "active", clearance: 1 }],
          ...(retired && { key_rotation_supported: false }),
        });
      case "/v1/dashboard/network/unregistered":
        return json({
          unregistered: [{ agent_id: author, short_id: author.slice(0, 12), memory_count: 2 }],
          ...(retired && { reassign_supported: false }),
        });
      case "/v1/dashboard/memory/list":
        searches.push(url.searchParams.get("agent"));
        return json({ memories: [], total: 0, has_more: false });
      default:
        return route.abort();
    }
  });
  await page.goto("http://agents.test/ui/#/network", { waitUntil: "domcontentloaded" });
  await page.locator(".agent-card-row", { hasText: "Mira" }).press("Enter");
  return { writes, searches };
}

test("current chains open the exact historical author's memories without a transfer", async ({ page }) => {
  const { writes, searches } = await agentsFixture(page, true);
  const authorRow = page.locator(".unregistered-card");
  await expect(page.getByRole("button", { name: "Replace via Add Agent" })).toBeVisible();
  await expect(page.getByRole("button", { name: "Rotate Key" })).toHaveCount(0);
  await expect(authorRow.getByRole("button", { name: /Access Controls/ })).toBeVisible();
  await expect(authorRow.getByRole("button", { name: /Give to an agent/ })).toHaveCount(0);
  await authorRow.getByRole("button", { name: "View memories" }).press("Enter");
  await expect(page).toHaveURL("http://agents.test/ui/#/search?agent=" + author);
  await expect.poll(() => searches.at(-1)).toBe(author);
  expect(writes).toEqual([]);
});

test("legacy daemons without capability fields retain their supported controls", async ({ page }) => {
  const { writes } = await agentsFixture(page, false);
  await expect(page.getByRole("button", { name: "Rotate Key", exact: true })).toBeVisible();
  await page.getByRole("button", { name: /Give to an agent/ }).press("Enter");
  await expect(page.getByRole("heading", { name: "Choose the new owner" })).toBeVisible();
  expect(writes).toEqual([]);
});
