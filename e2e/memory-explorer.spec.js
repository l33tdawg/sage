import { test, expect } from "@playwright/test";

const fixture = `<!doctype html><html data-theme="light"><head><link rel="stylesheet" href="/ui/css/sage.css"><link rel="stylesheet" href="/ui/css/memory-explorer.css"></head>
<body><div id="app"></div>
<script src="/ui/js/vendor/preact.umd.js"></script><script src="/ui/js/vendor/preact.hooks.umd.js"></script><script src="/ui/js/vendor/htm.umd.js"></script>
<script>window.html=htm.bind(preact.h);window.framesDrawn=0;
const draw=CanvasRenderingContext2D.prototype.drawImage
CanvasRenderingContext2D.prototype.drawImage=function(...args){window.framesDrawn++;return draw.apply(this,args)}
</script>
<script type="module">
import { MemoryExplorer } from '/ui/js/memory-explorer.js';
preact.render(preact.h(MemoryExplorer,{navigate:p=>location.hash=p}),document.querySelector('#app'))
</script></body></html>`;
const graph = {
  nodes: [
    "First observation",
    "Independent review",
    "Unrelated note",
    "Decision <em>approved</em>",
  ].map((content, i) => ({
    id: String(i),
    created_at: `2026-01-0${i + 1}T00:00:00Z`,
    content,
    domain: "Design",
    agent: ["Atlas", "Mira", "Atlas", "Lin"][i],
    status: "committed",
    confidence: 0.85,
    memory_type: "Fact",
  })),
  edges: [
    { source: "3", target: "2", type: "domain" },
    { source: "3", target: "1", type: "parent" },
    { source: "0", target: "1", type: "supports" },
    { source: "3", target: "hidden", type: "supports" },
  ],
  continuation_required: true,
};
async function open(page) {
  page.setDefaultTimeout(8000);
  let denied = false;
  await page.route("**/*", (route) => {
    const { pathname, search } = new URL(route.request().url());
    if (pathname === "/")
      return route.fulfill({ contentType: "text/html", body: fixture });
    if (
      pathname === "/v1/dashboard/memory/graph" &&
      search === "?limit=250&status=committed"
    )
      return denied
        ? route.fulfill({ status: 403 })
        : route.fulfill({ json: graph });
    if (
      !/^\/ui\/(js\/(vendor\/)?[\w.-]+\.js|css\/[\w.-]+\.css|assets\/brain\.obj)$/.test(
        pathname,
      )
    )
      return route.abort();
    return route.fulfill({ path: "web/static/" + pathname.slice(4) });
  });
  await page.goto("http://explorer.test/");
  await expect(page.getByRole("status")).toContainText("Partial results");
  await page.waitForFunction(() => window.framesDrawn > 0);
  return () => {
    denied = true;
  };
}
test("only visible recorded links survive search, playback and refresh", async ({
  page,
}) => {
  const deny = await open(page);
  const details = page.locator("aside"),
    list = page.locator(".mx-list");
  await expect(details.locator("blockquote")).toHaveText(
    "Decision <em>approved</em>",
  );
  await expect(details.locator(".mx-item")).toHaveCount(1);
  await page.getByText("Follow thread").click();
  await expect(list.locator("button.mx-item")).toHaveCount(3);
  await expect(list).not.toContainText("Unrelated");
  await expect(details.locator("blockquote")).toHaveText(
    "Decision <em>approved</em>",
  );
  await page.getByRole("slider").fill("0");
  await expect(details.locator("blockquote")).toHaveText("First observation");
  await expect(details.locator(".mx-item")).toHaveCount(0);
  await page.getByText("Latest", { exact: true }).click();
  await details.getByText(/Parent record/).click();
  await expect(details).toContainText("Supported by");
  await expect(details).toContainText("Child record");
  await page.getByRole("searchbox").fill("Atlas");
  await expect(details.locator(".mx-item")).toHaveCount(0);
  await page.getByText("Clear filters").click();
  await page.getByRole("slider").fill("0");
  await expect(list.locator("button.mx-item")).toHaveCount(1);
  await page.getByRole("button", { name: "Play", exact: true }).click();
  await expect(list.locator("button.mx-item")).toHaveCount(4, {
    timeout: 6500,
  });
  deny();
  await page.getByText("Refresh").click();
  await expect(page.getByRole("alert")).toBeVisible();
  await expect(page.locator("canvas,aside,.mx-list")).toHaveCount(0);
});

test("keyboard camera settles, reduced motion responds without inertia, and tour fits mobile", async ({
  page,
}) => {
  await open(page);
  const canvas = page.locator("canvas");
  const count = () => page.evaluate(() => window.framesDrawn);
  await canvas.press("ArrowRight");
  await page.waitForFunction(() => window.framesDrawn > 3);
  await page.waitForTimeout(1400);
  const idle = await count();
  await page.waitForTimeout(150);
  expect(await count()).toBe(idle);

  await page.emulateMedia({ reducedMotion: "reduce" });
  await page.waitForTimeout(150);
  const baseline = await count();
  await canvas.press("ArrowLeft");
  await page.waitForFunction((n) => window.framesDrawn > n, baseline);
  await page.waitForTimeout(200);
  expect(await count()).toBe(baseline + 1);
  await page.setViewportSize({ width: 350, height: 730 });
  expect(
    await page
      .locator(".memory-explorer")
      .evaluate((el) => el.scrollWidth <= el.clientWidth),
  ).toBeTruthy();
  await page.getByRole("button", { name: "Quick tour" }).click();
  await page.getByText("Next", { exact: true }).click();
  await expect(page.getByRole("dialog")).toContainText("Follow the evidence");
  await page.keyboard.press("Escape");
  await page.getByText("Connect agent", { exact: true }).first().click();
  await expect(page).toHaveURL(/network\?connect=1/);
});
