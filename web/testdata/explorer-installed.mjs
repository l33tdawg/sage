// Driven by the macOS runtime harness after it verifies the process and origin.
import { chromium, expect } from "@playwright/test";
import { readFile, writeFile } from "node:fs/promises";

const [, , origin, path, phase] = process.argv;
if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(origin) ||
    !path.includes("/sage-native-shell-macos-runtime.") ||
    !["install", "reinstall"].includes(phase)) throw Error("Expected a temporary installation");

const browser = await chromium.launch();
try {
  const page = await browser.newPage({ reducedMotion: "reduce" });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.addInitScript(() => localStorage.setItem("sage-help-dismissed", "1"));
  await page.goto(origin + "/ui/", { waitUntil: "domcontentloaded" });
  // The installed shell may have already claimed first-run onboarding.
  await page.addLocatorHandler(button("Close setup"), (close) => close.click());
  page.setDefaultTimeout(12000);
  await button("Try v12").click();
  const tour = button("Quick tour");
  await tour.press("Enter");
  await button("Next").press("Enter");
  await button("End tour").press("Enter");
  await expect(tour).toBeFocused();

  const feed = page.locator(".mx-live-feed");
  await expect(feed.locator(".mx-live-state")).toHaveText("Live activity");
  await feed.locator("summary").press("Enter");
  await button("Pause display").press("Enter");
  await button("Resume display").press("Enter");
  const title = "Review temporary installation inventory";
  let id;
  if (phase === "install") {
    const result = await page.evaluate(async title => {
      const { submitTask } = await import("/ui/js/create-task.js");
      return submitTask(title, "general");
    }, title);
    expect(result.step).toBe("checking");
    id = result.record.id;
    expect(id).toBeTruthy();
    await expect(feed.locator("ol")).toContainText("Block minted", { timeout: 15000 });
    await expect(feed).not.toContainText(title);
    await writeFile(path, JSON.stringify({ id }), { flag: "wx" });
  } else {
    ({ id } = JSON.parse(await readFile(path, "utf8")));
  }
  await feed.locator("summary").press("Enter");
  await button("Task board").click();
  const board = page.locator(".mx-task-board");
  const row = board.locator("article").filter({ hasText: title });
  await expect(row).toHaveCount(1, { timeout: 15000 });
  await expect(row).toContainText(id);
  const ownership = row.getByText("View ownership");
  await expect.poll(async () => {
    if (await ownership.isVisible()) return true;
    if (await row.getByText(/Memory awaiting approval/).isVisible())
      await button("Refresh board").click();
    return false;
  }, { timeout: 20000, intervals: [500, 1000, 2000] }).toBe(true);
  await ownership.click();
  await expect(button("Open board card")).toBeVisible();
  console.log("PASS: installed daemon Explorer", phase);
} finally {
  await browser.close();
}
