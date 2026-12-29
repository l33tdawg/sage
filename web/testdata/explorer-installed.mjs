// Driven by the macOS runtime harness after it verifies the process and origin.
import { text } from "node:stream/consumers";
import { chromium, expect } from "@playwright/test";
import { readFile, writeFile } from "node:fs/promises";

const [, , origin, path, phase] = process.argv;
if (!/^http:\/\/127\.0\.0\.1:\d+$/.test(origin) ||
    !path.includes("/sage-native-shell-macos-runtime.") ||
    !["install", "reinstall"].includes(phase)) throw Error("Expected a temporary installation");

const encrypted = process.env.SAGE_CHECK_EXPLORER_LOCK === "1";
const fixture = encrypted ? await text(process.stdin) : null;
if (encrypted && !/^[a-f0-9]{64}$/.test(fixture)) throw Error("Missing test fixture");

const browser = await chromium.launch();
try {
  const page = await browser.newPage({ reducedMotion: "reduce" });
  const button = (name) => page.getByRole("button", { name, exact: true });
  await page.addInitScript(() => localStorage.setItem("sage-help-dismissed", "1"));
  await page.goto(origin + "/ui/", { waitUntil: "domcontentloaded" });
  // The installed shell may have already claimed first-run onboarding.
  await page.addLocatorHandler(button("Close setup"), (close) => close.click());
  page.setDefaultTimeout(12000);
  async function unlock() {
    const field = page.getByLabel("Vault passphrase", { exact: true });
    await expect(field).toBeFocused();
    await expect(button("Quick tour")).toHaveCount(0);
    // Avoid including input in a Playwright error report.
    await field.fill(fixture).catch(() => { throw Error("Could not fill disposable secure field"); });
    await field.press("Enter");
    await expect(button("Lock CEREBRUM")).toBeVisible();
  }
  if (encrypted && phase === "reinstall") await unlock();
  await button("Memory explorer").click();
  const tour = button("Quick tour");
  await tour.press("Enter");
  await button("Next").press("Enter");
  await button("End tour").press("Enter");
  await expect(tour).toBeFocused();

  const feed = page.locator(".mx-live-feed");
  await expect(feed.locator(".mx-live-state")).toHaveText("Live activity");
  await feed.locator(".mx-live-toggle").press("Enter");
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
    const inspect = feed.getByRole("button", { name: /^View ownership/ });
    await inspect.press("Enter", { timeout: 15000 });
    const history = page.getByRole("dialog", { name: "Task ownership" });
    await expect(history).toContainText(id, { timeout: 15000 });
    await expect(history).toContainText(title);
    await page.keyboard.press("Escape");
    await expect(inspect).toBeFocused();
    console.log("PASS: installed task notification opened the submitted record");
    await writeFile(path, JSON.stringify({ id }), { flag: "wx" });
  } else {
    ({ id } = JSON.parse(await readFile(path, "utf8")));
  }
  await feed.locator(".mx-live-toggle").press("Enter");
  await button("Task board").click();
  const board = page.locator(".mx-task-board");
  const row = board.locator("article").filter({ hasText: title });
  await expect(row).toHaveCount(1, { timeout: 15000 });
  await expect(row).toContainText(id);
  const ownership = row.getByText("View ownership");
  // Approval should surface without a manual refresh or resubmission.
  await expect(ownership).toBeVisible({ timeout: 20000 });
  await ownership.click();
  await expect(button("Open board card")).toBeVisible();
  if (encrypted && phase === "reinstall") {
    const dialog = page.locator("dialog").filter({ has: button("Open board card") }).last();
    await dialog.getByRole("button", { name: "Lock CEREBRUM" }).press("Enter");
    await expect(page.locator(".memory-explorer")).toHaveCount(0);
    await expect(page.getByText(title, { exact: true })).toHaveCount(0);
    await unlock();
    await expect(button("Quick tour")).toBeVisible();
    await expect(board).toHaveCount(0);
    await button("Task board").click();
    await expect(row).toContainText(id);
    console.log("PASS: lock from ownership, unlock and reopen original task");
  }
  if (encrypted && phase === "install") {
    const enabled = await page.evaluate(async value => {
      const { enableLedger } = await import("/ui/js/api.js");
      return (await enableLedger(value)).ok;
    }, fixture);
    expect(enabled).toBe(true);
    console.log("Enabled encryption in disposable installed profile");
  }
  console.log("PASS: installed daemon Explorer", phase);
} finally {
  await browser.close();
}
