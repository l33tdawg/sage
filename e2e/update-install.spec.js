import { test, expect } from "@playwright/test";

// Serve only local dashboard assets and synthetic API responses. Never call
// the installed node, release service, updater or restart endpoint.
const releasePage = "https://github.com/l33tdawg/sage/releases/tag/v12.0.0";
const releaseDownload = "https://github.com/l33tdawg/sage/releases/download/v12.0.0/SAGE-v12.0.0-macOS-arm64.dmg";
async function updateFixture(page, release = {}, held = {}) {
  const info = release.error ? release : {
    current_version: "12.0.0-beta.17",
    latest_version: "12.0.0",
    update_available: true,
    in_app_update_supported: true,
    in_app_restart_supported: true,
    release_url: releasePage,
    download_url: releaseDownload,
    checksum: "a".repeat(64),
    ...release,
  };
  const firstPost = Promise.withResolvers();
  const fixture = {
    info,
    posts: [],
    status: { in_progress: false, state: {} },
    firstPost: firstPost.promise,
    start: () => {
      fixture.status = { in_progress: true, state: {
        step: "download", status: "active", message: "Downloading the update",
      } };
    },
  };
  await page.addInitScript(() => localStorage.setItem("sage-help-dismissed", "1"));
  await page.route("**/*", (route) => {
    const request = route.request();
    const url = new URL(request.url());
    if (url.origin !== "http://update.test") return route.abort();
    const json = (value, pending) => {
      if (!pending) return route.fulfill({ json: value });
      pending.push(async () => {
        await route.fulfill({ json: value });
        const response = await request.response();
        await response?.finished();
      });
    };
    if (url.pathname.startsWith("/ui/"))
      return route.fulfill({ path: "web/static/" + (url.pathname.slice(4) || "index.html") });
    switch (url.pathname) {
      case "/v1/dashboard/auth/check": return json({ auth_required: false, authenticated: true });
      case "/v1/dashboard/settings/onboarding": return json({ done: true });
      case "/v1/dashboard/health": return json({ version: "SAGE v12.0.0-beta.17 (fixture)" });
      case "/v1/dashboard/settings/update/check": return json(fixture.info, held.check);
      case "/v1/dashboard/settings/update/status": return json(fixture.status, held.status);
      case "/v1/dashboard/settings/update/apply":
        fixture.posts.push(request.postDataJSON());
        if (fixture.posts.length === 1) return firstPost.resolve(route);
        fixture.start();
        return json({ ok: true, status: "started" });
      default: return route.abort();
    }
  });
  await page.goto("http://update.test/ui/#/overview", { waitUntil: "domcontentloaded" });
  return fixture;
}

for (const [version, latest, beta] of [
  ["12.0.0-beta.17", "11.26.8", true],
  ["v12.0.0-beta.2", "11.26.8", true],
  ["12.0.0", "12.0.0", false],
]) {
  test("Settings explains the update channel for " + version, async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 520 });
    const fixture = await updateFixture(page, {
      current_version: version, latest_version: latest, update_available: false,
      platform: "darwin/arm64",
    });
    await page.getByRole("button", { name: "Menu", exact: true }).click();
    await page.getByRole("button", { name: "Settings - node configuration" }).click();
    await page.getByRole("button", { name: "Updates", exact: true }).click();
    const section = page.locator(".update-section");
    await expect(section.locator(".update-current")).toContainText(
      beta ? "Install new betas manually" : "You're up to date."
    );
    if (beta) {
      await expect(section).toContainText("Latest stable");
      await expect(section).not.toContainText("You're up to date.");
    }
    await expect(section.getByRole("button", { name: "Update Now" })).toHaveCount(0);
    await expect(page.getByRole("link", { name: "How to connect your AI" })).toHaveAttribute(
      "href", "https://l33tdawg.github.io/sage/connect.html?mac=v12#client-guides"
    );
    expect(fixture.posts).toEqual([]);
  });
}

test("update banner tracks the install through progress, failure, retry and restart advice", async ({ page }) => {
  const fixture = await updateFixture(page);
  await expect(page.locator(".sage-version")).toHaveText("v12.0.0-beta.17");
  await expect(page.locator(".settings-page").getByText("v12.0.0-beta.17", { exact: true })).toBeVisible();
  const banner = page.locator(".release-update-banner");
  const action = banner.locator(".release-update-button");
  const panel = page.locator(".update-section");
  await expect(action).toHaveText("Download & Install");
  await action.click();
  const pending = await fixture.firstPost;
  await expect(action).toBeDisabled();
  await expect(action).toHaveText("Starting...");
  fixture.start();
  await pending.fulfill({ json: { ok: true, status: "started" } });
  await expect(action).toHaveText("View progress");
  await expect(panel).toContainText("Downloading the update");
  await page.getByRole("button", { name: "Maintenance", exact: true }).click();
  await action.click();
  await expect(panel).toContainText("Downloading the update");
  expect(fixture.posts).toHaveLength(1);

  fixture.status = { in_progress: false, state: {
    step: "verify", status: "error", message: "Checksum mismatch",
  } };
  await expect(action).toHaveText("Try again");
  await expect(banner).toContainText("Checksum mismatch");
  await expect(panel).toContainText("Checksum mismatch");
  await action.click();
  await expect(action).toHaveText("View progress");
  await expect(panel).not.toContainText("Checksum mismatch");
  fixture.status = { in_progress: false, state: {
    step: "complete", status: "done", message: "Update installed — check restart safety",
  } };
  await expect(action).toHaveText("Restart options");
  await expect(banner).toContainText("check restart safety");
  await action.click();
  await expect(panel.getByRole("button", { name: "Restart to Apply" })).toBeEnabled();
  expect(fixture.posts).toHaveLength(2);
});

// A completed install survives a failed release check. Use the version the
// local daemon accepted for this restart, even when GitHub is unreachable.
async function restartInstalled(page, {
  updateVersion, runningVersion, refuseFirst = false, online = false, diskOnly = false, late = false,
}) {
  const oldVersion = "12.0.0-beta.17";
  const held = late ? { check: [] } : {};
  const release = online
    ? { current_version: oldVersion, restart_required: true, disk_version: "12.0.0" }
    : { current_version: oldVersion, error: "could not reach GitHub: offline" };
  const fixture = await updateFixture(page, release, held);
  if (!diskOnly) fixture.status = { in_progress: false, state: {
    step: "complete", status: "done", message: "Update installed — restart SAGE to apply",
  } };
  let restarted = false;
  const requests = [];
  await page.route("**/v1/dashboard/settings/update/restart", route => {
    requests.push(route.request().method());
    if (refuseFirst && requests.length === 1)
      return route.fulfill({ status: 503, json: {
        error: "SAGE could not start the external update recovery helper; restart was not requested",
      } });
    restarted = true;
    fixture.info = { current_version: runningVersion };
    fixture.status = { in_progress: false, state: {} };
    return route.fulfill({ status: 202, json: {
      ok: true, status: "draining", boot_id: "original", update_version: updateVersion,
    } });
  });
  await page.route("**/v1/dashboard/health", route => route.fulfill({ json: {
    sage: "running", boot_id: restarted ? "replacement" : "original",
    version: restarted ? runningVersion : oldVersion,
  } }));
  await page.getByRole("button", { name: "Settings - node configuration" }).click();
  await page.getByRole("button", { name: "Updates", exact: true }).click();
  const section = page.locator(".update-section");
  if (!online) await expect(section.getByRole("alert")).toContainText("could not reach GitHub");
  if (online && !late) await expect(page.locator(".release-update-banner")).toContainText("restart pending");
  if (!diskOnly) await expect(section.locator(".update-steps")).toContainText("Update installed");
  const pending = [];
  if (late) {
    // Let retained completion enable restart while the release checks and
    // the next Settings and banner status polls still belong to the old boot.
    held.status = [];
    await expect.poll(() => held.check.length).toBeGreaterThanOrEqual(2);
    await expect.poll(() => held.status.length).toBeGreaterThanOrEqual(2);
    pending.push(...held.check, ...held.status);
    delete held.check;
    delete held.status;
  }
  const restart = section.getByRole("button", { name: "Restart to Apply" });
  await restart.click();
  return { restart, requests, alert: section.getByRole("alert"), installs: fixture.posts, pending };
}

for (const [scenario, updateVersion, runningVersion, options] of [
  ["offline update with no target version", undefined, "12.0.0"],
  ["offline update rolled back", "12.0.0", "12.0.0-beta.17"],
  ["online update rolled back", "12.0.0", "12.0.0-beta.17", { online: true }],
  ["disk-only update with no target version", undefined, "12.0.0", { online: true, diskOnly: true }],
  ["late release and status replies", "12.0.0", "12.0.1", { online: true, late: true }],
]) {
  test("unverified restart clears stale update advice: " + scenario, async ({ page }) => {
    const { alert, requests, installs, pending } = await restartInstalled(page, { updateVersion, runningVersion, ...options });
    await expect(alert).toContainText("SAGE restarted, but the update could not be verified.");
    if (pending.length) {
      await Promise.all(pending.map(reply => reply()));
      await page.evaluate(() => new Promise(resolve => requestAnimationFrame(() => requestAnimationFrame(resolve))));
      await expect(alert).toContainText("could not be verified");
    }
    const section = page.locator(".update-section");
    const current = section.locator(".update-version-row").filter({ hasText: "Current Version" });
    await expect(current.locator(".value")).toHaveText(runningVersion);
    await expect(page.locator(".sage-version")).toHaveText("v" + runningVersion);
    await expect(section.getByRole("button", { name: "Check for Updates" })).toBeEnabled();
    await expect(section.getByRole("button", { name: "Restart to Apply" })).toHaveCount(0);
    await expect(section).not.toContainText("Update installed");
    await expect(page.locator(".release-update-banner")).toHaveCount(0);
    await expect(page.locator(".toast-container").filter({ hasText: "restarted cleanly" })).toHaveCount(0);
    expect(requests).toEqual(["POST"]);
    expect(installs).toEqual([]);
  });
}

for (const refuseFirst of [false, true]) {
  test("offline update verifies the new boot" + (refuseFirst ? " after explicit retry" : ""), async ({ page }) => {
    const { restart, alert, requests, installs } = await restartInstalled(page, {
      updateVersion: "12.0.0", runningVersion: "12.0.0", refuseFirst,
    });
    if (refuseFirst) {
      await expect(alert).toContainText("recovery helper; restart was not requested");
      await expect(restart).toBeEnabled();
      expect(requests).toEqual(["POST"]);
      await restart.click();
    }
    await expect(page.locator(".toast-container")).toContainText("SAGE 12.0.0 restarted cleanly.");
    expect(requests).toEqual(refuseFirst ? ["POST", "POST"] : ["POST"]);
    expect(installs).toEqual([]);
  });
}

test("a lost install acknowledgement recovers progress without a second POST", async ({ page }) => {
  await page.clock.install();
  const fixture = await updateFixture(page);
  const action = page.locator(".release-update-button");
  await action.click();
  await fixture.firstPost;
  fixture.start();
  await page.clock.fastForward(31_000);
  await expect(action).toHaveText("View progress");
  await action.click();
  await expect(page.locator(".update-section")).toContainText("Downloading the update");
  expect(fixture.posts).toHaveLength(1);
});

test("a lost reply without progress offers to check, not repeat the install", async ({ page }) => {
  await page.clock.install();
  const fixture = await updateFixture(page);
  const action = page.locator(".release-update-button");
  await action.click();
  await fixture.firstPost;
  await page.clock.fastForward(31_000);
  await expect(action).toHaveText("Check progress");
  await expect(page.locator(".release-update-banner")).toContainText("couldn’t confirm");
  await action.click();
  const panel = page.locator(".update-section");
  await expect(panel).toBeVisible();
  expect(fixture.posts).toHaveLength(1);
});

for (const [reason, release] of [
  ["unsupported platform", { in_app_update_supported: false }],
  ["missing checksum", { checksum: "" }],
  ["missing installer", { download_url: "" }],
  ["untrusted installer", { download_url: "https://releases.test/package.dmg" }],
]) {
  test("Settings uses manual upgrade guidance for " + reason, async ({ page }) => {
    const fixture = await updateFixture(page, release);
    await page.getByRole("button", { name: "View update", exact: true }).click();
    const panel = page.locator(".update-section");
    await expect(panel.locator(".warning-banner")).toBeVisible();
    const link = panel.getByRole("link", { name: "Open release page" });
    await expect(link).toHaveAttribute("href", releasePage);
    await expect(link).toHaveAttribute("rel", /noreferrer/);
    await expect(panel.getByRole("button", { name: "Update Now" })).toHaveCount(0);
    expect(fixture.posts).toEqual([]);
  });
}

test("manual upgrade guidance stays available without an official release link", async ({ page }) => {
  const fixture = await updateFixture(page, {
    in_app_update_supported: false,
    release_url: "https://releases.test/v12",
    download_url: "https://releases.test/package.dmg",
  });
  await page.getByRole("button", { name: "View update", exact: true }).click();
  const panel = page.locator(".update-section");
  await expect(panel.locator(".warning-banner")).toBeVisible();
  await expect(panel.getByRole("link", { name: /Open release page|Download signed installer|Release notes/ })).toHaveCount(0);
  await expect(panel.getByRole("button", { name: "Update Now" })).toHaveCount(0);
  expect(fixture.posts).toEqual([]);
});
