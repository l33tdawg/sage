import { chromium, expect } from "@playwright/test";

import { createInterface } from "node:readline";
const control = createInterface({ input: process.stdin });
const steps = control[Symbol.asyncIterator]();
async function checkpoint(stage) {
  console.log(stage);
  if ((await steps.next()).value !== "continue")
    throw Error("Record check stopped");
}
const browser = await chromium.launch();
const errors = [];
async function open(url) {
  const page = await browser.newPage();
  page.setDefaultTimeout(8000);
  page.on("pageerror", (e) => errors.push(e.message));
  await page.addInitScript(() => {
    localStorage.setItem("sage-help-dismissed", "1");
    // Use the manual transfer UI. Never touch the system clipboard.
    Object.defineProperty(navigator, "clipboard", { value: undefined });
  });
  await page.goto(url, { waitUntil: "domcontentloaded" });
  await button(page, "Connect agent").click();
  await button(page, /Pair independent SAGE networks/).click();
  return page;
}
const button = (page, name) => page.getByRole("button", { name });
async function transfer(from, to) {
  await button(from, "Copy code instead").click();
  const value = await from
    .getByLabel("Connection code for manual copy")
    .inputValue();
  await button(to, /Paste a connection code/).click();
  await to.getByLabel("Paste a federation connection code").fill(value);
  await button(to, "Use this code").click();
}
// Present the other fixture's rendered QR as a video track. No real camera,
// clipboard or external image service participates in either direction.
async function scan(from, to) {
  await button(from, "Enlarge connection QR code").click();
  const qr = from.locator(".fed-qr-lightbox-canvas canvas");
  await qr.waitFor({ state: "attached" });
  const image = await qr.evaluate((el) => el.toDataURL());
  await from.keyboard.press("Escape");
  await to.evaluate(async (image) => {
    const img = new Image();
    img.src = image;
    await img.decode();
    const frame = document.createElement("canvas");
    frame.width = frame.height = img.width + 100;
    const ctx = frame.getContext("2d");
    const stream = frame.captureStream(10);
    window.fixtureTrack = stream.getVideoTracks()[0];
    const draw = () => {
      ctx.fillStyle = "white";
      ctx.fillRect(0, 0, frame.width, frame.height);
      ctx.drawImage(img, 50, 50);
    };
    draw();
    Object.defineProperty(navigator, "mediaDevices", {
      value: {
        getUserMedia: async () => {
          setTimeout(draw, 100);
          return stream;
        },
      },
    });
    // Exercise the fallback when the native decoder exists but fails.
    window.BarcodeDetector = class {
      detect() {
        throw Error("Unavailable");
      }
    };
  }, image);
  await button(to, "Scan with camera").press("Enter");
  await to.waitForFunction(() => window.fixtureTrack.readyState === "ended");
}
async function compare(from, to, name) {
  const field = to.getByLabel("Type the number on their screen");
  await field.waitFor();
  const approve = button(to, name);
  await expect(approve).toBeDisabled();
  await field.fill(
    await from
      .locator(".fed-bigcode")
      .innerText()
      .then((text) => text.replace(/\s/g, "")),
  );
  await approve.click();
}
async function completePairing(host, guest, exchange = transfer) {
  await button(host, "Show connection code").click();
  await exchange(host, guest);
  await exchange(guest, host);
  await host.getByText(/Waiting for their request/).waitFor();
  await button(guest, /They used my code/).click();
  await compare(guest, host, /Yes, they match/);
  await compare(host, guest, /Yes - connect/);
  for (const page of [host, guest]) {
    await button(page, "Explore federation").click();
    await expect(page.locator(".fed-conn-expand")).toHaveCount(1);
  }
  const explore = host.locator("summary").filter({ hasText: "Explore agents" });
  await explore.waitFor();
  const map = host.locator(".fed-connectome");
  if (!(await map.isVisible())) await explore.press("Enter");
  await map.getByRole("button", { name: "List", exact: true }).click();
  const peer = map.getByLabel("Show my agents listed for");
  const chain = await peer.inputValue();
  expect(chain).toBeTruthy();
  await map.locator(".fc-list-node").nth(1).press("Enter");
  await expect(map.locator(".fc-scope code")).toHaveText(chain);
  await button(map, "Manage memory sharing").press("Enter");
  const toggle = host.locator(".fed-conn-expand");
  await expect(toggle).toBeFocused();
  await expect(toggle).toHaveAttribute("aria-controls", "fed-connection-" + chain);
  await expect(toggle).toHaveAttribute("aria-expanded", "true");
}
// Two independent operator views on the host, one live peer. Never substitute
// an API response for the stale save or for the guest's advertised contacts.
async function checkVisibility(host, guest) {
  const second = await open(process.argv[2]);
  await second.locator(".fed-conn-expand").click();
  const editor = host.locator(".fed-directory");
  const other = second.locator(".fed-directory");
  const orchid = editor.getByRole("switch", { name: /Orchid desk/ });
  const maple = editor.getByRole("switch", { name: /Maple desk/ });
  const save = button(editor, "Save visibility");
  await orchid.check();
  await other.getByRole("switch", { name: /Maple desk/ }).check();
  await button(other, "Save visibility").click();
  await expect(other.getByText("Visibility saved", {exact: true})).toBeVisible();
  await second.close();

  const conflict = host.waitForResponse(r => r.url().endsWith("/agent-exposure") &&
    r.request().method() === "PUT");
  await save.click();
  expect((await conflict).status()).toBe(409);
  await expect(orchid).toBeChecked();
  await button(editor, "Refresh visibility").click();
  const comparison = editor.getByRole("region", {name: "Visibility comparison"});
  await expect(comparison.locator("li")).toContainText("Orchid desk");
  await expect(orchid).not.toBeChecked();
  await expect(maple).toBeChecked();
  await expect(save).toBeDisabled();
  await checkpoint("visibility-conflict");

  await orchid.check();
  await save.click();
  await expect(comparison).toHaveCount(0);
  await checkpoint("visibility-merged");
  await guest.locator(".fed-conn-expand").click();
  const directory = guest.locator(".fed-directory");
  await button(directory, /^Agents on /).click();
  const visible = directory.locator(".fed-directory-agent");
  await expect(visible).toHaveCount(2, {timeout: 15000});
  await expect(directory).toContainText("Orchid desk");
  await expect(directory).toContainText("Maple desk");
  const guestExplore = guest.locator("summary").filter({hasText: "Explore agents"});
  await guestExplore.waitFor();
  const board = guest.locator(".fed-connectome");
  if (!(await board.isVisible())) await guestExplore.press("Enter");
  await board.getByRole("button", {name:"List", exact:true}).click();
  const contact = board.locator(".fc-list-agent").filter({hasText:"Orchid desk"});
  await contact.waitFor({timeout:15000});
  await contact.press("Enter");
  const inspector = board.locator(".fc-inspector");
  await expect(inspector.locator(".fc-scope code")).toHaveText("explorer-host");
  const address = inspector.getByLabel("Exact message address");
  await expect(address).not.toHaveValue("");
  await address.focus();
  await button(editor, "Hide all agents").click();
  await save.click();
  await expect(editor.getByText("Visibility saved", {exact: true})).toBeVisible();
  await checkpoint("visibility-hidden");
  const notice = inspector.getByRole("status");
  await expect(notice).toContainText("no longer listed", {timeout:15000});
  await expect(notice).toBeFocused();
  await expect(inspector.locator("input, .fc-contacts, .fc-scope")).toHaveCount(0);
  await expect(contact).toHaveCount(0);
  await button(inspector, "Clear selection").press("Enter");
  await expect(board.getByRole("searchbox")).toBeFocused();
  await expect(board.locator(".fc-list-node")).toHaveCount(2);
  await expect(visible).toHaveCount(0, {timeout: 15000});
  await guest.locator(".fed-conn-expand").click();
}

async function checkBackup(page, synced) {
  const body = await page.evaluate(async () => {
    const response = await fetch("/v1/dashboard/export");
    if (!response.ok) throw Error("Backup unavailable: " + response.status);
    return response.text();
  });
  const records = body.trim().split("\n").map(line => JSON.parse(line));
  const contents = records.map(row => row.content);
  expect(contents).not.toContain("Orchid findings for research");
  expect(contents).not.toContain("Orchid findings for reports");
  expect(body).not.toContain("Orchid findings for research");
  if (!synced) expect(body).not.toContain("Orchid findings for reports");
  const copy = records.find(row => row.synced_copy?.content === "Orchid findings for reports");
  expect(Boolean(copy)).toBe(synced);
  if (synced) {
    expect(copy.copy_origin).toEqual({ chain_id: "explorer-host", memory_id: "reports-first" });
    expect(copy.memory_id).toBe(copy.synced_copy.memory_id);
  }
}

async function checkOwnerSharing(host, guest) {
  const picker = host.getByLabel("Choose an agent to review its topics");
  const desk = picker.locator("option").filter({ hasText: "Orchid desk" });
  await expect(desk).toHaveCount(1);
  const owner = await desk.getAttribute("value");
  const confirm = host.getByRole("alertdialog");
  const share = async () => {
    await host.getByLabel("Highest level this network can read through the agent").selectOption("2");
    await picker.selectOption(owner);
    await expect(confirm).toContainText("research");
    await expect(confirm).toContainText("reports");
    await expect(confirm).toContainText("chooses which of its agents");
    await expect(confirm).toContainText("future topics");
    await expect(button(confirm, "Share memory")).toBeDisabled();
    await confirm.getByRole("checkbox").check();
    await button(confirm, "Share memory").click();
    await expect(host.locator(".fed-agent-row").filter({ hasText: "Orchid desk" }))
      .toContainText("Read through Confidential");
  };
  await share();
  await checkpoint("owner-shared");
  const row = host.locator(".fed-agent-row").filter({ hasText: "Orchid desk" });
  await button(row, "Stop sharing…").click();
  await expect(confirm).toContainText("research · Read only");
  await expect(confirm).toContainText("Copies already saved will remain");
  await confirm.getByRole("button", { name: "Stop sharing", exact: true }).click();
  await expect(row).toHaveCount(0);
  await checkpoint("owner-stopped");
  await button(host, "Refresh agent rules").click();
  await expect(picker).toBeEnabled();
  await share();
  await checkpoint("owner-shared");
  await checkBackup(guest, false);

  await button(host, "Return to map").click();
  await host.locator(".mx-list").getByText("Orchid findings for research").click();
  await button(host, "View source trail").click();
  const check = button(host, "Check network sharing");
  await check.press("Enter");
  const rules = host.locator(".mx-topic-preview");
  await expect(rules).toContainText("Removing the topic rule alone");
  await button(rules, /Review owner sharing with/).press("Enter");
  const scope = host.getByRole("region", { name: "Owner sharing" });
  await expect(scope).toContainText(owner);
  await expect(scope.getByText("reports", { exact: true })).toBeVisible();
  await expect(scope).toContainText("research · Read only");
  await button(scope, /Stop sharing through this agent/).click();
  const stop = button(confirm, "Stop owner sharing");
  await expect(stop).toBeDisabled();
  await confirm.getByRole("checkbox").check();
  await stop.click();
  await expect(scope).toContainText("Owner sharing stopped");
  await checkpoint("owner-stopped");
  await checkBackup(guest, false);
  await button(host, "Return to source trail").click();
  await expect(check).toBeFocused();
  await check.press("Enter");
  await expect(rules).toContainText("No matching rule through the topic owner");
  await expect(rules).toContainText("research · Read only");
  await host.keyboard.press("Escape");
  await button(host, "Federated networks").click();
  await host.locator(".fed-conn-expand").click();
  await button(host.getByRole("region", { name: "Saved network access" }), "Manage sharing").click();
}

async function checkSharing(host, guest) {
  const settings = (page) => page.locator(".fed-memory-settings");
  const save = button(host, "Save what I share").first();
  const read = host.getByRole("checkbox", { name: /to read research$/ });
  const copy = host.getByRole("checkbox", { name: /to copy reports$/ });
  const overview = host.getByRole("region", { name: "Saved network access" });
  await expect(overview).toContainText("No direct domain grants");
  await button(overview, "Manage sharing").click();
  const preview = host.getByRole("region", { name: "Unsaved changes" });
  const filter = host.getByLabel("Filter existing domains");
  await copy.check();
  await filter.fill("research");
  await read.check();
  await expect(preview).toContainText("2 changes to save");
  await expect(preview).toContainText("reports");
  await expect(preview).toContainText("Off → Read + Copy");
  await button(preview, "Discard changes").click();
  await expect(read).not.toBeChecked();
  await filter.clear();
  await expect(copy).not.toBeChecked();
  await read.check();
  await save.click();
  await button(host.getByRole("alertdialog"), "Grant access").click();
  await expect(save).toBeDisabled();
  await guest.locator(".fed-conn-expand").click();
  await settings(guest).locator("summary").first().click();
  const outgoing = guest.getByRole("tab", { name: /What I share/ });
  const receiving = guest.getByRole("tab", { name: /What I receive/ });
  await outgoing.press("ArrowRight");
  await expect(receiving).toBeFocused();
  const incoming = guest.locator(".fed-perm-remote");
  const refresh = async () => {
    await button(incoming, /^Refresh$/).click();
    await expect(button(incoming, /^Refresh$/)).toBeEnabled();
  };
  await refresh();
  await expect(
    incoming.getByRole("checkbox", { name: /of research / }),
  ).toBeDisabled();
  await checkpoint("read");
  await checkOwnerSharing(host, guest);
  const limits = guest.getByRole("region", { name: "Local reader limits" });
  await guest.locator(".fed-readers > summary").press("Enter");
  const picker = limits.getByLabel("Local agent");
  const reader = picker.locator("option").filter({ hasText: "Research desk" });
  await expect(reader).toHaveCount(1);
  await picker.selectOption(await reader.getAttribute("value"));
  await button(limits, /^Block research$/).click();
  await button(limits, "Save reader limits").click();
  await expect(limits.getByRole("status").filter({ hasText: "Reader limits saved" })).toBeFocused();
  await checkpoint("reader-blocked");
  await button(limits, "Remove block for research").click();
  await button(limits, "Save reader limits").click();
  const review = guest.getByRole("alertdialog");
  await expect(review).toContainText("Research desk");
  await expect(review).toContainText("Known searches losing their local block:");
  await expect(review).toContainText("No local limits will remain");
  await expect(button(review, "Reduce limits")).toBeDisabled();
  await review.getByRole("checkbox").check();
  await button(review, "Reduce limits").click();
  await expect(limits.getByRole("status").filter({ hasText: "Reader limits saved" })).toBeFocused();
  await checkpoint("reader-restored");
  await guest.locator(".fed-readers > summary").press("Enter");
  await button(host, /Pause sharing with/).click();
  await button(host.getByRole("alertdialog"), "Pause sharing").click();
  await expect(button(host, /Resume sharing with/)).toBeVisible();
  await copy.check();
  await expect(
    host.getByRole("checkbox", { name: /to read reports$/ }),
  ).toBeChecked();
  await save.click();
  await button(host.getByRole("alertdialog"), "Grant access").click();
  await expect(save).toBeDisabled();
  await expect(settings(host)).toContainText("Saved · sharing paused");
  await refresh();
  await expect(incoming).toContainText("paused sharing");
  await expect(incoming.getByText("reports", { exact: true })).toHaveCount(0);
  await checkpoint("paused");
  const resume = button(host, /Resume sharing with/);
  const dialog = host.getByRole("alertdialog");
  await resume.click();
  await expect(dialog).toContainText("last saved permissions");
  await button(dialog, "Resume sharing").click();
  await expect(button(host, /Pause sharing with/)).toBeVisible();
  await refresh();
  const keep = incoming.getByRole("checkbox", { name: /of reports / });
  await expect(keep).toBeEnabled();
  await expect(keep).not.toBeChecked();
  await checkpoint("offered");
  await checkBackup(guest, false);
  const check = guest.locator(".fed-topic-check");
  await check.locator("summary").click();
  await check.getByLabel("Exact topic name").fill("reports.monthly");
  await expect(check).toContainText("reports (Read + Copy)");
  await expect(check).toContainText("Save here: Not selected");
  await keep.check();
  await expect(check).toContainText("After saving choices: Selected through reports");
  const subscribe = button(incoming, "Save copy choices").first();
  await subscribe.click();
  await button(guest.getByRole("alertdialog"), "Start sync").click();
  await expect(subscribe).toBeDisabled();
  await refresh();
  await expect(keep).toBeChecked();
  await expect(read).toBeChecked();
  await expect(copy).toBeChecked();
  await expect(check).toContainText("Save here: Selected through reports");
  await checkpoint("subscribed");
  await checkBackup(guest, true);
  await button(host, /Pause sharing with/).click();
  await button(host.getByRole("alertdialog"), "Pause sharing").click();
  await expect(button(host, /Resume sharing with/)).toBeVisible();
  await refresh();
  await expect(incoming).toContainText("paused sharing");
  await expect(keep).toBeChecked();
  await expect(incoming).not.toContainText("copy no longer offered");
  await expect(incoming).toContainText("Your copy choices stay saved");
  await resume.click();
  await expect(dialog).toContainText("filed during the pause");
  await button(dialog, "Keep paused").click();
  await expect(resume).toBeFocused();
  await checkpoint("suspended");
  await resume.click();
  await button(dialog, "Resume sharing").click();
  await expect(button(host, /Pause sharing with/)).toBeVisible();
  await refresh();
  await expect(incoming).not.toContainText("paused sharing");
  await expect(keep).toBeChecked();
  await checkpoint("resumed");
  await host.getByRole("checkbox", { name: /to read reports$/ }).uncheck();
  await expect(copy).not.toBeChecked();
  await expect(preview).toContainText("Read + Copy → Off");
  await save.click();
  await expect(preview).toHaveCount(0);
  await refresh();
  await expect(incoming).toContainText("copy no longer offered");
  await expect(check).toContainText("Selected through reports · Copy not offered");
  await expect(keep).toHaveAccessibleDescription(/copying can restart automatically/);
  await checkpoint("withdrawn");
  await expect(keep).toBeChecked();
  await keep.uncheck();
  await expect(keep).toHaveAccessibleDescription(/Existing copies stay here/);
  await expect(incoming).toContainText("Save here → Off");
  await button(incoming, "Discard changes").click();
  await expect(keep).toBeChecked();
  await keep.uncheck();
  await subscribe.click();
  await expect(
    incoming.getByRole("region", { name: "Unsaved changes" }),
  ).toHaveCount(0);
  await refresh();
  await expect(keep).toHaveCount(0);

  // Revoke with an active subscription, before the next sync tick.
  await copy.check();
  await save.click();
  await button(host.getByRole("alertdialog"), "Grant access").click();
  await expect(preview).toHaveCount(0);
  await refresh();
  await keep.check();
  await subscribe.click();
  await button(guest.getByRole("alertdialog"), "Start sync").click();
  await expect(
    incoming.getByRole("region", { name: "Unsaved changes" }),
  ).toHaveCount(0);
  await refresh();
  await expect(keep).toBeChecked();
  await checkpoint("resubscribed");
}
try {
  const host = await open(process.argv[2]);
  const guest = await open(process.argv[3]);
  await button(host, /Create a connection code/).click();
  await button(guest, /I have a connection code/).click();
  await completePairing(host, guest, scan);
  await checkpoint("paired");
  await checkVisibility(host, guest);
  await checkSharing(host, guest);
  const revoke = button(host, "Revoke trust…");
  await revoke.click();
  const confirm = host.getByRole("alertdialog");
  await expect(confirm).toContainText("Memories already copied");
  await host.keyboard.press("Escape");
  await expect(confirm).toHaveCount(0);
  await expect(host.locator(".mx-federation")).toBeVisible();
  await expect(revoke).toBeFocused();
  await revoke.click();
  await confirm
    .getByRole("button", { name: "Revoke trust", exact: true })
    .click();
  await button(host, /Previous connections/).waitFor();
  await button(guest, /Previous connections/).waitFor({ timeout: 16000 });
  await expect(button(guest, /Previous connections/)).toHaveAttribute(
    "aria-expanded",
    "true",
  );
  await expect(
    guest.getByText("ended by the other SAGE", { exact: true }),
  ).toBeVisible();
  for (const page of [host, guest]) {
    await button(page, "Return to map").click();
    await expect(button(page, page === host ? "Federated networks" : "Connect agent")).toBeFocused();
  }
  await checkpoint("revoked");
  await checkBackup(guest, true);
  await guest.reload({ waitUntil: "domcontentloaded" });
  await guest
    .locator(".mx-list")
    .getByText("Orchid findings for reports")
    .click();
  await button(guest, "View source trail").click();
  const origin = guest.getByRole("region", { name: "Copy origin" });
  await expect(origin).toContainText("explorer-host");
  await expect(origin).toContainText("reports-first");
  await expect(guest.locator(".mx-trail")).toContainText("Filed locally by");
  for (const page of [host, guest]) {
    await page.reload({ waitUntil: "domcontentloaded" });
    await button(page, "Federated networks").click();
  }
  await button(host, /Create a connection code/).click();
  await button(guest, "Pair again…").click();
  await expect(guest.locator(".fed-recovery-lead")).toBeVisible();
  await completePairing(host, guest);
  await host.locator(".fed-memory-settings summary").first().click();
  await expect(
    host.getByRole("checkbox", { name: /to read research$/ }),
  ).not.toBeChecked();
  await expect(
    host.getByRole("checkbox", { name: /to copy reports$/ }),
  ).not.toBeChecked();
  await checkpoint("repaired");
  expect(errors).toEqual([]);
  console.log("PASS: pairing");
} finally {
  control.close();
  await browser.close();
}
