import { execFile } from "node:child_process";
import { promisify } from "node:util";
import { expect } from "@playwright/test";
import { join } from "node:path";
import { readFile } from "node:fs/promises";
import { api, mcp, openMap, waitForRecord } from "./explorer-live-flow.mjs";

export async function exerciseBackup(a, b, binary, restart) {
  const sources = [];
  for (const [type, content] of [
    ["fact", "The calendar uses a 24-hour clock in Kuala Lumpur."],
    ["task", "Compare the Valencia warehouse totals before the Friday review."],
  ]) {
    const write = await mcp(binary, a, "sage_remember", {
      type,
      content,
      domain: a.domain,
      confidence: 0.95,
    });
    expect(write.committed, write.error || "Commit " + type).toBe(true);
    sources.push((await waitForRecord(a, write.memory_id)).record);
  }
  await openMap(a);
  const task = sources[1].id;
  const history = () => api(a, "fetchTaskOwnership", task);
  const author = (await history()).submitting_agent;
  await api(a, "updateTaskStatus", task, "done");
  await api(a, "updateTaskStatus", task, "planned");
  expect((await api(a, "assignTask", task, author)).changed).toBe(true);
  const original = await history();
  expect(original.changes.length).toBeGreaterThanOrEqual(3);
  expect(original.notices[0].agent).toBe(author);
  const page = a.page;
  page.setDefaultTimeout(10000);
  await page.goto(a.origin + "/ui/#/settings");
  await page
    .locator(".settings-tab")
    .filter({ hasText: "Maintenance" })
    .click();
  let requests = 0;
  page.on("request", (req) => {
    if (req.url().endsWith("/dashboard/export")) requests++;
  });
  const guides = page.locator(".settings-recovery-guide");
  const guide = guides.filter({ hasText: "How do I keep task history" });
  const secrets = guides.filter({ hasText: "How do I back up local Secrets" });
  await secrets.locator("summary").press("Enter");
  await expect(secrets.locator("code")).toBeVisible();
  await expect(secrets.locator("code")).toHaveText(
    "~/Library/Application Support/sage-secrets",
  );
  await expect(secrets).toContainText("every SAGE using your Mac login");
  await expect(secrets).toContainText("both the folder and the passphrase");
  await secrets.locator("summary").press("Enter");
  await guide.locator("summary").press("Enter");
  await expect(guide.locator("code")).toHaveText("sage-gui backup --full");
  await expect(guide).toContainText("never upload it to Import");
  await guide.locator("summary").press("Enter");
  const backup = page.getByText("Download memory backup…", { exact: true });
  await backup.click();
  await expect(page.getByText(/References to local Secrets are/)).toBeVisible();
  await page.keyboard.press("Escape");
  await expect(backup).toBeFocused();
  expect(requests).toBe(0);
  await backup.click();
  const [download] = await Promise.all([
    page.waitForEvent("download"),
    page.getByRole("button", { name: "Download unencrypted backup" }).click(),
  ]);
  const path = join(a.home, "memories.jsonl");
  await download.saveAs(path);
  expect(requests).toBe(1);
  const rows = (await readFile(path, "utf8"))
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line));
  expect(rows.map((row) => row.memory_id).sort()).toEqual(
    sources.map((s) => s.id).sort(),
  );
  const vaultPath = join(a.home, "local.vault");
  await promisify(execFile)(binary, ["export", vaultPath], { env: a.env });
  const vault = JSON.parse(await readFile(vaultPath, "utf8"));
  expect(vault.memories.map((row) => row.memory_id).sort()).toEqual(
    sources.map((s) => s.id).sort(),
  );
  console.log("Verified vault and dashboard contain the same local records");
  console.log("Verified cancelled download and exported two active memories");
  await openMap(b);
  b.page.setDefaultTimeout(10000);
  const inventory = async () =>
    (await api(b, "fetchMemories", { domain: a.domain, status: "active" }))
      .memories || [];
  expect(await inventory()).toHaveLength(0);
  await expect(b.page.locator(".mx-options-toggle")).toBeVisible();
  await b.page.locator('[aria-label^="Import -"]').click();
  const panel = b.page.locator(".mx-import");
  await panel.locator("input").setInputFiles(path);
  await panel.getByText("Preview file").click();
  await expect(panel).toContainText("Review restore");
  await expect(panel.locator(".restore-summary")).toContainText("1 task");
  expect(await inventory()).toHaveLength(0);
  await panel.getByText("Restore 2 memories").click();
  await expect(panel.locator(".mi-receipt")).toBeVisible({ timeout: 30000 });
  await expect(panel.locator(".mi-body")).not.toContainText("Review notes");
  console.log(
    "Submission receipt",
    await panel.locator(".mi-receipt").innerText(),
  );
  // The new node has a different home domain. Restores must retain the
  // source domain and eventually pass the disposable node's local voter.
  expect(b.domain).not.toBe(a.domain);
  await expect
    .poll(async () => (await inventory()).map((row) => row.status), {
      timeout: 30000,
    })
    .toEqual(["committed", "committed"]);
  async function verify() {
    const records = await inventory();
    expect(records).toHaveLength(2);
    return sources.map((source, i) => {
      const row = records.find((r) => r.content === source.content);
      expect(row?.memory_type).toBe(i === 0 ? "fact" : "observation");
      expect(row.status).toBe("committed");
      expect(row.domain_tag).toBe(source.domain);
      expect(row.task_status).toBeFalsy();
      expect(row.assignee).toBeFalsy();
      expect(row.memory_id).not.toBe(source.id);
      expect(row.submitting_agent).toBeTruthy();
      expect(row.submitting_agent).not.toBe(
        rows.find((s) => s.memory_id === source.id).submitting_agent,
      );
      expect(Buffer.from(row.content_hash, "base64").toString("hex")).toBe(
        source.content_hash,
      );
      return [row.memory_id, row.submitting_agent];
    });
  }
  const restored = await verify();
  const pairs = panel.locator(".mi-task-ids");
  await pairs.locator("summary").click();
  await expect(pairs.locator("dd")).toHaveText([task, restored[1][0]]);
  await pairs
    .getByRole("button", { name: "Check restored memory 1" })
    .press("Enter");
  await expect(pairs.locator(".mi-observation")).toContainText("Committed");
  await expect(pairs.locator(".mi-observation")).toContainText(
    sources[1].content,
  );
  await pairs.getByRole("button", { name: "Hide restored memory 1" }).click();
  await expect(pairs.locator(".mi-observation")).toHaveCount(0);
  await panel.getByRole("button", { name: "Close", exact: true }).click();
  async function verifyBoundary() {
    await b.page
      .getByRole("button", { name: "Task board", exact: true })
      .click();
    const board = b.page.locator(".mx-task-board");
    await expect(board).toContainText("No tasks on the board yet.");
    await expect(board.locator("article")).toHaveCount(0);
    await board.getByRole("button", { name: "Close", exact: true }).click();
    expect(await history()).toEqual(original);
    for (const id of [task, restored[1][0]]) {
      const status = await b.page.evaluate(
        async (id) =>
          (await fetch("/v1/dashboard/tasks/" + id + "/ownership")).status,
        id,
      );
      expect(status).toBe(404);
    }
  }
  await verifyBoundary();
  await restart(b);
  await openMap(b);
  expect(await verify()).toEqual(restored);
  await verifyBoundary();
  console.log(
    "Verified content, hashes, new IDs, changed submitter, task conversion and restart",
  );
}
