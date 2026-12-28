import { expect } from "@playwright/test";
import { api, mcp, openMap, waitForRecord } from "./explorer-live-flow.mjs";

export async function exerciseCleanup(n, binary, restart) {
  const remember = async (type, content) => {
    const write = await mcp(binary, n, "sage_remember", {
      type,
      content,
      domain: n.domain,
      confidence: 0.32,
    });
    expect(write.committed, write.error || "Commit " + type).toBe(true);
    const { record } = await waitForRecord(n, write.memory_id);
    expect(record.status).toBe("committed");
    return record;
  };
  const target = await remember(
    "observation",
    "Temporary sample: the local calendar may be missing one date.",
  );
  const protectedTask = await remember(
    "task",
    "Compare the two calibration reports before filing the measurements.",
  );
  console.log("Committed low confidence observation and open task");
  await openMap(n);
  const { page } = n;
  await page.getByRole("button", { name: "Node health", exact: true }).click();
  await page.getByText("Memory cleanup", { exact: true }).click();
  await page.getByText("Open Maintenance").click();
  const section = page.locator(".cleanup-section");
  await section.getByText("Cleanup rules").click({ timeout: 8000 });
  await section.getByLabel("Computed confidence threshold").fill("0.45");
  await section.getByText("Preview cleanup").click();
  await expect(section.locator(".cleanup-preview")).toContainText(
    "1 eligible out of",
  );
  const run = section.getByText("Clean Synaptic Ledger…");
  await run.click();
  await page.getByRole("button", { name: "Cancel", exact: true }).click();
  expect((await api(n, "fetchCleanupSettings")).last_result.state).toBe("");
  await run.click();
  await expect(
    page.getByRole("button", { name: "Cancel", exact: true }),
  ).toBeFocused();
  await page.keyboard.press("Tab");
  await expect(
    page.getByRole("button", { name: "Queue cleanup" }),
  ).toBeFocused();
  const queued = page.waitForResponse((r) => r.url().endsWith("/cleanup/run"), {
    timeout: 8000,
  });
  await page.keyboard.press("Enter");
  const response = await queued;
  expect(response.status()).toBe(202);
  const receipt = await response.json();
  expect(receipt.state).toBe("queued");
  const read = async () => (await api(n, "fetchCleanupSettings")).last_result;
  await expect
    .poll(async () => (await read()).state, { timeout: 30000 })
    .toBe("completed");
  const final = await read();
  expect(final.submitted).toBe(1);
  expect(final.deprecated + final.challenged).toBe(1);
  const status = final.deprecated ? "deprecated" : "challenged";
  const verify = async () => {
    for (const [record, expected] of [
      [target, status],
      [protectedTask, "committed"],
    ]) {
      // Retired records leave the active source trail. Check the exact
      // history row rather than treating a missing trail as retirement.
      const { memories } = await api(n, "fetchMemories", {
        status: expected,
        domain: n.domain,
      });
      const row = memories.find((m) => m.memory_id === record.id);
      expect(row?.status).toBe(expected);
      expect(Buffer.from(row.content_hash, "base64").toString("hex")).toBe(
        record.content_hash,
      );
      if (record === protectedTask)
        expect(["planned", "in_progress"]).toContain(row.task_status);
    }
  };
  await verify();
  console.log(
    "Confirmed one " +
      status +
      " observation, protected open task and unchanged hashes",
  );
  expect(final.started_at).toBe(receipt.started_at);
  expect(final.automatic).toBe(false);
  expect(final.rules.stale_threshold).toBe(0.45);
  await restart(n);
  await openMap(n);
  await verify();
  const current = await api(n, "fetchCleanupSettings");
  expect(current.last_result).toEqual(final);
  expect(current.config.stale_threshold).toBe(0.1);
  expect(current.config.enabled).toBe(false);
  await n.page
    .getByRole("button", { name: "Node health", exact: true })
    .click();
  await n.page.getByText("Memory cleanup", { exact: true }).click();
  const result = n.page.locator(".cleanup-result");
  await expect(result).toContainText("Manual cleanup");
  await expect(result).toContainText("45%");
  await expect(result).toContainText("1 confirmed");
  console.log("Verified original run and unsaved rules after restart");
}
