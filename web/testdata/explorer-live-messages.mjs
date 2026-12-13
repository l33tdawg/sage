import assert from "node:assert/strict";
import { join } from "node:path";
import { expect } from "@playwright/test";
import { api, mcp, openMap } from "./explorer-live-flow.mjs";

// Both peers belong to the temporary home created by explorer-live.mjs.
// Only the local agent process accepts and completes a request.
export async function exerciseMessages(n, binary, restart) {
  const sender = (name, args = {}) => mcp(binary, n, name, args);
  const receiver = (name, args = {}, afterClaim) =>
    mcp(
      binary,
      n,
      name,
      args,
      {
        SAGE_PROVIDER: "codex",
        SAGE_PROJECT: "review",
        SAGE_IDENTITY_PATH: join(n.home, "agents/review/agent.key"),
      },
      afterClaim,
    );
  await sender("sage_status");
  await receiver("sage_status");
  const pending = (await api(n, "fetchAppV23Access")).agents.filter(
    (a) => a.needs_approval,
  );
  assert.equal(pending.length, 1);
  const { agent_id: to, enrollment_revision } = pending[0];
  await api(
    n,
    "updateAppV23AgentPolicy",
    to,
    {
      role: "member",
      profile: "standard",
      clearance: 1,
      capabilities: 0,
      home_domain: "review-home",
    },
    enrollment_revision,
  );
  const button = (name) => n.page.getByRole("button", { name, exact: true });
  const dialog = () => n.page.locator("dialog.mx-evidence");
  const lookup = () => dialog().getByRole("searchbox");
  const noteText = "Disposable review notice";
  const question = "What was the sample total?";
  const answer = "The sample total was 417.";
  async function openHistory() {
    await openMap(n);
    await button("Search messages").click();
    await expect(lookup()).toBeVisible();
  }
  await openHistory();
  await button("New note").click();
  const note = n.page.locator(".mx-note");
  await note.getByLabel("Recipient").selectOption(to);
  await note.locator("textarea").fill(noteText);
  await button("Review note").click();
  await expect(note).toContainText(to);
  await button("Send note").click();
  await expect(note).toContainText("Note queued");
  await button("Find in history").click();
  await expect(lookup()).toHaveValue(/^pipe-/);
  const noteID = await lookup().inputValue();
  await expect(dialog().locator("summary")).toContainText("pending");
  const inbox = async (id) =>
    (await receiver("sage_inbox")).items.find((i) => i.message_id === id);
  assert.equal((await inbox(noteID))?.requires_reply, false);
  await receiver("sage_message_close", {
    message_id: noteID,
    reason: "Synthetic notification reviewed",
  });
  console.log(
    "Operator note reached the intended local inbox and closed without a reply",
  );

  const sent = await sender("sage_message_send", {
    to,
    payload: question,
    idempotency_key: "live-sample",
  });
  const message_id = sent.message_id;
  assert.ok(message_id);
  assert.notEqual(message_id, noteID);
  const status = async (workflow, read) => {
    const s = await sender("sage_message_status", { message_id });
    assert.equal(s.transport_status, "delivered");
    assert.equal(s.workflow_status, workflow);
    assert.equal(s.read_status, read);
    assert.equal(s.result, undefined);
  };
  assert.equal((await inbox(message_id))?.requires_reply, false);
  await status("pending", "not_confirmed");
  const row = () => dialog().locator("details").filter({ hasText: message_id });
  await lookup().fill(message_id);
  await expect(row().locator("summary")).toContainText("pending", {
    timeout: 20000,
  });
  await row().locator("summary").click();
  await expect(row()).toContainText(question);
  await status("pending", "not_confirmed");
  await row().locator("summary").click();
  await expect(row().locator("summary")).toBeFocused();
  console.log(
    "Passive inbox and dashboard review left the pending message unclaimed",
  );
  await receiver("sage_message_claim", { message_id }, async (item) => {
    assert.equal(item.requires_reply, true);
    assert.equal(item.read_status, "confirmed");
    await status("claimed", "confirmed");
    await expect(row().locator("summary")).toContainText("claimed", {
      timeout: 20000,
    });
    await expect(row().locator("summary")).toBeFocused();
    console.log("Claim and exact read receipt verified before reply");
    return answer;
  });
  await status("completed", "confirmed");
  await expect(row().locator("summary")).toContainText("completed", {
    timeout: 20000,
  });
  await expect(row().locator("summary")).toBeFocused();

  async function verify() {
    await dialog().getByLabel("Delivery status").selectOption("completed");
    for (const id of [message_id, noteID]) {
      await lookup().fill(id);
      const detail = dialog().locator("details").filter({ hasText: id });
      await expect(detail).toHaveCount(1);
      await detail.locator("summary").click();
      await expect(detail).toContainText(
        id === message_id ? question : noteText,
      );
      await detail.getByRole("button", { name: "Inspect completion" }).click();
      const evidence = detail.locator(".mx-completion");
      await expect(evidence).toContainText("Local message history");
      if (id === message_id) {
        await expect(detail).toContainText(answer);
        await expect(evidence).toContainText("Claimed by · " + to);
      } else {
        await expect(evidence).toContainText("Closed without reply");
        await expect(detail).not.toContainText(answer);
      }
      await detail.locator("summary").click();
    }
    await expect(dialog().locator(".mx-totals")).toContainText("2 retained");
  }
  await verify();
  await restart(n);
  await openHistory();
  await status("completed", "confirmed");
  await verify();
  console.log("PASS: distinct reply and no-reply evidence survived restart");
}
