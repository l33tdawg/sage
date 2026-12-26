import { api, mcp, waitForRecord, openMap } from "./explorer-live-flow.mjs";
import { expect } from "@playwright/test";
import assert from "node:assert/strict";
import { join } from "node:path";
export async function exerciseHandoff(n, binary, restart, recover) {
  const a = (name, args = {}) => mcp(binary, n, name, args);
  const b = (name, args = {}) =>
    mcp(binary, n, name, args, {
      SAGE_PROVIDER: "codex",
      SAGE_PROJECT: "review",
      SAGE_IDENTITY_PATH: join(n.home, "agents/review/agent.key"),
    });
  const access = async () => (await api(n, "fetchAppV23Access")).agents;
  const task = await a("sage_task", {
    content: "Review the cobalt ledger",
    status: "in_progress",
  });
  assert.ok(task.memory_id, task.error);
  await waitForRecord(n, task.memory_id);
  await b("sage_status");
  const agents = await access();

  const pending = agents.filter((x) => x.needs_approval);
  assert.equal(pending.length, 1);
  const reviewer = pending[0].agent_id;
  await api(
    n,
    "updateAppV23AgentPolicy",
    reviewer,
    {
      role: "member",
      profile: "standard",
      clearance: 1,
      capabilities: 0,
      home_domain: "review-home",
    },
    pending[0].enrollment_revision,
  );
  console.log("Approved");
  const msg = await a("sage_message_send", {
    to: reviewer,
    payload: "Cobalt audit for " + task.memory_id + ": shipment total is 417.",
    idempotency_key: "cobalt",
  });
  assert.ok(msg.message_id, msg.error);
  const fact = await b("sage_remember", {
    content: "The cobalt shipment total is 417.",
    type: "fact",
    message_source: { message_id: msg.message_id, part: "request" },
  });
  assert.ok(fact.memory_id, fact.error);
  await waitForRecord(n, fact.memory_id);
  console.log("Cited");
  await a("sage_task", { memory_id: task.memory_id, status: "done" });
  const ownership = () => api(n, "fetchTaskOwnership", task.memory_id);
  assert.equal((await ownership()).changes[0].actor, task.assignee);
  await api(n, "updateTaskStatus", task.memory_id, "planned");
  const assignment = await api(n, "assignTask", task.memory_id, reviewer);
  assert.match(assignment.error, /permission to read/);
  assert.equal((await ownership()).assignee, "");
  // Reopening cleared the prior assignee. Restore A before reviewing a direct A → B handoff.
  assert.equal(
    (await api(n, "assignTask", task.memory_id, task.assignee)).changed,
    true,
  );
  const button = (name) => n.page.getByRole("button", { name, exact: true });
  async function checkReader(expected, write = "Not allowed") {
    await openMap(n);
    await n.page
      .locator(".mx-list")
      .getByText(/Review the cobalt ledger/)
      .click();
    await button("View source trail").click();
    await button("Check local access").press("Enter");
    const panel = n.page.locator(".mx-read-preview");
    const agents = panel.getByRole("combobox");
    await expect(agents).toBeFocused();
    await agents.selectOption(reviewer);
    await expect(panel.getByRole("status")).toHaveText(expected);
    await expect(panel.locator("code")).toHaveText(reviewer);
    await expect(panel.locator(".mx-topic-actions strong")).toHaveText([write, "Not allowed"]);
    await button("Compare another agent").press("Enter");
    await panel.getByLabel("Compare with").selectOption(task.assignee);
    const comparison = panel.getByRole("table");
    await expect(comparison.getByRole("row").nth(1).getByRole("cell")).toHaveText([
      expected === "Read allowed" ? "Allowed" : "Not allowed", "Allowed",
    ]);
    await expect(comparison.getByRole("row").nth(2).getByRole("cell")).toHaveText([write, "Allowed"]);
    await expect(panel.locator("code")).toHaveText([reviewer, task.assignee]);
    await button("Compare profiles and groups").press("Enter");
    const settings = panel.getByRole("table", { name: "Local settings" });
    await expect(settings).toContainText("review-home");
    const groups = settings.getByRole("row", { name: /Local groups/ });
    if (expected === "Read allowed") {
      await expect(groups.getByText("Group ID · handoff-review", { exact: true })).toHaveCount(2);
      const rule = write === "Allowed" ? "Read + write" : "Read";
      await expect(groups.getByText(rule, { exact: true })).toHaveCount(2);
    } else {
      await expect(groups).not.toContainText("handoff-review");
    }
    await button("Close").click();
    console.log("Reviewer:", expected, "· Write:", write, "· Modify: Not allowed");
  }
  await checkReader("Read not allowed");
  async function inspect() {
    n.page.setDefaultTimeout(8000);
    await openMap(n);
    await n.page
      .locator(".mx-list")
      .getByText(/Review the cobalt ledger/)
      .click();
    await button("Task ownership").click();
  }
  await reviewRecipient();
  const dialog = n.page.locator(".mx-handoff");
  await expect(dialog).toContainText("cannot read the task");
  await expect(button("Hand off task")).toHaveCount(0);
  const unchanged = await ownership();
  await button("Cancel").click();
  await api(n, "putAppV23AccessGroup", "handoff-review", {
    name: "Handoff review",
    members: [task.assignee, reviewer].sort(),
    member_authority: "read",
    expected_revision: 0,
  });
  await checkReader("Read allowed");
  async function reviewRecipient() {
    await inspect();
    await button("Open board card").click();
    await button("Change assignment").click();
    await n.page.locator(".mx-handoff select").selectOption(reviewer);
    await button("Review assignment").click();
  }
  async function authority(member_authority) {
    const g = (await api(n, "fetchAppV23Access")).groups.find(
      (g) => g.group_id === "handoff-review",
    );
    await api(n, "putAppV23AccessGroup", g.group_id, {
      name: g.name,
      members: [task.assignee, reviewer].sort(),
      member_authority,
      expected_revision: g.revision,
    });
  }
  await reviewRecipient();
  await expect(dialog).toContainText("Read only.");
  const staleReview = await n.page.evaluate(
    async ({ id, reviewer }) => {
      const card = await (
        await fetch("/v1/dashboard/tasks/" + id + "/ownership?card=true")
      ).json();
      const { agents } = await (
        await fetch("/v1/dashboard/pipeline/recipients")
      ).json();
      return {
        assignee: reviewer,
        reviewed_recipient: agents.find((a) => a.agent_id === reviewer),
        assignment_review: card.assignment_review,
        reviewed_access: "read_only",
      };
    },
    { id: task.memory_id, reviewer },
  );
  assert.ok(staleReview.reviewed_recipient && staleReview.assignment_review);
  await authority("read_write");
  // Access events may already have closed the dialog. Check the stale
  // review at the server as well, independent of browser event timing.
  const conflict = await n.page.evaluate(
    async ({ id, body }) => {
      const res = await fetch("/v1/dashboard/tasks/" + id + "/handoff", {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(body),
      });
      return { status: res.status, text: await res.text() };
    },
    { id: task.memory_id, body: staleReview },
  );
  assert.equal(conflict.status, 409);
  assert.match(conflict.text, /access changed/);
  assert.deepEqual(await ownership(), unchanged);
  await checkReader("Read allowed", "Allowed");
  await reviewRecipient();
  await expect(dialog).toContainText("has write access");
  await authority("read");
  await reviewRecipient();
  await expect(dialog).toContainText("Read only.");
  await expect(n.page.locator(".mx-handoff")).toContainText(
    "Assignment does not grant access",
  );
  // Leave a different operator reviewing status as the first hands off.
  const other = await n.page.context().browser().newPage();
  await other.goto(n.origin + "/ui/#/explore");
  await openMap({ ...n, page: other });
  const action = (name) => other.getByRole("button", { name, exact: true });
  await action("Task board").click();
  await action("View ownership").click();
  await action("Open board card").click();
  await action("Change status").click();
  const review = other.locator(".mx-transition");
  await review.getByLabel("New status").selectOption("done");
  await expect(action("Mark as Done")).toBeEnabled();
  await button("Hand off task").click();
  await expect(n.page.locator(".mx-handoff")).toContainText(
    "Inbox notice verified",
  );
  const diff = review.getByRole("region", { name: "What changed" });
  await expect(diff).toContainText(task.assignee, { timeout: 15000 });
  await expect(diff).toContainText(reviewer);
  await expect(action("Mark as Done")).toHaveCount(0);
  await action("Back to card").press("Enter");
  await expect(action("Change status")).toBeFocused();
  await other.close();
  console.log(
    "Concurrent board review showed the handoff and stopped stale completion",
  );
  const before = await ownership();
  assert.equal(before.assignee, reviewer);
  assert.equal(before.submitting_agent, task.assignee);
  assert.equal(before.changes[0].actor, undefined);
  assert.equal(before.changes[0].next_assignee, reviewer);
  assert.equal(before.notices[0].agent, reviewer);
  assert.equal(before.notices[0].acknowledged_at, undefined);
  await restart(n);
  assert.deepEqual(await ownership(), before);
  console.log("Restarted");
  await inspect();
  const page = n.page;
  const history = page.locator(".mx-changes");
  await expect(history.locator("strong")).toHaveText([
    "Reassigned on the board",
    "Assigned on the board",
    "Reopened on the board",
    /Completed by mynah/,
    /Picked up by mynah/,
  ]);
  await expect(history).not.toContainText("Completed by codex");
  await expect(history).toContainText("codex/review");
  const ids = page.locator(".mx-task-identities");
  await ids.locator("summary").click();
  await expect(ids).toContainText(task.assignee);
  await expect(ids).toContainText(reviewer);
  await button("Search task references").click();
  const d = page.locator(".mx-evidence");
  await d.locator("summary").click();
  await expect(d).toContainText("shipment total is 417");
  await button("Find citing memories").click();
  await d.getByText("Cited the request · committed").click();
  await expect(d.locator(".mx-full-record")).toHaveText(
    "The cobalt shipment total is 417.",
  );
  await expect(d).toContainText(fact.memory_id);
  assert.deepEqual(await ownership(), before);
  // Acknowledging the exact notice must not count as accepting the task.
  const inbox = await b("sage_inbox");
  const notice = inbox.items.find((i) => i.task_id === task.memory_id);
  assert.ok(notice?.notification_id);
  assert.equal(notice.assignment_version, before.notices[0].version);
  const backlog = await b("sage_backlog");
  assert.ok(
    Object.values(backlog.tasks_by_domain)
      .flat()
      .some((t) => t.memory_id === task.memory_id && t.assignee === reviewer),
  );
  await b("sage_task_notice_ack", { notification_id: notice.notification_id });
  const ack = await ownership();
  assert.ok(ack.notices[0].acknowledged_at);
  assert.deepEqual(ack.changes, before.changes);
  const pickup = () =>
    b("sage_task", { memory_id: task.memory_id, status: "in_progress" });
  await assert.rejects(pickup, /missing_write_grant/);
  assert.deepEqual(await ownership(), ack);
  await authority("read_write");
  await pickup();
  assert.equal((await ownership()).task_picked_up_by, reviewer);
  await b("sage_task", { memory_id: task.memory_id, status: "done" });
  const finished = await ownership();
  assert.equal(finished.changes[0].actor, reviewer);
  assert.equal(finished.changes[0].next_status, "done");
  await inspect();
  await expect(history.locator("strong").first()).toContainText(
    "Completed by codex/review",
  );
  await expect(history).toContainText("Completed by mynah/voice-bridge-a");
  // Move both completions and the acknowledged handoff off the first
  // page without manufacturing changes in the underlying database.
  await api(n, "updateTaskStatus", task.memory_id, "planned");
  for (let i = 0; i < 101; i++) {
    const assigned = await api(
      n,
      "assignTask",
      task.memory_id,
      i % 2 ? reviewer : task.assignee,
    );
    assert.equal(assigned.changed, true, assigned.error);
  }
  const head = await ownership();
  assert.ok(head.truncated && head.changes_truncated);
  const earlier = () =>
    api(n, "fetchTaskOwnership", task.memory_id, false, null, {
      change: head.changes.at(-1).sequence,
      notice: head.notices.at(-1).version,
    });
  const tail = await earlier();
  assert.ok(!tail.truncated && !tail.changes_truncated);
  assert.ok(
    tail.notices.some(
      (item) =>
        item.version === notice.assignment_version && item.acknowledged_at,
    ),
  );
  await restart(n);
  assert.deepEqual(await ownership(), head);
  assert.deepEqual(await earlier(), tail);
  await recover(n);
  assert.deepEqual(await ownership(), head);
  assert.deepEqual(await earlier(), tail);
  await inspect();
  const old = n.page.locator(".mx-changes");
  await expect(old).not.toContainText("Completed by");
  await button("Older changes").press("Enter");
  await expect(old).toContainText("Completed by codex/review");
  await expect(old).toContainText("Completed by mynah/voice-bridge-a");
  await button("Older notices").click();
  await expect(n.page.locator(".mx-notices:not(.mx-changes)")).toContainText(
    "Acknowledged ",
  );
  const transfer = old.locator(
    '[data-event="' + before.changes[0].sequence + '"]',
  );
  await transfer.click();
  const evidence = n.page.locator(".mx-evidence");
  await evidence.locator("summary").first().click();
  await expect(evidence).toContainText("shipment total is 417");
  await button("Find citing memories").click();
  await evidence.getByText("Cited the request · committed").click();
  await expect(evidence.locator(".mx-full-record")).toHaveText(
    "The cobalt shipment total is 417.",
  );
  await expect(evidence).toContainText(fact.memory_id);
  await button("Back to ownership").click();
  await expect(transfer).toBeFocused();
  await button("Newer changes").click();
  await expect(old.locator("li")).toHaveCount(100);
  assert.deepEqual(await ownership(), head);
  await button("Close").click();
  await n.page
    .locator(".mx-list")
    .getByText("The cobalt shipment total is 417.")
    .click();
  await button("View source trail").click();
  const citation = n.page.locator(".mx-trail .mx-citation");
  await expect(citation).toContainText(msg.message_id);
  await expect(citation).toContainText(task.assignee);
  await expect(citation).toContainText(reviewer);
  await expect(citation.locator("blockquote")).toHaveCount(0);
  await button("Read cited request").press("Enter");
  await expect(citation.locator("blockquote")).toHaveText(
    "Cobalt audit for " + task.memory_id + ": shipment total is 417.",
  );
  await button("Hide cited request").press("Enter");
  await expect(citation.locator("blockquote")).toHaveCount(0);
  await expect(button("Read cited request")).toBeFocused();
  console.log(
    "PASS: handoff, both completions, older notices and message evidence after two restarts and full recovery",
  );
}
