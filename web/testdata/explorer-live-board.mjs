import { api, mcp, openMap } from "./explorer-live-flow.mjs";
import assert from "node:assert/strict";
import { expect } from "@playwright/test";
import { join } from "node:path";

export async function exerciseBoardUpgrade(
  n,
  older,
  current,
  recover,
  restart,
) {
  const task = (args) => mcp(older, n, "sage_task", args);
  const completed = await task({
    content: "Verify cobalt inventory",
    status: "in_progress",
  });
  assert.ok(completed.memory_id && completed.assignee);
  await task({ memory_id: completed.memory_id, status: "done" });
  const active = await task({
    content: "Review lithium inventory",
    status: "planned",
  });
  assert.ok(active.memory_id);
  const member = (binary, name, args = {}) =>
    mcp(binary, n, name, args, {
      SAGE_PROVIDER: "codex",
      SAGE_PROJECT: "review",
      SAGE_IDENTITY_PATH: join(n.home, "agents/review/agent.key"),
    });
  await member(older, "sage_status");
  const access = () => api(n, "fetchAppV23Access");
  const pending = (await access()).agents.filter((a) => a.needs_approval);
  assert.equal(pending.length, 1);
  const reviewer = pending[0].agent_id;
  await api(n, "updateAppV23AgentPolicy", reviewer, {
    role: "member",
    profile: "standard",
    clearance: 1,
    capabilities: 0,
    home_domain: "review-home",
  });
  await api(n, "putAppV23AccessGroup", "stock-review", {
    name: "Stock review",
    members: [completed.assignee, reviewer].sort(),
    member_authority: "read",
    expected_revision: 0,
  });
  const assigned = await api(n, "assignTask", active.memory_id, reviewer);
  assert.equal(assigned.changed, true, assigned.error);
  const tasks = async () =>
    (await api(n, "fetchTasks", { all: true, limit: 500 })).tasks;
  const original = await tasks();
  assert.equal(original.length, 2);
  assert.equal(
    original.find((t) => t.memory_id === completed.memory_id).task_status,
    "done",
  );
  const checkMember = async (binary) => {
    const inbox = await member(binary, "sage_inbox");
    const notice = inbox.items.find(
      (item) => item.task_id === active.memory_id,
    );
    assert.equal(notice?.assignment_version, assigned.assignment_version);
    await assert.rejects(
      member(binary, "sage_task", {
        memory_id: active.memory_id,
        status: "in_progress",
      }),
      /missing_write_grant/,
    );
    return notice.notification_id;
  };
  const notice = await checkMember(older);
  // A failed pickup alone can't distinguish a read-only member from a lost
  // identity. Compare the persisted policy and the exact group separately.
  const stockReview = async () => {
    const { agents, groups } = await access();
    const member = agents.find((a) => a.agent_id === reviewer);
    const group = groups.find((g) => g.group_id === "stock-review");
    assert.equal(member?.role, "member");
    assert.equal(member.home_domain, "review-home");
    assert.equal(member.needs_approval, false);
    assert.equal(group?.member_authority, "read");
    assert.deepEqual(group.members, [completed.assignee, reviewer].sort());
    return {
      clearance: member.clearance,
      capabilities: member.capabilities,
      profile: member.profile,
      enrollment: member.enrollment_revision,
      role: member.role_revision,
      group: group.revision,
    };
  };
  const policy = await stockReview();
  assert.ok(notice);
  console.log(
    "v11 board, retained notice and read-only pickup denial verified",
  );
  await recover(n, older);
  const history = (id) => api(n, "fetchTaskOwnership", id);
  const check = async () => {
    assert.deepEqual(await stockReview(), policy);
    const rows = await tasks();
    assert.ok(rows.every((t) => t.memory_status === "committed"));
    assert.deepEqual(
      rows.map(({ memory_status, ...t }) => t),
      original,
    );
    const closed = await history(completed.memory_id);
    const open = await history(active.memory_id);
    assert.deepEqual(closed.changes, []);
    assert.deepEqual(open.changes, []);
    assert.equal(open.notices[0].agent, reviewer);
    assert.equal(open.notices[0].version, assigned.assignment_version);
    assert.equal(await checkMember(current), notice);
    return { closed, open };
  };
  const snapshot = await check();
  await restart(n);
  assert.deepEqual(await check(), snapshot);
  await openMap(n);
  const button = (name) => n.page.getByRole("button", { name, exact: true });
  await button("Task board").click();
  const board = n.page.locator(".mx-task-board");
  const row = board
    .locator("article")
    .filter({ hasText: "Verify cobalt inventory" });
  await expect(row).toContainText("Attributed to " + completed.assignee);
  await row.getByText("View ownership").click();
  await expect(board).toContainText("No local changes recorded");
  await expect(board).not.toContainText("Completed by");
  await button("Open board card").click();
  await button("Change status").click();
  await board.getByLabel("New status").selectOption("planned");
  await button("Reopen as Planned").click();
  await expect(board.locator(".mx-transition")).toContainText(
    "Status verified",
  );
  const reopened = await history(completed.memory_id);
  assert.equal(reopened.changes.length, 1);
  assert.equal(reopened.changes[0].operation, "board_status");
  assert.equal(reopened.changes[0].prior_status, "done");
  assert.equal(reopened.assignee, "");
  await restart(n);
  assert.deepEqual(await stockReview(), policy);
  assert.deepEqual(await history(completed.memory_id), reopened);
  assert.deepEqual(await history(active.memory_id), snapshot.open);
  console.log(
    "PASS: v11 board, read-only member, original notice and first v12 change survived recovery and restart",
  );
}
