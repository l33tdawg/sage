import { fetchTasks } from "./api.js?v=1";
import { Evidence, ExplorerLock } from "./memory-evidence.js?v=1";
import { TaskOrder } from "./task-order.js?v=1";
import { TaskDrop } from "./task-drop.js?v=1";
import { TaskEdit } from "./task-edit.js?v=1";
import { BulkForgetReview } from "./memory-forget.js?v=1";

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;
const statuses = new Map([
  ["in_progress", "In progress"],
  ["planned", "Planned"],
  ["done", "Done"],
  ["dropped", "Dropped"],
  ["", "Needs status"],
]);
const facets = [
  ["domain_tag", "Domain", "No domain"],
  ["submitting_agent", "Filed by", "Unknown author"],
  ["assignee", "Assignee or attribution", "None recorded"],
  ["provider", "Provider", "No provider"],
];
const fields = [
  "memory_id",
  "content",
  "task_status",
  ...facets.map(([key]) => key),
];
const limit = 500;
const boardErrors = {
  disconnected: "Live updates stopped. Tasks are hidden until SAGE checks your access again. Choose Refresh board to check now. If you just submitted a change, check its result before trying again.",
  401: "Sign in to SAGE again to see your tasks.",
  403: "You don’t have access to this board. Ask your administrator to check your permissions.",
  unavailable: "SAGE couldn’t load the board. Check your connection and choose Refresh board.",
};

function boardValue(task, field) {
  if (field === "assignee" && ["done", "dropped"].includes(task.task_status))
    return task.assignee || task.task_picked_up_by || "";
  return task[field];
}

function responsibility(task) {
  const agent = boardValue(task, "assignee");
  if (["done", "dropped"].includes(task.task_status))
    return agent ? "Attributed to " + agent : "No attribution recorded";
  return agent ? "Assignee: " + agent : "Unassigned";
}

function taskDate(t) {
  const label = t.task_status_updated_at ? "Status changed" : "Created";
  const date = new Date(t.task_status_updated_at || t.created_at);
  return " · " + t.domain_tag + " · " + label + " " + date.toLocaleDateString();
}

function checked(data) {
  const rows = data?.tasks;
  if (
    !Array.isArray(rows) ||
    rows.length > limit ||
    data.total !== rows.length ||
    rows.some(
      (t) =>
        !t?.memory_id ||
        !fields.every((k) => typeof t[k] === "string") ||
        !statuses.has(t.task_status) ||
        (t.task_picked_up_by !== undefined &&
          typeof t.task_picked_up_by !== "string") ||
        !Number.isFinite(Date.parse(t.created_at)),
    ) ||
    new Set(rows.map((t) => t.memory_id)).size !== rows.length
  )
    throw Error("Invalid board");
  return rows;
}

export function TaskBoard({ close, records, select, sse, forget }) {
  const dialog = useRef(),
    refresh = useRef(),
    reload = useRef();
  const [state, set] = useState({});
  const [filters, filter] = useState({});
  const [record, inspect] = useState(null);
  const [action, review] = useState(null);
  const [result, report] = useState("");
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    let current, delay, disconnected = false;
    // A submitted task can be approved after its last task notification.
    // Share one short retry window across all proposals, then wait for a
    // chain signal. Never infer approval from a timer, vote or block.
    const waits = [1000, 2000, 4000, 8000];
    let pending = new Set(), attempt = 0, approvalTimer;
    function cancelApproval() {
      clearTimeout(approvalTimer);
      approvalTimer = null;
    }
    function checkApproval(ms) {
      if (!pending.size || disconnected || document.hidden || delay || approvalTimer) return;
      approvalTimer = setTimeout(() => {
        approvalTimer = null;
        if (!document.hidden && !disconnected && !delay) read(true);
      }, ms);
    }
    function clearBoard(reason) {
      cancelApproval();
      pending.clear();
      clearTimeout(delay);
      delay = null;
      current?.abort();
      current = null;
      inspect(null);
      review(null);
      filter({});
      report("");
      set({ failed: reason });
    }
    function disconnect() {
      disconnected = true;
      clearBoard("disconnected");
    }
    function reconnect() {
      disconnected = false;
      schedule();
    }
    async function read(background = false) {
      cancelApproval();
      clearTimeout(delay);
      delay = null;
      current?.abort();
      const c = (current = new AbortController());
      const timeout = setTimeout(() => c.abort(), 15000);
      if (!background) set((prev) => ({ rows: prev.rows, loading: true }));
      try {
        const rows = checked(
          await fetchTasks({ all: true, limit, signal: c.signal }),
        );
        if (current !== c) return;
        if (c.signal.aborted) throw Error();
        const proposed = rows.filter(t => t.memory_status === "proposed").map(t => t.memory_id);
        if (proposed.some(id => !pending.has(id))) attempt = 0;
        pending = new Set(proposed);
        if (pending.size && attempt < waits.length) checkApproval(waits[attempt++]);
        set({ rows });
        inspect((prev) =>
          prev &&
          rows.some(
            (t) =>
              t.memory_id === prev.id &&
              t.submitting_agent === prev.agent &&
              t.domain_tag === prev.domain &&
              t.content === prev.content &&
              t.memory_status === "committed",
          )
            ? prev
            : null,
        );
      } catch (error) {
        if (current !== c) return;
        clearBoard([401, 403].includes(error.status) ? error.status : "unavailable");
      } finally {
        if (current === c) current = null;
        clearTimeout(timeout);
      }
    }
    reload.current = read;
    function schedule() {
      if (!disconnected && !delay) delay = setTimeout(read, 300);
    }
    const off = sse
      ? ["task", "remember", "update", "consensus", "reinstate"].map(
          (name) => sse.on(name, schedule),
        )
      : [];
    if (sse) off.push(sse.on("block", () => {
      // Never interrupt a slow board read or let busy chains poll per block.
      if (!current) checkApproval(2000);
    }));
    if (sse) off.push(sse.on("connection", ({ connected }) => {
      if (connected) reconnect();
      else disconnect();
    }));
    window.addEventListener("offline", disconnect);
    window.addEventListener("online", reconnect);
    const visible = () => {
      if (document.hidden) cancelApproval();
      else schedule();
    };
    document.addEventListener("visibilitychange", visible);
    read();
    return () => {
      current?.abort();
      current = null;
      cancelApproval();
      clearTimeout(delay);
      window.removeEventListener("offline", disconnect);
      window.removeEventListener("online", reconnect);
      off.forEach((fn) => fn());
      document.removeEventListener("visibilitychange", visible);
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    if (state.failed && dialog.current.open) refresh.current.focus();
  }, [state.failed]);
  const rows = state.rows || [];
  const change = (k, v) => filter({ ...filters, [k]: v });
  const query = (filters.q || "").trim().toLowerCase();
  const matches = rows.filter(
    (t) =>
      facets.every(
        ([k]) => filters[k] === undefined || boardValue(t, k) === filters[k],
      ) &&
      (!query ||
        fields.some((k) => boardValue(t, k).toLowerCase().includes(query))),
  );
  const recent = matches.filter(
    (t) =>
      filters.older ||
      !["done", "dropped"].includes(t.task_status) ||
      Date.parse(t.task_status_updated_at || t.created_at) >
        Date.now() - 7 * 86400000,
  );
  const shown = recent.filter(
    (t) => filters.status === undefined || t.task_status === filters.status,
  );
  const awaiting = shown.filter(t => t.memory_status === "proposed").length;
  const old = matches.length - recent.length;
  const column = filters.status;
  const eligible = column
    ? shown.filter((t) => t.memory_status === "committed")
    : [];
  const terminal = ["done", "dropped"].includes(column);
  const clearable = eligible.filter((t) => !forget.previous(t.memory_id));
  const changed = action?.clear?.some(
    (r) =>
      !rows.some(
        (t) =>
          t.memory_id === r.id &&
          t.memory_status === "committed" &&
          t.task_status === r.terminal_status &&
          t.content === r.content &&
          t.submitting_agent === r.agent &&
          t.domain_tag === r.domain,
      ),
  );
  return html`<dialog
    ref=${dialog}
    class="mx-evidence mx-task-board"
    aria-labelledby="mx-board-title"
    onClose=${(e) => {
      if (e.target === dialog.current) close();
    }}
  >
    <div class="mx-row">
      <h2 id="mx-board-title">Task board</h2>
      <button ref=${refresh} aria-disabled=${!!state.loading} onClick=${() => !state.loading && reload.current()}>
        Refresh board
      </button>
      <${ExplorerLock} />
      <button onClick=${() => dialog.current.close()}>Close</button>
    </div>
    ${
      state.failed
        ? html`<p role="alert">
            ${boardErrors[state.failed]}
          </p>`
        : !state.rows
          ? html`<p role="status">Loading tasks…</p>`
          : html`
              <input
                type="search"
                placeholder="Search tasks, IDs and agents"
                aria-label="Search tasks"
                value=${filters.q || ""}
                onInput=${(e) => change("q", e.target.value)}
              />
              <div class="mx-task-filters">
                ${facets.map(([key, name, empty]) => {
                  const values = [
                    ...new Set(rows.map((t) => boardValue(t, key))),
                  ].sort();
                  const selected = filters[key];
                  if (selected !== undefined && !values.includes(selected))
                    values.push(selected);
                  return html`<label
                    >${name}<select
                      value=${selected === undefined ? "" : "=" + selected}
                      onChange=${(e) => change(key, e.target.value ? e.target.value.slice(1) : undefined)}
                    >
                      <option value="">All</option>
                      ${values.map((v) => html`<option value=${"=" + v}>${v || empty}</option>`)}
                    </select></label
                  >`;
                })}
              </div>
              <div class="mx-task-tabs" role="group" aria-label="Task status">
                ${[[undefined, "All"], ...statuses].map(([k, label]) => html`<button aria-pressed=${filters.status === k} onClick=${() => change("status", k)}>${label} · ${k === undefined ? recent.length : recent.filter((t) => t.task_status === k).length}</button>`)}
              </div>
              <label
                ><input
                  type="checkbox"
                  checked=${!!filters.older}
                  onChange=${(e) => change("older", e.target.checked)}
                />
                Include done and dropped beyond 7
                days${old ? " (" + old + " hidden)" : ""}</label
              >
              <div class="mx-board-count">
                <small role="status"
                  >${shown.length} of ${rows.length} loaded · Up to 500
                  tasks${awaiting ? " · " + awaiting + " awaiting approval" : ""}${state.loading ? " · Refreshing…" : ""}</small
                >
                <button onClick=${() => filter({})}>Reset filters</button>
              </div>
              ${
                column &&
                eligible.length > 0 &&
                html`<div class="mx-task-tabs">
                  ${
                    !terminal &&
                    html`<button
                      disabled=${state.loading}
                      onClick=${() => {
                        report("");
                        review({ drop: eligible });
                      }}
                    >
                      Review move to Dropped · ${eligible.length}
                    </button>`
                  }
                  ${
                    eligible.length > 1 &&
                    html`<button
                      disabled=${state.loading}
                      onClick=${() => {
                        report("");
                        review({ order: eligible });
                      }}
                    >
                      Arrange ${eligible.length} visible tasks
                    </button>`
                  }
                  ${terminal && html`<button disabled=${state.loading || forget.sending || !clearable.length} onClick=${() => review({ clear: clearable.map((t) => ({ id: t.memory_id, agent: t.submitting_agent, domain: t.domain_tag, content: t.content, memory_type: "task", terminal_status: column })) })}>Review clear · ${clearable.length}</button>`}
                </div>`
              }
              ${!column && shown.length > 0 && html`<small>Choose a status to arrange tasks or clear completed work.</small>`}
              ${shown.some((t) => ["done", "dropped"].includes(t.task_status)) && html`<small>Attribution shows who was associated with closed work. Check the ownership history to see whether SAGE recorded who closed it.</small>`}
              ${result && html`<p role="status">${result}</p>`}
              ${!shown.length && html`<p>${rows.length ? "No tasks match this view." : "No tasks on the board yet."}</p>`}
              ${shown.map(
                (t) =>
                  html`<article key=${t.memory_id}>
                    ${forget.previous(t.memory_id) && html`<small>${forget.previous(t.memory_id)}</small>`}
                    <strong>${statuses.get(t.task_status)}</strong
                    >${taskDate(t)}
                    <p>${t.content.replace(/^\[TASK\] /, "")}</p>
                    <small
                      >${"Filed by " + (t.submitting_agent || "Unknown")}${t.provider ? " · " + t.provider : ""}<br />
                      ${responsibility(t)}${" · " + t.memory_id}</small
                    >
                    ${t.memory_status === "committed"
                      ? html`<button onClick=${() => inspect({ id: t.memory_id, domain: t.domain_tag, agent: t.submitting_agent, content: t.content })}>View ownership</button>`
                      : t.memory_status === "proposed"
                        ? html`<small>Memory awaiting approval. ${t.task_status === "done" ? "Done describes the work, not the approval. " : ""}The board checks automatically. Choose Refresh board to check now. Ownership appears after approval.</small>`
                        : html`<small>Memory status: ${t.memory_status || "unverified"}. Ownership history is only available for accepted memories.</small>`}
                    ${
                      t.memory_status === "committed" &&
                      t.task_status === "planned" &&
                      html`<button
                        onClick=${() => {
                          report("");
                          review({ edit: t });
                        }}
                      >
                        Edit task
                      </button>`
                    }
                  </article>`,
              )}
            `
    }
    ${
      action?.edit &&
      html`<${TaskEdit}
        item=${action.edit}
        live=${rows.find((t) => t.memory_id === action.edit.memory_id)}
        close=${(wrote) => {
          review(null);
          if (wrote) {
            dialog.current.querySelector("input[type=search]").focus();
            reload.current();
          }
        }}
      />`
    }
    ${
      action?.drop &&
      html`<${TaskDrop}
        items=${action.drop}
        live=${rows}
        close=${(wrote) => {
          review(null);
          if (wrote) {
            dialog.current
              .querySelector('.mx-task-tabs [aria-pressed="true"]')
              ?.focus();
            reload.current();
          }
        }}
      />`
    }
    ${
      action?.order &&
      html`<${TaskOrder}
        items=${action.order}
        title=${statuses.get(column)}
        live=${rows}
        close=${(message) => {
          review(null);
          report(message);
          if (message) reload.current();
        }}
      />`
    }
    ${
      action?.clear &&
      html`<${BulkForgetReview}
        records=${action.clear}
        changed=${changed}
        close=${() => review(null)}
        send=${(items) => {
          dialog.current.close();
          forget.sendBatch(items);
        }}
      />`
    }
    ${
      record &&
      html`<${Evidence}
        request=${{ kind: "task", record }}
        records=${records}
        sse=${sse}
        select=${(id) => {
          dialog.current.close();
          select(id);
        }}
        close=${() => {
          inspect(null);
          reload.current();
        }}
      />`
    }
  </dialog>`;
}
