import { recipients } from "./operator-note.js?v=1";
import {
  TaskConflict,
  taskParticipants,
  taskSnapshot,
} from "./memory-evidence.js?v=1";

const { useLayoutEffect, useState, useRef } = preactHooks;
const html = window.html;

function handoff(before, recipient, record, signal, preview, access) {
  const id = recipient?.agent_id || "";
  return fetch(
    "/v1/dashboard/tasks/" +
      encodeURIComponent(record.id) +
      (preview ? "/handoff-preview" : "/handoff"),
    {
      method: preview ? "POST" : "PUT",
      signal,
      redirect: "error",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        assignee: id,
        assignment_review: before.assignment_review,
        reviewed_recipient: recipient,
        reviewed_access: access,
      }),
    },
  );
}
async function submit(before, recipient, record, signal, access) {
  const id = recipient?.agent_id || "";
  const res = await handoff(before, recipient, record, signal, false, access);
  if (res.status === 409) return "changed";
  if ([400, 401, 403, 404].includes(res.status)) return "denied";
  if (res.status !== 200) throw Error();
  const receipt = await res.json();
  const after = await taskSnapshot(record, true, signal);
  const expected = id ? "in_progress" : before.task_status;
  const version = receipt.assignment_version;
  const change = after.changes?.find((c) => c.sequence === receipt.sequence);
  if (
    receipt.memory_id !== before.memory_id ||
    receipt.changed !== true ||
    receipt.assignee !== id ||
    receipt.task_status !== expected ||
    receipt.notification_created !== !!id ||
    !Number.isSafeInteger(version) ||
    version < 1 ||
    after.assignee !== id ||
    after.task_status !== expected ||
    change?.operation !== "assignment" ||
    change.version !== version ||
    change.prior_status !== before.task_status ||
    change.prior_assignee !== before.assignee ||
    change.prior_pickup !== before.task_picked_up_by ||
    change.next_pickup !== "" ||
    change.next_assignee !== id ||
    change.next_status !== expected ||
    after.changes[0].version !== version ||
    (id && !after.notices.some((n) => n.agent === id && n.version === version))
  )
    throw Error();
  return "verified";
}

const describe = (a) =>
  [a.name, a.provider, a.agent_id].filter(Boolean).join(" · ");

export function TaskHandoff({ task, record, refresh, disabled }) {
  const [before, open] = useState(null);
  const trigger = useRef();
  const available = /^[a-f0-9]{64}$/.test(task.assignment_review);
  function close() {
    open(null);
    trigger.current?.focus();
    refresh();
  }
  return html` ${(available || before) && html`<button ref=${trigger} disabled=${disabled} onClick=${() => open(task)}>${task.assignee ? "Change assignment" : "Assign task"}</button>`}
  ${before && html`<${Review} before=${before} live=${task} refresh=${refresh} record=${record} close=${close} />`}`;
}

function Review({ before, live, record, close, refresh }) {
  const { label } = taskParticipants(before);
  const dialog = useRef(),
    request = useRef();
  const [agents, list] = useState([]);
  const [choice, choose] = useState("");
  const [access, showAccess] = useState(null);
  const [step, set] = useState("loading");
  const stale = live.assignment_review !== before.assignment_review;
  const state =
    stale && ["loading", "choose", "checking", "review"].includes(step)
      ? "changed"
      : step;
  const selected = agents.find((a) => a.agent_id === choice);
  const current = agents.find((a) => a.agent_id === before.assignee);
  const saving = state === "saving";
  const release = choice === "" && !!before.assignee;
  const action = release
    ? "Unassign task"
    : before.assignee
      ? "Hand off task"
      : "Assign task";
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    const c = new AbortController();
    recipients(c.signal)
      .then((rows) => {
        if (!c.signal.aborted) {
          list(rows);
          set("choose");
        }
      })
      .catch(() => {
        if (!c.signal.aborted) set("unavailable");
      });
    return () => {
      c.abort();
      request.current?.abort();
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    dialog.current.querySelector("h3").focus();
  }, [state]);
  useLayoutEffect(() => {
    if (state !== "checking") return;
    const c = new AbortController();
    let active = true;
    const deadline = setTimeout(() => c.abort(), 10000);
    async function check() {
      try {
        const res = await handoff(before, selected, record, c.signal, true);
        if (!active) return;
        if (res.status === 409) {
          set("changed");
          return;
        }
        if (res.status !== 200) throw Error();
        const { access } = await res.json();
        if (!active) return;
        if (!["read_write", "read_only", "legacy", "no_read"].includes(access))
          throw Error();
        showAccess(access);
        set("review");
      } catch {
        if (active) {
          showAccess("unavailable");
          set("review");
        }
      } finally {
        clearTimeout(deadline);
      }
    }
    check();
    return () => {
      active = false;
      clearTimeout(deadline);
      c.abort();
    };
  }, [state]);
  const canSubmit =
    release || ["read_write", "read_only", "legacy"].includes(access);
  async function save() {
    if (
      !canSubmit ||
      request.current ||
      state !== "review" ||
      (!release && !selected)
    )
      return;
    const c = new AbortController();
    request.current = c;
    set("saving");
    const deadline = setTimeout(() => c.abort(), 20000);
    try {
      set(
        await submit(
          before,
          selected,
          record,
          c.signal,
          release ? undefined : access,
        ),
      );
    } catch {
      set("unknown");
    } finally {
      clearTimeout(deadline);
    }
  }

  return html`<dialog
    class="mx-note mx-handoff"
    ref=${dialog}
    aria-labelledby="handoff-heading"
    onCancel=${(e) => {
      e.preventDefault();
      if (!saving) close();
    }}
  >
    <h3 id="handoff-heading" tabindex="-1">
      ${state === "review" ? "Review assignment" : state === "verified" ? "Assignment verified" : "Task assignment"}
    </h3>
    ${state === "loading" && html`<p role="status">Loading local agents…</p>`}
    ${
      ["choose", "checking", "review"].includes(state) &&
      html` <p class="mx-note-body">${before.content}</p>
        <small>${before.domain_tag} · ${before.memory_id}</small>
        <p>
          Assigned to:${" "}
          <strong
            >${current ? describe(current) : before.assignee || "Nobody"}</strong
          ><br />
          ${before.task_picked_up_by ? (before.assignee ? "Picked up by " : "Previous pickup: ") + label(before.task_picked_up_by) : "No pickup recorded"}
        </p>`
    }
    ${
      state === "choose" &&
      html` <label
          >New assignee<select
            value=${choice}
            onChange=${(e) => choose(e.target.value)}
          >
            <option value="">Choose a local agent</option>
            ${agents.filter((a) => a !== current).map((a) => html`<option value=${a.agent_id}>${describe(a)}</option>`)}
          </select></label
        >
        ${selected ? html`<p>${describe(selected)}</p>` : html`<p>${agents.some((a) => a !== current) ? "The agent must have permission to read this task." : "No other local agents available."}</p>`}`
    }
    ${state === "checking" && html`<p role="status">Checking task access…</p>`}
    ${
      state === "review" &&
      html`<p>
          New assignee:${" "}
          <strong>${release ? "Nobody" : describe(selected)}</strong>
        </p>
        ${
          !release &&
          html`<p role=${canSubmit ? "status" : "alert"}>
            ${
              {
                read_write:
                  "This agent can read the task and has write access to pick it up and complete it.",
                read_only:
                  "Read only. This agent can acknowledge the notice but cannot pick up or complete the task without write access.",
                legacy:
                  "This agent can read the task. Pickup permissions are checked when the agent acts.",
                no_read:
                  "This agent cannot read the task. Choose another agent or review access to this domain.",
                unavailable:
                  "Couldn’t verify access. Edit the assignment and review it again.",
              }[access]
            }
          </p>`
        }
        ${
          canSubmit &&
          html`<p>
            ${[
              before.task_status === "planned" && !release
                ? "Moves to In progress."
                : before.task_status === "planned"
                  ? "Stays Planned."
                  : "Stays In progress.",
              before.assignee &&
                before.task_picked_up_by &&
                "Clears the current pickup.",
              before.assignee && "Supersedes any unread assignment notice.",
              release
                ? "No new notice will be sent."
                : "Creates an inbox notice. Pickup is recorded separately. Assignment does not grant access.",
            ]
              .filter(Boolean)
              .join(" ")}
          </p>`
        }`
    }
    ${saving && html`<p role="status">Checking the assignment record…</p>`}
    ${state === "verified" && html`<p role="status">${release ? "Unassigned. No notice created." : "Assigned to " + describe(selected) + ". Inbox notice verified."}</p>`}
    ${state === "changed" && html`<${TaskConflict} assignment=${true} before=${before} live=${live} refresh=${refresh} />`}
    ${["unknown", "denied", "unavailable"].includes(state) && html`<p role="alert">${{ unknown: "Assignment unconfirmed. Check ownership before trying again.", denied: "Assignment declined. Check task and agent access.", unavailable: "Couldn’t load local agents." }[state]}</p>`}
    <div class="mx-delivery">
      ${!saving && html`<button onClick=${close}>${["choose", "checking", "review", "loading"].includes(state) ? "Cancel" : "Back to card"}</button>`}
      ${
        state === "choose" &&
        html` ${
            before.assignee &&
            html`<button
              onClick=${() => {
                choose("");
                set("review");
              }}
            >
              Review unassignment
            </button>`
          }
          <button
            class="mx-primary"
            disabled=${!selected}
            onClick=${() => set("checking")}
          >
            Review assignment
          </button>`
      }
      ${state === "review" && html`<button onClick=${() => set("choose")}>Edit</button>${canSubmit && html`<button class="mx-primary" onClick=${save}>${action}</button>`}`}
    </div>
  </dialog>`;
}
