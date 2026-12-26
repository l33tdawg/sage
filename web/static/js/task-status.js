import {
  TaskConflict,
  taskParticipants,
  taskSnapshot,
} from "./memory-evidence.js?v=1";

const { useState, useRef, useLayoutEffect } = preactHooks;
const html = window.html;
const labels = {
  planned: "Planned",
  in_progress: "In progress",
  done: "Done",
  dropped: "Dropped",
};
const closed = (status) => status === "done" || status === "dropped";

async function transition(record, before, target, signal) {
  const response = await fetch(
    "/v1/dashboard/tasks/" + encodeURIComponent(record.id) + "/transition",
    {
      method: "PUT",
      signal,
      redirect: "error",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        status_review: before.status_review,
        task_status: target,
      }),
    },
  );
  if (response.status === 409) return "changed";
  if ([400, 401, 403, 404].includes(response.status)) return "denied";
  if (response.status !== 200) throw Error();
  const receipt = await response.json();
  const after = await taskSnapshot(record, true, signal);
  const event = after.changes?.[0];
  if (
    receipt.memory_id !== before.memory_id ||
    receipt.task_status !== target ||
    after.task_status !== target ||
    event?.operation !== "board_status" ||
    event.sequence !== receipt.sequence ||
    (before.changes?.length &&
      BigInt(event.sequence) <= BigInt(before.changes[0].sequence)) ||
    event.prior_status !== before.task_status ||
    event.prior_assignee !== before.assignee ||
    event.prior_pickup !== before.task_picked_up_by ||
    event.next_status !== target ||
    event.next_assignee !== after.assignee ||
    event.next_pickup !== after.task_picked_up_by ||
    (closed(before.task_status) && target === "planned" && after.assignee)
  )
    throw Error();
  return "verified";
}

export function TaskStatus({ record, task, refresh }) {
  const [before, open] = useState(null);
  const available = /^[a-f0-9]{64}$/.test(task.status_review);
  return html` <button disabled=${!available} onClick=${() => open(task)}>
      Change status
    </button>
    ${!available && html`<small>Refresh this card to check whether status review is available.</small>`}
    ${
      before &&
      html`<${Review}
        record=${record}
        before=${before}
        live=${task}
        refresh=${refresh}
        close=${() => {
          open(null);
          refresh();
        }}
      />`
    }`;
}

function Review({ record, before, live, close, refresh }) {
  const { label } = taskParticipants(before);
  const dialog = useRef(),
    request = useRef();
  const [target, choose] = useState("");
  const [step, set] = useState("review");
  const state =
    step === "review" && live.status_review !== before.status_review
      ? "changed"
      : step;
  const saving = state === "saving";
  const terminal = closed(before.task_status);
  const reopen = terminal && target === "planned";
  const canStart = !terminal && !!before.assignee;
  const action = reopen
    ? "Reopen as Planned"
    : target === "done"
      ? "Mark as Done"
      : target === "dropped"
        ? "Move to Dropped"
        : target === "planned"
          ? "Move to Planned"
          : target === "in_progress"
            ? "Move to In progress"
            : "Save status";
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => {
      request.current?.abort();
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    dialog.current.querySelector("h3").focus();
  }, [state]);
  async function save() {
    if (request.current || !target || state !== "review") return;
    const c = (request.current = new AbortController());
    set("saving");
    const timer = setTimeout(() => c.abort(), 20000);
    try {
      set(await transition(record, before, target, c.signal));
    } catch {
      set("unknown");
    } finally {
      clearTimeout(timer);
    }
  }
  return html`<dialog
    class="mx-note mx-transition"
    ref=${dialog}
    aria-labelledby="transition-heading"
    onCancel=${(e) => {
      e.preventDefault();
      if (!saving) close();
    }}
  >
    <h3 id="transition-heading" tabindex="-1">
      ${state === "verified" ? "Status verified" : "Change task status"}
    </h3>
    ${
      state === "review" &&
      html` <p class="mx-note-body">${before.content}</p>
        <small>${before.domain_tag} · ${before.memory_id}</small>
        <p>
          ${"Current status: " + (labels[before.task_status] || "Needs status")}<br />
          ${terminal ? "Attributed to: " + (label(before.assignee || before.task_picked_up_by) || "Nobody") : "Assigned to: " + (label(before.assignee) || "Nobody")}<br />
          ${before.task_picked_up_by ? "Last pickup: " + label(before.task_picked_up_by) : "No pickup recorded"}
        </p>
        <label
          >New status<select
            value=${target}
            aria-describedby="status-effect"
            onChange=${(e) => choose(e.target.value)}
          >
            <option value="">Choose a status</option>
            ${Object.entries(labels)
              .filter(
                ([key]) =>
                  key !== before.task_status &&
                  (key !== "in_progress" || canStart),
              )
              .map(
                ([key, label]) => html`<option value=${key}>${label}</option>`,
              )}
          </select></label
        >

        <p id="status-effect" aria-live="polite">
          ${
            !target
              ? terminal
                ? "Reopen as Planned before assigning this task again."
                : !canStart
                  ? "Assign an agent to move work to In progress."
                  : "Choose a status to review the change."
              : reopen
                ? "Reopens without an assignee. Earlier pickup stays in history. Assign an agent again before work can start."
                : closed(target)
                  ? (terminal
                      ? "Changes the recorded outcome. "
                      : "Closes the task and supersedes unread assignment notices. ") +
                    "This is a board action. Attribution does not identify who closed the task."
                  : target === "in_progress"
                    ? "Keeps the assignee. This does not record agent pickup."
                    : "Keeps the current assignment and pickup history."
          }
        </p>`
    }
    ${saving && html`<p role="status">Checking the local history…</p>`}
    ${state === "verified" && html`<p role="status">${"Board updated. " + labels[target] + (reopen ? " · Unassigned. Assign an agent to start work." : ".")}</p>`}
    ${state === "changed" && html`<${TaskConflict} before=${before} live=${live} refresh=${refresh} />`}
    ${["denied", "unknown"].includes(state) && html`<p role="alert">${{ denied: "Status change declined. Check task access.", unknown: "Status unconfirmed. Check ownership before trying again." }[state]}</p>`}
    <div class="mx-delivery">
      ${!saving && html`<button onClick=${close}>${state === "review" ? "Cancel" : "Back to card"}</button>`}
      ${state === "review" && html`<button disabled=${!target} class="mx-primary" onClick=${save}>${action}</button>`}
    </div>
  </dialog>`;
}
