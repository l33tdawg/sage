import { taskSnapshot } from "./memory-evidence.js?v=1";
const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

export function sameTask(t, row) {
  return (
    t &&
    row &&
    t.memory_id === row.memory_id &&
    t.task_status === row.task_status &&
    t.assignee === row.assignee &&
    (t.task_picked_up_by || "") === (row.task_picked_up_by || "") &&
    t.domain_tag === row.domain_tag &&
    t.submitting_agent === row.submitting_agent &&
    t.content === row.content
  );
}

export function snapshot(row, signal) {
  return taskSnapshot(
    {
      id: row.memory_id,
      domain: row.domain_tag,
      agent: row.submitting_agent,
      expectedContent: row.content,
    },
    true,
    signal,
  );
}

export async function drop(row, signal, replacement) {
  const res = await fetch(
    "/v1/dashboard/tasks/" +
      encodeURIComponent(row.memory_id) +
      (replacement ? "/replace" : "/drop"),
    {
      method: "PUT",
      headers: { "Content-Type": "application/json" },
      redirect: "error",
      signal,
      body: JSON.stringify({
        drop_review: row.drop_review,
        replacement_id: replacement?.memory_id,
        replacement_review: replacement?.drop_review,
      }),
    },
  );
  if ([401, 403, 404].includes(res.status)) return "unavailable";
  if (res.status === 409) return "changed";
  if (!res.ok) return "unknown";
  const receipt = await res.json();
  if (
    receipt.memory_id !== row.memory_id ||
    (replacement && receipt.replacement_id !== replacement.memory_id) ||
    receipt.task_status !== "dropped" ||
    typeof receipt.sequence !== "string"
  )
    return "unknown";
  const current = await snapshot(row, signal);
  if (
    replacement &&
    !current.replacements?.some(
      (link) =>
        link.sequence === receipt.sequence &&
        link.original_id === row.memory_id &&
        link.replacement_id === replacement.memory_id,
    )
  )
    return "unknown";
  const event = current.changes?.[0];
  if (
    current.task_status !== "dropped" ||
    event?.sequence !== receipt.sequence ||
    BigInt(event.sequence) <= BigInt(row.priorSequence) ||
    event.operation !== "board_status" ||
    event.next_status !== "dropped" ||
    event.prior_status !== row.task_status ||
    event.prior_assignee !== row.assignee ||
    event.prior_pickup !== row.task_picked_up_by ||
    event.next_assignee !== current.assignee ||
    event.next_pickup !== current.task_picked_up_by ||
    (row.assignee && current.assignee !== row.assignee)
  )
    return "unknown";
  return "verified";
}

const outcomes = {
  verified: "Dropped · verified",
  changed: "Task changed · not moved",
  unavailable: "Task or access unavailable",
  unknown: "Not confirmed · check ownership before trying again",
  skipped: "Skipped",
  sending: "Checking update…",
};

export function TaskDrop({ items, live, close }) {
  const dialog = useRef(),
    controller = useRef(),
    started = useRef(false),
    stop = useRef(false);
  const [phase, setPhase] = useState("checking");
  const [cards, ready] = useState([]);
  const [results, show] = useState([]);
  const [stopping, setStopping] = useState(false);
  const current = new Map(live.map((t) => [t.memory_id, t]));
  const changed = items.some(
    (t) =>
      !sameTask(t, current.get(t.memory_id)) ||
      current.get(t.memory_id).memory_status !== "committed",
  );
  const reviewing = phase === "ready" || phase === "checking";
  const stale = phase === "failed" || (reviewing && changed);
  useLayoutEffect(() => {
    if (changed && reviewing) {
      controller.current?.abort();
      setPhase("failed");
    }
  }, [changed, reviewing]);
  const running = phase === "running";
  const count = results.filter((v) => v === "verified").length;
  async function request(fn) {
    const c = (controller.current = new AbortController());
    const timeout = setTimeout(() => c.abort(), 15000);
    try {
      const value = await fn(c.signal);
      if (c.signal.aborted) throw Error();
      return value;
    } finally {
      clearTimeout(timeout);
    }
  }
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    async function load() {
      const list = [];
      for (const item of items) {
        if (!el.open || controller.current?.signal.aborted) return;
        const card = await request((signal) => snapshot(item, signal));
        if (
          !sameTask(card, item) ||
          !["planned", "in_progress"].includes(card.task_status) ||
          typeof card.task_picked_up_by !== "string" ||
          typeof card.drop_review !== "string" ||
          !/^[0-9a-f]{64}$/.test(card.drop_review)
        )
          throw Error();
        // Retain only the reviewed state, not hundreds of change and notice
        // histories for the lifetime of a large batch.
        list.push({
          ...item,
          task_picked_up_by: card.task_picked_up_by,
          drop_review: card.drop_review,
          priorSequence: card.changes?.[0]?.sequence || "0",
        });
        ready([...list]);
      }
      setPhase("ready");
    }
    load().catch(() => {
      if (el.open) setPhase("failed");
    });
    return () => {
      stop.current = true;
      controller.current?.abort();
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    if (stale || phase === "done" || running) {
      dialog.current.scrollTop = 0;
      dialog.current.querySelector("h2").focus({ preventScroll: true });
    }
  }, [phase, stale]);

  async function submit() {
    if (started.current || phase !== "ready" || changed) return;
    started.current = true;
    setPhase("running");
    const states = cards.map(() => "skipped");
    for (const [i, card] of cards.entries()) {
      if (stop.current || !dialog.current?.open) break;
      states[i] = "sending";
      show([...states]);
      try {
        states[i] = await request((signal) => drop(card, signal));
      } catch {
        states[i] = "unknown";
      }
      show([...states]);
      if (states[i] !== "verified") break;
    }
    setPhase("done");
  }
  function halt() {
    stop.current = true;
    setStopping(true);
  }
  return html`<dialog
    ref=${dialog}
    class="mx-evidence mx-drop"
    aria-labelledby="mx-drop-title"
    onCancel=${(e) => {
      if (running) {
        e.preventDefault();
        halt();
      }
    }}
    onClose=${() => {
      if (dialog.current) close(started.current);
    }}
  >
    <div class="mx-row">
      <h2 id="mx-drop-title" tabindex="-1">
        ${phase === "done" ? "Task results" : "Move to Dropped"}
      </h2>
      ${running ? html`<button disabled=${stopping} onClick=${halt}>${stopping ? "Stopping…" : "Stop after current"}</button>` : html`<button onClick=${() => dialog.current.close()}>${phase === "done" ? "Back to board" : "Cancel"}</button>`}
    </div>
    ${
      stale
        ? html`<p role="alert">
            Could not verify the current status and ownership of every task.
            Nothing was sent. Cancel and refresh the board.
          </p>`
        : phase === "checking"
          ? html`<p role="status">
              Checking ownership · ${cards.length} of ${items.length}
            </p>`
          : phase === "ready"
            ? html` <p>
                  Only these tasks will move to Dropped. They stay on the board
                  with their history. Reopening requires a new handoff.
                </p>
                <ol aria-label="Tasks to drop">
                  ${cards.map(
                    (t) =>
                      html`<li>
                        <strong
                          >${t.task_status === "planned" ? "Planned" : "In progress"}${" · " + t.domain_tag}</strong
                        >
                        <p class="mx-tag-content" tabindex="0">
                          ${t.content.replace(/^\[TASK\] /, "")}
                        </p>
                        <small
                          >${t.assignee ? "Assigned to " + t.assignee : "Unassigned"}${t.task_picked_up_by ? " · Picked up by " + t.task_picked_up_by : " · No pickup recorded"}</small
                        >
                        <small
                          >${"Filed by " + t.submitting_agent + " · " + t.memory_id}</small
                        >
                      </li>`,
                  )}
                </ol>
                <button class="mx-primary" onClick=${submit}>
                  ${"Move " + cards.length + (cards.length === 1 ? " task" : " tasks") + " to Dropped"}
                </button>`
            : html`<p role="status">
                  ${count + " of " + items.length + " verified as Dropped" + (running ? " · Updating…" : "")}
                </p>
                <ol aria-label="Results in review order">
                  ${results.map((v, i) => html`<li>${running && v === "skipped" ? "Waiting" : outcomes[v]}<small>${"Task " + (i + 1)}${current.has(items[i].memory_id) && v !== "unavailable" ? " · " + items[i].memory_id : ""}</small></li>`)}
                </ol>`
    }
  </dialog>`;
}
