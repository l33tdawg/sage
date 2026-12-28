import { submitTask } from "./create-task.js?v=1";
import { sameTask, snapshot, drop } from "./task-drop.js?v=1";
import { taskSnapshot } from "./memory-evidence.js?v=1";
const html = window.html;
const { useLayoutEffect, useState, useRef } = preactHooks;
const token = (card) =>
  typeof card.drop_review === "string" &&
  /^[a-f0-9]{64}$/.test(card.drop_review);
const heading = {
  loading: "Checking original…",
  edit: "Edit planned task",
  review: "Review replacement",
  creating: "Creating replacement…",
  checking: "Checking replacement…",
  pending: "Confirmation pending",
  confirm: "Replacement committed",
  retiring: "Retiring original…",
  verified: "Task replaced",
  stale: "Original changed or unavailable",
  conflict: "Replacement saved separately",
  unknown: "Creation unconfirmed",
  rejected: "Replacement not created",
  denied: "Access unavailable",
  uncertain: "Retirement unconfirmed",
};

export function TaskEdit({ item, live, close }) {
  const dialog = useRef(),
    busy = useRef(),
    created = useRef(false),
    retired = useRef(false);
  const [step, go] = useState("loading"),
    [body, write] = useState(item.content.replace(/^\[TASK\] /, ""));
  const [original, setOriginal] = useState(null),
    [target, setTarget] = useState(null),
    [next, setNext] = useState(null);
  const content = body.trim(),
    same =
      content.replace(/^\[TASK\] /, "") ===
      item.content.replace(/^\[TASK\] /, "").trim();
  const changed = !sameTask(item, live) || live.memory_status !== "committed";
  const before = ["loading", "edit", "review", "rejected"].includes(step);
  const view =
    changed && before
      ? "stale"
      : changed && step === "confirm"
        ? "conflict"
        : step;
  const active = ["loading", "checking", "creating", "retiring"].includes(view);

  async function run(fn, failure, ms = 15000) {
    if (busy.current) return;
    const c = (busy.current = new AbortController());
    const timeout = setTimeout(() => c.abort(), ms);
    try {
      await fn(c.signal);
    } catch (err) {
      if (dialog.current?.open && busy.current === c)
        go([401, 403].includes(err.status) ? "denied" : failure);
    } finally {
      clearTimeout(timeout);
      if (busy.current === c) busy.current = null;
    }
  }
  async function readOriginal(signal) {
    const t = await snapshot(item, signal);
    if (
      signal.aborted ||
      !sameTask(t, item) ||
      t.task_status !== "planned" ||
      !token(t)
    )
      throw Error();
    return t;
  }
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    run(async (signal) => {
      const t = await readOriginal(signal);
      setOriginal({ ...t, priorSequence: t.changes?.[0]?.sequence || "0" });
      go("edit");
    }, "stale");
    return () => {
      busy.current?.abort();
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    dialog.current.scrollTop = 0;
    dialog.current
      .querySelector(view === "edit" ? "textarea" : "h2")
      .focus({ preventScroll: true });
  }, [view]);
  async function verify(record, signal) {
    go("checking");
    try {
      const card = await taskSnapshot(record, true, signal);
      if (signal.aborted) return go("pending");
      if (
        !token(card) ||
        card.task_status !== "planned" ||
        card.assignee ||
        card.task_picked_up_by ||
        card.changes?.length ||
        card.replacements?.length
      )
        return go("conflict");
      setNext(card);
      const now = await readOriginal(signal);
      go(now.drop_review === original.drop_review ? "confirm" : "conflict");
    } catch (err) {
      if (signal.aborted) return go("pending");
      go([401, 403].includes(err.status) ? "denied" : "pending");
    }
  }
  function create() {
    if (view !== "review" || created.current || busy.current) return;
    go("creating");
    run(
      async (signal) => {
        const now = await readOriginal(signal);
        if (now.drop_review !== original.drop_review) return go("stale");
        created.current = true;
        try {
          const result = await submitTask(content, item.domain_tag, signal);
          if (signal.aborted) return go("unknown");
          if (!result.record) {
            if (["offline", "rejected"].includes(result.step)) {
              created.current = false;
              return go("rejected");
            }
            return go(result.step);
          }
          if (result.record.id === item.memory_id) return go("unknown");
          setTarget(result.record);
          await verify(result.record, signal);
        } catch {
          go("unknown");
        }
      },
      "stale",
      70000,
    );
  }
  function retire() {
    if (view !== "confirm" || retired.current || busy.current) return;
    retired.current = true;
    go("retiring");
    run(async (signal) => {
      const result = await drop(original, signal, next);
      if (signal.aborted) return go("uncertain");
      go(
        result === "verified"
          ? "verified"
          : result === "changed"
            ? "conflict"
            : result === "unavailable"
              ? "denied"
              : "uncertain",
      );
    }, "uncertain");
  }
  return html`<dialog
    ref=${dialog}
    class="mx-evidence mx-create mx-edit-task"
    aria-labelledby="mx-edit-title"
    onClose=${() => {
      if (dialog.current) close(created.current);
    }}
  >
    <div class="mx-row">
      <h2 tabindex="-1" id="mx-edit-title">${heading[view]}</h2>
      <button onClick=${() => dialog.current.close()}>
        ${before ? "Cancel" : active ? "Stop waiting" : "Close"}
      </button>
    </div>
    ${
      view !== "denied" &&
      view !== "stale" &&
      html`
        <small>${"Original · " + item.memory_id}</small>
        ${target && html`<small>${"Replacement · " + target.id}</small>`}
      `
    }
    ${
      ["edit", "review", "confirm"].includes(view) &&
      html` <strong>${"Original · " + item.domain_tag}</strong>
        <small
          >${"Filed by " + item.submitting_agent + " · " + (item.assignee ? "Assigned to " + item.assignee : "Unassigned")}</small
        >
        <p tabindex="0" class="mx-tag-content">
          ${item.content.replace(/^\[TASK\] /, "")}
        </p>`
    }
    ${
      view === "edit" &&
      html` <label
          >New description<textarea
            rows="5"
            value=${body}
            onInput=${(e) => write(e.target.value)}
          />
        </label>
        <small
          >Editing creates a new task in the same domain. The original keeps its
          history.</small
        >
        <button
          class="mx-primary"
          disabled=${!content || same || !content.replace(/^\[TASK\]\s*$/, "")}
          onClick=${() => go("review")}
        >
          Review replacement
        </button>`
    }
    ${
      ["review", "confirm"].includes(view) &&
      html` <strong>Replacement · Planned · Unassigned</strong>
        <p tabindex="0" class="mx-tag-content">${content}</p>`
    }
    ${
      view === "review" &&
      html`<p>
          After the new task commits, you can retire the original. Assignments
          do not transfer.
        </p>
        <div class="mx-delivery">
          <button onClick=${() => go("edit")}>Edit</button
          ><button class="mx-primary" onClick=${create}>
            Create replacement
          </button>
        </div>`
    }
    ${active && !before && html`<p role="status">Stopping the wait won’t cancel an update already sent. Check the board before trying again.</p>`}
    ${
      view === "pending" &&
      html`<p role="status">
          The replacement or original could not be verified. No retirement was
          requested.
        </p>
        <button
          onClick=${() => run((signal) => verify(target, signal), "pending")}
        >
          Check again
        </button>`
    }
    ${
      view === "confirm" &&
      html`<p>
          Retire moves the original to Dropped and records this edit in both
          task histories. Close to keep both tasks.
        </p>
        <button class="mx-primary" onClick=${retire}>Retire original</button>`
    }
    ${view === "verified" && html`<p role="status">Original moved to Dropped. The edit is recorded in local task history.</p>`}
    ${view === "conflict" && html`<p role="alert">One of the tasks changed. The original wasn’t retired by this edit. Check both tasks on the board.</p>`}
    ${view === "uncertain" && html`<p role="alert">Check both task histories before taking further action. Do not create another replacement.</p>`}
    ${view === "unknown" && html`<p role="alert">The replacement may have been submitted. No retirement was requested. Check the board before creating another task.</p>`}
    ${
      view === "rejected" &&
      html`<p role="alert">
          The replacement wasn’t created. No retirement was requested.
        </p>
        <button onClick=${() => go("edit")}>Edit</button>`
    }
    ${view === "stale" && html`<p role="alert">Nothing was submitted. Refresh the board and check ownership.</p>`}
    ${view === "denied" && html`<p role="alert">Check your permissions and the board before trying again.</p>`}
  </dialog>`;
}
