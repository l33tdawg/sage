import { fetchMemoryAdoptionProgress } from "./api.js?v=1";
const { useLayoutEffect, useState, useRef } = preactHooks;
const html = window.html;
const count = (n) => Number.isSafeInteger(n) && n >= 0;

function summary(p) {
  if (!p || ![p.recovery, p.converted, p.remaining].every(count)) return null;
  const { state, converted, remaining, recovery, projection_revision } = p;
  if (state === "complete" && !remaining && !recovery) return { state };
  if (state === "waiting" || state === "migrating")
    return { state, converted, remaining, recovery };
  if (
    state === "recovery" &&
    recovery > 0 &&
    !remaining &&
    count(projection_revision)
  )
    return { state, converted, remaining, recovery, projection_revision };
  return null;
}

// A count alone never authorizes a preview. Require the Root inventory
// response to match the snapshot that was opened, on every page.
export function matchesRecoveryPage(page, review, previous) {
  const p = summary(page?.progress);
  if (
    p?.state !== "recovery" ||
    p.projection_revision !== review.projection_revision ||
    p.recovery !== review.recovery ||
    !Array.isArray(page.items) ||
    !Array.isArray(page.agents) ||
    typeof page.next_after !== "string" ||
    typeof page.assignment_active !== "boolean"
  )
    return false;
  const items = [...previous, ...page.items];
  return (
    items.length > 0 &&
    items.length <= p.recovery &&
    (page.next_after
      ? items.length < p.recovery && page.items.length > 0
      : items.length === p.recovery) &&
    items.every(
      (item) =>
        typeof item?.memory_id === "string" &&
        item.memory_id &&
        typeof item.reason === "string" &&
        typeof item.assignable === "boolean" &&
        (!item.authority_history || Array.isArray(item.authority_history)),
    ) &&
    new Set(items.map((item) => item.memory_id)).size === items.length &&
    page.agents.every((a) => typeof a?.agent_id === "string" && a.agent_id)
  );
}

// Bind a whole-domain confirmation to the lifetime of this review. If access
// or the snapshot changes, neither a queued prompt nor its target can survive.
function TransferReview({ prompt }) {
  const ref = useRef();
  useLayoutEffect(() => {
    const el = ref.current;
    el.showModal();
    return () => el.close();
  }, []);
  return html`<dialog
    class="cerebrum-confirm-dialog mx-repair-transfer"
    ref=${ref}
    role="alertdialog"
    aria-labelledby="mx-transfer-title"
    aria-describedby="mx-transfer-copy"
    onCancel=${(e) => {
      e.preventDefault();
      prompt.finish(false);
    }}
  >
    <h2 id="mx-transfer-title">${prompt.title}</h2>
    <p id="mx-transfer-copy">${prompt.message}</p>
    <div class="cerebrum-confirm-actions">
      <button class="btn" onClick=${() => prompt.finish(false)}>Cancel</button>
      <button class="btn btn-danger" onClick=${() => prompt.finish(true)}>
        ${prompt.confirmLabel}
      </button>
    </div>
  </dialog>`;
}
export function useHistoricalRepair(sse, render, reload) {
  const [progress, set] = useState(null);
  const [review, open] = useState(null);
  const [prompt, show] = useState(null);
  const pending = useRef();
  function confirmTransfer(message, { title, confirmLabel }) {
    return new Promise((resolve) => {
      pending.current = resolve;
      show({
        title,
        message,
        confirmLabel,
        finish: (accepted) => {
          if (pending.current !== resolve) return;
          pending.current = null;
          show(null);
          resolve(accepted && session.current === review);
        },
      });
    });
  }
  const [message, notify] = useState("");
  const check = useRef(),
    current = useRef(),
    session = useRef();
  const refresh = useRef();
  refresh.current = reload;
  function dismiss(note = "") {
    pending.current?.(false);
    pending.current = null;
    show(null);
    session.current = null;
    open(null);
    notify(note);
  }
  useLayoutEffect(() => {
    if (!render) return;
    let timer, request;
    function stop() {
      clearTimeout(timer);
      request?.abort();
      request = null;
    }
    async function read() {
      stop();
      if (document.hidden) return;
      const controller = (request = new AbortController());
      const timeout = setTimeout(() => controller.abort(), 10000);
      let next = null;
      try {
        next = summary(await fetchMemoryAdoptionProgress(controller.signal));
      } catch {
      } finally {
        clearTimeout(timeout);
      }
      if (request !== controller) return;
      request = null;
      const prior = current.current;
      if (
        session.current &&
        (next?.state !== "recovery" ||
          next.recovery !== prior?.recovery ||
          next.projection_revision !== prior?.projection_revision)
      ) {
        dismiss(
          next
            ? "Repair status changed. Review the latest counts."
            : "Repair status unavailable. Review closed.",
        );
      }
      if (
        prior &&
        next &&
        (prior.converted !== next.converted ||
          prior.state !== next.state ||
          prior.recovery !== next.recovery)
      )
        refresh.current();
      current.current = next;
      set(next);
      timer = setTimeout(
        read,
        next?.recovery || next?.remaining ? 5000 : 30000,
      );
    }
    function reset() {
      stop();
      dismiss();
      set(null);
      current.current = null;
      read();
    }
    check.current = read;
    const off = ["access", "recovery", "forget"].map((type) =>
      sse?.on(type, reset),
    );
    document.addEventListener("visibilitychange", reset);
    read();
    return () => {
      pending.current?.(false);
      pending.current = null;
      session.current = null;
      check.current = null;
      stop();
      off.forEach((f) => f?.());
      document.removeEventListener("visibilitychange", reset);
    };
  }, [sse, !!render]);

  const ready = progress?.state === "recovery";
  const visible = ready || progress?.remaining > 0 || progress?.recovery > 0;
  const finish = (note) => {
    if (!session.current || session.current !== review) return;
    dismiss(note);
    check.current?.();
    refresh.current();
  };
  const notice =
    visible || message
      ? html`<section class="mx-repair" aria-label="Historical memory repair">
          <div aria-live="polite">
            ${
              visible &&
              html`<strong
                  >${ready ? "Historical memories need review" : "Repairing historical memories"}</strong
                >
                <small
                  >${ready ? progress.recovery.toLocaleString() + " preserved for audit and excluded from the map." : progress.converted.toLocaleString() + " restored · " + progress.remaining.toLocaleString() + " remaining · " + progress.recovery.toLocaleString() + " preserved"}</small
                >`
            }
            ${message && html`<small>${message}</small>`}
          </div>
          ${
            ready
              ? html`<button
                  onClick=${(e) => {
                    e.currentTarget.focus({ preventScroll: true });
                    notify("");
                    session.current = progress;
                    open(progress);
                  }}
                >
                  Review records
                </button>`
              : message &&
                html`<button onClick=${() => notify("")}>Dismiss</button>`
          }
        </section>`
      : null;
  return {
    notice,
    modal: review && [
      render({
        confirmTransfer,
        progress: review,
        onClose: () => finish(""),
        onWithdraw: () =>
          finish(
            "Couldn’t verify the current Root inventory. Check access and repair status.",
          ),
        onProgress: (p) => {
          if (session.current !== review) return;
          const next = summary(p);
          if (
            !next ||
            next.state !== "recovery" ||
            next.recovery !== review.recovery ||
            next.projection_revision !== review.projection_revision
          ) {
            set(next);
            current.current = next;
            finish(
              next?.state === "complete"
                ? "No historical records remain in recovery."
                : "Repair status changed. Review the latest counts.",
            );
          }
        },
      }),
      prompt && html`<${TransferReview} prompt=${prompt} />`,
    ],
  };
}
