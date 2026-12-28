import { fetchTasks } from "./api.js?v=1";
const { useLayoutEffect, useState, useRef } = preactHooks;
const html = window.html;
const ids = (rows) => rows.map((t) => t.memory_id);
const equal = (a, b) =>
  Array.isArray(a) && a.length === b.length && a.every((v, i) => v === b[i]);

export function TaskOrder({ items, title, live, close }) {
  const dialog = useRef(),
    pending = useRef(),
    focus = useRef(),
    receipt = useRef("");
  const [order, setOrder] = useState(items);
  const [message, say] = useState("");
  const [saving, busy] = useState(false);
  const status = items[0].task_status;
  const expected = ids(items),
    next = ids(order);
  const selected = new Map(items.map(t => [t.memory_id, t]));
  const matches = (rows) =>
    rows.filter(
      (t) =>
        selected.has(t.memory_id) &&
        selected.get(t.memory_id).content === t.content &&
        selected.get(t.memory_id).domain_tag === t.domain_tag &&
        selected.get(t.memory_id).submitting_agent === t.submitting_agent &&
        t.task_status === status &&
        t.memory_status === "committed",
    );
  const stale = !equal(ids(matches(live)), expected);
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => {
      pending.current?.abort();
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    if (stale) {
      focus.current = null;
      dialog.current.querySelector("button").focus();
      return;
    }
    if (focus.current) {
      const { index, delta } = focus.current;
      const row = dialog.current.querySelectorAll("li")[index];
      const controls = row.querySelectorAll("button");
      const target = controls[delta < 0 ? 0 : 1];
      (target.disabled ? row : target).focus();
      focus.current = null;
    }
  }, [order, stale]);
  function move(i, delta) {
    const index = i + delta;
    if (index < 0 || index >= order.length || saving || stale) return;
    const copy = order.slice();
    [copy[i], copy[index]] = [copy[index], copy[i]];
    focus.current = { index, delta };
    setOrder(copy);
    say(
      "Moved to position " +
        (index + 1) +
        " of " +
        copy.length +
        ". Not saved yet.",
    );
  }
  async function save() {
    if (pending.current || stale || equal(next, expected)) return;
    const c = (pending.current = new AbortController());
    const timeout = setTimeout(() => c.abort(), 20000);
    busy(true);
    receipt.current =
      "Order not confirmed. Check the board before moving again.";
    say("Saving and checking the board…");
    let result = receipt.current;
    try {
      const res = await fetch("/v1/dashboard/tasks/order", {
        method: "PUT",
        redirect: "error",
        signal: c.signal,
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          task_status: status,
          expected_ids: expected,
          slot_ids: next,
        }),
      });
      if ([401, 403].includes(res.status))
        result = "Access denied. Check your operator permissions.";
      else if (res.status === 409)
        result =
          "Board changed or order unavailable. Review the refreshed board.";
      else if (res.ok) {
        const data = await res.json();
        if (data.task_status === status && equal(data.task_ids, next)) {
          const board = await fetchTasks({
            all: true,
            limit: 500,
            signal: c.signal,
          });
          if (
            Array.isArray(board.tasks) &&
            board.total === board.tasks.length &&
            equal(ids(matches(board.tasks)), next)
          )
            result = "Order saved and verified.";
        }
      }
    } catch {
      // A lost response is not proof that the write failed.
    } finally {
      clearTimeout(timeout);
    }
    if (dialog.current?.open) {
      receipt.current = result;
      dialog.current.close();
    }
  }
  return html`<dialog
    ref=${dialog}
    class="mx-evidence mx-order"
    aria-labelledby="mx-order-title"
    onClose=${() => {
      if (dialog.current) close(receipt.current);
    }}
  >
    <div class="mx-row">
      <h2 id="mx-order-title">Arrange · ${title}</h2>
      <button onClick=${() => dialog.current.close()}>
        ${saving ? "Stop waiting" : "Cancel"}
      </button>
      <button
        class="mx-primary"
        onClick=${save}
        disabled=${stale || saving || equal(expected, next)}
      >
        Save order
      </button>
    </div>
    <p>Move visible tasks up or down. Hidden tasks keep their positions.</p>
    <p role="status">
      ${stale && !saving ? "Board changed. Cancel and review the new order." : message}
    </p>
    <ol>
      ${!stale && order.map(
        (t, i) =>
          html`<li tabindex="-1" key=${t.memory_id}>
            <strong>${t.content.replace(/^\[TASK\] /, "")}</strong>
            <small>${t.domain_tag + " · " + t.memory_id}</small>
            ${[-1, 1].map((delta) => {
              const action = delta < 0 ? "Move up" : "Move down";
              return html`<button
                disabled=${saving || stale || !order[i + delta]}
                aria-label=${action + ": " + t.content + " (" + t.memory_id + ")"}
                onClick=${() => move(i, delta)}
              >
                ${action}
              </button>`;
            })}
          </li>`,
      )}
    </ol>
  </dialog>`;
}
