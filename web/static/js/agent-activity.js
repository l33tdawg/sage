const { useLayoutEffect, useState, useRef } = preactHooks;
const html = window.html;
const instant = (n) =>
  Number.isSafeInteger(n) && n > 0 && n <= 8640000000000000;
const localTime = (n) =>
  new Date(n).toLocaleString(undefined, {
    dateStyle: "medium",
    timeStyle: "medium",
  });
const stamp = (n) =>
  n === null
    ? "No activity recorded"
    : new Date(n).toISOString().replace("T", " ").replace("Z", " UTC");

async function sample(id, previous, signal) {
  const response = await fetch(
    "/v1/dashboard/network/activity?agent=" + encodeURIComponent(id),
    { signal, cache: "no-store" },
  );
  if (!response.ok) throw Error();
  const {
    agent_id,
    observed_at_ms: at,
    last_seen_ms: seen,
    error,
  } = await response.json();
  if (
    error ||
    agent_id !== id ||
    !instant(at) ||
    (seen !== null && (!instant(seen) || seen > at))
  )
    throw Error();
  if (
    previous &&
    (at <= previous.at ||
      (previous.seen !== null && (seen === null || seen < previous.seen)))
  )
    throw Error();
  return { at, seen };
}

// Keyed by exact ID. A new selection, roster refresh or access withdrawal
// disposes both readings and cancels any outstanding request.
export function AgentActivity({ id }) {
  const [state, set] = useState({ busy: true });
  const pending = useRef(),
    check = useRef();
  const { start, current, busy, failed } = state;
  async function measure(reset = false) {
    if (pending.current) return;
    const ctrl = (pending.current = new AbortController());
    const timer = setTimeout(() => ctrl.abort(), 12000);
    set({ busy: true, start: reset ? null : start });
    try {
      const reading = await sample(id, reset ? null : current, ctrl.signal);
      if (ctrl.signal.aborted) throw Error();
      if (pending.current === ctrl)
        set({ start: reset ? reading : start, current: reading });
    } catch {
      if (pending.current === ctrl) set({ failed: true });
    } finally {
      clearTimeout(timer);
      if (pending.current === ctrl) pending.current = null;
    }
  }
  useLayoutEffect(() => {
    measure(true);
    return () => {
      pending.current?.abort();
      pending.current = null;
    };
  }, []);
  const compared = current && start !== current;
  const advanced = compared && current.seen !== null && current.seen > start.at;
  return html`<section class="mx-contact" aria-label="Activity check">
    <h3>Check for new activity</h3>
    <div role="status">
      ${
        busy
          ? "Reading activity…"
          : failed
            ? "Activity unavailable. Check dashboard access and the agent’s approval, then start again."
            : html` ${compared && html`<strong>${advanced ? "New activity recorded" : "No newer activity recorded"}</strong>`}
                <p>
                  ${current.seen === null ? "No activity recorded" : "Last activity · " + localTime(current.seen)}
                </p>
                <details>
                  <summary>View timestamps (UTC)</summary>
                  <dl>
                    <dt>Check started</dt>
                    <dd>${stamp(start.at)}</dd>
                    <dt>Last activity at start</dt>
                    <dd>${stamp(start.seen)}</dd>
                    ${
                      compared &&
                      html`<dt>Checked again</dt>
                        <dd>${stamp(current.at)}</dd>
                        <dt>Last activity now</dt>
                        <dd>${stamp(current.seen)}</dd>`
                    }
                  </dl>
                </details>`
      }
    </div>
    ${!failed && !advanced && html`<p>In your AI tool, ask the agent to use <code>sage_recall</code> to look up a familiar topic. Then check again here. No test memory is needed.</p>`}
    <div class="mx-actions">
      <button
        ref=${check}
        aria-disabled=${!!busy}
        onClick=${() => measure(failed === true)}
      >
        ${failed ? "Retry activity check" : "Check again"}
      </button>
      ${
        compared &&
        html`<button
          onClick=${() => {
            check.current.focus();
            measure(true);
          }}
        >
          Start over
        </button>`
      }
    </div>
    <small
      >${advanced ? "This ID was active after the check started. Another session may have used the same ID." : "An unchanged time does not mean the agent is offline."}</small
    >
  </section>`;
}
