const { useMemo, useState, useRef } = preactHooks;
const html = window.html;
const HOUR = 3600000;
function hourOf(time) {
  return time == null ? null : Math.floor(time / HOUR) * HOUR;
}
const dayOf = (t) => Math.floor(t / (24 * HOUR)) * 24 * HOUR;
const dayLabel = new Intl.DateTimeFormat(undefined, {
  day: "numeric",
  month: "short",
  year: "numeric",
  timeZone: "UTC",
});
const clock = (t) => new Date(t).toISOString().slice(11, 16);
const stamp = (t) => `${dayLabel.format(t)}, ${clock(t)} UTC`;
function Activity({ records, selected, change, loadedAt }) {
  const [view, setView] = useState(null);
  const picker = useRef();
  const { counts, days, undated } = useMemo(() => {
    const counts = new Map(),
      days = new Map();
    let undated = 0;
    for (const { time } of records) {
      if (time == null) {
        undated++;
        continue;
      }
      const t = hourOf(time),
        d = dayOf(t);
      counts.set(t, (counts.get(t) || 0) + 1);
      days.set(d, (days.get(d) || 0) + 1);
    }
    return { counts, days, undated };
  }, [records]);
  if (!records.length) return null;
  if (!counts.size)
    return html`<small
      >Creation times unavailable. Hour filtering is unavailable.</small
    >`;
  const recent = hourOf(loadedAt.getTime()) - 23 * HOUR;
  const latestDay = Math.max(...days.keys());
  const current = view === "recent" || days.has(view) ? view : latestDay;
  const from = current === "recent" ? recent : current;
  const bins = Array.from({ length: 24 }, (_, i) => from + i * HOUR);
  const max = Math.max(1, ...bins.map((t) => counts.get(t) || 0));
  function toggle(t) {
    const next = new Set(selected);
    if (next.has(t)) next.delete(t);
    else next.add(t);
    change(next);
  }
  function key(e) {
    if (!["ArrowLeft", "ArrowRight", "Home", "End"].includes(e.key)) return;
    const buttons = [...e.currentTarget.querySelectorAll("button:enabled")];
    const i = buttons.indexOf(e.target);
    if (i < 0) return;
    e.preventDefault();
    buttons[
      e.key === "Home"
        ? 0
        : e.key === "End"
          ? buttons.length - 1
          : i + (e.key === "ArrowLeft" ? -1 : 1)
    ]?.focus();
  }
  return html`<details class="mx-hours">
    <summary>
      Activity by hour${selected.size ? ` · ${selected.size} selected` : ""}
    </summary>
    <div class="mx-row">
      <label
        >UTC
        <select
          ref=${picker}
          aria-label="Activity date in UTC"
          value=${current}
          onChange=${(e) => setView(e.target.value === "recent" ? "recent" : Number(e.target.value))}
        >
          <option value="recent">Current hour + prior 23</option>
          ${[...days.keys()].sort((a, b) => b - a).map((d) => html`<option key=${d} value=${d}>${dayLabel.format(d)} (${days.get(d)})</option>`)}
        </select></label
      >
      ${
        selected.size > 0 &&
        html`<button
          onClick=${() => {
            change(new Set());
            picker.current.focus();
          }}
        >
          Clear hours
        </button>`
      }
    </div>
    <small
      >Choose one or more hours to filter playback. Counts show loaded records
      before playback. Selected hours use
      UTC.${undated ? ` ${undated} undated.` : ""}</small
    >
    ${current === "recent" && html`<small>${stamp(from)} – ${stamp(loadedAt.getTime())}</small>`}
    <div
      class="mx-bins"
      role="group"
      aria-label="Memories created by hour, UTC"
      onKeyDown=${key}
    >
      ${bins.map((t) => {
        const n = counts.get(t) || 0;
        const label = `${stamp(t)} · ${n} ${n === 1 ? "memory" : "memories"}`;
        return html`<button
          key=${t}
          title=${label}
          aria-label=${label}
          aria-pressed=${selected.has(t)}
          disabled=${!n}
          onClick=${() => toggle(t)}
        >
          <strong>${n || ""}</strong
          ><i style=${{ height: Math.ceil((n / max) * 26) + "px" }}></i
          ><small>${clock(t).slice(0, 2)}</small>
        </button>`;
      })}
    </div>
    ${
      selected.size > 0 &&
      html`<div class="mx-hour-picks">
        ${[...selected]
          .sort((a, b) => a - b)
          .map(
            (t) =>
              html`<button
                key=${t}
                aria-label=${"Remove " + stamp(t)}
                onClick=${() => {
                  toggle(t);
                  picker.current.focus();
                }}
              >
                ${stamp(t)} ×
              </button>`,
          )}
      </div>`
    }
  </details>`;
}

export { Activity, hourOf };
