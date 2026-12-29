import { watchContributorNames } from "./memory-evidence.js?v=1";

const { useLayoutEffect, useRef, useState, useMemo } = preactHooks;
const html = window.html;

// Keep current local directory hints out of graph records, identity checks
// and evidence requests. A search or rewind still uses the recorded IDs.
export function useThreadNames(anchor, records, sse) {
  const [directory, setDirectory] = useState(null);
  const ids = useMemo(() => {
    if (!anchor) return "";
    const authors = new Set(records.filter(n => n.agent && !n.agent_label && !n.agent_is_root)
      .map(n => n.agent));
    return authors.size ? JSON.stringify([...authors].sort()) : "";
  }, [anchor, records]);
  useLayoutEffect(() => {
    setDirectory(null);
    if (!ids) return;
    const authors = new Set(JSON.parse(ids));
    const clear = () => setDirectory(null);
    const show = entries => setDirectory({ ids, names: new Map(entries) });
    let stop, timer, disconnected = false;
    function suspend() {
      clearTimeout(timer);
      stop?.();
      stop = null;
      clear();
    }
    function refresh() {
      suspend();
      // A local SAGE can still answer when the Mac has no Internet access.
      if (!document.hidden && !disconnected)
        stop = watchContributorNames(sse, authors, show, clear);
    }
    function changed() {
      // Drop the previous label immediately. Coalesce directory notifications
      // without ever using a name from an event as evidence.
      suspend();
      timer = setTimeout(refresh, 200);
    }
    const offAgent = sse?.on("agent", changed);
    const offConnection = sse?.on("connection", ({ connected }) => {
      disconnected = !connected;
      refresh();
    });
    const controller = new AbortController();
    const options = { signal: controller.signal };
    window.addEventListener("offline", suspend, options);
    window.addEventListener("pagehide", suspend, options);
    window.addEventListener("online", refresh, options);
    window.addEventListener("pageshow", refresh, options);
    document.addEventListener("visibilitychange", refresh, options);
    refresh();
    return () => {
      clearTimeout(timer);
      stop?.();
      offAgent?.();
      offConnection?.();
      controller.abort();
    };
  }, [ids, sse]);
  return directory?.ids === ids ? directory.names : null;
}

export function shortAuthorID(id) {
  if (typeof id !== "string") return "";
  return id.length > 20 ? id.slice(0, 8) + "…" + id.slice(-4) : id;
}

export const byline = (n, names) =>
  n.agent_label || (!n.agent_is_root && names?.get(n.agent)) || n.agent || "Unknown author";

export function filingLabel(n, names) {
  const label = byline(n, names);
  return names?.has(n.agent) && label !== n.agent ? label + " · " + n.agent : label;
}

export function compactFilingLabel(n, names) {
  const label = byline(n, names);
  if (label === n.agent) return shortAuthorID(label);
  return label;
}

// Breadth-first traversal keeps one shortest path. Never traverse outside the
// supplied set, including when a time cutoff hides an intermediate record.
function linksFrom(start, scope) {
  const reached = new Map();
  if (!scope.has(start)) return reached;
  reached.set(start, null);
  for (const id of reached.keys()) {
    for (const link of scope.get(id).links) {
      if (scope.has(link.id) && !reached.has(link.id))
        reached.set(link.id, { from: id, label: link.label });
    }
  }
  return reached;
}
const when = (time, utc = false) =>
  time == null
    ? "Time unavailable"
    : utc
      ? new Date(time).toLocaleString(undefined, { timeZone: "UTC" }) + " UTC"
      : new Date(time).toLocaleString();
function ThreadPath({ start, record, scope, select, utc, inspect, names }) {
  const reached = useMemo(() => linksFrom(start, scope), [start, scope]);
  if (start === record.id)
    return html`<small class="mx-origin">Thread starting point</small>`;
  if (!reached.has(record.id))
    return html`<small class="mx-origin"
      >The full path isn’t visible. Check the selected hours and playback
      date.</small
    >`;
  const path = [];
  for (let id = record.id; id !== start;) {
    const { from, label } = reached.get(id);
    path.unshift({ from, label });
    id = from;
  }
  const attribution = (entry) => html`<div class="mx-path-author">
    Filed by <b>${byline(entry, names)}</b>
    ${entry.agent && byline(entry, names) !== entry.agent && html`<div>Agent ID · ${entry.agent}</div>`}
    <div>${when(entry.time, utc)}</div>
  </div>`;
  return html`<details class="mx-path">
    <summary>
      Path from start · ${path.length} ${path.length === 1 ? "link" : "links"}
    </summary>
    <small>Follow the links from one memory to the next. They can go back in time. A link alone doesn’t explain a decision.</small>
    ${!inspect && html`<small>Choose Latest to check each source.</small>`}
    <ol>
      ${path.map(({ from, label }, index) => {
        const entry = scope.get(from);
        return html`<li key=${from}>
          ${attribution(entry)}
          <button class="mx-item" onClick=${() => select(from)}>
            <span>${entry.content}</span>
          </button>
          ${inspect && html`<button
            aria-label=${`Check source for step ${index + 1} · ${byline(entry, names)}`}
            onClick=${(e) => {
              e.currentTarget.focus({ preventScroll: true });
              inspect("sources", entry);
            }}
          >Check source</button>`}
          <small>↓ ${label}</small>
        </li>`;
      })}
      <li><b>Selected memory</b>${attribution(record)}</li>
    </ol>
  </details>`;
}
const date = new Intl.DateTimeFormat(undefined, {
  day: "numeric",
  month: "short",
  year: "numeric",
});
const utcDate = new Intl.DateTimeFormat(undefined, {
  day: "numeric",
  month: "short",
  year: "numeric",
  timeZone: "UTC",
});
function ThreadRail({ names, utc, records, active, start, select, exit }) {
  const [author, filter] = useState("");
  const rail = useRef();
  const title = useRef();
  const authors = useMemo(() => {
    const map = new Map();
    for (const n of records) {
      if (!n.agent) continue;
      if (!map.has(n.agent)) map.set(n.agent, { name: byline(n, names), entries: [] });
      map.get(n.agent).entries.push(n);
    }
    return map;
  }, [records, names]);
  // Picking a different agent on the map or rewinding the timeline releases
  // the navigator filter. It never removes intermediate nodes from the map.
  const focus = active?.agent === author ? author : "";
  const steps = authors.get(focus)?.entries || records;
  const index = steps.indexOf(active);
  useLayoutEffect(() => {
    if (focus !== author) filter("");
  }, [focus, author]);
  useLayoutEffect(() => {
    title.current.focus({ preventScroll: true });
    title.current.scrollIntoView({ block: "nearest", behavior: "instant" });
  }, []);
  useLayoutEffect(() => {
    const strip = rail.current;
    const item = strip.querySelector('[aria-pressed="true"]');
    if (!item) return;
    if (strip.contains(document.activeElement))
      item.focus({ preventScroll: true });
    function center(animate) {
      const x = item.offsetLeft - (strip.clientWidth - item.offsetWidth) / 2;
      strip.scrollTo({
        left: x,
        behavior:
          !animate || matchMedia("(prefers-reduced-motion: reduce)").matches
            ? "instant"
            : "smooth",
      });
    }
    center(true);
    let width = strip.clientWidth;
    const observer = new ResizeObserver(() => {
      if (width !== strip.clientWidth) {
        width = strip.clientWidth;
        center(false);
      }
    });
    observer.observe(strip);
    return () => observer.disconnect();
  }, [active, focus, index]);
  function move(i) {
    if (steps[i]) select(steps[i].id);
  }
  function key(e) {
    const offsets = {
      ArrowLeft: index - 1,
      ArrowRight: index + 1,
      Home: 0,
      End: steps.length - 1,
    };
    if (!Object.hasOwn(offsets, e.key) || e.altKey || e.metaKey || e.ctrlKey)
      return;
    e.preventDefault();
    move(offsets[e.key]);
  }
  function choose(e) {
    const id = e.target.value;
    filter(id);
    if (id && active?.agent !== id) select(authors.get(id).entries[0].id);
    else if (active) select(active.id);
  }
  return html`<div class="mx-thread" data-tour="contributors">
    <div class="mx-row">
      <h3 tabindex="-1" ref=${title}>
        Thread · ${records.length}
        ${records.length === 1 ? "record" : "records"}
      </h3>
      <button onClick=${exit}>Exit thread</button>
    </div>
    ${[...authors.keys()].some(id => names?.has(id)) && html`<small>Names are from the current local directory. The agent ID shows who filed the record.</small>`}
    <div class="mx-row mx-thread-nav">
      <label
        >Filed by
        <select
          aria-label="Browse thread by contributor"
          value=${focus}
          onChange=${choose}
        >
          <option value="">All contributors (${authors.size})</option>
          ${[...authors].map(([id, a]) => html`<option value=${id} key=${id}>${a.name}${a.name === id ? "" : " · " + id} (${a.entries.length})</option>`)}
        </select></label
      >
      <div>
        <button
          aria-label="Previous thread record"
          disabled=${index <= 0}
          onClick=${() => move(index - 1)}
        >
          ‹
        </button>
        <small aria-live="polite" aria-atomic="true"
          >${index + 1} of ${steps.length}</small
        >
        <button
          aria-label="Next thread record"
          disabled=${index >= steps.length - 1}
          onClick=${() => move(index + 1)}
        >
          ›
        </button>
      </div>
    </div>
    <div
      ref=${rail}
      class="mx-strip"
      role="group"
      aria-label="Thread records, oldest first"
      onKeyDown=${key}
    >
      ${steps.map(
        (n) =>
          html`<button
            key=${n.id}
            aria-pressed=${n === active}
            tabindex=${n === active ? 0 : -1}
            onClick=${() => select(n.id)}
          >
            <small
              >${n.time == null ? "Undated" : utc ? utcDate.format(n.time) + " UTC" : date.format(n.time)}${n.id === start ? " · Start" : ""}</small
            >
            <b>${filingLabel(n, names)}</b><span>${n.content}</span>
          </button>`,
      )}
    </div>
  </div>`;
}

export { linksFrom, ThreadRail, ThreadPath, when };
