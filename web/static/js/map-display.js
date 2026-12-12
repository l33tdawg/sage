const { useState, useRef, useLayoutEffect } = preactHooks;
const html = window.html;

// Persist display choices only. In particular no domain labels, selected IDs,
// searches, camera motion or graph data should survive here.
const key = "sage-explorer-display-v1";
function displayOptions(value) {
  return {
    flat: value?.flat === true,
    typed: value?.typed === true,
    colors: value?.colors === true,
    backing: value?.backing === true,
    signal: ["age", "confidence"].includes(value?.signal)
      ? value.signal
      : "none",
    legend: value?.legend !== false,
    detailsWidth: validSize(value?.detailsWidth, 310, 640),
    legendHeight: validSize(value?.legendHeight, 80, 480),
    opacity:
      Number.isInteger(value?.opacity) &&
      value.opacity >= 0 &&
      value.opacity <= 100
        ? value.opacity
        : 100,
    text: ["compact", "large"].includes(value?.text) ? value.text : "standard",
    flowOff: value?.flowOff === true,
  };
}
function validSize(n, min, max) {
  return Number.isInteger(n) && n >= min && n <= max ? n : undefined;
}
function read() {
  try {
    return displayOptions(JSON.parse(localStorage.getItem(key)));
  } catch {
    return displayOptions();
  }
}

export function useMapDisplay() {
  const [value, setValue] = useState(read);
  const current = useRef(value);
  const [unsaved, warn] = useState(false);
  function change(patch) {
    const next = displayOptions(
      patch ? { ...current.current, ...patch } : null,
    );
    current.current = next;
    setValue(next);
    try {
      if (patch) localStorage.setItem(key, JSON.stringify(next));
      else localStorage.removeItem(key);
      warn(false);
    } catch {
      warn(true);
    }
  }
  return { value, change, unsaved };
}

// Stable across graph order and access scopes. Never resolve collisions by
// inspecting other domains: their appearance would change existing colors.
const palette = [
  "#63bbff",
  "#5ed9b1",
  "#ffbc69",
  "#fa879a",
  "#94aaff",
  "#c1d977",
  "#65dae5",
  "#f1a6ce",
  "#e7d477",
  "#82d59b",
];
export function recordAge(time, loadedAt) {
  if (time == null || time > loadedAt) return "Unknown";
  const days = Math.floor((loadedAt - time) / 86400000);
  if (!days) return "Less than a day";
  return days.toLocaleString() + (days === 1 ? " day" : " days");
}

export function confidenceLabel(n) {
  return n.confidence == null
    ? "Unknown"
    : n.confidence.toLocaleString(undefined, {
        style: "percent",
        maximumFractionDigits: 2,
      });
}

export function signalLabel(n, signal, loadedAt) {
  return signal === "age"
    ? "Age at retrieval: " + recordAge(n.time, loadedAt)
    : "Reported confidence: " + confidenceLabel(n);
}

// Only the snapshot clock and this record determine its depth. Rewinding,
// filtering and changing permissions never rescale the memories left in view.
export function signalStyle(n, signal, loadedAt) {
  if (signal === "confidence")
    return {
      intensity: n.confidence == null ? 1 : 0.42 + 0.58 * n.confidence,
      marker: n.confidence == null ? "unknown" : null,
    };
  if (signal !== "age") return {};
  if (n.time == null || n.time > loadedAt) return { marker: "unknown" };
  const days = (loadedAt - n.time) / 86400000;
  const depth = 1 - (0.72 * Math.log1p(Math.min(days, 365))) / Math.log(366);
  // Scatter within a domain sector; the angle and latitude are stable for
  // this ID, even when all the records were filed at the same instant.
  const angle =
    (domainHash(n.domain) / 4294967296) * 2 * Math.PI +
    Math.atan2(n.point[1] - 16, n.point[0]) * 0.38;
  const latitude = n.point[2] / 62;
  const radial = depth * Math.sqrt(1 - latitude * latitude);
  return {
    point: [
      92 * radial * Math.cos(angle),
      16 + 67 * depth * latitude,
      92 * radial * Math.sin(angle),
    ],
    marker: days < 1 ? "recent" : null,
  };
}

export function backingLabel(n) {
  const count = n.corroboration_count;
  if (count == null) return "Corroborations unknown";
  return (
    count.toLocaleString() +
    (count === 1 ? " corroborating agent" : " corroborating agents")
  );
}

function domainHash(domain) {
  let hash = 2166136261;
  for (let i = 0; i < domain.length; i++)
    hash = Math.imul(hash ^ domain.charCodeAt(i), 16777619);
  return hash >>> 0;
}
export function domainColor(domain) {
  return domain ? palette[domainHash(domain) % palette.length] : "#a4b4c8";
}

export function swatch(name) {
  return html`<i
    aria-hidden="true"
    class="mx-swatch"
    style=${{ backgroundColor: domainColor(name) }}
  ></i>`;
}

// The divider controls its parent layout. Keep drag previews local to the
// layout so a pointer move never re-renders the graph or writes storage.
export function PanelDivider({ display, details = false, rows }) {
  const handle = useRef(),
    drag = useRef();
  const key = details ? "detailsWidth" : "legendHeight";
  const prop = details ? "--mx-details-width" : "--mx-legend-height";
  const saved = display.value[key];
  const min = details ? 310 : 80;
  const label = details ? "Memory details width" : "Domain legend height";
  const [limits, setLimits] = useState({ max: min, value: min });
  const { max, value } = limits;
  const clamp = (n) => Math.max(min, Math.min(max, Math.round(n)));
  useLayoutEffect(() => {
    const el = handle.current,
      parent = el.parentElement;
    const target = details ? el.nextElementSibling : el.previousElementSibling;
    function measure() {
      const available = details
        ? Math.min(640, parent.clientWidth - 424)
        : Math.min(480, Math.floor(innerHeight * 0.6), target.scrollHeight);
      const max = Math.max(min, available);
      const normal = details
        ? Math.min(420, Math.round(parent.clientWidth * 0.3))
        : 144;
      const value = Math.min(max, Math.max(min, saved ?? normal));
      if (!drag.current) parent.style.setProperty(prop, value + "px");
      setLimits((old) =>
        old.max === max && old.value === value ? old : { max, value },
      );
    }
    measure();
    const ro = new ResizeObserver(measure);
    ro.observe(parent);
    if (!details) ro.observe(target);
    window.addEventListener("resize", measure);
    return () => {
      ro.disconnect();
      window.removeEventListener("resize", measure);
      parent.style.removeProperty(prop);
    };
  }, [saved, details, rows]);
  function save(n) {
    display.change({ [key]: n });
  }
  function move(e) {
    const start = drag.current;
    if (!start || start.id !== e.pointerId) return;
    const delta = details ? start.x - e.clientX : e.clientY - start.y;
    if (!start.moved && Math.abs(delta) < 3) return;
    start.moved = true;
    start.preview = clamp(start.size + delta / start.scale);
    handle.current.parentElement.style.setProperty(prop, start.preview + "px");
    handle.current.setAttribute("aria-valuenow", start.preview);
  }
  function finish(e, commit) {
    const start = drag.current;
    if (!start || (e && start.id !== e.pointerId)) return;
    drag.current = null;
    const el = handle.current;
    if (el.hasPointerCapture(start.id)) el.releasePointerCapture(start.id);
    const next = commit ? clamp(start.preview) : value;
    el.parentElement.style.setProperty(prop, next + "px");
    el.setAttribute("aria-valuenow", next);
    if (!commit) return;
    if (!start.moved) toggle();
    else if (next !== value) save(next);
  }
  function toggle() {
    // A tap provides the same expand/reset shortcut without a drag.
    save(saved == null ? (value === max ? min : max) : undefined);
  }
  function keyboard(e) {
    if (e.key === "Escape" && drag.current) {
      e.preventDefault();
      finish(null, false);
      return;
    }
    if (drag.current) return;
    const step = e.shiftKey ? 64 : 16;
    const smaller = details ? "ArrowRight" : "ArrowUp";
    const larger = details ? "ArrowLeft" : "ArrowDown";
    if (![smaller, larger, "Home", "End", "Enter", " "].includes(e.key)) return;
    e.preventDefault();
    if (e.key === " ") toggle();
    else if (e.key === "Enter") save(undefined);
    else
      save(
        e.key === "Home"
          ? min
          : e.key === "End"
            ? max
            : clamp(value + (e.key === larger ? step : -step)),
      );
  }
  return html`<div
    ref=${handle}
    class=${details ? "mx-divider mx-column-divider" : "mx-divider mx-legend-divider"}
    role="separator"
    tabindex="0"
    aria-orientation=${details ? "vertical" : "horizontal"}
    aria-label=${label}
    aria-valuemin=${min}
    aria-valuemax=${max}
    aria-valuenow=${value}
    aria-description="Drag or use arrow keys. Space switches size. Enter restores the default size."
    title=${label + " · Drag or use arrow keys. Click to " + (saved != null ? "reset." : value === max ? "shrink." : "expand.")}
    data-fixed=${max === min ? "yes" : "no"}
    onKeyDown=${keyboard}
    onPointerDown=${(e) => {
      if (e.button !== 0 || !e.isPrimary || drag.current) return;
      const el = e.currentTarget;
      el.focus({ preventScroll: true });
      el.setPointerCapture(e.pointerId);
      drag.current = {
        id: e.pointerId,
        x: e.clientX,
        y: e.clientY,
        size: value,
        preview: value,
        scale: el.getBoundingClientRect().width / el.offsetWidth,
      };
    }}
    onPointerMove=${move}
    onPointerUp=${(e) => finish(e, true)}
    onPointerCancel=${(e) => finish(e, false)}
    onLostPointerCapture=${(e) => finish(e, false)}
  />`;
}

// Each recorded edge is indexed at both endpoints. In 3D count only its
// source, even when the selected point draws a smaller neighborhood. In
// 2D count each incident edge but count the other memory only once.
export function mapFigures(records, focus, scope, flat) {
  const counts = new Map();
  let memories = 0,
    links = 0,
    backed = 0,
    unknown = 0;
  function count(n) {
    memories++;
    counts.set(n.domain, (counts.get(n.domain) || 0) + 1);
    if (n.corroboration_count == null) unknown++;
    else if (n.corroboration_count >= 4) backed++;
  }
  if (!flat) {
    for (const n of records) {
      count(n);
      for (const link of n.links) if (link.out && scope.has(link.id)) links++;
    }
  } else if (focus) {
    count(focus);
    const peers = new Set();
    for (const link of focus.links) {
      if (!scope.has(link.id)) continue;
      links++;
      if (!peers.has(link.id)) count(scope.get(link.id));
      peers.add(link.id);
    }
  }
  const rows = [...counts].sort(
    ([a, x], [b, y]) => y - x || a.localeCompare(b),
  );
  return {
    memories,
    links,
    domains: counts.size - Number(counts.has("")),
    backed,
    unknown,
    rows,
  };
}

export function MapSummary({ figures, snapshot, drill, flat, typed }) {
  const { memories, links, domains, backed, unknown } = figures;
  const { entries, more, partial, stale, domains: inventory } = snapshot;
  const local = drill ? inventory.rows.find((row) => row.name === drill) : null;
  const total = drill
    ? local?.count >= entries.length
      ? local.count
      : null
    : inventory.total;
  const explanation = [
    flat
      ? "The diagram counts the selection and its direct neighbors once each."
      : "Counts cover the filtered map. The brain draws only links to the selection.",
    typed
      ? "Only typed links count."
      : "Links include recorded parent relationships.",
    "Sharing a domain does not count as a link.",
  ].join(" ");
  const coverage = [
    entries.length.toLocaleString() +
      (entries.length === 1 ? " committed record" : " committed records") +
      " loaded before filters.",
    more && "More records may be available.",
    total == null
      ? "Inventory total unavailable."
      : (stale ? "Cached inventory" : "Inventory") +
        " · " +
        total.toLocaleString() +
        (drill ? " in this domain" : " on this node") +
        ". Includes all visible statuses except deprecated.",
    partial && "Some records are hidden. Counts may be incomplete.",
  ]
    .filter(Boolean)
    .join(" ");
  const metric = (n, singular, plural) =>
    html`<span
      ><b>${n.toLocaleString()}</b>${" " + (n === 1 ? singular : plural)}</span
    >`;
  return html`<details class="mx-map-summary">
    <summary>
      <strong>${flat ? "Diagram counts" : "Map counts"}</strong>
      ${metric(memories, "memory", "memories")}
      ${metric(domains, "domain", "domains")} ${metric(links, "link", "links")}
      <span
        >${unknown === memories && unknown ? "Corroborations unknown" : html`<b>${(unknown ? "At least " : "") + backed.toLocaleString()}</b> backed by 4+ agents`}</span
      >
    </summary>
    <div>
      <p>${explanation}</p>
      <p>
        4+ means at least four distinct agents backed a memory. It is not a
        voting
        threshold.${unknown ? " Corroboration counts unavailable for " + unknown.toLocaleString() + " of " + memories.toLocaleString() + (memories === 1 ? " memory." : " memories.") : ""}
      </p>
      <p>${coverage}</p>
    </div>
  </details>`;
}

export function DomainLegend({ rows, display }) {
  const { flat, legend } = display.value;
  if (!rows.length) return null;
  return html`<div class="mx-domain-key">
    <button
      aria-expanded=${legend}
      onClick=${() => display.change({ legend: !legend })}
    >
      Domains in ${flat ? "diagram" : "map"} · ${rows.length}
      <span aria-hidden="true">${legend ? "▴" : "▾"}</span>
    </button>
    ${
      legend &&
      html`<ul aria-label="Visible memories by domain" tabindex="0">
          ${rows.map(([name, total]) => html`<li key=${name}>${swatch(name)}<span>${name || "No domain"}</span><b>${total.toLocaleString()}</b></li>`)}
        </ul>
        <${PanelDivider} display=${display} rows=${rows} />
        <small
          >Colors can repeat. Use domain names to identify records. Lines show
          recorded relationships.</small
        >`
    }
  </div>`;
}
