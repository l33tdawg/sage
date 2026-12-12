const { useState, useRef, useMemo } = preactHooks;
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

export function DomainLegend({ records, focus, scope, display }) {
  const { flat, legend } = display.value;
  const rows = useMemo(() => {
    const counts = new Map();
    function count(n) {
      counts.set(n.domain, (counts.get(n.domain) || 0) + 1);
    }
    // A 2D diagram can show several relationships to the same memory.
    if (flat) {
      if (focus) {
        count(focus);
        const peers = new Set(focus.links.map((link) => link.id));
        for (const id of peers) if (scope.has(id)) count(scope.get(id));
      }
    } else for (const n of records) count(n);
    return [...counts].sort(([a, x], [b, y]) => y - x || a.localeCompare(b));
  }, [records, focus, scope, flat]);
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
        <small
          >Colors can repeat. Use domain names to identify records. Lines show
          recorded relationships.</small
        >`
    }
  </div>`;
}
