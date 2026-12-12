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
export function backingLabel(n) {
  const count = n.corroboration_count;
  if (count == null) return "Corroborations unknown";
  return (
    count.toLocaleString() +
    (count === 1 ? " corroborating agent" : " corroborating agents")
  );
}

export function domainColor(domain) {
  if (!domain) return "#a4b4c8";
  let hash = 2166136261;
  for (let i = 0; i < domain.length; i++)
    hash = Math.imul(hash ^ domain.charCodeAt(i), 16777619);
  return palette[(hash >>> 0) % palette.length];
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
