import {
  domainColor,
  DomainLegend,
  MapSummary,
  mapFigures,
  swatch,
  backingLabel,
  signalLabel,
  signalStyle,
} from "./map-display.js?v=1";
import { filingLabel } from "./memory-thread.js?v=2";
import { Brain } from "./memory-brain.js?v=1";

const { useLayoutEffect, useMemo, useRef, useState } = preactHooks;
const html = window.html;

function caption(n, colors, backing, signal, loadedAt, names) {
  return html`<strong>${n.content || "No excerpt"}</strong
    ><small
      >${colors && swatch(n.domain)}${filingLabel(n, names)}
      ·
      ${n.domain || "No domain"}${backing && html`<br />${backingLabel(n)}`}${signal !== "none" && html`<br />${signalLabel(n, signal, loadedAt)}`}</small
    >`;
}
function Links({
  names,
  signal,
  loadedAt,
  colors,
  backing,
  typed,
  record,
  scope,
  select,
}) {
  const root = useRef();
  const list = useRef();
  const navigation = useRef(false);
  useLayoutEffect(() => {
    if (list.current) list.current.scrollTop = 0;
    if (navigation.current) root.current?.focus();
    navigation.current = false;
  }, [record]);
  if (!record)
    return html`<p class="mx-no-links">
      Choose a memory from the list to inspect its links.
    </p>`;
  const links = record.links.filter((l) => scope.has(l.id));
  return html`<div
    class="mx-diagram"
    role="group"
    aria-label="Recorded relationships"
  >
    <article ref=${root} tabindex="-1" class="mx-hub">
      <b>Selected memory</b
      >${caption(record, colors, backing, signal, loadedAt, names)}
    </article>
    ${
      links.length
        ? html`<ul ref=${list} aria-label="Records linked to this memory">
            ${links.map(
              (l, i) =>
                html`<li key=${i}>
                  <button
                    onClick=${() => {
                      navigation.current = true;
                      select(l.id);
                    }}
                  >
                    <b>${l.label}</b
                    >${caption(scope.get(l.id), colors, backing, signal, loadedAt, names)}
                  </button>
                </li>`,
            )}
          </ul>`
        : html`<p class="mx-no-links">
            ${typed ? "No typed links in this view." : "No recorded links in this view."}
            Choose another memory from the list.
          </p>`
    }
  </div>`;
}

function MemoryMap({
  pausePlayback,
  names,
  arrivals,
  pulse,
  snapshot,
  drill,
  records,
  record,
  scope,
  select,
  display,
}) {
  const { loadedAt } = snapshot;
  const { value, change, unsaved } = display;
  const { flat, typed, opacity, colors, backing, text, signal } = value;
  const [open, show] = useState(false);
  const [spin, rotate] = useState(false);
  const [flow, setFlow] = useState(value.flowOff ? "off" : "once");
  function chooseFlow(mode) {
    setFlow(mode);
    change({ flowOff: mode === "off" });
  }
  function reset() {
    change(null);
    rotate(false);
    setFlow("once");
  }
  const motion = useMemo(
    () => matchMedia("(prefers-reduced-motion: reduce)"),
    [],
  );
  const [reduced, reduce] = useState(motion.matches);
  useLayoutEffect(() => {
    function sync() {
      reduce(motion.matches);
      if (motion.matches) {
        rotate(false);
        setFlow("off");
      }
    }
    motion.addEventListener("change", sync);
    return () => motion.removeEventListener("change", sync);
  }, [motion]);
  const options = useMemo(
    () => ({
      opacity,
      age: signal === "age",
      arrivals,
      pulse,
      spin: spin && !flat && !reduced,
      flow: flat || reduced ? "off" : flow,
    }),
    [opacity, spin, flow, flat, reduced, signal, arrivals, pulse],
  );
  // This is a display filter, never a change to thread membership or evidence.
  const visible = useMemo(
    () =>
      typed || colors || backing || signal !== "none"
        ? records.map((n) => ({
            ...n,
            ...signalStyle(n, signal, loadedAt),
            // Fixed scale keeps a point stable when filters or selection change.
            radius: backing
              ? 2.5 + Math.min(4, n.corroboration_count ?? 0)
              : undefined,
            color: colors ? domainColor(n.domain) : n.color,
            links: typed ? n.links.filter((l) => l.type !== "parent") : n.links,
          }))
        : records,
    [records, typed, colors, backing, signal, loadedAt],
  );
  const focus = visible.find((n) => n.id === record?.id);
  const figures = useMemo(
    () => mapFigures(visible, flat ? focus : null, scope, flat),
    [visible, flat ? focus : null, scope, flat],
  );
  const key = new Map();
  for (const link of focus?.links || [])
    if (scope.has(link.id)) key.set(link.label, link.color);
  const [expanded, setExpanded] = useState(false);
  return html`<div class="mx-views ${expanded ? "mx-views-expanded" : ""}">
    <div class="mx-row mx-viewbar">
      <button
        class="mx-options-toggle"
        aria-expanded=${open}
        onClick=${() => show(!open)}
      >
        Map options ${open ? "▴" : "▾"}
      </button>
      <div class="mx-row" style="gap:6px;">
        <button
          class="mx-map-size-toggle"
          aria-pressed=${expanded}
          onClick=${() => setExpanded(!expanded)}
        >
          ${expanded ? "Compact map" : "Expand map"}
        </button>
        <div role="group" aria-label="Memory map view">
          <button aria-pressed=${!flat} onClick=${() => change({ flat: false })}>
            3D brain
          </button>
          <button aria-pressed=${flat} onClick=${() => change({ flat: true })}>
            2D links
          </button>
        </div>
      </div>
    </div>
    ${
      open &&
      html`<div class="mx-options">
        <div class="mx-row">
          <label
            >Show
            <select
              aria-label="Map links"
              value=${typed ? "typed" : "all"}
              onChange=${(e) => change({ typed: e.target.value === "typed" })}
            >
              <option value="all">All recorded links</option>
              <option value="typed">Typed links only</option>
            </select>
          </label>
          ${
            !flat &&
            html`<label
              >Surface
              <input
                type="range"
                aria-label="Brain surface opacity"
                min="0"
                max="100"
                value=${opacity}
                aria-valuetext=${opacity + "%"}
                onInput=${(e) => change({ opacity: +e.target.value })}
              />
              <b>${opacity}%</b></label
            >`
          }
        </div>
        ${
          !flat &&
          (reduced
            ? html`<small
                >Reduce Motion is on. Rotation and flow animations are
                paused.</small
              >`
            : html`<div class="mx-row">
                <label
                  >Link flow
                  <select
                    value=${flow}
                    onChange=${(e) => chooseFlow(e.target.value)}
                  >
                    <option value="once">On selection</option>
                    <option value="repeat">Repeat</option>
                    <option value="off">Off</option>
                  </select></label
                >
                <button aria-pressed=${spin} onClick=${() => rotate(!spin)}>
                  ${spin ? "Pause rotation" : "Auto-rotate"}
                </button>
              </div>`)
        }
        <div class="mx-row">
          <label
            >Highlight
            <select
              aria-label="Highlight memories"
              value=${signal}
              onChange=${(e) => change({ signal: e.target.value })}
            >
              <option value="none">None</option>
              <option value="age">Age at retrieval</option>
              <option value="confidence">Reported confidence</option>
            </select></label
          >
          <label
            >Colors
            <select
              aria-label="Memory colors"
              value=${colors ? "domain" : "uniform"}
              onChange=${(e) => change({ colors: e.target.value === "domain" })}
            >
              <option value="uniform">Single color</option>
              <option value="domain">By domain</option>
            </select></label
          >
          <label
            >Record text
            <select
              value=${text}
              onChange=${(e) => change({ text: e.target.value })}
            >
              <option value="compact">Compact</option>
              <option value="standard">Standard</option>
              <option value="large">Large</option>
            </select></label
          >
          <button
            aria-pressed=${backing}
            onClick=${() => change({ backing: !backing })}
          >
            Show corroborations
          </button>
          <button onClick=${reset}>Reset display</button>
        </div>
        <small role="status"
          >${unsaved ? "Can’t save display choices here. Changes apply to this session." : "Display choices are saved on this device. Continuous motion is temporary."}</small
        >
        <small
          >Typed links exclude legacy parent links. Memory details still shows
          all recorded links.</small
        >
      </div>`
    }
    ${
      !open &&
      (typed ||
        options.spin ||
        options.flow === "repeat" ||
        (opacity !== 100 && !flat)) &&
      html`<div class="mx-map-state">
        ${typed && html`<button onClick=${() => change({ typed: false })}>Typed only ×</button>`}
        ${options.spin && html`<button onClick=${() => rotate(false)}>Pause rotation</button>`}
        ${options.flow === "repeat" && html`<button onClick=${() => chooseFlow("off")}>Stop flow</button>`}
        ${opacity !== 100 && !flat && html`<button onClick=${() => change({ opacity: 100 })}>Surface ${opacity}% ×</button>`}
      </div>`
    }
    <div
      hidden=${flat}
      onPointerDown=${() => { rotate(false); pausePlayback?.(); }}
      onKeyDown=${(e) => {
        if (e.key.startsWith("Arrow")) { rotate(false); pausePlayback?.(); }
      }}
    >
      <${Brain}
        records=${visible}
        active=${focus?.id}
        select=${select}
        pauseRotation=${() => { rotate(false); pausePlayback?.(); }}
        options=${options}
      />
    </div>
    ${flat && html`<div class="mx-flat"><${Links} names=${names} signal=${signal} loadedAt=${loadedAt} backing=${backing} colors=${colors} record=${focus} scope=${scope} select=${select} typed=${typed} /></div>`}
    <${MapSummary}
      figures=${figures}
      snapshot=${snapshot}
      drill=${drill}
      flat=${flat}
      typed=${typed}
    />
    ${
      !flat &&
      signal !== "none" &&
      html`<small class="mx-map-key mx-signal-key">
        ${signal === "age" ? html`<span><i class="mx-fresh-ring" aria-hidden="true"></i>Last 24 hours at retrieval</span>` : html`<span><i class="mx-score-scale" aria-hidden="true"></i>Dim to bright · 0–100% reported confidence</span>`}
        <span
          ><i class="mx-unknown-ring" aria-hidden="true"></i
          >${signal === "age" ? "Unknown age" : "Unknown confidence"}</span
        >
        <span
          >${signal === "age" ? "Newer memories sit near the surface. Depth stops changing after a year. Angle groups domains." : "Scores are from filing and are not adjusted for age."}</span
        >
      </small>`
    }
    ${backing && !flat && html`<small class="mx-map-key mx-backing">Larger points mean more corroborating agents, up to 4+. Zero and unknown share the smallest size. See the list for exact counts.</small>`}
    ${colors && html`<${DomainLegend} rows=${figures.rows} display=${display} />`}
    ${!flat && key.size > 0 && html`<div class="mx-map-key" aria-label="Links for selected memory">${[...key].map(([label, color]) => html`<span><i style=${{ background: color }}></i>${label}</span>`)}</div>`}
    ${!flat && typed && focus && !key.size && html`<small class="mx-map-key">No typed links visible for this memory.</small>`}
  </div>`;
}

export { MemoryMap };
