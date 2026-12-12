import { Brain } from "./memory-brain.js?v=1";

const { useLayoutEffect, useMemo, useRef, useState } = preactHooks;
const html = window.html;

function caption(n) {
  return html`<strong>${n.content || "No excerpt"}</strong
    ><small
      >${n.agent_label || n.agent || "Unknown author"} · ${n.domain}</small
    >`;
}
function Links({ typed, record, scope, select }) {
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
      <b>Selected memory</b>${caption(record)}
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
                    <b>${l.label}</b>${caption(scope.get(l.id))}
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

function MemoryMap({ records, record, scope, select }) {
  const [flat, setFlat] = useState(false);
  const [open, show] = useState(false);
  const [typed, filter] = useState(false);
  const [opacity, setOpacity] = useState(100);
  const [spin, rotate] = useState(false);
  const [flow, setFlow] = useState("once");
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
      spin: spin && !flat && !reduced,
      flow: flat || reduced ? "off" : flow,
    }),
    [opacity, spin, flow, flat, reduced],
  );
  // This is a display filter, never a change to thread membership or evidence.
  const visible = useMemo(
    () =>
      typed
        ? records.map((n) => ({
            ...n,
            links: n.links.filter((l) => l.type !== "parent"),
          }))
        : records,
    [records, typed],
  );
  const focus = visible.find((n) => n.id === record?.id);
  const key = new Map();
  for (const link of focus?.links || [])
    if (scope.has(link.id)) key.set(link.label, link.color);
  return html`<div class="mx-views">
    <div class="mx-row mx-viewbar">
      <button
        class="mx-options-toggle"
        aria-expanded=${open}
        onClick=${() => show(!open)}
      >
        Map options ${open ? "▴" : "▾"}
      </button>
      <div role="group" aria-label="Memory map view">
        <button aria-pressed=${!flat} onClick=${() => setFlat(false)}>
          3D brain
        </button>
        <button aria-pressed=${flat} onClick=${() => setFlat(true)}>
          2D links
        </button>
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
              onChange=${(e) => filter(e.target.value === "typed")}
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
                onInput=${(e) => setOpacity(+e.target.value)}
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
                    onChange=${(e) => setFlow(e.target.value)}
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
        ${typed && html`<button onClick=${() => filter(false)}>Typed only ×</button>`}
        ${options.spin && html`<button onClick=${() => rotate(false)}>Pause rotation</button>`}
        ${options.flow === "repeat" && html`<button onClick=${() => setFlow("off")}>Stop flow</button>`}
        ${opacity !== 100 && !flat && html`<button onClick=${() => setOpacity(100)}>Surface ${opacity}% ×</button>`}
      </div>`
    }
    <div
      hidden=${flat}
      onPointerDown=${() => rotate(false)}
      onKeyDown=${(e) => {
        if (e.key.startsWith("Arrow")) rotate(false);
      }}
    >
      <${Brain}
        records=${visible}
        active=${focus?.id}
        select=${select}
        options=${options}
      />
    </div>
    ${flat && html`<div class="mx-flat"><${Links} record=${focus} scope=${scope} select=${select} typed=${typed} /></div>`}
    ${!flat && key.size > 0 && html`<div class="mx-map-key" aria-label="Links for selected memory">${[...key].map(([label, color]) => html`<span><i style=${{ background: color }}></i>${label}</span>`)}</div>`}
    ${!flat && typed && focus && !key.size && html`<small class="mx-map-key">No typed links visible for this memory.</small>`}
  </div>`;
}

export { MemoryMap };
