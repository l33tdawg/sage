import { Brain } from "./memory-brain.js?v=1";

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

function caption(n) {
  return html`<strong>${n.content || "No excerpt"}</strong
    ><small
      >${n.agent_label || n.agent || "Unknown author"} · ${n.domain}</small
    >`;
}
function Links({ record, scope, select }) {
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
            No recorded links in this view. Choose another memory from the list.
          </p>`
    }
  </div>`;
}

function MemoryMap({ records, record, scope, select }) {
  const [flat, setFlat] = useState(false);
  return html`<div class="mx-views">
    <div class="mx-row mx-viewbar">
      <b>Memory map</b>
      <div role="group" aria-label="Memory map view">
        <button aria-pressed=${!flat} onClick=${() => setFlat(false)}>
          3D brain
        </button>
        <button aria-pressed=${flat} onClick=${() => setFlat(true)}>
          2D links
        </button>
      </div>
    </div>
    <div hidden=${flat}>
      <${Brain} records=${records} active=${record?.id} select=${select} />
    </div>
    ${flat && html`<div class="mx-flat"><${Links} record=${record} scope=${scope} select=${select} /></div>`}
  </div>`;
}

export { MemoryMap };
