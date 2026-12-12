import { sampleSurface, mountAtlas } from "./memory-atlas.js?v=1";
const { useEffect, useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

let mesh;
async function surface() {
  if (!mesh) {
    const res = await fetch("/ui/assets/brain.obj");
    if (!res.ok) throw Error("Surface unavailable");
    mesh = sampleSurface(await res.text());
  }
  return mesh;
}
function Brain({
  records,
  active,
  select,
  trail = false,
  highlight,
  hover,
  options,
}) {
  const canvas = useRef(),
    pins = useRef(new Map()),
    atlas = useRef(),
    callback = useRef();
  callback.current = select;
  // Project accessible controls with the camera, without rerendering the
  // dialog on every frame. The list remains usable at any zoom or angle.
  function project(positions) {
    if (!canvas.current) return;
    const { clientWidth: w, clientHeight: h } = canvas.current;
    for (const { id, x, y } of positions) {
      const pin = pins.current.get(id);
      if (!pin) continue;
      pin.hidden = x < 16 || y < 16 || x > w - 16 || y > h - 16;
      pin.style.transform = `translate3d(${x}px,${y}px,0) translate(-50%,-50%)`;
    }
  }
  const [ready, setReady] = useState(false),
    [failed, setFailed] = useState(false);
  useEffect(() => {
    let live = true;
    surface()
      .then((points) => {
        if (!live) return;
        atlas.current = mountAtlas(
          canvas.current,
          points,
          (id) => callback.current(id),
          trail ? project : undefined,
        );
        setReady(true);
      })
      .catch(() => {
        if (live) setFailed(true);
      });
    return () => {
      live = false;
      atlas.current?.dispose();
    };
  }, []);
  useLayoutEffect(() => {
    if (ready && options) atlas.current.configure(options);
  }, [ready, options]);
  useLayoutEffect(() => {
    if (ready) atlas.current.update(records, active);
  }, [ready, records, active]);
  return html`<div class="mx-map">
    ${
      failed
        ? html`<p>
            ${trail ? "Map unavailable. Choose a record from the list below." : "Brain unavailable. Switch to 2D links or choose a record below."}
          </p>`
        : html` <canvas
              tabindex="0"
              ref=${canvas}
              aria-label=${trail ? "Source map. Drag or use arrow keys to rotate. Select a numbered point or use the source list." : "Memory map. Drag or use arrow keys to rotate. Select a point or use the record list below."}
            ></canvas>
            ${
              trail &&
              records
                .filter((n) => n.label)
                .map(
                  (n) =>
                    html`<button
                      key=${n.id}
                      class="mx-pin"
                      data-challenged=${n.challenged ? "yes" : "no"}
                      data-highlight=${hover === n.id ? "yes" : "no"}
                      style=${{ "--pin": n.color }}
                      ref=${(el) => (el ? pins.current.set(n.id, el) : pins.current.delete(n.id))}
                      aria-label=${n.description}
                      title=${n.description}
                      onFocus=${() => highlight(n.id)}
                      onBlur=${() => highlight(null)}
                      onPointerEnter=${() => highlight(n.id)}
                      onPointerLeave=${() => highlight(null)}
                      onClick=${() => select(n.id)}
                    >
                      ${n.label}
                    </button>`,
                )
            }
            <span
              >${ready ? "Drag to rotate · Select a point" : "Preparing map…"}</span
            >
            <div class="mx-controls">
              <button
                aria-label="Zoom in"
                onClick=${() => atlas.current?.zoomBy(0.2)}
              >
                +
              </button>
              <button
                aria-label="Zoom out"
                onClick=${() => atlas.current?.zoomBy(-0.2)}
              >
                −
              </button>
              <button onClick=${() => atlas.current?.reset()}>
                Reset view
              </button>
            </div>`
    }
  </div>`;
}

export { Brain };
