import { sampleSurface, mountAtlas } from "./memory-atlas.js?v=1";
const { useEffect, useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

let mesh;
async function surface(signal) {
  if (!mesh) {
    const res = await fetch("/ui/assets/brain.obj", { signal });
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
  network = false,
  highlight,
  hover,
  options,
  pauseRotation,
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
    const used = [];
    for (const { id, x, y } of positions) {
      const pin = pins.current.get(id);
      if (!pin) continue;
      if (network) {
        // Reserve the label's actual width rather than its CSS maximum.
        // Cache outside the animation loop until the label or width changes.
        if (pin.mapText !== pin.textContent || pin.mapWidth !== w) {
          pin.hidden = false;
          pin.mapText = pin.textContent;
          pin.mapWidth = w;
          pin.half = pin.offsetWidth / 2;
        }
        const half = pin.half;
        const left = Math.max(half + 4, Math.min(w - half - 4, x));
        const top = y > h - 98 ? y - 27 : y + 27;
        pin.hidden =
          x < 0 ||
          x > w ||
          y < 0 ||
          y > h ||
          top < 44 ||
          top > h - 58 ||
          used.some(
            (p) =>
              Math.abs(p.left - left) < p.half + half + 4 &&
              Math.abs(p.top - top) < 30,
          );
        if (!pin.hidden) used.push({ left, top, half });
        pin.style.transform = `translate3d(${left}px,${top}px,0) translate(-50%,-50%)`;
        continue;
      }
      pin.hidden = x < 16 || y < 16 || x > w - 16 || y > h - 16;
      pin.style.transform = `translate3d(${x}px,${y}px,0) translate(-50%,-50%)`;
    }
  }
  const [ready, setReady] = useState(false),
    [failed, setFailed] = useState(false);
  const [attempt, retry] = useState(0);
  const map = useRef(),
    retryButton = useRef();
  useLayoutEffect(() => {
    // Only restore keyboard control if the user waited on the map.
    if (attempt && document.activeElement === map.current) {
      const target = failed
        ? retryButton.current
        : ready
          ? canvas.current
          : null;
      target?.focus({ preventScroll: true });
    }
  }, [attempt, ready, failed]);
  useEffect(() => {
    let live = true;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 10000);
    surface(controller.signal)
      .then((points) => {
        if (!live) return;
        atlas.current = mountAtlas(
          canvas.current,
          points,
          (id) => callback.current(id),
          trail || network ? project : undefined,
        );
        setReady(true);
      })
      .catch(() => {
        if (live) setFailed(true);
      })
      .finally(() => clearTimeout(timer));
    return () => {
      live = false;
      clearTimeout(timer);
      controller.abort();
      atlas.current?.dispose();
      atlas.current = null;
    };
  }, [attempt]);
  useLayoutEffect(() => {
    if (ready && options) atlas.current.configure(options);
  }, [ready, options]);
  useLayoutEffect(() => {
    if (ready)
      atlas.current.update(records, active, false, network, options?.age);
  }, [ready, records, active, options?.age]);
  return html`<div class="mx-map" tabindex="-1" ref=${map}>
    ${
      failed
        ? html`<p role="alert">
              ${network ? "Network unavailable. Use the agent picker and lists." : trail ? "Map unavailable. Choose a record from the list below." : "Brain unavailable. Switch to 2D links or choose a record below."}
            </p>
            <div class="mx-controls">
              <button
                ref=${retryButton}
                onClick=${() => {
                  map.current.focus({ preventScroll: true });
                  setFailed(false);
                  retry(attempt + 1);
                }}
              >
                Retry map
              </button>
            </div>`
        : html` <canvas
              tabindex="0"
              ref=${canvas}
              aria-label=${network ? "Agent network. Drag or use arrow keys to rotate. Select a point or use the agent picker." : trail ? "Source map. Drag or use arrow keys to rotate. Select a numbered point or use the source list." : "Memory map. Drag or use arrow keys to rotate. Select a point or use the record list below."}
            ></canvas>
            ${
              (trail || network) &&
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
                      aria-pressed=${n.id === active}
                      aria-label=${n.description}
                      title=${n.description}
                      onFocus=${() => highlight?.(n.id)}
                      onBlur=${() => highlight?.(null)}
                      onPointerEnter=${() => highlight?.(n.id)}
                      onPointerLeave=${() => highlight?.(null)}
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
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                  stroke-width="2" stroke-linecap="round" aria-hidden="true" focusable="false">
                  <path d="M12 5v14M5 12h14" />
                </svg>
              </button>
              <button
                aria-label="Zoom out"
                onClick=${() => atlas.current?.zoomBy(-0.2)}
              >
                <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                  stroke-width="2" stroke-linecap="round" aria-hidden="true" focusable="false">
                  <path d="M5 12h14" />
                </svg>
              </button>
              ${
                pauseRotation &&
                html`<button
                  aria-label="Center selected memory"
                  title="Center selected memory"
                  disabled=${!ready || !active}
                  onClick=${() => {
                    pauseRotation();
                    atlas.current?.center();
                  }}
                >
                  Center
                </button>`
              }
              <button
                onClick=${() => {
                  pauseRotation?.();
                  atlas.current?.reset();
                }}
              >
                Reset view
              </button>
            </div>`
    }
  </div>`;
}

export { Brain };
