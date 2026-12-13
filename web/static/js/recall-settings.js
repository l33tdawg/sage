import { fetchRecallSettings, saveRecallSettings } from "./api.js?v=2";
const { useState, useRef, useLayoutEffect } = preactHooks;
const html = window.html;

function values(data) {
  const { top_k, min_confidence } = data;
  if (
    data.error ||
    !Number.isInteger(top_k) ||
    top_k < 3 ||
    top_k > 20 ||
    !Number.isInteger(min_confidence) ||
    min_confidence < 50 ||
    min_confidence > 100
  )
    throw Error("Invalid recall defaults");
  return { top_k, min_confidence };
}
const same = (a, b) =>
  a.top_k === b.top_k && a.min_confidence === b.min_confidence;
function preview(floor) {
  const excluded = [
    [60, "inferences"],
    [80, "observations"],
    [95, "facts"],
  ]
    .filter(([score]) => score < floor)
    .map(([score, name]) => name + " at " + score + "%");
  return excluded.length
    ? "Excluded by this minimum: " +
        excluded.join(", ") +
        ". A tag or list lookup can still find them."
    : "Inferences at 60%, observations at 80% and facts at 95% all meet this minimum.";
}

export function RecallSettings() {
  const [saved, setSaved] = useState(null);
  const [draft, setDraft] = useState(null);
  const [busy, setBusy] = useState(true);
  const [message, report] = useState("Loading recall defaults…");
  const current = useRef(null);
  useLayoutEffect(() => {
    sync(false);
    return () => {
      current.current?.abort();
      current.current = null;
    };
  }, []);

  async function sync(write) {
    if (current.current) return;
    const controller = new AbortController();
    current.current = controller;
    const timer = setTimeout(() => controller.abort(), 12000);
    setBusy(true);
    report(write ? "Saving and checking…" : "Loading recall defaults…");
    try {
      if (write) {
        const echo = await saveRecallSettings(
          draft.top_k,
          draft.min_confidence,
          saved,
          controller.signal,
        );
        if (echo.ok !== true || !same(values(echo), draft))
          throw Error("Unexpected response");
      }
      const result = values(await fetchRecallSettings(controller.signal));
      if (current.current !== controller) return;
      if (write && !same(result, draft)) throw Error("Readback mismatch");
      setSaved(result);
      setDraft(result);
      report(write ? "Saved and verified." : "");
    } catch (error) {
      if (current.current !== controller) return;
      setDraft(null);
      setSaved(null);
      report(
        error.status === 409
          ? "Recall defaults changed elsewhere. Reload to review the latest values."
          : write
            ? "Couldn’t verify the save. Reload before making another change."
            : [401, 403].includes(error.status)
              ? "You don’t have access to recall defaults."
              : "Couldn’t load valid recall defaults.",
      );
    } finally {
      clearTimeout(timer);
      if (current.current === controller) {
        current.current = null;
        setBusy(false);
      }
    }
  }
  function slider(key, label, min, max, suffix = "") {
    const text = draft[key] + suffix;
    return html`<label
      ><span>${label}</span><strong>${text}</strong>
      <input
        aria-label=${label}
        type="range"
        min=${min}
        max=${max}
        value=${draft[key]}
        aria-valuetext=${text}
        disabled=${busy}
        onInput=${(e) => {
          setDraft({ ...draft, [key]: e.currentTarget.valueAsNumber });
          report("");
        }}
    /></label>`;
  }
  return html`<div class="recall-editor">
    <h3>Memory Recall</h3>
    <p>
      Defaults for agents using sage_recall and sage_turn on this node. Existing
      sessions may take a minute to pick up changes.
    </p>
    ${
      draft &&
      html`<div class="recall-controls">
          <div>
            ${slider("top_k", "Results per query", 3, 20)}
            <p>
              More results use more of the agent’s context. A reranker can
              change their order.
            </p>
          </div>
          <div>
            ${slider("min_confidence", "Minimum confidence", 50, 100, "%")}
            <p aria-live="polite">${preview(draft.min_confidence)}</p>
          </div>
        </div>
        <button
          class="btn"
          disabled=${busy || same(saved, draft)}
          onClick=${() => sync(true)}
        >
          Save recall defaults
        </button>
        ${
          !same(saved, draft) &&
          html`<button
            class="btn"
            disabled=${busy}
            onClick=${() => {
              setDraft(saved);
              report("");
            }}
          >
            Revert
          </button>`
        }`
    }
    <p role="status">${message}</p>
    ${!draft && !busy && html`<button class="btn" onClick=${() => sync(false)}>Reload recall defaults</button>`}
  </div>`;
}
