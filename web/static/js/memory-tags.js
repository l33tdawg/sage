import { fetchLineage } from "./api.js?v=1";
import { checkTrail } from "./memory-lineage.js?v=1";

const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;
function sameTags(a, b) {
  return a.length === b.length && a.every((t) => b.includes(t));
}
async function readTags(url, id, signal) {
  const res = await fetch(url, { cache: "no-store", signal });
  if (!res.ok) throw Error();
  const data = await res.json();
  if (
    data.memory_id !== id ||
    !Array.isArray(data.tags) ||
    !data.tags.every((t) => typeof t === "string") ||
    new Set(data.tags).size !== data.tags.length
  )
    throw Error();
  return data.tags;
}
function MemoryTags({ record, close }) {
  const dialog = useRef(),
    controller = useRef(),
    changed = useRef(false),
    pending = useRef(false);
  const [original, setOriginal] = useState(null),
    [tags, setTags] = useState([]),
    [input, setInput] = useState(""),
    [error, setError] = useState(""),
    [note, setNote] = useState(""),
    [busy, setBusy] = useState(false);
  const { id } = record,
    url = `/v1/dashboard/memory/${encodeURIComponent(id)}/tags`;
  function beginRequest() {
    controller.current?.abort();
    const c = (controller.current = new AbortController());
    return { c, timeout: setTimeout(() => c.abort(), 20000) };
  }
  async function load() {
    const { c, timeout } = beginRequest();
    setError("");
    setOriginal(null);
    setInput("");
    setNote("");
    try {
      const data = checkTrail(await fetchLineage(id, c.signal), { id }).record;
      if (
        data.status !== "committed" ||
        data.domain !== record.domain ||
        data.author !== (record.agent_is_root ? "CEREBRUM Root" : record.agent)
      )
        throw Error();
      const current = await readTags(url, id, c.signal);
      if (c.signal.aborted) return;
      setOriginal({ data, current });
      setTags(current);
    } catch {
      if (controller.current === c)
        setError(
          "Could not verify this memory and its tags. Check access and try again.",
        );
    } finally {
      clearTimeout(timeout);
    }
  }
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    load();
    return () => {
      controller.current.abort();
      controller.current = null;
      el.close();
    };
  }, []);
  async function save() {
    if (pending.current) return;
    pending.current = true;
    setBusy(true);
    setNote("");
    // Bound the whole save, including read-back: Close and Escape are
    // unavailable until we know the result or can offer a safe reload.
    const { c, timeout } = beginRequest();
    const { signal } = c;
    try {
      changed.current = true;
      const res = await fetch(url, {
        method: "PUT",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          tags,
          expected_tags: original.current,
          content_hash: original.data.content_hash,
        }),
        signal,
      });
      if (res.status === 409) {
        setError(
          "The memory or its tags changed. Reload before editing again.",
        );
        return;
      }
      if (res.status === 403) {
        setError("You don’t have permission to edit these tags.");
        return;
      }
      if (!res.ok) throw Error();
      const result = await res.json();
      if (result.memory_id !== id || result.status !== "updated") throw Error();
      const current = await readTags(url, id, signal);
      if (!sameTags(tags, current)) throw Error();
      setOriginal({ ...original, current });
      setTags(current);
      setNote("Tags saved.");
    } catch {
      if (controller.current === c)
        setError(
          "Could not confirm the save. Reload to check the current tags.",
        );
    } finally {
      clearTimeout(timeout);
      pending.current = false;
      setBusy(false);
    }
  }
  const value = input.trim();
  function edit(next) {
    setTags(next);
    setNote("");
  }
  return html`<dialog
    class="mx-evidence mx-tags"
    ref=${dialog}
    aria-labelledby="mx-tag-title"
    onClose=${() => close(changed.current)}
    onCancel=${(e) => {
      if (pending.current) e.preventDefault();
    }}
  >
    <div class="mx-row">
      <h2 id="mx-tag-title">Edit tags</h2>
      <button disabled=${busy} onClick=${() => dialog.current.close()}>
        Close
      </button>
    </div>
    ${
      error
        ? html`<p role="alert">${error}</p>
            <button onClick=${load}>Reload tags</button>`
        : !original
          ? html`<p role="status">Checking memory and tags…</p>`
          : html` <small
                >${original.data.domain} · Filed by
                ${original.data.author}</small
              >
              <p class="mx-tag-content" tabindex="0">
                ${original.data.content}
              </p>
              <label for="mx-tag-input">Memory tags</label>
              <small
                >Tags help you find this memory. Its committed domain cannot
                change.</small
              >
              <div class="mx-actions">
                ${tags.length ? tags.map((t) => html`<button key=${t} disabled=${busy} aria-label=${"Remove tag " + t} onClick=${() => edit(tags.filter((other) => other !== t))}>${t} <span aria-hidden="true">×</span></button>`) : html`<small>No tags</small>`}
              </div>
              <form
                onSubmit=${(e) => {
                  e.preventDefault();
                  if (value && !tags.includes(value) && !busy) {
                    edit([...tags, value]);
                    setInput("");
                  }
                }}
              >
                <input
                  id="mx-tag-input"
                  placeholder="New tag"
                  disabled=${busy}
                  value=${input}
                  onInput=${(e) => {
                    setInput(e.target.value);
                    setNote("");
                  }}
                />
                <button disabled=${busy || !value || tags.includes(value)}>
                  Add
                </button>
              </form>
              <footer class="mx-row">
                <span role="status"
                  >${busy ? "Saving…" : value && tags.includes(value) ? "Already added" : value ? "Choose Add or press Return." : note || (!sameTags(tags, original.current) ? "Unsaved changes" : "")}</span
                >
                <button
                  class="mx-primary"
                  disabled=${busy || !!value || sameTags(tags, original.current)}
                  onClick=${save}
                >
                  Save tags
                </button>
              </footer>`
    }
  </dialog>`;
}

export { MemoryTags };
