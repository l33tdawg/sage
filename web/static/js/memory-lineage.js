import { fetchLineage } from "./api.js?v=1";

const { useEffect, useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

function validRecord(n) {
  return (
    n &&
    typeof n.id === "string" &&
    !!n.id &&
    typeof n.content === "string" &&
    typeof n.author === "string" &&
    typeof n.domain === "string" &&
    ["committed", "challenged"].includes(n.status) &&
    /^[0-9a-f]{64}$/.test(n.content_hash)
  );
}
function checkTrail(data, target) {
  if (
    !data ||
    !validRecord(data.record) ||
    data.record.id !== target.id ||
    !data.chain_id ||
    (target.chain && target.chain !== data.chain_id) ||
    (target.hash && target.hash !== data.record.content_hash) ||
    !Array.isArray(data.signers) ||
    !data.signers.every((id) => typeof id === "string") ||
    ![data.sources, data.derivatives].every(
      (list) => Array.isArray(list) && list.every(validRecord),
    )
  )
    throw Error("Source trail unavailable");
  return data;
}
function Status({ item }) {
  return html`<span
    class=${item.status === "challenged" ? "mx-disputed" : "mx-committed"}
    >${item.status === "challenged" ? "Challenged" : "Committed"}</span
  >`;
}
function Connections({ title, items, follow }) {
  return html`<section>
    <h3>${title}</h3>
    ${
      items.length
        ? items.map(
            (item) =>
              html`<button
                class="mx-item"
                key=${item.id}
                onClick=${() => follow(item)}
              >
                <small><${Status} item=${item} /> · ${item.domain}</small>
                <span>${item.content || "Hash-only record"}</span>
                <small>${item.author || "Author unavailable"} →</small>
              </button>`,
          )
        : html`<small>None visible in this view.</small>`
    }
  </section>`;
}
function TrailBody({ data, follow }) {
  const { record: n, signers, sources, derivatives } = data;
  return html`<div class="mx-trail-grid">
    <section>
      <div><${Status} item=${n} /> · ${n.domain}</div>
      ${n.status === "challenged" && html`<p>This record is disputed. Review its sources before relying on it.</p>`}
      <p class="mx-full-record">
        ${n.content || "Only the content hash is recorded."}
      </p>
      <dl>
        <dt>Filed by</dt>
        <dd>${n.author || "Not recorded"}</dd>
        <dt>Created</dt>
        <dd>${new Date(n.created_at).toLocaleString()}</dd>
      </dl>
      <h3>Signing identities</h3>
      ${
        signers.length
          ? html`<ul>
              ${signers.map((id) => html`<li>${id}</li>`)}
            </ul>`
          : html`<small>No creation-time signer list available.</small>`
      }
      <details>
        <summary>Record ID and content hash</summary>
        <dl>
          <dt>Chain</dt>
          <dd>${data.chain_id}</dd>
          <dt>Memory ID</dt>
          <dd>${n.id}</dd>
          <dt>SHA-256</dt>
          <dd><code>${n.content_hash}</code></dd>
        </dl>
      </details>
    </section>
    <div class="mx-branches">
      <${Connections}
        title="Declared sources"
        items=${sources}
        follow=${follow}
      />
      <${Connections}
        title="Derived from this record"
        items=${derivatives}
        follow=${follow}
      />
      <small
        >Only visible records with matching source hashes are shown. Reverse
        lookup checks up to ${data.child_window} entries.</small
      >
    </div>
  </div>`;
}

// History holds identifiers only. Re-read on every step, even Back, so a
// previous response cannot restore a source that is no longer visible.
function SourceTrail({ record, close }) {
  const dialog = useRef(),
    title = useRef();
  const [path, setPath] = useState([{ id: record.id }]);
  const [state, setState] = useState({ loading: true });
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => el.close();
  }, []);
  useEffect(() => {
    let live = true;
    const controller = new AbortController();
    const target = path.at(-1);
    fetchLineage(target.id, controller.signal)
      .then((result) => checkTrail(result, target))
      .then((data) => {
        if (live) setState({ data });
      })
      .catch(() => {
        if (live) setState({ error: true });
      });
    return () => {
      live = false;
      controller.abort();
    };
  }, [path]);
  function move(next) {
    setState({ loading: true });
    setPath(next);
    dialog.current.scrollTop = 0;
    title.current.focus();
  }
  function pin(n) {
    return { id: n.id, chain: state.data.chain_id, hash: n.content_hash };
  }
  function follow(n) {
    const next = path.slice(0, -1);
    next.push(pin(state.data.record), pin(n));
    move(next);
  }
  return html`<dialog
    class="mx-evidence mx-trail"
    aria-labelledby="mx-source-title"
    ref=${dialog}
    onClose=${close}
  >
    <div class="mx-row">
      <h2 tabindex="-1" id="mx-source-title" ref=${title}>Source trail</h2>
      <div class="mx-actions">
        ${path.length > 1 && html`<button onClick=${() => move(path.slice(0, -1))}>Back</button>`}
        <button
          onClick=${() => move(state.data ? [...path.slice(0, -1), pin(state.data.record)] : [...path])}
          disabled=${state.loading}
        >
          Refresh
        </button>
        <button onClick=${() => dialog.current.close()}>Close</button>
      </div>
    </div>
    <small
      >Each step checks the local ledger. A declared source records what was
      cited, not whether the conclusion is correct.</small
    >
    ${state.loading ? html`<p role="status">Checking source records…</p>` : state.error ? html`<p role="alert">Couldn’t verify this source trail. Check dashboard access and whether this node supports source records.</p>` : html`<${TrailBody} data=${state.data} follow=${follow} />`}
  </dialog>`;
}

export { SourceTrail };
