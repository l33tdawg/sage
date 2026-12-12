import { swatch } from "./map-display.js?v=1";
import { buildBrainDomainInventory } from "./domain-inventory.js?v=2";
import {
  fedConnections,
  fedShareableDomains,
  fedPermissionsGet,
  fedSyncGet,
} from "./api.js?v=1";
const { useLayoutEffect, useMemo, useRef, useState } = preactHooks;
const html = window.html;

// Counts are the operator's non-deprecated projection, not a count of
// committed points on this map. Never infer names from activity alone.
function domainIndex(payload, entries) {
  const local = new Map();
  const counts = payload.domain_counts;
  const aggregate =
    !!counts && typeof counts === "object" && !Array.isArray(counts);
  if (aggregate) {
    for (const [name, count] of Object.entries(counts)) {
      if (!name.trim() || !Number.isSafeInteger(count) || count < 1) continue;
      const stamp = payload.domain_last?.[name];
      const latest = typeof stamp === "string" ? Date.parse(stamp) : NaN;
      local.set(name, {
        name,
        count,
        loaded: 0,
        latest: Number.isFinite(latest) ? latest : null,
      });
    }
  }
  for (const n of entries) {
    if (!n.domain) continue;
    const row = local.get(n.domain) ?? {
      name: n.domain,
      loaded: 0,
      latest: null,
    };
    row.loaded++;
    if (row.count == null && n.time != null)
      row.latest = Math.max(row.latest ?? -Infinity, n.time);
    local.set(n.domain, row);
  }
  const rows = [...local.values()].sort(
    (a, b) =>
      (b.latest ?? -Infinity) - (a.latest ?? -Infinity) ||
      a.name.localeCompare(b.name),
  );
  // The total is a separate operator aggregate. Never substitute the
  // loaded window, or sum up domain rows to invent a missing node total.
  const total =
    aggregate &&
    Number.isSafeInteger(payload.total) &&
    payload.total >= entries.length &&
    rows.every((row) => row.count >= row.loaded) &&
    rows.reduce((sum, row) => sum + row.count, 0) === payload.total
      ? payload.total
      : null;
  return { rows, aggregate, total };
}

async function sharing(signal) {
  const options = { signal, cache: "no-store" };
  const [catalogue, connections] = await Promise.allSettled([
    fedShareableDomains(options),
    fedConnections(options),
  ]);
  if (signal.aborted) return;
  const peers = connections.value?.connections;
  const active = Array.isArray(peers)
    ? peers.filter(
        (c) =>
          c?.status === "active" && c.expired !== true && c.remote_chain_id,
      )
    : [];
  const states = await Promise.all(
    active.map(async (c) => {
      const id = c.remote_chain_id;
      const [permissions, sync] = await Promise.allSettled([
        fedPermissionsGet(id, true, options),
        fedSyncGet(id, options),
      ]);
      return [id, { permissions: permissions.value, sync: sync.value }];
    }),
  );
  const inventory = buildBrainDomainInventory({
    localCatalogue: catalogue.value,
    // Only active peers were queried. Historical names also label retained copies.
    connections: peers,
    peerStates: Object.fromEntries(states),
  });
  return {
    ...inventory,
    peerError: !Array.isArray(peers),
    copyError: !Array.isArray(catalogue.value?.domains),
    copies: new Map(
      inventory.localDomains.map((row) => [row.domain, row.copySources]),
    ),
  };
}

function DomainBrowser({ colors, snapshot, choose, close }) {
  const { rows, aggregate } = snapshot.domains;
  const dialog = useRef(),
    search = useRef();
  const [query, filter] = useState(""),
    [limit, show] = useState(30);
  const [remote, setRemote] = useState(null);
  const [attempt, check] = useState(0);
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    search.current.focus();
    return () => {
      if (el.open) el.close();
    };
  }, []);
  useLayoutEffect(() => {
    if (!attempt || !aggregate) return;
    const controller = new AbortController();
    const { signal } = controller;
    const timeout = setTimeout(() => {
      controller.abort();
      setRemote(false);
    }, 15000);
    sharing(signal)
      .then((data) => {
        if (!signal.aborted) setRemote(data);
      })
      .catch(() => {
        if (!signal.aborted) setRemote(false);
      })
      .finally(() => clearTimeout(timeout));
    return () => {
      clearTimeout(timeout);
      controller.abort();
    };
  }, [attempt, aggregate]);
  // Never carry peer labels across a changed projection or leave a
  // previous permission read displayed indefinitely.
  useLayoutEffect(() => {
    function reset() {
      setRemote(null);
      check(0);
    }
    reset();
    document.addEventListener("visibilitychange", reset);
    return () => document.removeEventListener("visibilitychange", reset);
  }, [snapshot]);
  useLayoutEffect(() => {
    if (!remote) return;
    const timer = setTimeout(() => {
      setRemote(null);
      check(0);
    }, 30000);
    return () => clearTimeout(timer);
  }, [remote]);
  const needle = query.trim().toLowerCase();
  const inactive =
    remote?.inactiveSubscriptions?.filter((row) =>
      row.domain.toLowerCase().includes(needle),
    ) || [];
  const matches = useMemo(
    () => rows.filter((row) => row.name.toLowerCase().includes(needle)),
    [rows, needle],
  );
  const shared =
    remote?.sharedDomains?.filter((row) =>
      row.domain.toLowerCase().includes(needle),
    ) || [];
  return html`<dialog
    class="mx-domains"
    ref=${dialog}
    onCancel=${(e) => {
      e.preventDefault();
      close();
    }}
    aria-labelledby="mx-domains-title"
  >
    <div class="mx-row">
      <h2 id="mx-domains-title">Browse domains</h2>
      <button onClick=${close}>Close</button>
    </div>
    <p>
      ${aggregate ? "Node counts include visible, non-deprecated records. Loaded counts include only committed memories in the current map before filters." : "Only domains in the loaded map are available. Node totals aren’t available."}
    </p>
    ${snapshot.stale && html`<p role="status">Cached map. New copies may not appear in these counts yet.</p>`}
    ${snapshot.partial && html`<p role="status">The node has only verified part of its history. Counts may be incomplete.</p>`}
    <input
      ref=${search}
      type="search"
      aria-label="Filter domains"
      placeholder="Filter domains by name"
      value=${query}
      onInput=${(e) => {
        filter(e.target.value);
        show(30);
      }}
    />
    <section>
      <h3>Local domains · ${matches.length}</h3>
      <small
        >Most recent first. Choose a domain to load its committed memories. Your
        date and hour filters carry over.</small
      >
      <div class="mx-domain-list">
        ${matches.slice(0, limit).map(
          ({ name, count, loaded, latest }) =>
            html`<button key=${name} onClick=${() => choose(name)}>
              <span
                >${colors && swatch(name)}<strong>${name}</strong>
                ${latest != null && html`<small>${count == null ? "Latest loaded" : "Last activity"} · ${new Date(latest).toLocaleString()}</small>`}
                ${remote?.copies?.get(name)?.map((source) => html`<small>Includes copies from ${source.peerName} · ${source.memoryCount}</small>`)}</span
              >
              <span
                >${count != null && html`<b>${count.toLocaleString()} on node</b>`}<small
                  >${loaded} loaded</small
                ></span
              >
            </button>`,
        )}
      </div>
      ${matches.length > limit && html`<button onClick=${() => show(limit + 30)}>Show more domains</button>`}
      ${!matches.length && html`<p>No matching local domains.</p>`}
    </section>

    ${
      aggregate &&
      html`<section>
        <h3>Shared domains</h3>
        <small
          >Check other nodes’ permissions and the origin of local copies. Shared
          domains don’t add points to this map.</small
        >
        <button
          disabled=${attempt > 0 && remote === null}
          onClick=${() => {
            setRemote(null);
            check(attempt + 1);
          }}
        >
          ${attempt === 0 ? "Check sharing" : remote === null ? "Checking sharing…" : "Refresh sharing"}
        </button>
        ${remote === false && html`<p role="alert">Sharing information unavailable.</p>`}
        ${
          remote &&
          html` ${remote.copyError && html`<p>Local copy sources unavailable.</p>`}
          ${
            remote.peerError
              ? html`<p>Shared domains unavailable.</p>`
              : html` ${inactive.map((s) => html`<div class="mx-domain-peer"><strong>${s.domain}</strong><small>${s.peerName} · ${s.paused ? "Sharing paused · Subscription saved" : "Copy no longer offered · Subscription saved"}</small></div>`)}
                ${!shared.length && !inactive.length && !remote.unavailablePeers.length && html`<p>No matching shared domains.</p>`}
                ${shared.map(
                  (row) =>
                    html`<div class="mx-domain-peer">
                      <strong>${row.domain}</strong>
                      ${row.sources.map((s) => html`<small>${s.peerName} · ${s.lastKnown ? "Last-known copy route" : s.copy ? "Read and copy" : "Read"}${s.paused ? " · Paused" : ""}${s.savedHere ? " · Subscribed" : ""}</small>`)}
                    </div>`,
                )}
                ${remote.unavailablePeers.map((peer) => html`<p>${peer.peerName} · Couldn’t verify permissions.</p>`)}`
          }`
        }
      </section>`
    }
  </dialog>`;
}
export { domainIndex, DomainBrowser };
