import { RecallSettings } from "./recall-settings.js?v=1";
const { useLayoutEffect, useState, useRef } = preactHooks;
const html = window.html;

const paths = {
  node: "health",
  validators: "chain/validators",
  agents: "network/agents",
  stats: "stats",
  links: "federation/connections",
};
const count = (v) =>
  Number.isSafeInteger(v) && v >= 0
    ? v
    : typeof v === "string" &&
        /^\d+$/.test(v) &&
        Number.isSafeInteger(Number(v))
      ? Number(v)
      : null;
const number = (v) => count(v)?.toLocaleString() ?? "—";
const str = (v) => (typeof v === "string" && v.trim() ? v : null);
function rosterTiming(height, committed) {
  const block = count(height);
  if (!block || !committed) return null;
  if (block === committed + 1)
    return "This list is for the next block. It doesn’t show who signed the last one.";
  if (block === committed)
    return "This list shows who could vote on the displayed block, not who signed it.";
  return "The block and validator readings are out of step. Choose Refresh now to compare them.";
}

function compareRoster(target, height) {
  if (!height) return "No validator list height is available to compare.";
  if (height === target) return "This list covers the scheduled block.";
  return BigInt(height) < BigInt(target)
    ? "The list for #" + height + " is from before the scheduled change."
    : "The list for #" + height + " is later. Voting power may have changed again.";
}

function age(ms) {
  if (!Number.isFinite(ms) || ms < 0) return "—";
  const n = Math.floor(ms / 1000);
  if (n >= 86400)
    return Math.floor(n / 86400) + "d " + Math.floor((n % 86400) / 3600) + "h";
  return n < 60
    ? n + "s"
    : n < 3600
      ? Math.floor(n / 60) + "m " + (n % 60) + "s"
      : Math.floor(n / 3600) + "h " + Math.floor((n % 3600) / 60) + "m";
}

// Keep only fields used in this view. In particular, never cache setup
// metadata from the directory or endpoint details from federation.
function project(key, d) {
  if (!d || d.error) throw Error();
  switch (key) {
    case "agents":
      return d.agents
        .map((a) => {
          if (!str(a.agent_id) || count(a.memory_count ?? 0) === null)
            throw Error();
          return {
            id: a.agent_id,
            name: str(a.name) || a.agent_id,
            total: count(a.memory_count ?? 0),
            last: Date.parse(a.last_seen),
          };
        })
        .sort((a, b) => b.total - a.total || (b.last || 0) - (a.last || 0));
    case "links":
      return d.connections.map((c) => {
        if (!str(c.remote_chain_id) || !str(c.status)) throw Error();
        return {
          id: c.remote_chain_id,
          name: str(c.peer_name) || c.remote_chain_id,
          status: c.expired ? "expired" : c.status,
        };
      });
    case "validators": {
      const size = count(d.count);
      const positive = (value) =>
        typeof value === "string" && /^[1-9]\d{0,18}$/.test(value);
      if (
        !size ||
        size > 5000 ||
        !Array.isArray(d.validators) ||
        d.validators.length !== size ||
        (d.block_height && !positive(d.block_height))
      )
        throw Error();
      let total = 0n;
      const ids = new Set();
      const rows = d.validators.map(({ agent_id: id, voting_power: power }) => {
        if (
          typeof id !== "string" ||
          !/^[0-9a-f]{64}$/.test(id) ||
          ids.has(id) ||
          !positive(power)
        )
          throw Error();
        ids.add(id);
        total += BigInt(power);
        return { id, power };
      });
      if (total.toString() !== d.total_voting_power) throw Error();
      return {
        count: size,
        power: d.total_voting_power,
        height: d.block_height,
        rows,
      };
    }
    case "stats":
      if (count(d.total_memories) === null) throw Error();
      return {
        total: d.total_memories,
        partial: d.projection?.partial === true,
      };
    case "node": {
      if (d.sage !== "running") throw Error();
      const c = d.chain || {},
        e = d.embedder || {};
      return {
        version: str(d.version),
        uptime: str(d.uptime),
        chain: str(c.chain_id),
        name: str(c.moniker),
        height: count(c.block_height),
        block:
          count(c.block_height) > 0 &&
          str(c.block_time) &&
          !c.block_time.startsWith("0001-")
            ? Date.parse(c.block_time)
            : NaN,
        pending: count(c.mempool_txs),
        peers: count(c.peers),
        sync: typeof c.catching_up === "boolean" ? !c.catching_up : null,
        protocol: count(c.app_version),
        hash: str(c.app_hash),
        provider: str(e.provider),
        model: str(e.model),
        online: typeof e.online === "boolean" ? e.online : null,
        dimensions: count(e.dimension),
        reranker:
          e.reranker?.enabled === true
            ? str(e.reranker.model) || "Enabled"
            : e.reranker?.enabled === false
              ? "Off"
              : null,
      };
    }
  }
}

// Each feed owns its deadline and next poll. Slow sources cannot block
// healthy ones, or race a replacement request after refresh or withdrawal.
function useReadings(sse, close) {
  const [data, set] = useState({});
  const [refresh, reload] = useState(0);
  useLayoutEffect(() => {
    let active = true;
    const controllers = new Map(),
      timers = new Map();
    async function read(key) {
      const controller = new AbortController();
      controllers.set(key, controller);
      const deadline = setTimeout(() => controller.abort(), 10000);
      let reading;
      try {
        const response = await fetch("/v1/dashboard/" + paths[key], {
          signal: controller.signal,
          cache: "no-store",
          redirect: "error",
        });
        if (key === "links" && response.status === 501)
          reading = { disabled: true };
        else if (response.status === 401 || response.status === 403)
          reading = { error: "Access denied" };
        else {
          if (!response.ok) throw Error();
          reading = {
            value: project(key, await response.json()),
            at: Date.now(),
          };
        }
      } catch {
        reading = { error: "Unavailable" };
      } finally {
        clearTimeout(deadline);
      }
      if (!active || controllers.get(key) !== controller) return;
      controllers.delete(key);
      set((last) => {
        const old = last[key]?.value,
          next = reading.value;
        if (
          key === "node" &&
          old?.chain &&
          next?.chain === old.chain &&
          old.height != null &&
          next.height != null
        ) {
          if (next.height > old.height && next.block > old.block)
            next.rate =
              (next.block - old.block) / (next.height - old.height) / 1000;
          if (next.height === old.height && next.block === old.block)
            next.rate = old.rate;
        }
        return { ...last, [key]: reading };
      });
      timers.set(
        key,
        setTimeout(() => read(key), 3000),
      );
    }
    function pause() {
      timers.forEach((t) => clearTimeout(t));
      timers.clear();
      controllers.forEach((c) => c.abort());
      controllers.clear();
    }
    function start() {
      pause();
      set({});
      if (!document.hidden) Object.keys(paths).forEach(read);
    }
    start();
    document.addEventListener("visibilitychange", start);
    const off = ["access", "recovery", "forget"].map((name) =>
      sse?.on(name, close),
    );
    return () => {
      active = false;
      pause();
      off.forEach((f) => f?.());
      document.removeEventListener("visibilitychange", start);
    };
  }, [refresh, sse]);
  return [data, () => reload((v) => v + 1)];
}

function metrics(rows) {
  return html`<dl>
    ${rows.map(
      ([label, value]) =>
        html`<div>
          <dt>${label}</dt>
          <dd>${value ?? "—"}</dd>
        </div>`,
    )}
  </dl>`;
}
function missing(r) {
  return r?.error || "Checking…";
}
function uptime(raw, elapsed) {
  if (!raw || !/^([0-9]+h)?([0-9]+m)?([0-9.]+s)?$/.test(raw)) return raw || "—";
  const [, h, m, s] = raw.match(/^(?:(\d+)h)?(?:(\d+)m)?([\d.]+)?s?$/);
  return age(
    (Number(h || 0) * 3600 + Number(m || 0) * 60 + Number(s || 0)) * 1000 +
      elapsed,
  );
}

function ValidatorChanges({ height }) {
  const before = String(BigInt(height) - 1n);
  const [result, set] = useState(null);
  const pending = useRef(null);
  useLayoutEffect(() => () => {
    pending.current?.abort();
    pending.current = null;
  }, []);
  async function compare() {
    pending.current?.abort();
    const controller = new AbortController();
    pending.current = controller;
    const deadline = setTimeout(() => controller.abort(), 10000);
    set({ loading: true });
    async function snapshot(at) {
      const response = await fetch("/v1/dashboard/chain/validators?height=" + at, {
        signal: controller.signal, cache: "no-store", redirect: "error",
      });
      if (!response.ok) throw Error();
      const data = project("validators", await response.json());
      if (data.height !== at) throw Error();
      return new Map(data.rows.map(row => [row.id, row.power]));
    }
    try {
      const [old, next] = await Promise.all([snapshot(before), snapshot(height)]);
      if (controller.signal.aborted) throw Error();
      const rows = [];
      for (const id of new Set([...old.keys(), ...next.keys()])) {
        if (old.get(id) === next.get(id)) continue;
        const change = !old.has(id) ? "Added" : !next.has(id) ? "Removed" : "Voting power";
        rows.push({ id, change: change + " · " + (old.get(id) || "Not listed") + " → " +
          (next.get(id) || "Not listed") });
      }
      set({ rows });
    } catch {
      controller.abort();
      if (pending.current === controller) set({ unavailable: true });
    } finally {
      clearTimeout(deadline);
    }
  }
  return html`<div class="nh-changes">
    <button onClick=${compare}>Compare voting power · #${before} and #${height}</button>
    <p role="status">${!result ? "Check which validators joined, left or changed voting power."
      : result.loading ? "Checking both validator lists…"
      : result.unavailable ? "Couldn’t verify both lists. This SAGE may not have both heights available."
      : result.rows.length ? "Changes between these lists: " + result.rows.length + ". This includes all changes at this height. The lists do not show who signed."
      : "The same validators had the same voting power at both heights."}</p>
    ${result?.rows?.length > 0 && html`<${ValidatorList} rows=${result.rows} changes />`}
  </div>`;
}

function ValidatorList({ rows, changes }) {
  const [query, search] = useState("");
  const [limit, show] = useState(20);
  const term = query.trim().toLowerCase();
  const matches = term ? rows.filter((row) => row.id.includes(term)) : rows;
  return html`<details class="nh-validators">
    <summary>${changes ? "Inspect changes" : "Inspect validators"}</summary>
    <label
      >${changes ? "Find a changed validator by ID" : "Find a validator by ID"}
      <input
        type="search"
        value=${query}
        spellcheck="false"
        onInput=${(e) => {
          search(e.target.value);
          show(20);
        }}
      />
    </label>
    <small aria-live="polite"
      >${matches.length ? "Showing " + Math.min(limit, matches.length) + " of " + matches.length : "No matching validators"}</small
    >
    <ul>
      ${matches.slice(0, limit).map((row) => html`<li key=${row.id}><code>${row.id}</code><small>${row.change || "Voting power · " + row.power}</small></li>`)}
    </ul>
    ${matches.length > limit && html`<button onClick=${() => show(limit + 20)}>Show more validators</button>`}
  </details>`;
}

export function NodeHealth({
  targetHeight,
  sse,
  close,
  overview,
  setup,
  cleanup: Cleanup,
  maintenance,
}) {
  const dialog = useRef();
  const [cleanup, showCleanup] = useState(false);
  const [recall, showRecall] = useState(false);
  const [now, tick] = useState(Date.now());
  const [readings, reload] = useReadings(sse, close);
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    const timer = setInterval(() => tick(Date.now()), 1000);
    return () => {
      clearInterval(timer);
      el.close();
    };
  }, []);
  // Hide readings once two polling intervals have passed without an update.
  const overdue = (r) => r?.at && now - r.at > 6500;
  const pending = Object.values(readings).some(overdue);
  function fresh(r) {
    return overdue(r) ? { error: "Update overdue" } : r;
  }
  const { node, agents, validators, links, stats } = Object.fromEntries(
    Object.entries(readings).map(([k, v]) => [k, fresh(v)]),
  );
  const n = node?.value,
    v = validators?.value,
    roster = agents?.value,
    peers = links?.value;
  const timing = rosterTiming(v?.height, n?.height);
  const elapsed = now - n?.block;
  const idle = elapsed > 30000 && n?.pending === 0 && n.sync === true;
  const issue =
    n?.sync === false
      ? "Catching up"
      : n?.pending > 50
        ? "Transaction backlog"
        : elapsed > 30000 && n?.pending > 0
          ? "Waiting for a block"
          : null;
  const verified =
    n?.chain &&
    n.height != null &&
    n.pending != null &&
    n.sync != null &&
    Number.isFinite(elapsed) &&
    elapsed >= -5000;
  const limited = ["hash", "none"].includes(n?.provider);
  const offline = n?.provider && !limited && n.online === false;
  const status = !n
    ? missing(node)
    : issue ||
      (offline
        ? "Embedding provider offline"
        : validators?.error
          ? "Validator check unavailable"
          : !verified || !v || !n.provider || n.online == null
            ? "Partial health data"
            : "Node healthy");
  const online = roster?.filter((a) => now - a.last < 300000).length;
  const away = roster?.filter(
    (a) => !Number.isFinite(a.last) || now - a.last > 3600000,
  ).length;
  const active = peers?.filter((c) => c.status === "active").length;
  return html`<dialog
    ref=${dialog}
    class="mx-health"
    aria-labelledby="node-heading"
    onCancel=${(e) => {
      e.preventDefault();
      close();
    }}
  >
    <header>
      <h2 id="node-heading">Node health</h2>
      <button onClick=${reload}>Refresh now</button>
      <button onClick=${close}>Close</button>
    </header>
    ${targetHeight && html`<p role="status">
      Validator change scheduled for #${targetHeight}.
      ${v ? compareRoster(targetHeight, v.height) : missing(validators)}
      ${v && "See Quorum and nodes below for voting power."}
    </p>`}
    ${targetHeight && v && html`<${ValidatorChanges} key=${targetHeight} height=${targetHeight} />`}
    <div class="nh-summary" data-tone=${status === "Node healthy" ? "healthy" : !n || status === "Partial health data" ? "neutral" : "degraded"}>
      <div>
        <strong role="status">${status}</strong>
        <p>
          ${[n?.name, n?.chain, n?.version && "SAGE " + n.version].filter(Boolean).join(" · ")}
        </p>
      </div>
      <small
        >${pending ? "Some updates overdue" : "Checks every 3 seconds"}${node?.at ? " · " + new Date(node.at).toLocaleTimeString() : ""}</small
      >
    </div>
    <div class="nh-grid">
      <section class="nh-chain">
        <h3>Chain health</h3>
        ${
          n
            ? html`${metrics([
                ["Block height", number(n.height)],
                ["Last block age", age(elapsed)],
                [
                  "Sync state",
                  n.sync === null ? null : n.sync ? "In sync" : "Catching up",
                ],
                ["Pending transactions", number(n.pending)],
                [
                  "Time per block",
                  idle ? "Idle" : n.rate ? n.rate.toFixed(1) + "s" : null,
                ],
                ["Node uptime", uptime(n.uptime, Math.max(0, now - node.at))],
                ["App protocol", n.protocol ? "v" + n.protocol : null],
                [
                  "State fingerprint",
                  n.hash &&
                    html`<details>
                      <summary>${n.hash.slice(0, 10)}…</summary>
                      ${n.hash}
                    </details>`,
                ],
              ])}
              ${idle && html`<p>No pending transactions. An idle chain can go without new blocks.</p>`}
              ${n.protocol > 0 && n.protocol < 15 && html`<p>Protocol predates the v11 baseline.</p>`}`
            : html`<p>${missing(node)}</p>`
        }
      </section>

      <section>
        <h3>Quorum and nodes</h3>
        ${
          v
            ? html`${metrics([
                  ["Validators", number(v.count)],
                  ["Total voting power", v.power],
                  ["Validator set height", v.height || null],
                  ["Connected peers", number(n?.peers)],
                ])}
                <p>
                  ${v.count === 1 && n?.peers === 0 ? "Single node. No peers required." : "Validator counts alone do not confirm a live quorum."}
                </p>
                ${timing && html`<p>${timing}</p>`}
                <details>
                  <summary>When does voting power change?</summary>
                  <p>
                    A proposal or vote alone doesn’t change this list. A validator
                    change takes effect two blocks after the chain executes it.
                  </p>
                </details>
                <${ValidatorList} rows=${v.rows} />`
            : html`<p>${missing(validators)}</p>`
        }
      </section>
      <section>
        <h3>Embeddings</h3>
        ${
          n
            ? html`${metrics([
                [
                  "Provider",
                  n.provider === "ollama"
                    ? "Ollama"
                    : n.provider === "hash"
                      ? "Hash"
                      : n.provider === "none"
                        ? "None"
                        : n.provider,
                ],
                [
                  "Runtime",
                  n.provider === "none"
                    ? "Not configured"
                    : n.online == null
                      ? null
                      : n.online
                        ? "Online"
                        : "Offline",
                ],
                ["Model", n.model],
                ["Dimensions", n.dimensions || null],
                ["Reranker configuration", n.reranker],
              ])}
              ${
                limited
                  ? html`<p>
                        Keyword only. Set up embeddings for semantic search.
                      </p>
                      <button onClick=${() => setup("embed")}>
                        Turn on smart memory
                      </button>`
                  : n.provider &&
                    n.reranker === "Off" &&
                    html`<button onClick=${() => setup("rank")}>
                      Set up the reranker
                    </button>`
              }`
            : html`<p>${missing(node)}</p>`
        }
      </section>
      <section>
        <h3>Agents</h3>
        ${metrics([
          [
            stats?.value?.partial
              ? "Visible memories · partial"
              : "Stored memories",
            stats?.value ? number(stats.value.total) : missing(stats),
          ],
          ["Registered", roster?.length ?? missing(agents)],
          ["Seen within 5 min", online],
          ["Over 1 h or never", away],
        ])}
        ${
          roster?.length
            ? html`<h4>Most memories · top five</h4>
                <ol>
                  ${roster.slice(0, 5).map((a) => html`<li><span>${a.name}</span><small>${number(a.total)} · ${Number.isFinite(a.last) ? age(Math.max(0, now - a.last)) + " ago" : "Never seen"}</small></li>`)}
                </ol>`
            : roster && html`<p>No agents registered.</p>`
        }
      </section>
      <section>
        <h3>Federation</h3>
        ${
          peers
            ? html`${metrics([
                ["Linked nodes", peers.length],
                ["Active agreements", active],
              ])}
              ${
                peers.length
                  ? html`<ul>
                        ${peers.map((c) => html`<li><span>${c.name}</span><small>${c.status}</small></li>`)}
                      </ul>
                      <p>
                        Agreement status does not indicate reachability or the
                        last exchange.
                      </p>`
                  : html`<p>No federated nodes.</p>`
              }`
            : html`<p>
                ${links?.disabled ? "Federation is off." : missing(links)}
              </p>`
        }
      </section>
      <section class="nh-recall">
        <details onToggle=${(e) => showRecall(e.currentTarget.open)}>
          <summary>Recall defaults</summary>
          ${recall && html`<${RecallSettings} />`}
        </details>
      </section>
      <section class="nh-recall">
        <details onToggle=${(e) => showCleanup(e.currentTarget.open)}>
          <summary>Memory cleanup</summary>
          ${cleanup && html`<${Cleanup} previewOnly maintenance=${maintenance} />`}
        </details>
      </section>
    </div>
    <footer><button onClick=${overview}>Open full Overview</button></footer>
  </dialog>`;
}
