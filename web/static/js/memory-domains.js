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

// These are saved offers from this node, not a prediction of whether
// another node can retrieve a particular record or has kept a copy.
function outgoingOffer(peer, policy) {
  const id = peer.remote_chain_id;
  const network = { id, name: peer.peer_name || id };
  if (
    policy?.remote_chain_id !== id ||
    typeof policy.local_paused !== "boolean" ||
    typeof policy.copy_alignment_pending !== "boolean" ||
    !Array.isArray(policy.local_permissions) ||
    !policy.local_permissions.every(
      (r) =>
        typeof r?.domain === "string" &&
        r.domain.trim() &&
        r.read === true &&
        typeof r.copy === "boolean" &&
        r.write === false,
    )
  )
    return network;
  return {
    ...network,
    paused: policy.local_paused || peer.sharing_paused === true,
    pending: policy.copy_alignment_pending,
    grants: policy.local_permissions,
  };
}

// undefined means the local check was unavailable, null a verified non-match.
function agentRule(review, peer, topic) {
  if (
    review?.topic !== topic ||
    !peer.peer_agent_id ||
    review.operator !== peer.peer_agent_id
  )
    return undefined;
  const rule = review.rule;
  if (rule === null) return null;
  if (
    typeof rule?.owner_agent_id !== "string" ||
    !/^[a-f0-9]{64}$/.test(rule.owner_agent_id) ||
    !Number.isInteger(rule.max_classification) ||
    rule.max_classification < 0 ||
    rule.max_classification > 4
  )
    return undefined;
  return {
    owner: rule.owner_agent_id,
    name: typeof rule.owner_name === "string" ? rule.owner_name.trim() : "",
    level: rule.max_classification,
    revision: Number.isSafeInteger(rule.revision) && rule.revision > 0 ? rule.revision : null,
  };
}

// Recheck just the selected connection. Do not use the messaging directory:
// its bounded contact sample isn't the complete set of owned topics.
export async function ownerScope(target, signal) {
  const { local, id, operator, role, topic, owner, revision, level, version } = target;
  const options = { signal, cache: "no-store" };
  const result = await fedConnections(options);
  const peers = result?.connections?.filter((p) => p.remote_chain_id === id);
  const peer = peers?.[0];
  if (
    result?.local_chain_id !== local || peers?.length !== 1 ||
    peer.status !== "active" || peer.expired !== false ||
    peer.peer_agent_id !== operator || peer.local_role !== role ||
    typeof peer.sharing_paused !== "boolean"
  ) throw Error("Connection changed");
  const policy = await fedPermissionsGet(id, false, {
    ...options,
    headers: {
      "X-SAGE-Local-Topic": encodeURIComponent(topic),
      "X-SAGE-Review-Owner": owner,
    },
  });
  const report = outgoingOffer(peer, policy);
  const review = policy.local_agent_review;
  const rule = agentRule(review, peer, topic);
  const validList = (items) => Array.isArray(items) &&
    items.every((v) => typeof v === "string" && v.trim() && v !== "*") &&
    new Set(items).size === items.length;
  const covers = (parent, child) => parent === child || child.startsWith(parent + ".");
  if (
    !report.grants || policy.local_legacy !== false ||
    !version || policy.sharing_version !== version ||
    !rule || rule.owner !== owner || rule.level !== level ||
    !revision || rule.revision !== revision ||
    !validList(review.owned_topics) || !validList(review.exclusions) ||
    !review.owned_topics.some((d) => covers(d, topic)) ||
    review.exclusions.some((d) => covers(d, topic) || covers(topic, d))
  ) throw Error("Owner sharing changed");
  return {
    ...report, rule,
    topics: review.owned_topics,
    exclusions: review.exclusions,
    remaining: report.grants.filter(({ domain }) => domain === "*" || covers(domain, topic)),
  };
}

// Source trail checks local settings only. A filter match in Browse domains
// is not enough here: the rule must cover this exact topic.
export async function topicOffers(chain, topic, signal) {
  const options = { signal, cache: "no-store" };
  const result = await fedConnections(options);
  if (result?.local_chain_id !== chain || !Array.isArray(result.connections))
    throw Error("Connections unavailable");
  const seen = new Set();
  const peers = result.connections.filter((peer) => {
    const id = peer?.remote_chain_id;
    if (
      typeof id !== "string" ||
      !id.trim() ||
      id === chain ||
      seen.has(id) ||
      typeof peer.status !== "string" ||
      !peer.status ||
      typeof peer.expired !== "boolean" ||
      typeof peer.sharing_paused !== "boolean" ||
      (peer.peer_name != null && typeof peer.peer_name !== "string")
    )
      throw Error("Invalid connection");
    seen.add(id);
    return peer.status === "active" && !peer.expired;
  });
  const reports = [];
  // Bound concurrent local reads on nodes with many connections.
  for (let i = 0; i < peers.length; i += 4) {
    signal.throwIfAborted();
    const batch = await Promise.all(
      peers.slice(i, i + 4).map(async (peer) => {
        const policy = await fedPermissionsGet(
          peer.remote_chain_id,
          false,
          { ...options, headers: { "X-SAGE-Local-Topic": encodeURIComponent(topic) } },
        );
        const report = outgoingOffer(peer, policy);
        if (!report.grants || typeof policy.local_legacy !== "boolean")
          throw Error("Rules unavailable");
        return {
          ...report,
          operator: peer.peer_agent_id,
          role: peer.local_role,
          agentRule: agentRule(policy.local_agent_review, peer, topic),
          version: typeof policy.sharing_version === "string" ? policy.sharing_version.trim() : "",
          legacy: policy.local_legacy,
          grants: report.grants.filter(
            ({ domain }) =>
              domain === "*" ||
              domain === topic ||
              topic.startsWith(domain + "."),
          ),
        };
      }),
    );
    reports.push(...batch);
  }
  return reports.sort(
    (a, b) =>
      b.grants.length + Number(!!b.agentRule) -
        (a.grants.length + Number(!!a.agentRule)) ||
      a.id.localeCompare(b.id),
  );
}

// Search is case-insensitive; only the exact spelling proves inheritance.
function matchesRule(domain, needle) {
  const name = domain.toLowerCase();
  return (
    domain === "*" || name.includes(needle) || needle.startsWith(name + ".")
  );
}

function ruleName(domain, topic) {
  if (domain === "*") return "All topics, including future ones";
  if (topic.startsWith(domain + ".")) return domain + " · Includes this topic";
  if (topic.toLowerCase().startsWith(domain.toLowerCase() + "."))
    return domain + " · Check capitalization";
  return domain;
}

function OutgoingOffers({ networks, query, review }) {
  const topic = query.trim();
  const needle = topic.toLowerCase();
  return html`<section aria-label="What you offer other networks">
    <h3>What you offer other networks</h3>
    <small
      >Saved rules for connected networks. Read allows lookups. Copy lets the
      other network keep eligible memories if it accepts. Neither lets it edit
      your originals.</small
    >
    <details>
      <summary>How do I check or stop sharing a topic?</summary>
      <p>
        Enter the full topic above. A rule for <strong>finance</strong> includes
        <strong>finance.payroll</strong> and future topics under finance. Check
        every broader rule too.
      </p>
      <p>
        Choose Review sharing beside the network, then Manage sharing. Clear
        Read and save to stop that rule without disconnecting. Check group
        sharing and agent exports separately. Copies already saved elsewhere may
        remain.
      </p>
    </details>
    ${!networks.length && html`<p>No active connections.</p>`}
    ${networks.map((n) => {
      const grants = n.grants?.filter(({ domain }) =>
        matchesRule(domain, needle),
      );
      return html`<div class="mx-domain-peer" key=${n.id}>
        <strong>${n.name}</strong>
        ${n.name !== n.id && html`<small>Network ID · ${n.id}</small>`}
        <button
          aria-label=${"Review sharing with " + n.name + (n.name === n.id ? "" : " · " + n.id)}
          onClick=${() => review(n.id)}
        >
          Review sharing
        </button>
        ${n.paused && html`<strong>Sharing paused · Rules saved</strong>`}
        ${n.pending && html`<small>Copy settings are still being applied. Delivery is unconfirmed.</small>`}
        ${
          !grants
            ? html`<p>Couldn’t verify outgoing rules.</p>`
            : !grants.length
              ? html`<small
                  >${needle ? "No matching direct rules." : "No direct rules."}</small
                >`
              : grants.map(
                  ({ domain, copy }) =>
                    html`<small>
                      <strong>${ruleName(domain, topic)}</strong>
                      · ${copy ? "Read and copy offered" : "Read only"}
                    </small>`,
                )
        }
      </div>`;
    })}
  </section>`;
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
      const policy = permissions.value;
      return [id, {
        permissions: policy?.remote_chain_id === id ? policy : undefined,
        sync: sync.value?.remote_chain_id === id ? sync.value : undefined,
      }];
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
    target(id) {
      const peer = active.find((c) => c.remote_chain_id === id);
      return {
        id,
        local: connections.value.local_chain_id,
        operator: peer.peer_agent_id,
        role: peer.local_role,
      };
    },
    outgoing: active.map((peer, i) =>
      outgoingOffer(peer, states[i][1].permissions),
    ),
    peerError: !Array.isArray(peers),
    copyError: !Array.isArray(catalogue.value?.domains),
    copies: new Map(
      inventory.localDomains.map((row) => [row.domain, row.copySources]),
    ),
  };
}

function sourceID(source) {
  return source.peerName === source.chainID ? "" : " · Network ID · " + source.chainID;
}

function incomingChoice(source) {
  if (!source.choicesKnown) return " · Save here not verified";
  if (source.savedHere) return " · Save here selected";
  if (source.narrowerChoices.length)
    return " · Save here selected for: " + source.narrowerChoices.join(", ");
  return source.copy ? " · Save here not selected" : "";
}

function DomainBrowser({ colors, snapshot, choose, close, review }) {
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
      matchesRule(row.domain, needle),
    ) || [];
  const matches = useMemo(
    () => rows.filter((row) => row.name.toLowerCase().includes(needle)),
    [rows, needle],
  );
  const shared =
    remote?.sharedDomains?.filter((row) => matchesRule(row.domain, needle)) ||
    [];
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
                ${remote?.copies?.get(name)?.map((source) => html`<small>Includes copies from ${source.peerName} · ${source.memoryCount}${sourceID(source)}</small>`)}</span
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
          >Compare what you offer, what others offer and where saved copies came
          from. Shared domains don’t add points to this map.</small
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
              : html`<${OutgoingOffers}
                    networks=${remote.outgoing}
                    review=${(id) => review(remote.target(id))}
                    query=${query}
                  />
                  <section aria-label="What other networks offer you">
                    <h3>What other networks offer you</h3>
                    <small>Compare network IDs when names match. Save here is your choice, not proof that a copy arrived.</small>
                    ${inactive.map((s) => html`<div class="mx-domain-peer">
                      <strong>${s.domain}</strong>
                      <small>${s.peerName} · ${s.paused ? "Sharing paused" : s.partial ? "Copy offered for some topics below this one" : "Copy no longer offered"} · Save here selected${sourceID(s)}</small>
                    </div>`)}
                    ${!shared.length && !inactive.length && !remote.unavailablePeers.length && html`<p>No matching shared domains.</p>`}
                    ${shared.map(
                      (row) =>
                        html`<div class="mx-domain-peer">
                          <strong>${ruleName(row.domain, query.trim())}</strong>
                          ${row.sources.map((s) => html`<small>${s.peerName} · ${s.lastKnown ? "Previous Copy offer, not verified" : s.copy ? "Read and copy" : "Read"}${s.paused ? " · Paused" : ""}${incomingChoice(s)}${sourceID(s)}</small>`)}
                        </div>`,
                    )}
                    ${remote.unavailablePeers.map((peer) => html`<p>${peer.peerName} · Couldn’t verify permissions.${sourceID(peer)}</p>`)}
                  </section>`
          }`
        }
      </section>`
    }
  </dialog>`;
}
export { domainIndex, DomainBrowser };
