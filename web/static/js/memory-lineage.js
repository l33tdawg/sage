import {
  Evidence,
  ExplorerLock,
  TrailMessages,
  watchEvidence,
  readEvidence,
} from "./memory-evidence.js?v=1";
import { topicOffers } from "./memory-domains.js?v=4";
import { Brain } from "./memory-brain.js?v=1";
import { AccessGuide, classifications, TopicChanges, TopicReasons, validTopicAction, topicActionLabel } from "./access-guide.js";
import { PolicyFacts, selectPolicy } from "./agent-access.js?v=5";
import {
  fetchLineage,
  fedConnections,
  fetchAppV23Access,
  previewMemoryRead,
} from "./api.js?v=1";

const { useLayoutEffect, useMemo, useRef, useState } = preactHooks;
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
export function checkTrail(data, target) {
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
  const origin = data.copy_origin;
  if (
    origin !== undefined &&
    (!origin ||
      (origin.task_copy !== undefined &&
        (origin.task_copy !== true || origin.unavailable || data.local_task)) ||
      (origin.unavailable !== true &&
        (origin.chain_id === data.chain_id ||
          ![origin.chain_id, origin.memory_id].every(
            (v) => typeof v === "string" && v.trim(),
          ))))
  )
    throw Error("Invalid copy origin");
  const c = data.message_citation;
  if (
    c !== undefined &&
    (!c ||
      !["request", "reply"].includes(c.part) ||
      ![c.from, c.to, c.message_id, c.sent_at].every(
        (v) => typeof v === "string" && v.trim(),
      ) ||
      c.from === c.to ||
      !Number.isFinite(Date.parse(c.sent_at)))
  )
    throw Error("Invalid message citation");
  const records = [data.record, ...data.sources, ...data.derivatives];
  if (new Set(records.map((n) => n.id)).size !== records.length)
    throw Error("Ambiguous source trail");
  return data;
}
function Status({ item }) {
  return html`<span
    class=${item.status === "challenged" ? "mx-disputed" : "mx-committed"}
    >${item.status === "challenged" ? "Challenged" : "Committed"}</span
  >`;
}

// One neighborhood, never the explorer's mutable graph. Leave enough
// space for touch targets even when both branches fill a narrow screen.
const pageSize = 4;
function branch(items, offset, derived) {
  const page = items.slice(offset, offset + pageSize);
  return page.map((record, i) => {
    const label = (derived ? "D" : "S") + (offset + i + 1);
    const challenged = record.status === "challenged";
    const y = (page.length - 1 - 2 * i) * 21;
    const side = derived ? 1 : -1;
    return {
      record,
      id: record.id,
      label,
      derived,
      challenged,
      description: `${label} · ${derived ? "Derived record" : "Declared source"} · ${challenged ? "Challenged" : "Committed"} · ${record.author || record.domain}`,
      color: challenged ? "#ffbf62" : derived ? "#5de5bf" : "#69c6ff",
      point: [
        side * (92 - Math.abs(y) * 0.26),
        y + 12,
        side * (i % 2 ? 26 : -18),
      ],
      links: [],
    };
  });
}
function Connections({
  title,
  items,
  offset,
  total,
  change,
  follow,
  hover,
  highlight,
}) {
  return html`<section>
    <div class="mx-branch-head">
      <h3>${title}</h3>
      ${
        total > pageSize &&
        html`<div>
          <button
            aria-label=${"Previous: " + title}
            disabled=${!offset}
            onClick=${() => change(offset - pageSize)}
          >
            ‹
          </button>
          <small aria-live="polite"
            >${offset + 1}–${offset + items.length} of ${total}</small
          >
          <button
            aria-label=${"Next: " + title}
            disabled=${offset + items.length >= total}
            onClick=${() => change(offset + pageSize)}
          >
            ›
          </button>
        </div>`
      }
    </div>
    ${
      items.length
        ? items.map(
            ({ record: item, label }) =>
              html`<button
                class="mx-item"
                key=${item.id}
                data-highlight=${hover === item.id ? "yes" : "no"}
                onClick=${() => follow(item)}
                onPointerEnter=${() => highlight(item.id)}
                onPointerLeave=${() => highlight(null)}
                onFocus=${() => highlight(item.id)}
                onBlur=${() => highlight(null)}
              >
                <small
                  ><b>${label}</b> ·
                  <${Status} item=${item} />${" · " + item.domain}</small
                >
                <span>${item.content || "Hash-only record"}</span>
                <small>${item.author || "Author unavailable"} →</small>
              </button>`,
          )
        : html`<small>None visible in this view.</small>`
    }
  </section>`;
}
function trailSnapshot({ message_citation, ...trail }) {
  return JSON.stringify(trail);
}

function Citation({ data, unavailable, sse }) {
  const c = data.message_citation;
  const [open, toggle] = useState(false);
  const [text, show] = useState(null);
  useLayoutEffect(() => {
    // A collapsed citation still discloses the participants, date and ID.
    // Recheck that header without requesting the body until the user asks.
    const n = data.record;
    let replacement;
    return watchEvidence(
      sse,
      async (signal) => {
        const body = await fetchLineage(n.id, signal, open);
        const fresh = checkTrail(body, {
          id: n.id,
          hash: n.content_hash,
          chain: data.chain_id,
        });
        if (
          ["status", "author", "domain", "content", "created_at"].some(
            (k) => fresh.record[k] !== n[k],
          )
        )
          throw Error("Source changed");
        const link = fresh.message_citation;
        if (!link) {
          // Replace the entire trail with the newly authorized projection,
          // including any changes to which neighbors are still visible.
          replacement = fresh;
          throw Error("Citation unavailable");
        }
        if (
          trailSnapshot(fresh) !== trailSnapshot(data) ||
          ["message_id", "part", "from", "to", "sent_at"].some(
            (k) => link[k] !== c[k],
          ) ||
          (open && (typeof link.text !== "string" || !link.text))
        )
          throw Error("Citation changed");
        return open ? link.text : true;
      },
      show,
      () => unavailable(replacement),
      open ? undefined : true,
    );
  }, [open, data, sse]);
  const label = c.part === "reply" ? "reply" : "request";
  return html`<section class="mx-citation">
    <h3>Cited ${label}</h3>
    <dl>
      <dt>From</dt>
      <dd>${c.from}</dd>
      <dt>To</dt>
      <dd>${c.to}</dd>
      <dt>Sent</dt>
      <dd>${new Date(c.sent_at).toLocaleString()}</dd>
      <dt>Message ID</dt>
      <dd>${c.message_id}</dd>
    </dl>
    <small
      >The filer cited this message on this node. Consensus does not verify that
      it supports the claim.</small
    >
    <button
      aria-expanded=${open}
      onClick=${() => {
        show(null);
        toggle(!open);
      }}
    >
      ${open ? "Hide" : "Read"} cited ${label}
    </button>
    ${open && (text ? html`<blockquote>${text}</blockquote>` : html`<p role="status">Checking message access…</p>`)}
  </section>`;
}
async function localReaders() {
  const data = await fetchAppV23Access();
  if (data?.ok !== true || data.active !== true || data.error || !Array.isArray(data.agents))
    throw Error("Roster unavailable");
  const seen = new Set();
  const agents = [];
  for (const a of data.agents) {
    const id = a?.agent_id;
    if (typeof id !== "string" || !id.trim() || seen.has(id))
      throw Error("Invalid agent");
    seen.add(id);
    if (
      a.enrollment_active === true &&
      a.needs_approval === false &&
      a.needs_reauthorization === false &&
      a.status !== "removed"
    )
      agents.push({
        id,
        name: a.name?.trim() || a.registered_name?.trim() || "Unnamed agent",
      });
  }
  return agents.sort(
    (a, b) => a.name.localeCompare(b.name) || a.id.localeCompare(b.id),
  );
}

function ReadDecision({ result, agent, sse, invalidate, copy }) {
  const { allowed, classification, clearance } = result;
  const above = classification > clearance;
  const [open, expand] = useState(false);
  const [policy, show] = useState(null);
  useLayoutEffect(() => {
    if (!open) return;
    return watchEvidence(
      sse,
      async () => {
        const current = selectPolicy(await fetchAppV23Access(), agent);
        if (!current?.role || current.clearance !== clearance)
          throw Error("The selected policy changed");
        return current;
      },
      show,
      invalidate,
    );
  }, [open, agent, clearance, sse]);
  return html`<p role="status">${allowed ? "Read allowed" : "Read not allowed"}</p>
    ${classification === undefined
      ? html`<small>This SAGE didn’t report the access levels.</small>`
      : html`<dl>
          <dt>Memory classification</dt>
          <dd>${classifications[classification]} · Level ${classification}</dd>
          <dt>Agent clearance</dt>
          <dd>${classifications[clearance]} · Level ${clearance}</dd>
        </dl>
        <small>${above
          ? allowed
            ? "This agent can still read this memory under an earlier access rule. Its current clearance alone would not be enough."
            : "This memory is above the agent’s clearance. A higher clearance alone wouldn’t guarantee access."
          : allowed
            ? "This agent can read this memory."
            : "The agent’s clearance covers this level, but it can’t read this memory. Check its profile, groups and permissions for this topic."}</small>`}
    <${TopicChanges} access=${result.access} copy=${copy} />
    ${clearance !== undefined && html`<section class="mx-access" aria-label="Selected agent’s local settings">
      <button aria-expanded=${open} onClick=${() => {
        show(null);
        expand(!open);
      }}>
        ${open ? "Hide profile and groups" : "Review profile and groups"}
      </button>
      ${open && (policy
        ? html`<${PolicyFacts} policy=${policy} reviewOnly />`
        : html`<p role="status">Checking this agent’s settings…</p>`)}
    </section>`}
    <${AccessGuide} />`;
}

async function checkAgent(data, agent, signal) {
  const { id, content_hash } = data.record;
  const request = { agent_id: agent, chain_id: data.chain_id, content_hash };
  const r = await previewMemoryRead(id, request, signal);
  if (
    r?.memory_id !== id ||
    Object.keys(request).some((k) => r[k] !== request[k]) ||
    typeof r.allowed !== "boolean" ||
    !Number.isFinite(Date.parse(r.checked_at))
  )
    throw Error("Preview unavailable");
  // Older nodes return the decision alone. Never fill in missing levels
  // from the separately loaded roster or treat missing as Public.
  const { allowed, classification, clearance } = r;
  if (
    (classification !== undefined || clearance !== undefined) &&
    ![classification, clearance].every(
      (n) => Number.isInteger(n) && n >= 0 && n < classifications.length,
    )
  )
    throw Error("Invalid access levels");
  const access = r.topic_access;
  if (access !== undefined && (
    !access || !access.topic || access.topic !== data.record.domain ||
    ![access.write, access.modify].every(validTopicAction)
  )) throw Error("Invalid topic permissions");
  return { allowed, classification, clearance, access };
}

function ComparisonHeader({ agents, label }) {
  return html`<thead><tr><th scope="col">${label}</th>
    ${agents.map((a, i) => html`<th scope="col">${i ? "B" : "A"} · ${a.name}</th>`)}
  </tr></thead>`;
}

function ComparedSettings({ pair, agents, sse, invalidate }) {
  const [open, expand] = useState(false);
  const [policies, show] = useState(null);
  useLayoutEffect(() => {
    if (!open) return;
    return watchEvidence(sse, async () => {
      const roster = await fetchAppV23Access();
      return agents.map(({ id }, index) => {
        const policy = selectPolicy(roster, id);
        if (!policy?.role || policy.clearance !== pair[index].clearance)
          throw Error("Agent settings changed");
        return policy;
      });
    }, show, invalidate);
  }, [open, pair, sse]);
  return html`<section class="mx-compare-settings" aria-label="Local settings comparison">
    <button aria-expanded=${open} onClick=${() => {
      show(null);
      expand(!open);
    }}>${open ? "Hide profiles and groups" : "Compare profiles and groups"}</button>
    ${open && (!policies ? html`<p role="status">Checking both agents’ settings…</p>` : html`
      <table>
        <caption>Local settings</caption>
        <${ComparisonHeader} agents=${agents} label="Setting" />
        <tbody>
          ${[["Role", "role"], ["Profile", "profile"], ["Home domain", "home"]].map(([label, key]) =>
            html`<tr><th scope="row">${label}</th>${policies.map(p => html`<td>${p[key]}</td>`)}</tr>`)}
          <tr><th scope="row">Local groups</th>${policies.map(({ groups }) => html`<td>
            ${groups.message || groups.rows.map(g => html`<div key=${g.id}>
              <strong>${g.name || g.id}</strong>
              ${g.name && html`<small>Group ID · ${g.id}</small>`}
              <small>${g.rule || "Membership needs review"}</small>
              ${g.solo && html`<small>No other local members</small>`}
            </div>`)}
          </td>`)}</tr>
        </tbody>
      </table>
      <small>Group rules apply to other members’ own domains. A group alone doesn’t decide access to this memory.</small>
      ${policies.some(p => p.profileKey === "read_only") && html`<small>Read-only blocks changes even when a group allows them.</small>`}
      ${policies.some(p => p.profileKey === "companion") && html`<small>Companion limits writes to the agent’s home domain.</small>`}
    `)}
  </section>`;
}

function AccessComparison({ pair, agents, data, sse, invalidate }) {
  const level = n => n === undefined ? "Not reported" : classifications[n];
  return html`<div class="mx-access-compare">
    <p role="status">Both agents checked · Memory classification: ${level(pair[0].classification)}</p>
    <table>
      <caption>Local access · ${data.record.domain}</caption>
      <${ComparisonHeader} agents=${agents} label="Permission" />
      <tbody>
        ${[
          ["Read this memory", r => r.allowed ? "Allowed" : "Not allowed"],
          ["Write · Add new memories", r => topicActionLabel(r.access?.write)],
          ["Modify · Change existing memories", r => topicActionLabel(r.access?.modify)],
          ["Clearance", r => level(r.clearance)],
        ].map(([title, value]) => html`<tr><th scope="row">${title}</th>
          ${pair.map(r => html`<td>${value(r)}</td>`)}
        </tr>`)}
      </tbody>
    </table>
    ${pair.map((r, i) => {
      const restricted = r.access?.write !== "allowed" || r.access?.modify !== "allowed";
      const above = r.classification > r.clearance;
      if (!restricted && !above && (r.allowed || r.classification === undefined)) return null;
      return html`<div class="mx-compare-reasons">
        <strong>${i ? "B" : "A"} · ${agents[i].name}</strong>
        ${above ? html`<small>${r.allowed
          ? "An earlier rule allows reading above this agent’s current clearance."
          : "This memory is above the agent’s clearance."}</small>`
          : !r.allowed && r.classification !== undefined && html`<small>Clearance covers this level, but doesn’t grant Read.</small>`}
        ${restricted && html`<${TopicReasons} access=${r.access} />`}
      </div>`;
    })}
    <small>SAGE checks each agent separately. Write and Modify apply to this topic.
      SAGE checks each change again when submitted.
      ${data.copy_origin ? "These permissions apply to the local copy only." : ""}</small>
    ${pair.every(r => r.clearance !== undefined) && html`<${ComparedSettings}
      pair=${pair} agents=${agents} sse=${sse} invalidate=${invalidate} />`}
    <${AccessGuide} />
  </div>`;
}

function ReadPreview({ data, sse }) {
  const [open, expand] = useState(false);
  const [agents, roster] = useState(null);
  const [agent, select] = useState("");
  const [other, compare] = useState("");
  const [comparing, toggleCompare] = useState(false);
  const second = useRef();
  const compareButton = useRef();
  useLayoutEffect(() => {
    if (comparing) second.current?.focus();
  }, [comparing]);
  const [result, show] = useState(null);
  const [revision, check] = useState(0);
  const trigger = useRef();
  const field = useRef();
  const panel = useRef();
  function restoreFocus() {
    if (panel.current?.contains(document.activeElement)) trigger.current?.focus();
  }
  function invalidate() {
    restoreFocus();
    show("unavailable");
  }
  function reset() {
    roster(null);
    toggleCompare(false);
    compare("");
    select("");
    show(null);
  }
  useLayoutEffect(() => {
    if (!open) return;
    function unavailable() {
      restoreFocus();
      reset();
      roster(false);
    }
    reset();
    const off = sse?.on("agent", () => {
      reset();
      expand(false);
      trigger.current?.focus();
    });
    const stop = watchEvidence(sse, localReaders, roster, unavailable);
    return () => {
      stop();
      off?.();
    };
  }, [open, sse, data, revision]);
  useLayoutEffect(() => {
    if (agents?.length && document.activeElement === trigger.current)
      field.current.focus();
  }, [agents]);
  useLayoutEffect(() => {
    if (!open || !agent || !agents) return;
    return watchEvidence(
      sse,
      async (signal) => {
        if (!other) return checkAgent(data, agent, signal);
        const pair = await Promise.all([agent, other].map(id => checkAgent(data, id, signal)));
        if (pair[0].classification !== pair[1].classification)
          throw Error("The memory classification changed");
        return { pair };
      },
      show,
      invalidate,
    );
  }, [open, agent, other, agents, sse, data, revision]);
  return html`<section ref=${panel} class="mx-read-preview">
    <button
      ref=${trigger}
      aria-expanded=${open}
      onClick=${() => {
        reset();
        expand(!open);
      }}
    >
      ${open ? "Hide local access" : "Check local access"}
    </button>
    ${
      open &&
      html`<div>
        <small
          >Check who can read this memory and what they can change in its topic.
          Checking doesn’t grant access or show who has read it.</small
        >
        ${
          agents === null
            ? html`<p role="status">Checking local agents…</p>`
            : agents === false
              ? html`<p role="alert">Couldn’t verify the local agents.</p>`
              : !agents.length
                ? html`<p role="status">No active local agents to check.</p>`
                : html`<label
                      >Local agent
                      <select
                        ref=${field}
                        value=${agent}
                        onChange=${(e) => {
                          show(null);
                          compare("");
                          toggleCompare(false);
                          select(e.target.value);
                        }}
                      >
                        <option value="">Choose an agent</option>
                        ${agents.map((a) => html`<option value=${a.id}>${a.name} · ${a.id}</option>`)}
                      </select>
                    </label>
                    ${
                      agent &&
                      html`<small>${comparing ? "A · " : ""}Agent ID · <code>${agent}</code></small>
                        ${agents.length > 1 && html`<button ref=${compareButton} aria-expanded=${comparing}
                          onClick=${() => {
                            if (other) show(null);
                            compare("");
                            toggleCompare(!comparing);
                            if (comparing) compareButton.current.focus();
                          }}>
                          ${comparing ? "End comparison" : "Compare another agent"}
                        </button>`}
                        ${comparing && html`<label>Compare with
                          <select ref=${second} value=${other} onChange=${e => {
                            show(null);
                            compare(e.target.value);
                          }}>
                            <option value="">Choose another agent</option>
                            ${agents.filter(a => a.id !== agent).map(a => html`<option value=${a.id}>${a.name} · ${a.id}</option>`)}
                          </select>
                        </label>
                        ${other && html`<small>B · Agent ID · <code>${other}</code></small>`}`}
                        ${
                          result === "unavailable"
                            ? html`<p role="alert">
                                Access changed or couldn’t be verified.
                              </p>`
                            : result === null
                              ? html`<p role="status">Checking this memory…</p>`
                              : result.pair
                                ? html`<${AccessComparison} pair=${result.pair} data=${data} sse=${sse} invalidate=${invalidate}
                                    agents=${[agent, other].map(id => agents.find(a => a.id === id))} />`
                              : html`<${ReadDecision}
                                  key=${agent}
                                  result=${result}
                                  copy=${!!data.copy_origin}
                                  agent=${agent}
                                  sse=${sse}
                                  invalidate=${invalidate}
                                />`
                        }`
                    }`
        }
        ${
          (agents === false || result === "unavailable") &&
          html`<button
            onClick=${() => {
              reset();
              check(revision + 1);
              trigger.current.focus();
            }}
          >
            Check again
          </button>`
        }
      </div>`
    }
  </section>`;
}

function CopyReview({ data, sse, trigger, review, unavailable }) {
  const [status, setStatus] = useState("");
  const checking = status === "checking";
  useLayoutEffect(() => {
    if (!checking) return;
    const { record, copy_origin: origin, chain_id: local } = data;
    const id = origin.chain_id;
    let verified = false;
    return readEvidence(sse, async (signal) => {
      const fresh = checkTrail(await fetchLineage(record.id, signal), {
        id: record.id, chain: local, hash: record.content_hash,
      });
      if (
        fresh.record.status !== "committed" || fresh.record.domain !== record.domain ||
        fresh.copy_origin?.unavailable || fresh.copy_origin?.chain_id !== id ||
        fresh.copy_origin.memory_id !== origin.memory_id ||
        fresh.copy_origin.task_copy !== origin.task_copy
      ) throw Error("Copy changed");
      verified = true;
      const result = await fedConnections({ signal, cache: "no-store" });
      const peers = result.connections.filter(p => p.remote_chain_id === id);
      if (result.local_chain_id !== local || peers.length !== 1) return null;
      const [peer] = peers;
      if (peer.status !== "active" || peer.expired !== false ||
          typeof peer.peer_agent_id !== "string" || !peer.peer_agent_id.trim() ||
          !["host", "guest"].includes(peer.local_role)) return null;
      return { id, local, operator: peer.peer_agent_id, role: peer.local_role,
        topic: record.domain, incoming: true };
    }, target => target ? review(target) : setStatus("missing"),
    () => verified ? setStatus("missing") : unavailable());
  }, [checking, data, sse]);
  return html`<div>
    <button ref=${trigger} aria-disabled=${checking}
      onClick=${() => !checking && setStatus("checking")}>Review incoming copies</button>
    <div role="status">${checking ? "Checking the original network…" : status === "missing"
      ? "Couldn’t verify an active connection to the original network. This copy stays here."
      : ""}</div>
  </div>`;
}

function TopicPreview({ data, sse, review, trigger }) {
  const [open, expand] = useState(false);
  const [offers, show] = useState(null);
  const [revision, retry] = useState(0);
  const { id, domain, content_hash } = data.record;
  useLayoutEffect(() => {
    if (!open) return;
    show(null);
    return watchEvidence(
      sse,
      async (signal) => {
        const fresh = checkTrail(await fetchLineage(id, signal), {
          id,
          chain: data.chain_id,
          hash: content_hash,
        });
        if (
          fresh.copy_origin ||
          fresh.record.status !== "committed" ||
          fresh.record.domain !== domain
        )
          throw Error("Record changed");
        return topicOffers(data.chain_id, domain, signal);
      },
      show,
      () => show(false),
    );
  }, [open, data, sse, revision]);
  return html`<section
    class="mx-topic-preview"
    aria-label="Network sharing rules"
  >
    <button ref=${trigger} aria-expanded=${open} onClick=${() => expand(!open)}>
      ${open ? "Hide network rules" : "Check network sharing"}
    </button>
    ${
      open &&
      html`<div>
        <strong>Saved rules for ${domain}</strong>
        <p>
          A network can have a rule for this topic, a rule through its owner,
          or both. Neither proves anyone read this memory or saved a copy.
          Check group sharing separately.
        </p>
        ${
          offers === null
            ? html`<p role="status">Checking local settings…</p>`
            : offers === false
              ? html`<p role="alert">
                    The record or network rules changed or couldn’t be verified.
                  </p>
                  <button
                    onClick=${() => {
                      trigger.current.focus();
                      retry(revision + 1);
                    }}
                  >
                    Check again
                  </button>`
              : html`<p role="status">
                    ${offers.length ? "Active connections checked: " + offers.length : "No active connections."}
                  </p>
                  ${offers.map(
                    (n) =>
                      html`<div class="mx-domain-peer" key=${n.id}>
                        <strong>${n.name}</strong>
                        ${n.name !== n.id && html`<div>Network ID · ${n.id}</div>`}
                        ${
                          review &&
                          typeof n.operator === "string" &&
                          n.operator.trim() &&
                          ["host", "guest"].includes(n.role) &&
                          html`<button
                            aria-label=${"Review sharing with " + n.name + " · " + n.id}
                            onClick=${() => review({ id: n.id, local: data.chain_id, operator: n.operator, role: n.role, topic: domain })}
                          >
                            Review sharing
                          </button>`
                        }
                        ${n.paused && html`<p>Sharing paused · Rules saved</p>`}
                        ${n.legacy && html`<div>Older connection rules</div>`}
                        ${n.pending && html`<div>Copy settings are still being applied.</div>`}
                        ${
                          !n.grants.length
                            ? html`<div>No matching domain rule.</div>`
                            : n.grants.map(
                                (r) =>
                                  html`<div>
                                    ${r.domain === "*" ? "All topics" : r.domain === domain ? domain : "Through " + r.domain}
                                    ${r.copy ? " · Read and copy offered" : " · Read only"}
                                  </div>`,
                              )
                        }
                        ${n.agentRule === undefined
                          ? html`<p>Couldn’t verify sharing through the topic owner. Check shared agents before assuming access has stopped.</p>`
                          : n.agentRule === null
                            ? html`<div>No matching rule through the topic owner.</div>`
                            : html`<p><strong>Through the topic owner${n.agentRule.name && ": " + n.agentRule.name}</strong> · Read up to ${classifications[n.agentRule.level]}. This rule doesn’t allow copies.</p>
                                <div>Owner agent ID · <code>${n.agentRule.owner}</code></div>
                                ${review && n.agentRule.revision && n.version && n.operator &&
                                  ["host", "guest"].includes(n.role) && html`<button
                                    aria-label=${"Review owner sharing with " + n.name + " · " + n.id}
                                    onClick=${() => review({
                                      id: n.id, local: data.chain_id, operator: n.operator,
                                      role: n.role, topic: domain, version: n.version,
                                      owner: n.agentRule.owner, revision: n.agentRule.revision,
                                      level: n.agentRule.level,
                                    })}
                                  >Review owner sharing</button>`}
                                ${n.grants.length > 0 && html`<p>Removing the topic rule alone leaves this separate Read rule in place.</p>`}`}
                      </div>`,
                  )}
                  ${offers.length > 0 && html`<p>To change a rule, open Federated networks, choose the network by ID and select Manage sharing. Stopping sharing won’t erase earlier copies.</p>`}`
        }
      </div>`
    }
  </section>`;
}

function TrailBody({
  sse,
  data,
  follow,
  search,
  trigger,
  taskTrigger,
  citationNote,
  review,
  networkTrigger,
  unavailable,
}) {
  const { record: n, signers, sources, derivatives } = data;
  const [sourceStart, setSource] = useState(0),
    [derivedStart, setDerived] = useState(0),
    [hover, highlight] = useState(null);
  const { upstream, downstream, points } = useMemo(() => {
    const upstream = branch(sources, sourceStart, false),
      downstream = branch(derivatives, derivedStart, true);
    const neighbors = [...upstream, ...downstream];
    const hub = {
      id: n.id,
      color: n.status === "challenged" ? "#ffbf62" : "#ffffff",
      point: [0, 12, 0],
      links: neighbors.map((p) => ({
        id: p.id,
        out: p.derived,
        directed: true,
        color: p.color,
      })),
    };
    return { upstream, downstream, points: [hub, ...neighbors] };
  }, [data, sourceStart, derivedStart]);
  function choose(id) {
    const point = points.find((p) => p.id === id);
    if (point?.record) follow(point.record);
  }
  return html`<div class="mx-trail-grid">
    <section>
      <${Brain}
        trail=${true}
        records=${points}
        active=${n.id}
        select=${choose}
        highlight=${highlight}
        hover=${hover}
      />
      <div class="mx-trail-key">
        <b>S · Source</b> → This record → <b>D · Derived</b>
        ${points.some((p) => p.challenged) && html`<small>! Challenged record</small>`}
      </div>
      <div><${Status} item=${n} /> · ${n.domain}</div>
      ${n.status === "challenged" && html`<p>This record is disputed. Review its sources before relying on it.</p>`}
      <p class="mx-full-record">
        ${n.content || "Only the content hash is recorded."}
      </p>
      <dl>
        <dt>
          ${data.copy_origin && !data.copy_origin.unavailable ? "Filed locally by" : "Filed by"}
        </dt>
        <dd>${n.author || "Not recorded"}</dd>
        <dt>Created</dt>
        <dd>
          ${Number.isFinite(Date.parse(n.created_at)) ? new Date(n.created_at).toLocaleString() : "Not recorded"}
        </dd>
      </dl>
      ${
        data.copy_origin &&
        (data.copy_origin.unavailable
          ? html`<p role="status">
              Couldn’t verify whether this record came from another network.
            </p>`
          : html`<section aria-label="Copy origin">
              <h3>
                ${data.copy_origin.task_copy ? "Task copied as a fact" : "Copy from another network"}
              </h3>
              ${data.copy_origin.task_copy && html`<p>This copy can’t be claimed here. Use the original memory ID on the source network to check assignments, handoffs and messages.</p>`}
              <dl>
                <dt>Original on their network</dt>
                <dd>${data.copy_origin.chain_id}</dd>
                <dt>Original memory ID</dt>
                <dd>${data.copy_origin.memory_id}</dd>
                <dt>Copy on this network</dt>
                <dd>${n.id}</dd>
              </dl>
              <small
                >The original belongs to the other network. Changes here do not
                edit it. This copy can remain in local backups after sync
                stops.</small
              >
              ${review && n.status === "committed" && n.domain && html`<${CopyReview}
                data=${data} sse=${sse} trigger=${networkTrigger} review=${review}
                unavailable=${() => unavailable(null, false)} />`}
            </section>`)
      }
      ${
        data.message_citation
          ? html`<${Citation}
              sse=${sse}
              data=${data}
              unavailable=${unavailable}
            />`
          : !localTask(data) &&
            html`<p ref=${citationNote} role="status" tabindex="-1">
              No message citation is visible on this node. An ID mention is not
              a citation.
            </p>`
      }
      ${n.status === "committed" && html`<${ReadPreview} key=${data.record.id} data=${data} sse=${sse} />`}
      ${n.status === "committed" && n.domain && !data.copy_origin && html`<${TopicPreview} key=${n.id} data=${data} sse=${sse} review=${review} trigger=${networkTrigger} />`}
      ${localTask(data) && html`<button ref=${taskTrigger} onClick=${() => search("task")}>Task ownership</button>`}
      <button ref=${trigger} onClick=${() => search("messages")}>
        ${data.copy_origin?.task_copy ? "Search local messages for this copy" : "Search messages for this record"}
      </button>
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
        items=${upstream}
        offset=${sourceStart}
        total=${sources.length}
        change=${setSource}
        hover=${hover}
        highlight=${highlight}
        follow=${follow}
      />
      <${Connections}
        title="Derived from this record"
        items=${downstream}
        offset=${derivedStart}
        total=${derivatives.length}
        change=${setDerived}
        hover=${hover}
        highlight=${highlight}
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
function localTask(data) {
  return (
    data.local_task === true &&
    !data.copy_origin &&
    data.record.status === "committed"
  );
}
export async function readSource(target, signal, reveal = false) {
  const data = checkTrail(
    await fetchLineage(target.id, signal, reveal),
    target,
  );
  if (target.kind === "messages")
    return {
      ...data.record,
      chain: data.chain_id,
      citation: data.message_citation,
    };
  if (target.kind === "task" && !localTask(data))
    throw Error("Task unavailable");
  return data.record;
}
function SourceTrail({ record, lookupID, close, sse, review, resumePath }) {
  const dialog = useRef(),
    title = useRef();
  const [inspection, search] = useState(null);
  const taskTrigger = useRef(),
    citationNote = useRef();
  const trigger = useRef(),
    networkTrigger = useRef(),
    restore = useRef(resumePath ? networkTrigger : null);
  const [path, setPath] = useState(resumePath || [{ id: lookupID || record.id }]);
  const [state, setState] = useState({ loading: true });
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => el.close();
  }, []);
  useLayoutEffect(() => {
    if (restore.current && !state.loading) {
      (restore.current.current || title.current)?.focus();
      restore.current = null;
    }
  }, [state]);
  useLayoutEffect(() => {
    // Citation checks the same trail with the user's chosen reveal state.
    // Message and ownership views have their own permission checks.
    if (inspection || state.error || state.data?.message_citation) return;
    const target = state.data ? pin(state.data.record) : path.at(-1);
    return watchEvidence(
      sse,
      async (signal) => checkTrail(await fetchLineage(target.id, signal), target),
      (data) => setState({ data }),
      () => {
        setState({ error: true, retry: target, interrupted: !!state.data });
        focus();
      },
      state.data,
    );
  }, [path, inspection, state, sse]);
  function focus() {
    dialog.current.scrollTop = 0;
    title.current?.focus();
  }
  function move(next) {
    setState({ loading: true });
    setPath(next);
    focus();
  }
  function refresh() {
    const target = state.data ? pin(state.data.record) : state.retry;
    move(target ? [...path.slice(0, -1), target] : [...path]);
  }
  function inspect(kind) {
    search({ ...pin(state.data.record), kind });
    setState({ loading: true });
    focus();
  }
  function back() {
    restore.current = inspection.kind === "task" ? taskTrigger : trigger;
    move([...path.slice(0, -1), inspection]);
    search(null);
  }
  function pin(n) {
    return { id: n.id, chain: state.data.chain_id, hash: n.content_hash };
  }
  function follow(n) {
    const next = path.slice(0, -1);
    next.push(pin(state.data.record), pin(n));
    move(next);
  }
  // Retire the trail before focus returns to its opener. A delayed native
  // close event from an unmounted dialog must not dismiss its replacement.
  function cancel(event) {
    event.preventDefault();
    close();
  }
  function closed(event) {
    if (event.currentTarget.isConnected) close();
  }
  if (inspection?.kind === "task")
    return html`<dialog
      class="mx-evidence mx-trail"
      aria-labelledby="mx-evidence-title"
      ref=${dialog}
      onCancel=${cancel}
      onClose=${closed}
    >
      <${Evidence}
        sse=${sse}
        request=${{ kind: "task", record: inspection }}
        trail=${{ dialog, read: readSource, back }}
      />
    </dialog>`;
  const messages = inspection;
  return html`<dialog
    class="mx-evidence mx-trail"
    aria-labelledby="mx-source-title"
    ref=${dialog}
    onCancel=${cancel}
    onClose=${closed}
  >
    <div class="mx-row">
      <h2 tabindex="-1" id="mx-source-title" ref=${title}>
        ${messages ? "Citations and message mentions" : "Source trail"}
      </h2>
      <div class="mx-actions">
        ${messages && html`<button key="back-to-source" onClick=${back}>Back to source trail</button>`}
        ${!messages && path.length > 1 && html`<button key="back" onClick=${() => move(path.slice(0, -1))}>Back</button>`}
        ${!messages && html`<button key="refresh" onClick=${refresh} disabled=${state.loading}>Refresh</button>`}
        <${ExplorerLock} />
        <button key="close" onClick=${close}>Close</button>
      </div>
    </div>
    ${
      messages
        ? html`<${TrailMessages}
            sse=${sse}
            target=${messages}
            read=${readSource}
            focus=${focus}
          />`
        : html` <small
              >Each step checks the local ledger. A declared source records what
              was cited, not whether the conclusion is correct.</small
            >
            ${
              state.loading
                ? html`<p role="status">Checking source records…</p>`
                : state.error
                  ? html`<p role="alert">
                      ${state.citation ? "Couldn’t recheck the citation and its source." : state.interrupted ? "The source trail changed or couldn’t be verified." : "Couldn’t verify this source trail."}
                      ${lookupID && path.length === 1 && !state.interrupted && !state.citation
                        ? "A submission may still be pending or unavailable to you. Refresh to check again."
                        : "Check the connection and access, then refresh."}
                    </p>`
                  : html`<${TrailBody}
                      sse=${sse}
                      data=${state.data}
                      networkTrigger=${networkTrigger}
                      review=${review && ((target) => review(target, [...path.slice(0, -1), pin(state.data.record)]))}
                      follow=${follow}
                      search=${inspect}
                      taskTrigger=${taskTrigger}
                      citationNote=${citationNote}
                      trigger=${trigger}
                      unavailable=${(fresh, citation = true) => {
                        if (fresh) {
                          if (
                            dialog.current
                              .querySelector(".mx-citation")
                              ?.contains(document.activeElement)
                          )
                            restore.current = citationNote;
                          setState({ data: fresh });
                          return;
                        }
                        setState({
                          error: true,
                          citation,
                          interrupted: !citation,
                          retry: pin(state.data.record),
                        });
                        focus();
                      }}
                    />`
            }`
    }
  </dialog>`;
}

export { SourceTrail };
