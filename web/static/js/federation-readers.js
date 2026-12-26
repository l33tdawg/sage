// A reader limit can only narrow a peer's offer. Never infer a grant from
// the absence of a restriction, or infer eligibility from directory visibility.
const idOK = (id) => typeof id === "string" && /^[0-9a-f]{64}$/.test(id);
const domainOK = (name) =>
  typeof name === "string" &&
  name.length > 0 &&
  name.trim() === name &&
  name !== "*" &&
  !/[\x00-\x1f\x7f-\x9f]/.test(name) &&
  new TextEncoder().encode(name).length <= 512;
const equal = (a, b) => JSON.stringify(a) === JSON.stringify(b);
const binding = (row) => [
  row.remote_chain_id,
  row.peer_agent_id,
  row.policy_epoch,
  row.remote_ca_pin,
];
const empty = { all: false, domains: [], revision: 0 };

function limits(row, connection) {
  const names = row.denied_domains === null ? [] : row.denied_domains;
  if (
    !equal(binding(row), connection) ||
    !idOK(row.local_agent_id) ||
    !["active", "revoked"].includes(row.state) ||
    typeof row.deny_all !== "boolean" ||
    !Number.isSafeInteger(row.revision) ||
    row.revision < 1 ||
    !Array.isArray(names) ||
    !names.every(domainOK) ||
    new Set(names).size !== names.length
  )
    throw Error("Unverified reader limit");
  const active = row.state === "active";
  return {
    all: active && row.deny_all,
    domains: active ? [...names].sort() : [],
    revision: row.revision,
  };
}

async function snapshot(chain, roster, restrictions) {
  const [directory, data] = await Promise.all([
    roster(chain),
    restrictions(chain),
  ]);
  const connection = binding(directory.exposure);
  if (
    directory.remote_chain_id !== chain ||
    data.remote_chain_id !== chain ||
    connection[0] !== chain ||
    !connection.every((value) => typeof value === "string" && value) ||
    !Array.isArray(directory.agents) ||
    !Array.isArray(data.restrictions)
  )
    throw Error("Unverified reader list");
  const agents = new Map(),
    rules = new Map();
  for (const agent of directory.agents) {
    if (!idOK(agent.agent_id) || agents.has(agent.agent_id))
      throw Error("Ambiguous reader");
    agents.set(agent.agent_id, { ...agent });
  }
  for (const row of data.restrictions) {
    if (rules.has(row.local_agent_id)) throw Error("Ambiguous limits");
    rules.set(row.local_agent_id, limits(row, connection));
  }
  return { connection, agents, rules };
}

function describe(rule) {
  if (rule.all) return "All live lookups blocked";
  return rule.domains.length
    ? "Blocked: " + rule.domains.join(", ")
    : "No extra limits";
}

function blockedBy(rule, name) {
  if (rule.all) return "Blocked for all domains";
  const overlap = rule.domains.find(
    (d) => d === name || name.startsWith(d + ".") || d.startsWith(name + "."),
  );
  return overlap ? "Blocked by " + overlap : "";
}

function readerLabel(agent) {
  return (
    agent.display_name || agent.name || agent.registered_name || "Unnamed agent"
  );
}

// Removing a narrow block under a retained parent cannot expand access.
// Keeping a child block instead still opens other branches under that parent.
function reducesLimits(saved, draft) {
  return !draft.all && (saved.all || saved.domains.some((name) =>
    !draft.domains.some((d) => name === d || name.startsWith(d + ".")),
  ));
}

function DomainReview({ data, offers, chain, choose, disabled, selected, draft }) {
  const html = window.html;
  const { useState, useRef } = preactHooks;
  const [domain, setDomain] = useState("");
  const [search, setSearch] = useState("");
  const [limit, setLimit] = useState(12);
  const review = useRef(null);
  const topic = domain.trim();
  const terms = search.trim().toLowerCase().split(/\s+/);
  const rows = [];
  let blocked = 0, proposed = 0;
  if (domainOK(topic)) {
    for (const [id, agent] of data.agents) {
      const rule = data.rules.get(id) || empty;
      const block = blockedBy(rule, topic);
      const after = id === selected ? blockedBy(draft, topic) : block;
      if (block) blocked++;
      if (after) proposed++;
      const names = [
        readerLabel(agent),
        agent.registered_name,
        agent.provider,
        id,
      ]
        .join(" ")
        .toLowerCase();
      if (terms.every((term) => names.includes(term)))
        rows.push({ id, agent, block, after });
    }
  }
  return html`<details ref=${review} class="fed-domain-review">
    <summary>Check a domain across agents</summary>
    <p>
      These are saved local limits for live lookups. The other network must also
      share the domain. Each agent still needs clearance.
    </p>
    <label
      >Domain to check
      <input
        class="fed-share-input"
        list=${"fed-offers-" + chain}
        value=${domain}
        placeholder="finance.payroll"
        onInput=${(e) => {
          setDomain(e.target.value);
          setLimit(12);
        }}
      />
    </label>
    <datalist id=${"fed-offers-" + chain}>
      ${(offers || []).map((d) => html`<option value=${d} />`)}
    </datalist>
    ${
      topic &&
      (domainOK(topic)
        ? html`<div>
            <p role="status">
              Saved: ${blocked} blocked · ${data.agents.size - blocked} without a local block
              ${proposed !== blocked && html`<br /><strong>After saving: ${proposed} blocked · ${data.agents.size - proposed} without a local block</strong>`}
            </p>
            <label
              >Filter readers
              <input
                class="fed-share-input"
                type="search"
                placeholder="Name, tool or agent ID"
                value=${search}
                onInput=${(e) => {
                  setSearch(e.target.value);
                  setLimit(12);
                }}
              />
            </label>
            ${disabled && html`<p>Save or discard your edits before choosing another agent.</p>`}
            ${!rows.length && html`<p>No matching agents.</p>`}
            <div class="fed-reader-list">
              ${rows.slice(0, limit).map(
                ({ id, agent, block, after }) =>
                  html`<div key=${id}>
                    <div>
                      <strong>${readerLabel(agent)}</strong> ${agent.provider}
                      <small><code>${id}</code></small>
                      <small>Saved: ${block || "No local block"}</small>
                      ${after !== block && html`<small><strong>After saving: ${after || "No local block"}</strong></small>`}
                    </div>
                    <button
                      class="btn"
                      disabled=${disabled}
                      aria-label=${"Review " + readerLabel(agent) + " " + id}
                      onClick=${() => {
                        choose(id, topic);
                        review.current.open = false;
                        document.getElementById("fed-reader-" + chain)?.focus();
                      }}
                    >
                      Review
                    </button>
                  </div>`,
              )}
            </div>
            ${rows.length > limit && html`<button class="btn" onClick=${() => setLimit(limit + 12)}>Show more readers</button>`}
          </div>`
        : html`<p>Enter one domain name, without a wildcard.</p>`)
    }
  </details>`;
}

export function ReaderLimits(props) {
  const html = window.html;
  const [open, setOpen] = preactHooks.useState(false);
  return html`<details
    class="access-guide fed-readers"
    onToggle=${(e) => setOpen(e.currentTarget.open)}
  >
    <summary>Who can read from ${props.peerName}?</summary>
    ${open && html`<${ReaderEditor} ...${props} />`}
  </details>`;
}

function ReaderEditor({
  HelpTip,
  chain,
  peerName,
  roster,
  restrictions,
  save,
  confirmAction,
  offers,
  paused,
}) {
  const html = window.html;
  const { useState, useEffect, useRef } = preactHooks;
  const [data, setData] = useState(null);
  const [id, select] = useState("");
  const [reviewTopic, setReviewTopic] = useState("");
  const [draft, edit] = useState(empty);
  const [name, setName] = useState("");
  const [busy, setBusy] = useState(true);
  const [error, setError] = useState("");
  const [notice, setNotice] = useState("");
  const live = useRef(false);
  const noticeRef = useRef();
  const saveButton = useRef();
  const picker = useRef();
  const nextFocus = useRef();
  preactHooks.useLayoutEffect(() => {
    if (!busy && nextFocus.current) {
      nextFocus.current.focus();
      nextFocus.current = null;
    }
  });

  function choose(value, topic = "", source = data) {
    setReviewTopic(topic);
    select(value);
    edit(source.rules.get(value) || empty);
    setName("");
    setNotice("");
  }

  async function reload() {
    setBusy(true);
    setError("");
    setNotice("");
    try {
      const next = await snapshot(chain, roster, restrictions);
      if (!live.current) return;
      setData(next);
      const retained = next.agents.has(id);
      choose(retained ? id : "", retained ? reviewTopic : "", next);
    } catch {
      setData(null);
      setError(
        "Couldn’t verify the local agents and their limits. No changes can be made.",
      );
    } finally {
      setBusy(false);
    }
  }

  useEffect(() => {
    live.current = true;
    reload();
    return () => {
      live.current = false;
    };
  }, []);

  const saved = data?.rules.get(id) || empty;
  const dirty = !equal(saved, draft);
  const agent = data?.agents.get(id);
  const pending = name.trim();
  const canAdd = domainOK(pending) && !draft.domains.includes(pending);
  function change(next) {
    edit(next);
    setNotice("");
  }
  function toggle(domain) {
    const domains = draft.domains.includes(domain)
      ? draft.domains.filter((d) => d !== domain)
      : [...draft.domains, domain].sort();
    change({ ...draft, domains });
  }

  const names = [...new Set([...(offers || []), ...saved.domains, ...draft.domains])]
    .filter((name) => domainOK(name) && name !== reviewTopic).sort();
  if (reviewTopic) names.unshift(reviewTopic);
  const broader = dirty && reducesLimits(saved, draft);
  const released = broader
    ? names.filter((name) => blockedBy(saved, name) && !blockedBy(draft, name))
    : [];
  const impact = broader
    ? [
        released.length
          ? "Known searches losing their local block:\n" + released.join("\n")
          : "No known search loses its local block, but a narrower search may become possible.",
        !draft.domains.length
          ? "No local limits will remain for this agent. This includes topics shared later."
          : "Other topics, including future ones, may also become available outside the remaining blocks.",
        "The other network must still share the topic. Clearance and other access checks still apply.",
      ].join("\n\n")
    : "";

  async function submit() {
    if (!dirty || busy || error || pending || !agent) return;
    setBusy(true);
    try {
      if (
        broader &&
        !(await confirmAction(
          `${readerLabel(agent)} (${id})\nFrom: ${peerName} (${chain})\n\nSaved: ${describe(saved)}\nAfter saving: ${describe(draft)}\n\n${impact}`,
          {
            title: "Reduce reader limits?",
            confirmLabel: "Reduce limits",
            acknowledgement: `I understand this may let ${readerLabel(agent)} look up more from ${peerName}.`,
          },
        ))
      ) {
        nextFocus.current = saveButton.current;
        return;
      }
      if (!live.current) return;
      const current = await snapshot(chain, roster, restrictions);
      if (!live.current) return;
      if (
        !equal(current.connection, data.connection) ||
        !current.agents.has(id) ||
        readerLabel(current.agents.get(id)) !== readerLabel(agent) ||
        current.agents.get(id).provider !== agent.provider ||
        !equal(current.rules.get(id) || empty, saved)
      )
        throw Error("Changed reader");
      const state = draft.all || draft.domains.length ? "active" : "revoked";
      const result = await save(chain, {
        agent_id: id,
        state,
        deny_all: draft.all,
        denied_domains: draft.domains,
        expected_revision: saved.revision,
      });
      const row = result.restriction;
      const checked = limits(row, data.connection);
      if (
        result.remote_chain_id !== chain ||
        row.local_agent_id !== id ||
        row.state !== state ||
        !equal(checked, { ...draft, revision: saved.revision + 1 })
      )
        throw Error("Unverified save");
      current.rules.set(id, checked);
      setData(current);
      edit(checked);
      setNotice(`Reader limits saved for ${readerLabel(agent)}. These limits only affect live lookups from ${peerName}.`);
      nextFocus.current = noticeRef.current;
    } catch {
      setError(
        "Couldn’t confirm these limits. Reload to see what is saved before trying again.",
      );
    } finally {
      setBusy(false);
    }
  }

  return html`<section aria-label="Local reader limits">
    <p>
      Choose what an agent here can look up on ${peerName}.
      ${HelpTip && html`<${HelpTip} text="A live lookup asks the other network for information now. Blocking it leaves copies already saved here alone." />`}
      A limit cannot grant access. It does not change saved copies, agent
      visibility or what you share.
    </p>
    <details class="fed-reader-guide">
      <summary>How do I check access before changing it?</summary>
      <ol>
        <li>
          Open <strong>Check a domain across agents</strong>. Enter a topic name
          such as <code>finance.payroll</code>. SAGE calls this a domain.
        </li>
        <li>
          Choose <strong>Review</strong> beside the agent. Check its name, tool
          and ID. The topic you checked appears first, even if the other
          network hasn’t offered it. “No local block” does not grant access.
        </li>
        <li>
          Block a topic or remove a block. Compare the proposed changes with the
          saved limits. Only <strong>Save reader limits</strong> applies
          changes.
        </li>
      </ol>
    </details>
    ${paused && html`<p>Sharing is paused. Saved limits apply when sharing resumes.</p>`}
    <div role="alert" hidden=${!error} class="fed-err">${error}</div>
    ${!data && busy && html`<p role="status">Checking reader limits…</p>`}
    ${
      data &&
      !error &&
      html`<div class="fed-agent-picker">
        <${DomainReview}
          data=${data}
          chain=${chain}
          offers=${offers}
          choose=${choose}
          selected=${id}
          draft=${draft}
          disabled=${busy || dirty || !!pending}
        />
        <label for=${"fed-reader-" + chain}>Local agent</label>
        <select
          id=${"fed-reader-" + chain}
          ref=${picker}
          value=${id}
          disabled=${busy || dirty || !!pending || !data.agents.size}
          onChange=${(e) => choose(e.target.value)}
        >
          <option value="">
            ${data.agents.size ? "Choose an agent…" : "No eligible agents"}
          </option>
          ${[...data.agents].map(
            ([key, a]) =>
              html`<option key=${key} value=${key}>
                ${[readerLabel(a), a.provider, key].filter(Boolean).join(" · ")}
              </option>`,
          )}
        </select>
        ${agent && html`<code>Agent ID · ${id}</code>`}
      </div>`
    }
    ${
      agent &&
      !error &&
      html`<div>
        <p><strong>Saved:</strong> ${describe(saved)}</p>
        <label class="fed-agent-toggle"
          ><input
            type="checkbox"
            checked=${draft.all}
            disabled=${busy || !!pending}
            onChange=${(e) => change({ ...draft, all: e.target.checked })}
          />
          Block all live lookups, including future domains</label
        >
        <p>
          Blocking <code>finance.payroll</code> also blocks broader searches of
          <code>finance</code> and anything under payroll. It leaves
          <code>finance.travel</code> alone.
        </p>
        ${
          offers === null
            ? html`<p>
                Shared domains unavailable. You can still set local limits.
              </p>`
            : html`<p>
                Last reported offers and your blocked domains. No local block
                still requires permission from ${peerName}.
              </p>`
        }
        <div class="fed-reader-list">
          ${names.map((domain, index) => {
            const description = `fed-reader-rule-${chain}-${index}`;
            const exact = draft.domains.includes(domain);
            const before = blockedBy(saved, domain) || "No local block",
              after = blockedBy(draft, domain) || "No local block";
            return html`<div key=${domain}>
              <div>
                ${domain === reviewTopic && html`<small>Topic you checked</small>`}
                <code>${domain}</code>
                <div id=${description}>
                  <small>Saved: ${before}</small>
                  ${before !== after && html`<small><strong>After saving: ${after}</strong></small>`}
                </div>
              </div>
              <button
                class="btn"
                disabled=${busy || draft.all}
                aria-describedby=${description}
                aria-label=${(exact ? "Remove block for " : "Block ") + domain}
                onClick=${() => toggle(domain)}
              >
                ${exact ? "Remove block" : "Block"}
              </button>
            </div>`;
          })}
        </div>
        <form
          class="fed-reader-add"
          onSubmit=${(e) => {
            e.preventDefault();
            if (!busy && !draft.all && canAdd) {
              toggle(pending);
              setName("");
            }
          }}
        >
          <label
            >Block another domain
            <input
              type="text"
              class="fed-share-input"
              disabled=${busy || draft.all}
              placeholder="finance.payroll"
              value=${name}
              onInput=${(e) => setName(e.target.value)}
            />
          </label>
          <button
            type="submit"
            class="btn"
            disabled=${busy || draft.all || !canAdd}
          >
            Add block
          </button>
        </form>
        ${pending && html`<p role="status">${canAdd ? "Choose Add block before saving." : "Use one domain that isn’t already blocked. Use the switch above to block everything."}</p>`}
        ${dirty && html`<p><strong>After saving:</strong> ${describe(draft)}</p>`}
        ${broader && html`<div class="fed-reader-impact">
          <strong>More live lookups may be possible</strong>
          <p tabindex="0">${impact}</p>
        </div>`}
        <div class="fed-perm-actions">
          <button
            class="btn btn-primary"
            ref=${saveButton}
            disabled=${busy || !dirty || !!pending}
            onClick=${submit}
          >
            Save reader limits
          </button>
          ${(dirty || pending) && html`<button class="btn" disabled=${busy} onClick=${() => {
            nextFocus.current = picker.current;
            choose(id, reviewTopic);
          }}>Discard edits</button>`}
        </div>
        <span role="status" ref=${noticeRef} tabindex="-1">${notice}</span>
      </div>`
    }
    ${
      ((!dirty && !pending) || error) &&
      html`<button class="btn" disabled=${busy} onClick=${reload}>
        ${error && dirty ? "Discard edits and reload" : "Reload reader limits"}
      </button>`
    }
  </section>`;
}
