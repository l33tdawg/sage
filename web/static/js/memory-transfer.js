import { reassignDomainOwnership } from "./api.js?v=1";
import {
  enqueueGovernedTransfer,
  runWithGovernanceCooldown,
} from "./governance-retry.js";

const { useLayoutEffect, useState, useRef } = preactHooks;
const html = window.html;
async function lookup(domain, signal) {
  const res = await fetch(
    `/v1/dashboard/network/domain-transfer-review?${new URLSearchParams({ domain })}`,
    { signal, cache: "no-store" },
  );
  const data = await res.json().catch(() => ({}));
  if (!res.ok) throw Error(data.error || "Could not verify ownership.");
  const valid = (a) =>
    typeof a?.id === "string" &&
    a.id.trim() !== "" &&
    a.id === a.id.trim() &&
    typeof a.name === "string";
  if (
    data.domain !== domain ||
    !valid(data.owner) ||
    !Array.isArray(data.targets) ||
    !data.targets.every(valid) ||
    new Set([data.owner, ...data.targets].map((a) => a.id)).size !==
      data.targets.length + 1
  )
    throw Error("Cannot verify the owner or recipients.");
  return data;
}
function Identity({ agent }) {
  return html`<strong>${agent.name || "Registered identity"}</strong
    ><small>${agent.id}</small>`;
}
function TransferReview({ domains, close, finish }) {
  const dialog = useRef(),
    heading = useRef(),
    live = useRef(false),
    started = useRef(false);
  const [domain, choose] = useState(
    domains.length === 1 ? domains[0].domain : "",
  );
  const [state, set] = useState({}),
    [target, pick] = useState(null),
    [progress, report] = useState("");
  useLayoutEffect(() => {
    const el = dialog.current;
    live.current = true;
    el.showModal();
    return () => {
      live.current = false;
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    if (!domain) return;
    const c = new AbortController();
    set({});
    lookup(domain, c.signal)
      .then((data) => {
        if (!c.signal.aborted) set({ data });
      })
      .catch((e) => {
        if (!c.signal.aborted) set({ error: e.message });
      });
    return () => c.abort();
  }, [domain]);
  useLayoutEffect(() => {
    heading.current?.focus();
  }, [target, domain, state]);
  async function transfer() {
    if (started.current) return;
    started.current = true;
    const source = state.data.owner.id;
    const queued = enqueueGovernedTransfer(() =>
      runWithGovernanceCooldown(
        async () => {
          if (!live.current) throw Error("Review closed before submission.");
          const controller = new AbortController();
          const timeout = setTimeout(() => controller.abort(), 60000);
          try {
            return await reassignDomainOwnership(
              {
                source_agent_id: source,
                target_agent_id: target.id,
                domain,
              },
              controller.signal,
            );
          } finally {
            clearTimeout(timeout);
          }
        },
        {
          onCooldown: ({ current, until }) => {
            if (live.current)
              report(`Waiting for governance · block ${current} of ${until}`);
          },
        },
      ),
    );
    report(
      queued.position > 1
        ? `Queued · position ${queued.position}`
        : "Submitting transfer…",
    );
    let outcome;
    try {
      const result = await queued.promise;
      if (
        result.domain !== domain ||
        result.target !== target.id ||
        result.source !== (result.already_owned ? target.id : source) ||
        !["ok", "partial"].includes(result.status)
      )
        throw Error();
      if (result.status === "partial" || result.grant_deferred)
        outcome = {
          tone: "warning",
          message:
            "Transfer partially completed. Check ownership and access before retrying.",
        };
      else if (result.already_owned)
        outcome = {
          tone: "info",
          message:
            "The selected agent already owns this domain. No transfer was needed.",
        };
      else if (
        Number.isInteger(result.purged_grants) &&
        result.purged_grants >= 0
      )
        outcome = {
          tone: "success",
          message: `Domain ownership transferred. Prior grants removed: ${result.purged_grants}. Authorship is unchanged.`,
        };
      else throw Error();
    } catch (e) {
      outcome = {
        tone: "error",
        message:
          e.code === "owner_changed"
            ? "The domain owner changed. Review the current owner again."
            : e.status === 403
              ? "Transfer denied. Check operator access."
              : "Transfer not confirmed. Check ownership and governance history before retrying.",
      };
    }
    finish(outcome, live.current);
  }
  const data = state.data;
  return html`<dialog
    class="mx-evidence mx-transfer"
    ref=${dialog}
    aria-labelledby="mx-transfer-title"
    onClose=${close}
    onCancel=${(e) => {
      if (started.current) e.preventDefault();
    }}
  >
    <div class="mx-row">
      <h2 tabindex="-1" ref=${heading} id="mx-transfer-title">
        ${target ? "Confirm ownership transfer" : domain ? "Select the new owner" : "Choose a domain"}
      </h2>
      <button disabled=${!!progress} onClick=${() => dialog.current.close()}>
        Cancel
      </button>
    </div>
    ${!domains.length && html`<p role="status">This agent has no domains to review.</p>`}
    ${
      domains.length > 1 &&
      !target &&
      html`<label
        >Domain<select
          value=${domain}
          onChange=${(e) => choose(e.target.value)}
        >
          <option value="">Choose one</option>
          ${domains.map((d) => html`<option value=${d.domain}>${d.domain}</option>`)}
        </select></label
      >`
    }
    ${
      domain &&
      html`<p>Whole domain · <strong>${domain}</strong></p>
        ${
          state.error
            ? html`<p role="alert">${state.error}</p>`
            : !data
              ? html`<p role="status">Checking ownership…</p>`
              : html` <section>
                    Current owner<${Identity} agent=${data.owner} />
                  </section>
                  ${
                    target
                      ? html`
                          <section>
                            New owner<${Identity} agent=${target} />
                          </section>
                          <p>
                            This changes access for every memory in
                            <strong>${domain}</strong>, including unselected
                            records. The current owner loses ownership.
                            Unrelated grants are removed. Content and authorship
                            stay the same.
                          </p>
                          ${progress ? html`<p role="status">${progress}</p>` : html`<div class="mx-actions"><button onClick=${() => pick(null)}>Back</button><button class="mx-submit-forget" onClick=${transfer}>Transfer whole domain</button></div>`}
                        `
                      : html`<p>
                            Choose an eligible local agent to review the
                            transfer.
                          </p>
                          ${data.targets.length ? data.targets.map((a) => html`<button class="mx-recipient" onClick=${() => pick(a)}><${Identity} agent=${a} /></button>`) : html`<p role="status">No eligible recipients. An active Standard or Companion agent is required.</p>`}`
                  }`
        }`
    }
  </dialog>`;
}

export { TransferReview };
