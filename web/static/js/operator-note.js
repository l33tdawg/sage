const { useLayoutEffect, useRef, useState } = preactHooks;
const html = window.html;

export async function recipients(signal) {
  const res = await fetch("/v1/dashboard/pipeline/recipients", {
    signal,
    cache: "no-store",
  });
  if (!res.ok) throw Error("Unavailable");
  const { agents } = await res.json();
  if (
    !Array.isArray(agents) ||
    agents.some(
      (a) =>
        !a ||
        typeof a.agent_id !== "string" ||
        !a.agent_id ||
        a.agent_id.trim() !== a.agent_id ||
        typeof a.name !== "string" ||
        typeof a.provider !== "string",
    ) ||
    new Set(agents.map((a) => a.agent_id)).size !== agents.length
  )
    throw Error("Invalid directory");
  return agents
    .map(({ agent_id, name, provider }) => ({ agent_id, name, provider }))
    .sort(
      (a, b) =>
        a.name.localeCompare(b.name) || a.agent_id.localeCompare(b.agent_id),
    );
}

async function submit(recipient, intent, payload, signal) {
  const res = await fetch("/v1/dashboard/pipeline/send", {
    method: "POST",
    signal,
    redirect: "error",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({
      to_agent: recipient.agent_id,
      reviewed_recipient: recipient,
      intent,
      payload,
    }),
  });
  if (res.status === 409) return { step: "changed" };
  if ([400, 401, 403, 413, 429].includes(res.status))
    return { step: "rejected", status: res.status };
  if (res.status !== 201) throw Error("Unknown");
  const d = await res.json();
  if (
    d.status !== "pending" ||
    d.to_agent !== recipient.agent_id ||
    typeof d.pipe_id !== "string" ||
    !d.pipe_id.trim()
  )
    throw Error("Unknown");
  return { step: "queued", id: d.pipe_id };
}

function shortID(id) {
  return id.length > 16 ? id.slice(0, 6) + "…" + id.slice(-6) : id;
}

export function OperatorNote({ close, find, localAgentID }) {
  const dialog = useRef();
  const request = useRef();
  const [agents, setAgents] = useState([]);
  const [id, select] = useState("");
  const [body, write] = useState("");
  const [intent, label] = useState("");
  const [state, set] = useState({ step: "loading" });
  const { step } = state;
  const recipient = agents.find((a) => a.agent_id === id);
  const sending = step === "sending";
  const size = new TextEncoder();
  const tooLong =
    size.encode(body.trim()).length > 262144 ||
    size.encode(intent.trim()).length > 8192;
  const title = {
    loading: "New note",
    unavailable: "New note",
    edit: "New note",
    review: "Review note",
    sending: "Sending note…",
    changed: "Recipient changed",
    rejected: "Note not sent",
    unknown: "Delivery unconfirmed",
    queued: "Note queued",
  }[step];
  useLayoutEffect(() => {
    const el = dialog.current;
    el.showModal();
    return () => {
      request.current?.abort();
      el.close();
    };
  }, []);
  useLayoutEffect(() => {
    dialog.current.querySelector("h3").focus();
    if (step !== "loading") return;
    const c = new AbortController();
    recipients(c.signal)
      .then((list) => {
        if (c.signal.aborted) return;
        if (localAgentID) {
          const match = list.find(a => a.agent_id === localAgentID);
          if (!match) return set({ step: "changed" });
          select(localAgentID);
          setAgents([match]);
        } else setAgents(list);
        set({ step: "edit" });
      })
      .catch(() => {
        if (!c.signal.aborted) set({ step: "unavailable" });
      });
    return () => c.abort();
  }, [step, localAgentID]);
  async function send() {
    if (request.current || step !== "review") return;
    const c = new AbortController();
    request.current = c;
    set({ step: "sending" });
    const deadline = setTimeout(() => c.abort(), 20000);
    try {
      set(
        await submit(recipient, intent.trim() || "note", body.trim(), c.signal),
      );
    } catch {
      // A timeout can happen after insertion. Never turn it into a retry.
      set({ step: "unknown" });
    } finally {
      clearTimeout(deadline);
    }
  }

  return html`<dialog
    ref=${dialog}
    class="mx-note"
    aria-labelledby="note-title"
    onCancel=${(e) => {
      e.preventDefault();
      if (!sending) close();
    }}
  >
    <h3 tabindex="-1" id="note-title">${title}</h3>
    ${step === "loading" && html`<p role="status">Loading local agents…</p>`}
    ${step === "unavailable" && html`<p role="alert">Couldn’t load agents. Check your dashboard access.</p>`}
    ${
      step === "edit" &&
      (agents.length
        ? html`
            <p>Send as the operator to one local agent.</p>
            ${localAgentID ? html`<strong>${recipient.name || id}</strong>
              <small>${recipient.provider}</small>` : html`<label
              >Recipient<select
                value=${id}
                onChange=${(e) => select(e.target.value)}
              >
                <option value="">Choose an agent</option>
                ${agents.map((a) => html`<option value=${a.agent_id}>${[a.name, a.provider, shortID(a.agent_id)].filter(Boolean).join(" · ")}</option>`)}
              </select></label>`}
            ${recipient && html`<small>Agent ID · ${id}</small>`}
            <label
              >Intent (optional)<input
                placeholder="note"
                value=${intent}
                onInput=${(e) => label(e.target.value)}
            /></label>
            <label
              >Note<textarea
                rows="5"
                value=${body}
                onInput=${(e) => write(e.target.value)}
              />
            </label>
            ${tooLong && html`<p role="alert">Keep the note within 256 KiB and the intent within 8 KiB.</p>`}
          `
        : html`<p>
            No active local agents. Connect an agent before sending a note.
          </p>`)
    }
    ${
      step === "review" &&
      html` <strong>${recipient.name || id}</strong>
        <small>${recipient.provider}</small>
        <small>Agent ID · ${id}</small>
        <p>Intent · ${intent.trim() || "note"}</p>
        <p class="mx-note-body">${body.trim()}</p>
        <small
          >From Operator · Expires after 24 hours. No search results or memories
          are attached.</small
        >`
    }
    ${step === "changed" && html`<p>The agent changed or is no longer active. Nothing was sent. ${localAgentID ? "Return to the network and check the agent ID." : "Choose a recipient again."}</p>`}
    ${step === "rejected" && html`<p role="alert">${state.status === 429 ? "The inbox is full." : state.status === 413 ? "The note is too large." : "The dashboard rejected this note. Check your access."}</p>`}
    ${step === "unknown" && html`<p role="alert">The note may have been queued. Refresh message history and check for it before sending again.</p>`}
    ${
      step === "queued" &&
      html`<p role="status">Pending · ${recipient.name || id}</p>
        <small>Message ID · ${state.id}</small>
        <p>Check message history for pickup or completion.</p>`
    }
    <div class="mx-delivery">
      ${!sending && html`<button onClick=${close}>${["edit", "review", "loading"].includes(step) ? "Cancel" : localAgentID ? "Back to agent" : "Back to messages"}</button>`}
      ${step === "queued" && html`<button class="mx-primary" onClick=${() => find(state.id)}>Find in history</button>`}
      ${step === "edit" && agents.length > 0 && html`<button class="mx-primary" disabled=${!recipient || !body.trim() || tooLong} onClick=${() => set({ step: "review" })}>Review note</button>`}
      ${step === "review" && html`<button onClick=${() => set({ step: "edit" })}>Edit</button><button class="mx-primary" onClick=${send}>Send note</button>`}
      ${
        !localAgentID && step === "changed" &&
        html`<button
          onClick=${() => {
            request.current = null;
            select("");
            setAgents([]);
            set({ step: "loading" });
          }}
        >
          Reload agents
        </button>`
      }
    </div>
  </dialog>`;
}
