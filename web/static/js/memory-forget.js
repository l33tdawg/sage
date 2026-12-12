import { fetchLineage } from "./api.js?v=1";
import { checkTrail } from "./memory-lineage.js?v=1";

const { useLayoutEffect, useState, useRef } = preactHooks;
const html = window.html;

const messages = {
  sending: "Submitting the forget request…",
  challenge_opened:
    "Challenge opened. Another eligible reviewer must confirm before the memory is deprecated.",
  consensus_submitted:
    "Submitted to consensus. Deprecation has not been confirmed.",
  confirmation_pending:
    "Confirmation pending. Check the ledger before taking further action.",
  deprecated: "Deprecation confirmed. The audit history remains.",
  unknown:
    "Outcome unknown. The request may have reached the ledger. Check its status before submitting again.",
  stale:
    "Not sent. The reviewed memory could not be verified. Refresh and review it again.",
  denied: "Not authorized. Check operator access.",
  held: "Not sent. Signing is temporarily unavailable. Try again later.",
  rejected: "The ledger rejected the forget request.",
};
async function submit(id, review) {
  const c = new AbortController();
  const timeout = setTimeout(() => c.abort(), 30000);
  try {
    const res = await fetch(
      `/v1/dashboard/memory/${encodeURIComponent(id)}/forget`,
      {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify(review),
        signal: c.signal,
        redirect: "error",
      },
    );
    if (res.status === 403 || res.status === 401) return "denied";
    if (res.status === 412) return "stale";
    const data = await res.json();
    if (res.status === 503 && data.error?.startsWith("Not sent:"))
      return "held";
    if (
      res.status === 409 &&
      data.error?.startsWith("memory deprecation was rejected:")
    )
      return "rejected";
    if (res.status === 202 && data.status === "confirmation_pending")
      return data.status;
    if (
      res.status === 200 &&
      ["challenge_opened", "consensus_submitted", "deprecated"].includes(
        data.status,
      )
    )
      return data.status;
    return "unknown";
  } catch {
    return "unknown";
  } finally {
    clearTimeout(timeout);
  }
}

// Keep receipts above Workspace: a forget event can clear it before the
// HTTP response arrives. Never deduce a verdict from a missing map node.
function useForget() {
  // Resolve the refresh target at completion, not at submission. The user
  // may have navigated between the library and the map while awaiting consensus.
  const refresh = useRef();
  const locks = useRef(new Map());
  const [notice, setNotice] = useState(null);
  const [sending, setSending] = useState(false);
  const title = useRef();
  useLayoutEffect(() => {
    if (notice?.status === "sending") title.current?.focus();
  }, [notice]);
  async function send(id, review) {
    if (locks.current.has(id) || sending) return;
    locks.current.set(id, "sending");
    setSending(true);
    setNotice({ id, status: "sending" });
    const status = await submit(id, review);
    if (["denied", "stale", "held", "rejected"].includes(status))
      locks.current.delete(id);
    else locks.current.set(id, status);
    setSending(false);
    setNotice({ id, status });
    refresh.current?.();
  }
  return {
    send,
    refresh,
    sending,
    previous: (id) => messages[locks.current.get(id)],
    notice: (visible) =>
      notice &&
      html`<section class="mx-receipt" aria-label="Forget request">
        <div class="mx-row">
          <strong tabindex="-1" ref=${title}>Forget request</strong
          >${!sending && html`<button onClick=${() => setNotice(null)}>Dismiss</button>`}
        </div>
        ${visible(notice.id) && html`<small>Memory ${notice.id}</small>`}
        <p role="status">${messages[notice.status]}</p>
      </section>`,
  };
}

function ForgetReview({ record, send, close }) {
  const dialog = useRef();
  const [review, setReview] = useState(null);
  useLayoutEffect(() => {
    const el = dialog.current,
      c = new AbortController();
    el.showModal();
    fetchLineage(record.id, c.signal)
      .then((data) => {
        const { record: m, chain_id } = checkTrail(data, { id: record.id });
        if (
          typeof chain_id !== "string" ||
          m.status !== "committed" ||
          m.domain !== record.domain ||
          m.author !== (record.agent_is_root ? "CEREBRUM Root" : record.agent)
        )
          throw Error();
        if (!c.signal.aborted) setReview({ m, chain_id });
      })
      .catch(() => {
        if (!c.signal.aborted) setReview(false);
      });
    return () => {
      c.abort();
      el.close();
    };
  }, []);
  return html`<dialog
    class="mx-evidence mx-forget"
    aria-labelledby="mx-forget-title"
    ref=${dialog}
    onClose=${close}
  >
    <div class="mx-row">
      <h2 id="mx-forget-title">Review forget request</h2>
      <button onClick=${() => dialog.current.close()}>Cancel</button>
    </div>
    ${
      review === null
        ? html`<p role="status">Checking the ledger…</p>`
        : !review
          ? html`<p role="alert">
              Could not verify a committed memory. Refresh the view and check
              access.
            </p>`
          : html` <small
                >${review.m.domain} · Filed by ${review.m.author}</small
              >
              <p class="mx-tag-content" tabindex="0">${review.m.content}</p>
              <small>Memory ${review.m.id} · Chain ${review.chain_id}</small>
              <p>
                Once deprecated, this memory leaves normal search and recall.
                Its audit history remains. Another reviewer may need to confirm
                the request.
              </p>
              <button
                class="mx-submit-forget"
                onClick=${() => {
                  dialog.current.close();
                  send(record.id, {
                    chain_id: review.chain_id,
                    content_hash: review.m.content_hash,
                  });
                }}
              >
                Submit forget request
              </button>`
    }
  </dialog>`;
}

export { useForget, ForgetReview };
