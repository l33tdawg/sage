// SAGE Dashboard API client

const API_BASE = '';

// Auth check — returns { auth_required, authenticated }
export async function checkAuth(signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/auth/check`, { signal, cache: 'no-store' });
    if (!res.ok) throw new Error('dashboard authentication check failed');
    const status = await res.json();
    if (typeof status?.auth_required !== 'boolean' || typeof status.authenticated !== 'boolean') {
        throw new Error('Incomplete dashboard status');
    }
    return status;
}

// Lock — invalidates session, returns to lock screen
export async function lockSession(signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/auth/lock`, { method: 'POST', signal });
    if (!res.ok) throw new Error('Lock not confirmed');
    return res.json();
}

// Login — returns { ok, error? }
export async function login(passphrase) {
    const res = await fetch(`${API_BASE}/v1/dashboard/auth/login`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ passphrase }),
    });
    return res.json();
}

// A 401 is a rejected recovery key, not a passphrase validation error.
export async function recoverVault(recoveryKey, newPassphrase) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/ledger/recover`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ recovery_key: recoveryKey, new_passphrase: newPassphrase }),
    });
    return { ...await res.json(), keyRejected: res.status === 401 };
}

export async function fetchMemories(params = {}) {
    const q = new URLSearchParams();
    if (params.domain) q.set('domain', params.domain);
    if (params.status) q.set('status', params.status);
    if (params.limit) q.set('limit', params.limit);
    if (params.offset) q.set('offset', params.offset);
    if (params.cursor) q.set('cursor', params.cursor);
    if (params.sort) q.set('sort', params.sort);
    if (params.agent) q.set('agent', params.agent);
    if (params.tag) q.set('tag', params.tag);
    if (params.from) q.set('from', params.from);
    if (params.to) q.set('to', params.to);
    if (params.q) q.set('q', params.q);
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/list?${q}`);
    if (!res.ok) throw new Error((await res.json().catch(() => ({}))).error || res.statusText);
    return res.json();
}

export async function fetchLineage(id, signal, message = false) {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/${encodeURIComponent(id)}/lineage${message ? '?message=1' : ''}`, {cache: 'no-store', signal});
    if (!res.ok) {
        const error = new Error('Source trail unavailable');
        error.lineageInactive = res.status === 503 && res.headers.get('Sage-Lineage') === 'inactive';
        throw error;
    }
    return res.json();
}

export async function previewMemoryRead(id, request, signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/${encodeURIComponent(id)}/read-preview`, {
        method: 'POST', cache: 'no-store', signal,
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(request),
    });
    if (!res.ok) throw new Error('Read preview unavailable');
    return res.json();
}

export async function fetchGraph(limit = 500, status = '', signal, domain = '') {
    const q = status ? `?limit=${limit}&status=${encodeURIComponent(status)}` : `?limit=${limit}`;
    const drill = domain ? '&domain=' + encodeURIComponent(domain) : '';
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/graph${q}${drill}`, { signal, cache: 'no-store' });
    if (!res.ok) throw new Error('memory graph is temporarily unavailable');
    return res.json();
}

export async function fetchTimeline(params = {}) {
    const q = new URLSearchParams();
    if (params.from) q.set('from', params.from);
    if (params.to) q.set('to', params.to);
    if (params.domain) q.set('domain', params.domain);
    if (params.bucket) q.set('bucket', params.bucket);
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/timeline?${q}`);
    return res.json();
}

export async function fetchStats() {
    const res = await fetch(`${API_BASE}/v1/dashboard/stats`);
    if (!res.ok) throw new Error('memory statistics are temporarily unavailable');
    return res.json();
}

export async function fetchMemoryAdoptionProgress(signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/adoption-progress`, { signal, cache: "no-store" });
    if (!res.ok) throw new Error('automatic memory repair status is temporarily unavailable');
    return res.json();
}

export async function fetchMemoryAdoptionInventory({ after = '', limit = 50 } = {}) {
    const query = new URLSearchParams({ limit: String(limit) });
    if (after) query.set('after', after);
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/adoption-inventory?${query}`, { cache: "no-store" });
    const payload = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(payload.error || 'historical memory inventory is temporarily unavailable');
    return payload;
}

async function postMemoryAdoptionResolution(path, body) {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/${path}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
    });
    const payload = await res.json().catch(() => ({}));
    if (!res.ok) {
        throw Object.assign(new Error(payload.error || 'automatic memory repair could not be updated'), { status: res.status });
    }
    return payload;
}

export async function retryMemoryAdoption({ projectionRevision, expectedCount }) {
    return postMemoryAdoptionResolution('adoption-retry', {
        projection_revision: projectionRevision,
        expected_count: expectedCount,
    });
}

export async function assignMemoryAdoption({ projectionRevision, expectedCount, memoryIDs, targetAgentID }) {
    return postMemoryAdoptionResolution('adoption-assign', {
        projection_revision: projectionRevision,
        expected_count: expectedCount,
        memory_ids: memoryIDs,
        target_agent_id: targetAgentID,
    });
}

export async function deprecateMemoryAdoption({ projectionRevision, expectedCount, confirmation, memoryIDs = [] }) {
    return postMemoryAdoptionResolution('adoption-deprecate', {
        projection_revision: projectionRevision,
        expected_count: expectedCount,
        confirmation,
        memory_ids: memoryIDs,
    });
}

export async function fetchHealth() {
    const res = await fetch(`${API_BASE}/v1/dashboard/health`, { cache: 'no-store' });
    if (!res.ok) throw new Error('dashboard health is temporarily unavailable');
    return res.json();
}

async function postSignerFenceRecovery(path, body) {
    const res = await fetch(`${API_BASE}${path}`, {
        method: 'POST',
        cache: 'no-store',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
    });
    const payload = await res.json().catch(() => ({}));
    if (!res.ok) {
        const error = new Error(payload.error || `Signer recovery request failed (${res.status})`);
        error.status = res.status;
        error.detail = typeof payload.detail === 'string' ? payload.detail : '';
        error.payload = payload;
        throw error;
    }
    return payload;
}

// Operator recovery for a held signer fence. The node reads the proof or the
// abandon preconditions itself; this client can only name the signer and the
// operator's recorded reason.
export async function liftSignerFence({ signer, reason = '' }) {
    return postSignerFenceRecovery('/v1/dashboard/signer-fence/lift', { signer, reason });
}

export async function abandonSignerFence({
    signer,
    reason,
    acknowledgePayloadLoss,
    peerRedeliveryAcknowledged,
}) {
    return postSignerFenceRecovery('/v1/dashboard/signer-fence/abandon', {
        signer,
        reason,
        acknowledge_payload_loss: acknowledgePayloadLoss === true,
        peer_redelivery_acknowledged: peerRedeliveryAcknowledged === true,
    });
}

export async function fetchValidators() {
    const res = await fetch(`${API_BASE}/v1/dashboard/chain/validators`);
    if (!res.ok) throw new Error('validators fetch failed');
    return res.json();
}

export async function fetchScopes() {
	const res = await fetch(`${API_BASE}/v1/dashboard/chain/scopes`);
	if (!res.ok) throw new Error('scopes fetch failed');
	return res.json();
}

export async function fetchMcpConfig() {
    const res = await fetch(`${API_BASE}/v1/mcp-config`);
    if (!res.ok) throw new Error('mcp-config fetch failed');
    return res.json();
}

export async function fetchReranker() {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/reranker`);
    if (!res.ok) throw new Error('reranker fetch failed');
    return res.json();
}

export async function saveReranker({ enabled, url, model }) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/reranker`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ enabled, url, model }),
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || 'save failed'); }
    return res.json();
}

export async function fetchOnboarding() {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/onboarding`);
    if (!res.ok) throw new Error('onboarding fetch failed');
    return res.json();
}

export async function saveOnboarding(done) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/onboarding`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ done }),
    });
    if (!res.ok) throw new Error('onboarding save failed');
    return res.json();
}

export async function detectReranker() {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/reranker/detect`);
    if (!res.ok) throw new Error('reranker detect failed');
    return res.json();
}

export async function testReranker({ url, model }) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/reranker/test`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ url, model }),
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || 'test failed'); }
    return res.json();
}

export async function deleteMemory(id) {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/${encodeURIComponent(id)}`, { method: 'DELETE' });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || res.statusText); }
    return res.json();
}

export async function updateMemory(id, data) {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(data),
    });
    return res.json();
}

export async function bulkUpdateMemories(ids, { domain, addTags } = {}) {
    const body = { ids };
    if (domain) body.domain = domain;
    if (addTags) body.add_tags = addTags;
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/bulk`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || res.statusText); }
    const result = await res.json();
    const { total, updated, changed, unchanged, failed_ids } = result;
    const validCount = n => Number.isInteger(n) && n >= 0;
    if (total !== ids.length || !validCount(updated) || updated > total ||
        !['updated', 'partial'].includes(result.status)) {
        throw Error('Could not confirm the update. Refresh and review the selected memories.');
    }
    // Earlier servers only counted accepted records, including existing tags.
    if (changed === undefined && unchanged === undefined && failed_ids === undefined) {
        return { ...result, tone: 'warning', message: `${updated} of ${total} accepted. Refresh to check changes.` };
    }
    if ((result.status === "partial") !== (updated < total) || !updated ||
        !validCount(changed) || !validCount(unchanged) || changed + unchanged !== updated ||
        !Array.isArray(failed_ids) || failed_ids.length !== total - updated ||
        new Set(failed_ids).size !== failed_ids.length || failed_ids.some(id => !ids.includes(id))) {
        throw Error('Could not confirm individual results. Refresh and review the selected memories.');
    }
    const summary = addTags?.length && !domain
        ? `Tag “${addTags[0]}” · ${changed} added · ${unchanged} already tagged`
        : `${changed} changed · ${unchanged} unchanged`;
    return { ...result, tone: failed_ids.length ? 'warning' : 'success',
        message: failed_ids.length ? summary + ` · ${failed_ids.length} not updated` : summary };
}

export async function sendPipelineNote(toAgent, payload, intent) {
    const res = await fetch(`${API_BASE}/v1/dashboard/pipeline/send`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ to_agent: toAgent, payload, intent: intent || 'note' }),
    });
    return res.json();
}

export async function assignTask(id, assignee) {
    const res = await fetch(`${API_BASE}/v1/dashboard/tasks/${encodeURIComponent(id)}/assign`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ assignee: assignee || '' }),
    });
    return res.json();
}

export async function importMemories(file) {
    const form = new FormData();
    form.append('file', file);
    const res = await fetch(`${API_BASE}/v1/dashboard/import`, {
        method: 'POST',
        body: form,
    });
    return res.json();
}

export async function importPreview(file) {
    const form = new FormData();
    form.append('file', file);
    const res = await fetch(`${API_BASE}/v1/dashboard/import/preview`, {
        method: 'POST',
        body: form,
    });
    const data = await res.json();
    if (!res.ok && !data?.error) throw Error('Could not scan the file. Check the connection and try again.');
    return data;
}

export async function importConfirm(importId) {
    const res = await fetch(`${API_BASE}/v1/dashboard/import/confirm`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ import_id: importId }),
    });
    if (!res.ok) throw Object.assign(new Error('Import confirmation failed'), { status: res.status });
    return res.json();
}

export async function fetchCleanupSettings(signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/cleanup`, { signal, cache: 'no-store', redirect: 'error' });
    return cleanupResponse(res);
}

async function cleanupResponse(res) {
    if ([401, 403].includes(res.status)) throw new Error('Only the current local Root can review cleanup.');
    if (res.status === 409) throw new Error('A cleanup is already active. Check its progress.');
    if (!res.ok) throw new Error('Cleanup request failed (' + res.status + '). Check the node and try again.');
    return res.json();
}

export async function saveCleanupSettings(config) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/cleanup`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(config),
    });
    return cleanupResponse(res);
}

export async function runCleanup(dryRun = true, config = undefined, signal, expected) {
    const res = await fetch(`${API_BASE}/v1/dashboard/cleanup/run`, {
        signal, redirect: 'error',
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ dry_run: dryRun, config, expected }),
    });
    if (dryRun) return cleanupResponse(res);
    if ([400, 401, 403, 409].includes(res.status)) {
        const message = res.status === 409 ? 'Cleanup activity or rules changed. Review the latest result and preview again.'
            : res.status === 400 ? 'Cleanup rules were rejected.' : 'Only the current local Root can request cleanup.';
        throw Object.assign(new Error(message), { rejected: true });
    }
    const data = await res.json().catch(() => null);
    if (res.status !== 202 || data?.state !== 'queued' || data.dry_run !== false || !Number.isFinite(Date.parse(data.started_at)))
        throw new Error('Unconfirmed cleanup request');
    return data;
}

// ─── Synaptic Ledger (Encryption) API ───

export async function fetchLedgerStatus() {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/ledger`);
    return res.json();
}

export async function enableLedger(passphrase) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/ledger/enable`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ passphrase }),
    });
    return res.json();
}

export async function changeLedgerPassphrase(oldPassphrase, newPassphrase) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/ledger/change-passphrase`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ old_passphrase: oldPassphrase, new_passphrase: newPassphrase }),
    });
    return res.json();
}

export async function disableLedger(passphrase) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/ledger/disable`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ passphrase }),
    });
    return res.json();
}

// ─── Network Agent API ───

export async function fetchAgents() {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/agents`);
    const data = await res.json();
    if (!res.ok) throw new Error(data?.error || `Could not load agents (${res.status})`);
    return data;
}

async function appV23AccessRequest(path, options = {}) {
    const method = String(options.method || 'GET').toUpperCase();
    const timeoutMs = method === 'GET' ? 15_000 : 85_000;
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), timeoutMs);
    let res;
    try {
        res = await fetch(`${API_BASE}${path}`, { ...options, signal: controller.signal });
    } catch (cause) {
        if (cause?.name === 'AbortError') {
            const error = new Error(
                method === 'GET'
                    ? 'Access controls did not refresh in time. The controls are available again; reload to retry.'
                    : 'Consensus did not answer in time. The change may already be committed; reload before trying it again.',
            );
            error.code = 'access_control_timeout';
            error.status = 0;
            throw error;
        }
        if (method !== 'GET') {
            // A transport failure after the request left the browser does not
            // prove that consensus rejected it. Classify mutation-side
            // network failures as indeterminate so CEREBRUM refreshes and
            // blocks duplicate authority changes until state is verified.
            const error = new Error(
                'The connection ended before consensus confirmation. The change may already be committed; reload and verify before trying it again.',
                { cause },
            );
            error.code = 'access_control_transport_uncertain';
            error.status = 0;
            throw error;
        }
        throw cause;
    } finally {
        clearTimeout(timeout);
    }
    let data = {};
    try { data = await res.json(); } catch (_) {}
    if (!res.ok) {
        const error = new Error(data?.error || `Access-control request failed (${res.status})`);
        error.code = data?.code || 'access_control_request_failed';
        error.status = res.status;
        throw error;
    }
    return data;
}

export async function fetchAppV23Access() {
    return appV23AccessRequest('/v1/dashboard/network/access', { cache: 'no-store' });
}

function pendingReviewQuery(revision) {
    if (revision === undefined) return '';
    if (!Number.isSafeInteger(revision) || revision < 0) throw new Error('Reload the registration before reviewing.');
    return '?pending_revision=' + revision;
}

export async function updateAppV23AgentPolicy(id, policy, revision) {
    return appV23AccessRequest(`/v1/dashboard/network/access/agents/${encodeURIComponent(id)}/policy` + pendingReviewQuery(revision), {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(policy),
    });
}

export async function updateAppV26AgentDisplayName(id, name) {
    return appV23AccessRequest(`/v1/dashboard/network/access/agents/${encodeURIComponent(id)}/name`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name }),
    });
}

export async function putAppV23AccessGroup(groupID, group) {
    return appV23AccessRequest(`/v1/dashboard/network/access/groups/${encodeURIComponent(groupID)}`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(group),
    });
}

export async function deleteAppV23AccessGroup(groupID, expectedRevision) {
    return appV23AccessRequest(`/v1/dashboard/network/access/groups/${encodeURIComponent(groupID)}`, {
        method: 'DELETE',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ expected_revision: expectedRevision }),
    });
}

export async function fetchAppV23LinkedReaders(remoteChainID, remoteAgentID) {
    const query = new URLSearchParams({
        remote_chain_id: remoteChainID,
        remote_agent_id: remoteAgentID,
    });
    return appV23AccessRequest(`/v1/dashboard/network/access/linked-readers?${query.toString()}`);
}

export async function fetchAppV23LinkedReaderIdentities() {
    return appV23AccessRequest('/v1/dashboard/network/access/linked-readers');
}

export async function checkAppV23LinkedReaderEligibility(remoteChainID, remoteAgentID) {
    return appV23AccessRequest('/v1/dashboard/network/access/linked-readers/eligibility', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            remote_chain_id: remoteChainID,
            remote_agent_id: remoteAgentID,
        }),
    });
}

export async function mutateAppV23LinkedReader(mutation) {
    return appV23AccessRequest('/v1/dashboard/network/access/linked-readers', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(mutation),
    });
}

export async function fetchAppV23LinkedMessageConsent(remoteChainID, remoteAgentID, localAgentID) {
    const query = new URLSearchParams({
        remote_chain_id: remoteChainID,
        remote_agent_id: remoteAgentID,
        local_agent_id: localAgentID,
    });
    return appV23AccessRequest(`/v1/dashboard/network/access/linked-messages/consent?${query.toString()}`);
}

export async function fetchAppV23RemoteHostedMessageCandidates(remoteChainID, localAgentID) {
    const query = new URLSearchParams({
        remote_chain_id: remoteChainID,
        local_agent_id: localAgentID,
    });
    return appV23AccessRequest(`/v1/dashboard/network/access/linked-messages/candidates?${query.toString()}`);
}

export async function putAppV23LinkedMessageConsent(consent) {
    return appV23AccessRequest('/v1/dashboard/network/access/linked-messages/consent', {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(consent),
    });
}

export async function fetchAgent(id) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/agents/${encodeURIComponent(id)}`);
    return res.json();
}

export async function createAgent(data) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/agents`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(data),
    });
    if (res.status === 401 || res.status === 403) return { denied: true };
    if (res.status !== 201) throw new Error('Registration unconfirmed');
    return res.json();
}

export async function updateAgent(id, data) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/agents/${encodeURIComponent(id)}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(data),
    });
    return res.json();
}

export async function removeAgent(id, force = false, revision) {
    const q = force ? '?force=true' : pendingReviewQuery(revision);
    return appV23AccessRequest(`/v1/dashboard/network/agents/${encodeURIComponent(id)}${q}`, {
        method: 'DELETE',
    });
}

export async function downloadBundle(id) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/agents/${encodeURIComponent(id)}/bundle`);
    if (!res.ok) return null;
    const blob = await res.blob();
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `sage-agent-${id.slice(0, 8)}.zip`;
    a.click();
    URL.revokeObjectURL(url);
    return true;
}

export async function fetchTemplates() {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/templates`);
    return res.json();
}

export async function fetchRedeployStatus() {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/redeploy/status`);
    if (!res.ok) throw new Error('Deployment status unavailable');
    return res.json();
}

export async function startRedeploy(operation, agentId) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/redeploy`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ operation, agent_id: agentId }),
    });
    if (!res.ok) return { error: 'Deployment could not be confirmed. Check Agents.' };
    return res.json();
}

export async function fetchUnregisteredAgents() {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/unregistered`);
    return res.json();
}

export async function mergeAgent(sourceAgentId, targetAgentId) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/merge`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ source_agent_id: sourceAgentId, target_agent_id: targetAgentId }),
    });
    return res.json();
}

export async function fetchBootInstructions() {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/boot-instructions`);
    return res.json();
}

export async function saveBootInstructions(instructions) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/boot-instructions`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ instructions }),
    });
    return res.json();
}

export async function createPairingCode(agentId) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/agents/${encodeURIComponent(agentId)}/pair`, {
        method: 'POST',
    });
    return res.json();
}

export async function rotateAgentKey(agentId) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/agents/${encodeURIComponent(agentId)}/rotate-key`, {
        method: 'POST',
    });
    return res.json();
}

export async function handoverRootCredential(expectedGeneration, confirmationPhrase) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/access/root/handover`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
            confirm_irreversible: true,
            confirmation_phrase: confirmationPhrase,
            expected_generation: Number(expectedGeneration),
        }),
    });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(body.error || 'Root handover failed');
    return body;
}

// ─── Tags API ───

export async function fetchTags() {
    const res = await fetch(`${API_BASE}/v1/dashboard/tags`);
    return res.json();
}

export async function fetchMemoryTags(id) {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/${encodeURIComponent(id)}/tags`);
    return res.json();
}

export async function setMemoryTags(id, tags) {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/${encodeURIComponent(id)}/tags`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ tags }),
    });
    return res.json();
}

// ─── Domain ownership (RBAC) transfer API (v11.3.0) ───
// A domain_tag is the RBAC unit. Transferring it moves ownership + read/write
// access of the WHOLE domain (every memory in it) to the target agent.
// Authorship (submitting_agent) is NOT rewritten; only on-chain RBAC ownership
// and access move.

// List a source agent's domains with whether the agent currently owns each
// -> { domains: [{ domain, is_owner }] }.
export async function fetchAgentDomains(agentId) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/agents/${encodeURIComponent(agentId)}/domains`);
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || res.statusText); }
    return res.json();
}

// Reassign a whole domain's RBAC ownership from source -> target. Returns the
// orchestration result honestly: { status, steps, purged_grants, grant_deferred,
// message }. status is 'ok' | 'partial' | 'error'; grant_deferred is true when
// the read/write grant to the new owner could not be signed locally.
export async function reassignDomainOwnership({ source_agent_id, target_agent_id, domain }, signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/network/reassign-domain-ownership`, {
        signal,
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ source_agent_id, target_agent_id, domain }),
    });
    if (!res.ok) {
        const e = await res.json().catch(() => ({}));
        throw Object.assign(new Error(e.error || res.statusText), { status: res.status, code: e.code });
    }
    return res.json();
}

// ─── Auto-start API ───

export async function fetchAutostart() {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/autostart`);
    return res.json();
}

export async function setAutostart(enabled) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/autostart`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ enabled }),
    });
    return res.json();
}

// ─── Recall Settings API ───

async function recallRequest(signal, options) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/recall`, {
        signal, cache: 'no-store', redirect: 'error', ...options,
    });
    if (!res.ok) throw Object.assign(new Error('Recall defaults unavailable'), { status: res.status });
    return res.json();
}

export function fetchRecallSettings(signal) {
    return recallRequest(signal);
}

export function saveRecallSettings(topK, minConfidence, expected, signal) {
    return recallRequest(signal, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ top_k: topK, min_confidence: minConfidence, expected }),
    });
}

// ─── Memory Mode API ───

export async function fetchMemoryMode() {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/memory-mode`);
    return res.json();
}

export async function saveMemoryMode(mode) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/memory-mode`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mode }),
    });
    return res.json();
}

// ─── Software Update API ───

// Apply only queues the job. Bound the acknowledgement (including its
// response body), never the actual download, and never replay a POST.
async function updateRequest(action, options = {}) {
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), action === 'status' ? 5_000 : 30_000);
    try {
        const res = await fetch(`${API_BASE}/v1/dashboard/settings/update/${encodeURIComponent(action)}`, {
            cache: 'no-store', ...options, signal: controller.signal,
        });
        return await res.json();
    } finally {
        clearTimeout(timeout);
    }
}

export function checkForUpdate() {
    return updateRequest('check');
}

export function fetchUpdateStatus() {
    return updateRequest('status');
}

export function applyUpdate(downloadUrl, checksum) {
    return updateRequest('apply', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ download_url: downloadUrl, checksum }),
    });
}

export async function restartServer(signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/update/restart`, {
        method: 'POST',
        signal,
    });
    return res.json();
}

// ─── Task Backlog API ───

export async function fetchTasks(params = {}) {
    const q = new URLSearchParams();
    if (params.all) q.set('all', 'true');
    if (params.domain) q.set('domain', params.domain);
    if (params.limit) q.set('limit', params.limit);
    const res = await fetch(`${API_BASE}/v1/dashboard/tasks?${q}`, {cache: 'no-store', signal: params.signal});
    if (!res.ok) throw Object.assign(new Error('Task board unavailable'), {status: res.status});
    return res.json();
}

export async function fetchTaskOwnership(id, card = false, signal, page = {}) {
    const query = new URLSearchParams();
    if (card) query.set('card', 'true');
    if (page.change) query.set('before_change', page.change);
    if (page.notice) query.set('before_notice', page.notice);
    const res = await fetch(`${API_BASE}/v1/dashboard/tasks/${encodeURIComponent(id)}/ownership${query.size ? '?' + query : ''}`, { cache: 'no-store', signal });
    if (!res.ok) throw Object.assign(new Error('Task ownership unavailable'), {status: res.status});
    return res.json();
}

export async function updateTaskStatus(id, taskStatus) {
    const res = await fetch(`${API_BASE}/v1/dashboard/tasks/${encodeURIComponent(id)}/status`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ task_status: taskStatus }),
    });
    const payload = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(payload.error || res.statusText || 'task status update failed');
    return payload;
}

export async function reorderTasks(taskStatus, taskIds) {
    const res = await fetch(`${API_BASE}/v1/dashboard/tasks/order`, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ task_status: taskStatus, task_ids: taskIds }),
    });
    return res.json();
}

export async function createTask(content, domain) {
    const res = await fetch(`${API_BASE}/v1/dashboard/tasks`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ content, domain }),
    });
    return res.json();
}

// Pipeline
export async function fetchPipeline(params = {}) {
    const q = new URLSearchParams();
    if (params.status) q.set('status', params.status);
    if (params.limit) q.set('limit', params.limit);
    if (params.history) q.set('history', '1');
    if (params.participant) {
        q.set('agent_id', params.participant.agent_id);
        q.set('direction', params.participant.direction);
        if (params.participant.remote_chain_id) q.set('remote_chain_id', params.participant.remote_chain_id);
        if (params.participant.peer_id) q.set('peer_id', params.participant.peer_id);
        if (params.participant.activity_id) {
            for (const key of ['activity_id', 'activity_flow', 'activity_kind']) q.set(key, params.participant[key]);
        }
        if (params.participant.sent_from) q.set('sent_from', params.participant.sent_from);
        if (params.participant.sent_before) q.set('sent_before', params.participant.sent_before);
    }
    if (params.cursor) q.set('cursor', params.cursor);
    const res = await fetch(`${API_BASE}/v1/dashboard/pipeline?${q}`, { cache: 'no-store', signal: params.signal });
    if (!res.ok) throw new Error((await res.json().catch(() => ({}))).error || res.statusText);
    return res.json();
}

export async function fetchCitingMemories(id, signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/pipeline/${encodeURIComponent(id)}/citations`, { cache: 'no-store', signal });
    if (!res.ok) throw Object.assign(new Error('Cannot check citations'), {status: res.status});
    return res.json();
}

export async function fetchCompletion(id, signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/pipeline/${encodeURIComponent(id)}/completion`, { cache: 'no-store', signal });
    if (!res.ok) throw new Error('Completion unavailable');
    return res.json();
}

export async function fetchPipelineStats(signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/pipeline/stats`, {cache: 'no-store', signal});
    if (!res.ok) throw Object.assign(new Error('Message totals unavailable'), {status: res.status});
    return res.json();
}

// ─── Governance API ───

export async function fetchGovProposals(status) {
    const params = status ? `?status=${encodeURIComponent(status)}` : '';
    const res = await fetch(`${API_BASE}/v1/dashboard/governance/proposals${params}`);
    if (!res.ok) throw new Error(await res.text());
    return res.json();
}

export async function fetchGovProposalDetail(proposalId, signal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/governance/proposals/${encodeURIComponent(proposalId)}`, { signal, cache: 'no-store' });
    if (!res.ok) throw new Error(await res.text());
    return res.json();
}

export async function submitGovProposal(proposal) {
    const res = await fetch(`${API_BASE}/v1/dashboard/governance/propose`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(proposal),
    });
    if (!res.ok) throw new Error(await res.text());
    return res.json();
}

export async function submitGovVote(proposalId, decision) {
    const res = await fetch(`${API_BASE}/v1/dashboard/governance/vote`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ proposal_id: proposalId, decision }),
    });
    if (!res.ok) throw new Error(await res.text());
    return res.json();
}

// fetchAppUpgradeStatus reports the chain's app version, its next rung, the
// pending plan and the active ballot, plus the two ceilings: what this binary
// can execute and how far its auto-voter goes on its own. A target above the
// auto-vote ceiling is deliberately dormant and can only advance on explicit
// votes.
export async function fetchAppUpgradeStatus() {
    const res = await fetch(`${API_BASE}/v1/dashboard/governance/upgrade-status`);
    if (!res.ok) throw new Error(await res.text());
    return res.json();
}

// submitAppUpgradePropose sends the dedicated UpgradePropose transaction — the
// generic governance-propose route refuses app-version upgrades by design.
export async function submitAppUpgradePropose(targetAppVersion, reason) {
    const res = await fetch(`${API_BASE}/v1/dashboard/governance/upgrade-propose`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ target_app_version: targetAppVersion, reason }),
    });
    if (!res.ok) throw new Error(await res.text());
    return res.json();
}

export async function fetchMemoryReanchorPlan() {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory-reanchor/plan`);
    if (!res.ok) {
        const body = await res.json().catch(() => ({}));
        const err = new Error(body.error || res.statusText);
        err.status = res.status;
        throw err;
    }
    return res.json();
}

// ─── Legacy remote tunnel API (v6.7.3) ───
// Kept for existing local installs that already use the old remote-URL wizard.
// ChatGPT setup now uses OpenAI Secure MCP Tunnel from the dashboard runbook.

export async function wizardCheckCloudflared() {
    const res = await fetch(`${API_BASE}/v1/wizard/chatgpt/check-cloudflared`, { method: 'POST' });
    return res.json();
}

// Returns the streaming Response object so the caller can read .body
// progressively. Each line is `step: msg\n`; final line is `done: <code>`.
export async function wizardInstallCloudflared() {
    return fetch(`${API_BASE}/v1/wizard/chatgpt/install-cloudflared`, { method: 'POST' });
}

export async function wizardStartLogin() {
    const res = await fetch(`${API_BASE}/v1/wizard/chatgpt/login`, { method: 'POST' });
    return res.json();
}

export async function wizardLoginStatus() {
    const res = await fetch(`${API_BASE}/v1/wizard/chatgpt/login-status`);
    return res.json();
}

export async function wizardCreateTunnel(subdomain, zone) {
    return fetch(`${API_BASE}/v1/wizard/chatgpt/create-tunnel`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ subdomain, zone }),
    });
}

export async function wizardMintToken(agentId, tokenName) {
    const res = await fetch(`${API_BASE}/v1/wizard/chatgpt/mint-token`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ agent_id: agentId, token_name: tokenName || 'chatgpt' }),
    });
    return res.json();
}

// ─── Same-machine connect (Phase 5b-1) ───
// Wire an AI tool running on THIS computer to SAGE by having the node write (or
// merge into) that tool's MCP config. provider is one of:
//   claude-code, codex, cursor (folder-scoped -> path required)
//   windsurf, claude-desktop (app-scoped -> path ignored)
// token is an optional claim token to adopt a preconfigured identity; when
// absent the agent auto-registers on first connect (same as the CLI).
// On bad input the endpoint returns 400 { error } -> we throw. On a run that
// executed it returns 200 { ok, files, provider, error? } which we return as-is
// so the caller can render partial results even when ok === false.
export async function connectProvider(provider, { path, token } = {}) {
    const res = await fetch(`${API_BASE}/v1/dashboard/connect/${encodeURIComponent(provider)}`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ path, token }),
    });
    if (!res.ok) {
        const e = await res.json().catch(() => ({}));
        throw new Error(e.error || `connect failed (HTTP ${res.status})`);
    }
    return res.json();
}

// ─── Remote connect (Phase 5b-2) ───
// Reports how a tool on ANOTHER computer can reach this node: an existing
// operator-managed HTTPS endpoint (has_tunnel + tunnel_mcp_url + oauth urls)
// and/or a direct LAN bind (lan_exposed + lan_mcp_url + self_signed). When
// neither is present the tool cannot reach this node yet.
export async function connectRemoteUrl() {
    const res = await fetch(`${API_BASE}/v1/dashboard/connect/remote-url`);
    if (!res.ok) {
        const e = await res.json().catch(() => ({}));
        throw new Error(e.error || `remote-url failed (HTTP ${res.status})`);
    }
    return res.json();
}

// Managed OpenAI tunnel-client sidecar for ChatGPT Secure MCP Tunnel.
export async function chatGPTTunnelStatus() {
    const res = await fetch(`${API_BASE}/v1/dashboard/chatgpt-tunnel/status`);
    if (!res.ok) throw new Error(`ChatGPT tunnel status failed (HTTP ${res.status})`);
    return res.json();
}
export function chatGPTTunnelInstall() {
    return fetch(`${API_BASE}/v1/dashboard/chatgpt-tunnel/install`, { method: 'POST' });
}
export function chatGPTTunnelSetup({ tunnel_id, api_key, profile }) {
    return fetch(`${API_BASE}/v1/dashboard/chatgpt-tunnel/setup`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ tunnel_id, api_key, profile }),
    });
}
export async function chatGPTTunnelStart({ tunnel_id, api_key, profile }) {
    const res = await fetch(`${API_BASE}/v1/dashboard/chatgpt-tunnel/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ tunnel_id, api_key, profile }),
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
export async function chatGPTTunnelStop() {
    const res = await fetch(`${API_BASE}/v1/dashboard/chatgpt-tunnel/stop`, { method: 'POST' });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}

// ─── Embeddings setup (turn on the bundled semantic embedder + re-embed) ───
export async function embeddingsStatus() {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/status`);
    if (!res.ok) throw new Error(`embeddings status failed (HTTP ${res.status})`);
    return res.json();
}
export async function checkOllamaEmbed() {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/check-ollama`, { method: 'POST' });
    return res.json();
}
export function installOllamaRuntime() {
    return fetch(`${API_BASE}/v1/dashboard/embeddings/install-ollama`, { method: 'POST' });
}
export async function startOllamaRuntime() {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/start-ollama`, { method: 'POST' });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
// Streaming endpoints — return the Response so the caller reads .body progressively
// (each line is "key: value\n"; final line is "done: 0|1").
export function pullEmbedModel() {
    return fetch(`${API_BASE}/v1/dashboard/embeddings/pull-model`, { method: 'POST' });
}
// reembedMemories STARTS (or re-attaches to) the server-side background re-embed
// job and returns its current snapshot {running, done, total, failed, error}.
// The job runs independently of this request — poll reembedProgress() for updates.
export async function reembedMemories() {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/reembed`, { method: 'POST' });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
export async function reembedProgress() {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/reembed/progress`);
    if (!res.ok) throw new Error(`reembed progress failed (HTTP ${res.status})`);
    return res.json();
}
export async function enableSemanticEmbeddings() {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/enable`, { method: 'POST' });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
export async function selectEmbeddingProvider(provider) {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/provider`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ provider }),
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
export async function deprecateUnreadable(cursor = '') {
    const suffix = cursor ? `?cursor=${encodeURIComponent(cursor)}` : '';
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/deprecate-unreadable${suffix}`, { method: 'POST' });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
// recoverOrphansPreview: how many unreadable memories the given OLD recovery key
// can decrypt (dry run, no mutation). recoverOrphans: actually re-key them.
export async function recoverOrphansPreview(recoveryKey) {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/recover-preview`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ recovery_key: recoveryKey }),
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
export async function recoverOrphans(recoveryKey) {
    const res = await fetch(`${API_BASE}/v1/dashboard/embeddings/recover`, {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ recovery_key: recoveryKey }),
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
// getRecoveryKey re-displays the vault recovery key after re-verifying the passphrase
// (the "back up my recovery key" path). Passphrase never stored; sent once per view.
export async function getRecoveryKey(passphrase) {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/ledger/recovery-key`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ passphrase }),
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}

// Records only the operator's acknowledgement that the current recovery key
// was stored safely. No recovery key or passphrase is sent on this request.
export async function confirmRecoveryKeyBackup() {
    const res = await fetch(`${API_BASE}/v1/dashboard/settings/ledger/recovery-key/confirm`, {
        method: 'POST',
    });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}

// ─── LAN node-join ceremony (Phase 5b-3, Flow 3) ───
// Host side: add another computer to your SAGE network as a non-validator peer.
async function njFetch(path, opts) {
    const res = await fetch(`${API_BASE}${path}`, opts);
    const text = await res.text();
    let data = {};
    try { data = text ? JSON.parse(text) : {}; } catch (e) { data = { error: text }; }
    if (!res.ok) throw Object.assign(new Error(data.error || text || `HTTP ${res.status}`), { status: res.status });
    return data;
}
const njPost = (path, body, signal) => njFetch(path, { method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body || {}), signal });

export const joinHostInterfaces = () => njFetch('/v1/dashboard/network/join/host/interfaces');
export const enableNetworkMode = () => njPost('/v1/dashboard/network/mode/enable');
export const joinHostStart = (lanIp) => njPost('/v1/dashboard/network/join/host/start', { lan_ip: lanIp, scoped: true }, AbortSignal.timeout(15000));
export const joinHostStatus = (id) => njFetch('/v1/dashboard/network/join/host/status?session_id=' + encodeURIComponent(id), { signal: AbortSignal.timeout(10000) });
export const joinHostApprove = (session_id, guest_node_id, sas) => njPost('/v1/dashboard/network/join/host/approve', { session_id, guest_node_id, sas }, AbortSignal.timeout(10000));
export const joinHostAbort = (session_id) => njFetch('/v1/dashboard/network/join/host/abort', {
    method: 'POST', headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify({ session_id }), keepalive: true, signal: AbortSignal.timeout(10000),
});
// Guest side: make THIS node part of another SAGE network.
export const joinGuestStart = (token, attempt_id) => njPost('/v1/dashboard/network/join/guest/start', { token, attempt_id }, AbortSignal.timeout(15000));
export const joinGuestStatus = (id) => njFetch('/v1/dashboard/network/join/guest/status' + (id ? '?attempt_id=' + encodeURIComponent(id) : ''), { signal: AbortSignal.timeout(10000) });
export const joinGuestCancel = (attempt_id) => njPost('/v1/dashboard/network/join/guest/cancel', { attempt_id }, AbortSignal.timeout(10000));
export const joinGuestRestart = (attempt_id) => njPost('/v1/dashboard/network/join/guest/restart', { attempt_id }, AbortSignal.timeout(10000));

// ============================================================================
// v11 federation JOIN ceremony (cookie-authed dashboard proxy). Off-consensus;
// the only chain writes are the two operators' own tx-33/tx-34, fired inside the
// node after each human confirmation.
// ============================================================================

async function fedFetch(path, opts) {
    const res = await fetch(`${API_BASE}${path}`, opts);
    const text = await res.text();
    let data = {};
    try { data = text ? JSON.parse(text) : {}; } catch (e) { data = { error: text }; }
    if (!res.ok) {
        const error = new Error(data.error || text || `HTTP ${res.status}`);
        error.status = res.status;
        error.data = data;
        throw error;
    }
    return data;
}
function fedPost(path, body, options = {}) {
    return fedFetch(path, {
        ...options,
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body || {}),
    });
}
function fedPut(path, body) {
    return fedFetch(path, {
        method: 'PUT',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body || {}),
    });
}

// Connections list / disconnect / reachability.
export function fedConnections(options) { return fedFetch('/v1/dashboard/federation/connections', options); }
// Suggested LAN endpoint to advertise in a join code (server-detected, so it is
// never localhost - which a peer on another machine can't reach).
export function fedLanEndpoint() { return fedFetch('/v1/dashboard/federation/lan-endpoint'); }
// Federation readiness (fork-ladder warm-up on a fresh node).
export function fedReadiness() { return fedFetch('/v1/dashboard/federation/readiness'); }
// Federation on/off (Settings).
export function fedSettingGet() { return fedFetch('/v1/dashboard/settings/federation'); }
export function fedSettingSet(enabled) { return fedPost('/v1/dashboard/settings/federation', { enabled }); }
// Directional, per-connection RBAC. Trust is established by the join ceremony;
// these grants can then change independently on either node.
export function fedShareableDomains(options) { return fedFetch('/v1/dashboard/federation/shareable-domains', options); }
export function fedPermissionsGet(chainId, live = true, options) {
    const suffix = live ? '' : '?live=0';
    return fedFetch(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/permissions${suffix}`, options);
}
export function fedPermissionsSet(chainId, permissions, expectedVersion) {
    if (!expectedVersion) throw new Error('Reload sharing rules before saving changes.');
    return fedPut(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/permissions`, {
        permissions, expected_version: expectedVersion,
    });
}
export function fedAgentExportsGet(chainId) { return fedFetch(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/agent-exports`); }
export function fedAgentExportSet(chainId, exportPolicy) { return fedPut(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/agent-exports`, exportPolicy); }
export function fedAgentExposureGet(chainId, signal) { return fedFetch(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/agent-exposure`, { signal, cache: "no-store" }); }
export function fedAgentExposureSet(chainId, exposurePolicy) { return fedPut(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/agent-exposure`, exposurePolicy); }
export function fedReaderRestrictionsGet(chainId) { return fedFetch(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/reader-restrictions`); }
export function fedReaderRestrictionSet(chainId, restriction) { return fedPut(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/reader-restrictions`, restriction); }
export function fedPause(chainId, paused) { return fedPut(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/pause`, { paused }); }
export function fedPipeContactsGet(chainId, live = true, agentId = '', cursors = {}, signal) {
    const query = new URLSearchParams();
    if (!live) query.set('live', '0');
    if (agentId) query.set('agent_id', agentId);
    if (cursors.local) query.set('local_cursor', cursors.local);
    if (cursors.remote) query.set('remote_cursor', cursors.remote);
    const suffix = query.size ? `?${query.toString()}` : '';
    return fedFetch(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/pipe-contacts${suffix}`, { signal });
}
export function fedPipeContactSet(chainId, agentId, contactId, accepting) {
    return fedPut(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/pipe-contacts`, {
        agent_id: agentId, contact_id: contactId, accepting: !!accepting,
    });
}
// Directional copy policy and status for one trusted connection.
export function fedSyncGet(chainId, options) { return fedFetch(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/sync`, options); }
// A source's Copy grant is permission; subscribe_domains is this receiver's
// independent choice to actually retain the offered domains locally.
export function fedSyncSet(chainId, subscribeDomains, expectedVersion) {
    if (!expectedVersion) throw new Error('Reload saved copy choices before making changes.');
    return fedPut(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/sync`, { subscribe_domains: subscribeDomains, expected_version: expectedVersion });
}
export function fedSyncStatus(chainId) { return fedFetch(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/sync/status`); }
export function fedSyncResend(chainId, memoryId) { return fedPost(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/sync/resend`, memoryId ? { memory_id: memoryId } : {}); }
export function fedRevoke(chainId) { return fedPost(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/revoke`); }
export function fedGetNetworkName() { return fedFetch('/v1/dashboard/federation/network-name'); }
export function fedSetNetworkName(name) { return fedPut('/v1/dashboard/federation/network-name', { name }); }
export function fedPeerStatus(chainId, retry = false) {
    const suffix = retry ? '?retry=1' : '';
    return fedFetch(`/v1/dashboard/federation/connections/${encodeURIComponent(chainId)}/status${suffix}`);
}

// N-member Sharing & Sync group control plane. These routes remain
// operator-only and SQLite-only; the UI surfaces 403/501 instead of silently
// pretending group management is available.
export function fedGroups() { return fedFetch('/v1/dashboard/federation/groups'); }
export function fedGroupsRefresh() { return fedPost('/v1/dashboard/federation/groups/refresh'); }
export function fedGroupCreate(name) { return fedPost('/v1/dashboard/federation/groups', { name }); }
export function fedGroupDomainAdd(groupId, domainTag, maxClearance) {
    return fedPost(`/v1/dashboard/federation/groups/${encodeURIComponent(groupId)}/domains`, {
        domain_tag: domainTag, max_clearance: Number(maxClearance),
    });
}
export function fedGroupDomainRemove(groupId, domainTag) {
    return fedPost(`/v1/dashboard/federation/groups/${encodeURIComponent(groupId)}/domains/remove`, { domain_tag: domainTag });
}
export function fedGroupSelfRole(groupId, role, selectedDomains) {
    return fedPost(`/v1/dashboard/federation/groups/${encodeURIComponent(groupId)}/self-role`, {
        role, selected_domains: selectedDomains || [],
    });
}
export function fedGroupRename(groupId, name) {
    return fedPut(`/v1/dashboard/federation/groups/${encodeURIComponent(groupId)}/name`, { name });
}
export function fedGroupMemberInvite(groupId, memberChain, memberPubkey, role, selectedDomains = [], ownedDomains = []) {
    return fedPost(`/v1/dashboard/federation/groups/${encodeURIComponent(groupId)}/members/invite`, {
        member_chain: memberChain, member_pubkey: memberPubkey, role,
        selected_domains: selectedDomains, owned_domains: ownedDomains,
    });
}
export function fedGroupMemberRemove(groupId, memberChain) {
    return fedPost(`/v1/dashboard/federation/groups/${encodeURIComponent(groupId)}/roster`, {
        entry_type: 'member_remove', payload: { member_chain: memberChain },
    });
}
export function fedGroupDissolve(groupId) {
    return fedPost(`/v1/dashboard/federation/groups/${encodeURIComponent(groupId)}/dissolve`);
}

// Host wizard.
// Route preparation is advisory and carries no peer identity or secret. The
// node chooses the best currently usable path; CEREBRUM never asks the operator
// to understand LAN versus relay topology.
export function fedJoinRoutes() { return fedFetch('/v1/dashboard/federation/join/routes'); }
export function fedHostCreate(endpoint, transport = 'auto') { return fedPost('/v1/dashboard/federation/join/host/create', { endpoint, transport }); }
export function fedHostScanReturn(sessionId, returnUri) { return fedPost('/v1/dashboard/federation/join/host/scan-return', { session_id: sessionId, return_uri: returnUri }); }
export function fedHostStatus(sessionId) { return fedFetch(`/v1/dashboard/federation/join/host/${encodeURIComponent(sessionId)}`); }
export function fedHostApprove(sessionId, grant) { return fedPost(`/v1/dashboard/federation/join/host/${encodeURIComponent(sessionId)}/approve`, grant); }
export function fedHostAbort(sessionId) { return fedPost(`/v1/dashboard/federation/join/host/${encodeURIComponent(sessionId)}/abort`); }

// Guest wizard.
export function fedGuestScan(uri, endpoint, signal) {
    return fedPost('/v1/dashboard/federation/join/guest/scan', { uri, endpoint }, { signal });
}
export function fedGuestRequest(body) { return fedPost('/v1/dashboard/federation/join/guest/request', body); }
export function fedGuestStatus(sessionId) { return fedFetch(`/v1/dashboard/federation/join/guest/${encodeURIComponent(sessionId)}/status`); }
export function fedGuestAbort(sessionId) { return fedPost(`/v1/dashboard/federation/join/guest/${encodeURIComponent(sessionId)}/abort`); }
export function fedGuestConfirm(body) { return fedPost('/v1/dashboard/federation/join/guest/confirm', body); }

// Managed reranker sidecar (guided setup: detect llama-server, download the
// pinned model, spawn + enable).
export async function rerankerSetupStatus() {
    const res = await fetch(`${API_BASE}/v1/dashboard/reranker/setup/status`);
    if (!res.ok) throw new Error(`reranker setup status failed (HTTP ${res.status})`);
    return res.json();
}
// Streaming: returns the Response; each line is "key: value\n" with
// "progress: <done> <total>" updates and a final "done: 0|1".
export function rerankerSetupDownload() {
    return fetch(`${API_BASE}/v1/dashboard/reranker/setup/download`, { method: 'POST' });
}
export async function rerankerSetupStart() {
    const res = await fetch(`${API_BASE}/v1/dashboard/reranker/setup/start`, { method: 'POST' });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
export async function rerankerSetupStop() {
    const res = await fetch(`${API_BASE}/v1/dashboard/reranker/setup/stop`, { method: 'POST' });
    if (!res.ok) { const e = await res.json().catch(() => ({})); throw new Error(e.error || `HTTP ${res.status}`); }
    return res.json();
}
export function rerankerSetupInstallEngine() {
    return fetch(`${API_BASE}/v1/dashboard/reranker/setup/install-engine`, { method: 'POST' });
}

// Memory gate review queue (internal/voter.Gate).
export async function fetchMemoryGateReviewQueue({ limit = 50, cursor = '' } = {}) {
    const query = new URLSearchParams({ limit: String(limit) });
    if (cursor) query.set('cursor', cursor);
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/review-queue?${query}`);
    const payload = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(payload.error || 'the memory review queue is temporarily unavailable');
    return payload;
}

export async function decideMemoryGateReview(memoryId, decision, note = '') {
    const res = await fetch(`${API_BASE}/v1/dashboard/memory/${encodeURIComponent(memoryId)}/review`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ decision, note }),
    });
    const payload = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(payload.error || 'the review decision could not be saved');
    return payload;
}
