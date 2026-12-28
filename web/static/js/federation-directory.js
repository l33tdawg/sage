// A legacy peer may explicitly report "all". Missing or malformed policy
// is never evidence that the operator chose to show every agent.
export function normalizeFedAgentExposure(response, chain) {
    const exposure = response?.exposure;
    if (response?.remote_chain_id !== chain || !exposure ||
        !['all', 'selected', 'none'].includes(exposure.mode) ||
        !Number.isSafeInteger(exposure.revision) || exposure.revision < 0) return null;
    const ids = exposure.agent_ids ?? [];
    if (!Array.isArray(ids) || ids.some(id => typeof id !== 'string' || !/^[a-f0-9]{64}$/.test(id)) ||
        new Set(ids).size !== ids.length || (ids.length > 0) !== (exposure.mode === 'selected')) return null;
    const binding = exposure.remote_chain_id === chain && exposure.peer_agent_id && exposure.policy_epoch &&
        exposure.remote_ca_pin ? JSON.stringify([chain, exposure.peer_agent_id, exposure.policy_epoch, exposure.remote_ca_pin]) : null;
    return { binding, mode: exposure.mode, agent_ids: [...ids].sort(), revision: exposure.revision, configured: exposure.configured === true };
}

// Federation membership and memory grants are separate product controls.
export function federationAgentVisible(policy, agentID) {
    return !!policy && (policy.mode === 'all' || (policy.mode === 'selected' && (policy.agent_ids || []).includes(agentID)));
}

export function filterFederationAgents(agents, query, { provider = '', visibility = 'all', policy } = {}) {
    const terms = String(query || '').trim().toLowerCase().split(/\s+/).filter(Boolean);
    return (agents || []).filter(agent => {
        const text = [agent.name, agent.display_name, agent.registered_name, agent.provider, agent.agent_id]
            .map(value => String(value || '').toLowerCase()).join(' ');
        return terms.every(term => text.includes(term)) && (!provider || (agent.provider || 'Agent') === provider) &&
            (visibility === 'all' || federationAgentVisible(policy, agent.agent_id) === (visibility === 'visible'));
    });
}

// Individual and filtered changes produce an exact selection. Only the explicit
// "Show all agents" action opts future enrollments into this connection.
export function updateFederationVisibility(policy, agents, agentIDs, visible) {
    const eligible = new Set(agents.map(agent => agent.agent_id));
    const selected = new Set(agents.filter(agent => federationAgentVisible(policy, agent.agent_id)).map(agent => agent.agent_id));
    for (const id of agentIDs) {
        if (!eligible.has(id)) continue;
        if (visible) selected.add(id); else selected.delete(id);
    }
    return { mode: selected.size ? 'selected' : 'none', agent_ids: [...selected].sort() };
}

export function federationVisibilityEqual(left, right) {
    return !!left && !!right && left.mode === right.mode &&
        JSON.stringify([...(left.agent_ids || [])].sort()) === JSON.stringify([...(right.agent_ids || [])].sort());
}

// A late frame from the map's expand handler or the clicked review shortcut
// may land after the review heading takes focus. Recover only from those
// known focus origins; remain out of the way if the operator has moved on.
export function shouldRefocusReviewHeading(active, target) {
    if (!active || active === target) return false;
    if (active.closest?.("dialog[open], [role='alertdialog']")) return false;
    if (active.tagName === "BODY") return true;
    if (active.classList?.contains?.("fed-conn-expand")) return true;
    return !!active.closest?.(".fed-connectome");
}

export function stageFederationDomains(draft, catalog, domains, permission) {
    if (!draft || !['read', 'copy', 'remove'].includes(permission)) return draft;
    const next = { ...draft };
    for (const domain of domains) {
        if (!Object.hasOwn(catalog, domain) || catalog[domain].can_share === false) continue;
        next[domain] = permission === 'remove' ? { read: false, write: false, copy: false } : { ...(next[domain] || { read: false, write: false, copy: false }), [permission]: true };
    }
    return next;
}

export function FederationDirectory({ networkID, agentReview, peerName, localName, local, remote, automatic, copyAddress, loadMore, catalog, stageDomains, draft, disabled, visibility, showSharing = true }) {
    const html = window.html;
    const { useState, useEffect } = preactHooks;
    const [dismissed, dismiss] = useState(null);
    const review = agentReview && agentReview !== dismissed ? agentReview : null;
    const heading = preactHooks.useRef(null);
    preactHooks.useLayoutEffect(() => {
        if (review) setSide('local');
        if (!agentReview) return undefined;
        const target = heading.current;
        target?.focus();
        if (!review) return undefined;
        const frame = requestAnimationFrame(() => {
            if (target?.isConnected && shouldRefocusReviewHeading(document.activeElement, target))
                target.focus();
        });
        return () => cancelAnimationFrame(frame);
    }, [review, agentReview]);
    const [query, setQuery] = useState('');
    const [side, setSide] = useState('local');
    const [provider, setProvider] = useState('');
    const [visibilityFilter, setVisibilityFilter] = useState('all');
    const [visibilityDraft, setVisibilityDraft] = useState(null);
    const [comparison, compare] = useState(null);
    const comparisonHeading = preactHooks.useRef(null);
    const [acknowledged, acknowledge] = useState(null);
    const [domainQuery, setDomainQuery] = useState('');
    const [selected, setSelected] = useState([]);
    const [notice, setNotice] = useState('');
    const [loading, setLoading] = useState('');
    const [pages, setPages] = useState({});
    const [copied, setCopied] = useState('');
    const [domainLimit, setDomainLimit] = useState(24);
    const savedVisibility = visibility && visibility.policy;
    // A draft belongs to one saved revision. Never apply an old selection
    // over a newly loaded policy, even briefly while the panel rerenders.
    preactHooks.useLayoutEffect(() => {
        setVisibilityDraft(null);
        acknowledge(null);
    }, [savedVisibility]);
    preactHooks.useLayoutEffect(() => {
        if (comparison) comparisonHeading.current?.focus();
    }, [comparison]);
    const policy = visibilityDraft || savedVisibility;
    const roster = visibility && Array.isArray(visibility.agents) ? visibility.agents : [];
    const visibilityReady = !!savedVisibility && visibility && Array.isArray(visibility.agents);
    const exact = review && roster.filter(a => a.agent_id === review.agentID);
    const changedRule = review && visibilityReady && savedVisibility.revision !== review.revision;
    // A fixed list is rebuilt from the eligible roster. If a previously
    // selected ID fell out of it, saving could remove more than this one ID.
    const eligibleIDs = new Set(roster.map(a => a.agent_id));
    const incomplete = review && savedVisibility?.agent_ids?.some(id => !eligibleIDs.has(id));
    const visibilityDisabled = !visibilityReady || visibility.saving || !!changedRule || !!incomplete;
    const visibilityDirty = visibilityReady && !federationVisibilityEqual(policy, savedVisibility);
    const changeVisibility = (agentIDs, visible) => {
        if (visibilityDisabled || unrelated) return;
        if (review && visible === federationAgentVisible(savedVisibility, review.agentID)) {
            setVisibilityDraft(null);
            return;
        }
        setVisibilityDraft(current => updateFederationVisibility(current || savedVisibility, roster, agentIDs, visible));
    };
    const changeAll = visible => {
        if (!visibilityDisabled) setVisibilityDraft({ mode: visible ? 'all' : 'none', agent_ids: [] });
    };
    const chooseSide = next => { if (next === side) return; setSide(next); setQuery(''); setProvider(''); setVisibilityFilter('all'); };
    const domains = Object.keys(catalog || {}).filter(domain => catalog[domain].can_share !== false && domain.toLowerCase().includes(domainQuery.toLowerCase()));
    const stage = (items, permission) => {
        if (disabled || !items.length) return;
        stageDomains(items, permission);
        setNotice(`${items.length} domains staged for ${permission === 'remove' ? 'removal from memory sharing' : permission === 'read' ? 'Read' : 'Copy'}. Review the permissions below and save to apply. Messaging remains governed by node trust.`);
        setSelected([]);
    };
    const localCursor = pages.local && pages.local.cursor;
    const remoteCursor = pages.remote && pages.remote.cursor;
    // Only explicitly browsed continuation pages add probes. Keep one current
    // page per side, revalidated independently of the parent's first-page poll.
    useEffect(() => {
        let live = true;
        let timer;
        const refresh = async () => {
            await Promise.all([['local', localCursor], ['remote', remoteCursor]].filter(([, cursor]) => cursor).map(async ([side, cursor]) => {
                try {
                    const grant = await loadMore(side, cursor);
                    if (live) setPages(current => current[side] && current[side].cursor === cursor ? { ...current, [side]: { cursor, grant } } : current);
                } catch {
                    if (live) setPages(current => current[side] && current[side].cursor === cursor ? { ...current, [side]: { cursor, grant: null, error: true } } : current);
                }
            }));
            if (live) timer = setTimeout(refresh, 8000);
        };
        if (localCursor || remoteCursor) timer = setTimeout(refresh, 8000);
        return () => { live = false; clearTimeout(timer); };
    }, [localCursor, remoteCursor, peerName]);
    const more = async (side, cursor) => {
        setLoading(side);
        try {
            const grant = await loadMore(side, cursor);
            setPages(current => ({ ...current, [side]: { cursor, grant } }));
        }
        catch (error) { setNotice(error.message || 'Could not load more agents. Try again.'); }
        finally { setLoading(''); }
    };
    const copy = async (agent, nodeName) => {
        try {
            if (await copyAddress(agent) === false) throw new Error('Could not copy the address.');
            setCopied(agent.address);
            setNotice(`Message address copied for ${agent.display_name || agent.registered_name || 'agent'} on ${nodeName}.`);
        } catch { setNotice('Could not copy the agent address. Try again.'); }
    };
    const operatorRoster = (review || side === 'local') && !!visibility;
    const activePage = pages[side];
    const grant = activePage ? activePage.grant : (side === 'local' ? local : remote);
    const contacts = grant && Array.isArray(grant.contacts) ? grant.contacts : [];
    const allAgents = (operatorRoster ? roster : contacts).slice().sort((a, b) =>
        String(a.display_name || a.name || a.registered_name || a.agent_id).localeCompare(String(b.display_name || b.name || b.registered_name || b.agent_id)));
    // Keep rows and keyboard focus stable while editing a filtered selection.
    // Visibility filters reflect the saved policy until Save confirms the draft.
    const agents = review ? (operatorRoster && exact.length === 1 ? exact : []) : filterFederationAgents(allAgents, query, { provider, visibility: operatorRoster ? visibilityFilter : 'all', policy: savedVisibility });
    const providers = [...new Set(allAgents.map(agent => agent.provider || 'Agent'))].sort();
    const visibleCount = roster.filter(agent => federationAgentVisible(policy, agent.agent_id)).length;
    const savedVisibleCount = roster.filter(agent => federationAgentVisible(savedVisibility, agent.agent_id)).length;
    const changedAgents = visibilityDirty ? roster.filter(agent =>
        federationAgentVisible(policy, agent.agent_id) !== federationAgentVisible(savedVisibility, agent.agent_id)) : [];
    const changedCount = changedAgents.length;
    const shownIDs = new Set(agents.map(agent => agent.agent_id));
    const outside = changedAgents.filter(agent => !shownIDs.has(agent.agent_id)).length;
    const removedIDs = visibilityDirty ? savedVisibility.agent_ids.filter(id =>
        !eligibleIDs.has(id) && !policy.agent_ids.includes(id)) : [];
    const needsReview = !review && (outside > 0 || removedIDs.length > 0);
    const reviewed = acknowledged === visibilityDraft;
    const additions = changedAgents.filter(agent => federationAgentVisible(policy, agent.agent_id)).length;
    const filtersActive = !review && (!!query.trim() || !!provider || visibilityFilter !== 'all');
    // Never let a one-agent review commit unrelated choices from an earlier draft.
    const unrelated = review && visibilityDirty && (policy.mode === 'all' ||
        changedCount !== 1 || !agents.length ||
        federationAgentVisible(policy, review.agentID) === federationAgentVisible(savedVisibility, review.agentID));
    async function refreshVisibility() {
        const next = await visibility.refresh();
        if (!next || !visibilityDirty || !next.binding || next.binding !== savedVisibility.binding) return;
        // Only IDs edited on the previous roster were part of the operator's
        // decision. Resolve names and eligibility from the new roster below.
        compare({ current: next, requested: policy,
            ids: new Set(changedAgents.map(agent => agent.agent_id)) });
    }
    const previous = comparison?.current === savedVisibility && visibilityReady ? comparison : null;
    const compared = previous ? roster.filter(agent => previous.ids.has(agent.agent_id)) : [];
    const clearFilters = () => { setQuery(''); setProvider(''); setVisibilityFilter('all'); };
    const matchingVisible = agents.filter(agent => federationAgentVisible(policy, agent.agent_id)).length;
    return html`<section class="fed-directory" aria-label="Federation agent directory">
        <div class="fed-directory-heading"><div><h3 ref=${heading} tabindex="-1" class=${review ? "fed-agent-review" : ""}>${review ? "Review agent visibility" : "Agents across this connection"}</h3>
            <p>${automatic ? `Choose which agents ${peerName} can find. Memory sharing has its own controls.` : (automatic === false ? 'Update this peer for automatic discovery and messaging. Existing shared contacts are listed here.' : 'Checking the connection’s messaging capabilities…')}</p></div>
        </div>
        ${review ? html`<div class="fed-review-identity">
            <strong>${peerName}</strong><code>Network ID · ${review.chain}</code><code>Local agent ID · ${review.agentID}</code>
            <p role="status">${!operatorRoster ? 'Individual visibility is unavailable on this connection.' :
                !visibilityReady ? 'Waiting for a verified local roster.' :
                changedRule ? 'The saved visibility rule has changed. Check it again on the map before editing here.' :
                !agents.length ? 'No unique eligible agent with this ID. No other agent has been selected.' :
                incomplete ? 'Some saved agents are missing from the roster. Review the full directory before editing.' :
                unrelated ? 'Other unsaved changes exist. Open the full directory to review them before saving.' :
                savedVisibility.mode === 'all' ? 'Hiding this agent switches to a fixed list. Future agents will no longer appear automatically.' :
                'This changes who can find this agent. It does not change memory access.'}</p>
            <button class="btn" type="button" onClick=${() => { clearFilters(); dismiss(review); }}>Open full directory</button>
        </div>` : html`<div class="fed-directory-tabs" role="group" aria-label="Agent directories">
            <button type="button" aria-pressed=${side === 'local'} onClick=${() => chooseSide('local')}>Your agents${visibilityReady && html`<span>${roster.length}</span>`}${visibilityDirty && html`<small>Unsaved</small>`}</button>
            <button type="button" aria-pressed=${side === 'remote'} onClick=${() => chooseSide('remote')}>Agents on ${peerName}</button>
        </div>`}
        <article class="fed-directory-node">
            <header class="fed-directory-node-heading">
                <div><h4>${side === 'local' ? localName || 'This SAGE' : peerName}</h4>
                    <p>${operatorRoster ? `Visible agents appear in ${peerName}’s searches and directory.` : 'Copy an address to send work from your agent’s messaging tool.'}</p></div>
                ${operatorRoster && html`<span class="fed-visibility-count">${visibilityReady ? `${visibleCount} ${visibilityDirty ? 'will be visible' : 'visible'} · ${roster.length - visibleCount} hidden` : 'Loading visibility…'}</span>`}
            </header>
            ${!review && html`<div>
            ${operatorRoster && html`<div class="fed-visibility-policy">
                <span>${visibilityReady ? (policy.mode === 'all' ? 'All agents visible, including future agents' : policy.mode === 'none' ? 'All agents hidden' : 'Only selected agents visible') : 'Loading eligible agents…'}</span>
                <div><button type="button" class="btn" disabled=${visibilityDisabled || policy?.mode === 'all'} onClick=${() => changeAll(true)}>Show all agents</button>
                    <button type="button" class="btn" disabled=${visibilityDisabled || policy?.mode === 'none'} onClick=${() => changeAll(false)}>Hide all agents</button></div>
            </div>`}
            <div class="fed-directory-toolbar">
                <label class="fed-agent-search">Find an agent<input type="search" placeholder="Name, provider, or agent ID" value=${query} onInput=${e => setQuery(e.target.value)} /></label>
                <label class="fed-agent-provider">Provider<select aria-label="Filter by provider" value=${provider} onChange=${e => setProvider(e.target.value)}>
                    <option value="">All providers</option>${providers.map(value => html`<option key=${value} value=${value}>${value}</option>`)}</select></label>
            </div>
            ${operatorRoster && html`<div class="fed-visibility-filters" role="group" aria-label="Filter by visibility">
                ${[['all', 'All agents', roster.length], ['visible', 'Visible', savedVisibleCount], ['hidden', 'Hidden', roster.length - savedVisibleCount]].map(([value, label, count]) => html`<button type="button" key=${value} aria-pressed=${visibilityFilter === value} disabled=${!visibilityReady} onClick=${() => setVisibilityFilter(value)}>${label}<span>${visibilityReady ? count : '…'}</span></button>`)}
            </div>`}
            ${operatorRoster && visibilityDirty && visibilityFilter !== 'all' && html`<p class="fed-directory-filter-note">Visibility filters update after you save.</p>`}
            <div class="fed-directory-results"><span>${agents.length} ${agents.length === 1 ? 'agent' : 'agents'}${filtersActive ? ` matching of ${allAgents.length}` : (operatorRoster ? ' on this SAGE' : ' on this page')}</span>
                ${filtersActive && html`<button type="button" class="fed-directory-clear" onClick=${clearFilters}>Clear filters</button>`}
                ${operatorRoster && filtersActive && html`<div class="fed-directory-bulk">
                    <button type="button" class="btn" disabled=${visibilityDisabled || !agents.length || matchingVisible === agents.length} onClick=${() => changeVisibility(agents.map(agent => agent.agent_id), true)}>Show matching</button>
                    <button type="button" class="btn" disabled=${visibilityDisabled || !matchingVisible} onClick=${() => changeVisibility(agents.map(agent => agent.agent_id), false)}>Hide matching</button>
                </div>`}
            </div>
            </div>`}
            <div class="fed-directory-agents" aria-label=${operatorRoster ? 'Agent visibility choices' : 'Available agent contacts'}>${agents.map(agent => {
                const label = agent.display_name || agent.name || agent.registered_name || agent.agent_id.slice(0, 12);
                const visible = federationAgentVisible(policy, agent.agent_id);
                const changed = operatorRoster && visible !== federationAgentVisible(savedVisibility, agent.agent_id);
                return html`<div class=${`fed-directory-agent${operatorRoster && visible ? ' is-visible' : ''}${changed ? ' is-changed' : ''}`} key=${agent.agent_id}>
                    <span class="fed-agent-avatar" aria-hidden="true">${label.replace(/^(codex|claude-code|agent)\//, '').slice(0, 1).toUpperCase()}</span>
                    <div class="fed-agent-identity"><strong>${label}${operatorRoster && agent.messaging_blocked && html`<span class="fed-agent-not-accepting" title="Messaging is blocked by this agent’s security policy.">Not accepting</span>`}</strong>
                        <small>${agent.provider || 'Agent'}<span aria-hidden="true"> · </span><code title=${agent.agent_id}>${agent.agent_id.slice(0, 8)}</code>${agent.registered_name && agent.registered_name !== label && html`<span class="fed-agent-registered"> · ${agent.registered_name}</span>`}</small></div>
                    ${operatorRoster ? html`<label class="fed-agent-toggle fed-agent-visible">
                        <span>${visible ? 'Visible' : 'Hidden'}${changed && html`<small>Unsaved</small>`}</span>
                        <input type="checkbox" role="switch" checked=${visible} disabled=${visibilityDisabled || !!unrelated}
                            aria-label=${`Make ${label} visible to ${peerName}`}
                            onChange=${event => changeVisibility([agent.agent_id], event.target.checked)} />
                        <span class="fed-visibility-switch" aria-hidden="true"></span>
                    </label>` : html`<span class="fed-agent-messaging">${grant && grant.paused ? 'Connection paused' : agent.accepting && agent.available ? 'Messaging allowed' : 'Messaging blocked'}</span>
                        <button type="button" class="btn fed-address-copy" disabled=${!agent.address} aria-label=${`Copy address for ${label} on ${side === 'local' ? localName || 'this SAGE' : peerName}`} onClick=${() => copy(agent, side === 'local' ? localName || 'this SAGE' : peerName)}>${copied === agent.address ? 'Copied' : 'Copy address'}</button>`}
                </div>`;
            })}</div>
            ${!review && !agents.length && html`<div class="fed-directory-empty"><strong>${operatorRoster && !visibilityReady ? 'Agent visibility is unavailable' : filtersActive ? 'No agents match these filters' : 'No agents listed'}</strong>
                <p>${operatorRoster && !visibilityReady ? 'Refresh to load the current agents and visibility policy.' : filtersActive ? 'Try another name or clear the filters.' : operatorRoster ? 'Active, enrolled agents will appear here.' : 'This page has no available contacts. Check the next page if one is offered.'}</p></div>`}
            ${operatorRoster && previous && html`<section class="fed-visibility-preview" aria-label="Visibility comparison">
                <strong tabindex="-1" ref=${comparisonHeading}>Compare your earlier choices</strong>
                <p>${peerName} · ${networkID}</p>
                <p>Showing the latest saved rule. Refresh did not send your changes. Use the switches to stage any changes you still want.</p>
                <p>Future agents · You chose ${previous.requested.mode === 'all' ? 'visible' : 'hidden'} · Saved now: ${savedVisibility.mode === 'all' ? 'visible' : 'hidden'}</p>
                ${compared.length > 0 && html`<ul tabindex="0" aria-label="Earlier choices">
                    ${compared.map(agent => html`<li key=${agent.agent_id}>
                        <strong>${agent.display_name || agent.name || agent.registered_name || 'Agent'}</strong>
                        <code>${agent.agent_id}</code>
                        You chose ${federationAgentVisible(previous.requested, agent.agent_id) ? 'visible' : 'hidden'} ·
                        Saved now: ${federationAgentVisible(savedVisibility, agent.agent_id) ? 'visible' : 'hidden'}
                    </li>`)}
                </ul>`}
                ${compared.length < previous.ids.size && html`<p>Some agents are no longer on the eligible roster.</p>`}
                <button type="button" class="btn" onClick=${() => { compare(null); heading.current?.focus(); }}>Dismiss comparison</button>
            </section>`}
            ${operatorRoster && !review && visibilityDirty && html`<section class="fed-visibility-preview" aria-label="Pending visibility changes">
                <strong>What will change for ${peerName}</strong>
                <code>Network ID · ${networkID}</code>
                <p role="status">Show ${additions} · Hide ${changedCount - additions}${outside ? ` · ${outside} outside the current filters` : ''}</p>
                ${policy.mode === 'all' ? html`<p>Future eligible agents will also be visible.</p>` :
                    savedVisibility.mode === 'all' ? html`<p>Future agents will no longer appear automatically.</p>` :
                    html`<p>Future agents stay hidden until you choose them.</p>`}
                ${(changedCount > 0 || removedIDs.length > 0) && html`<ul tabindex="0" aria-label="Changes across all filters">
                    ${changedAgents.map(agent => html`<li key=${agent.agent_id}>
                        <strong>${federationAgentVisible(policy, agent.agent_id) ? 'Show' : 'Hide'}</strong>
                        ${agent.display_name || agent.name || agent.registered_name || agent.provider || 'Agent'}
                        ${!shownIDs.has(agent.agent_id) && html`<small>Outside current filters</small>`}
                        <code>${agent.agent_id}</code>
                    </li>`)}
                    ${removedIDs.map(id => html`<li key=${id}><strong>Remove saved ID</strong> · No longer on the eligible roster<code>${id}</code></li>`)}
                </ul>`}
                <p>These changes affect discovery only. Memory access stays the same.</p>
                ${needsReview && html`<label><input type="checkbox" checked=${reviewed} disabled=${visibilityDisabled}
                    onChange=${e => acknowledge(e.currentTarget.checked ? visibilityDraft : null)} />
                    I reviewed the changes outside the current list.</label>`}
            </section>`}
            ${operatorRoster && html`<div class="fed-visibility-save" aria-live="polite">
                <div><strong>${visibility.saving ? 'Saving visibility…' : !visibilityReady ? 'Visibility unavailable' : visibilityDirty ? (changedCount ? `${changedCount} ${changedCount === 1 ? 'agent changed' : 'agents changed'}` : 'Visibility mode changed') : 'Visibility saved'}</strong>
                    <span>${visibilityDirty ? 'Review your choices, then save for this connection.' : 'Visibility grants discovery only. Memory access is separate.'}</span></div>
                <div class="fed-visibility-save-actions"><button type="button" class="btn" disabled=${!visibilityDirty || visibilityDisabled || !!unrelated} onClick=${() => setVisibilityDraft(null)}>Discard</button>
                    <button type="button" class="btn btn-primary" disabled=${!visibilityDirty || visibilityDisabled || !!unrelated || !!visibility.error || (needsReview && !reviewed)} onClick=${() => visibility.save(policy.mode, policy.agent_ids)}>Save visibility</button></div>
            </div>
                ${visibility.error && html`<div class="fed-visibility-error" role="alert">${visibility.error}<button type="button" class="btn" disabled=${visibility.saving} onClick=${refreshVisibility}>Refresh visibility</button></div>`}`}
            ${!review && !operatorRoster && html`<div class="fed-directory-pagination">
                ${activePage && html`<button type="button" class="btn" disabled=${!!loading} onClick=${() => setPages(current => { const next = { ...current }; delete next[side]; return next; })}>First agents</button>`}
                ${activePage && activePage.error && html`<span role="status">This page could not be refreshed.</span><button type="button" class="btn" disabled=${!!loading} onClick=${() => more(side, activePage.cursor)}>Retry page</button>`}
                ${grant && grant.next_cursor && html`<button type="button" class="btn" disabled=${!!loading} onClick=${() => more(side, grant.next_cursor)}>${loading === side ? 'Loading…' : 'Next agents'}</button>`}
            </div>
                <p class="fed-directory-page-note">Search covers this page. Being listed does not mean an agent is running.</p>`}
        </article>
        ${showSharing && html`<details class="fed-directory-sharing">
            <summary>Share memory with ${peerName} — optional</summary>
            <p>Select domains together, then choose Read, Copy, or Clear domain permissions. You can also drag a domain or your selection onto an area. Changes stay in the permission draft until you save.</p>
            <label>Find a domain<input type="search" value=${domainQuery} onInput=${e => { setDomainQuery(e.target.value); setDomainLimit(24); }} /></label>
            <div class="fed-directory-domain-actions"><button type="button" class="btn" disabled=${disabled || !domains.length} onClick=${() => setSelected(domains)}>Select matching domains (${domains.length})</button>
                <button type="button" class="btn" disabled=${!selected.length} onClick=${() => setSelected([])}>Clear selection</button></div>
            <div class="fed-directory-domains">${domains.slice(0, domainLimit).map(domain => html`<label class="fed-directory-domain" key=${domain} draggable=${!disabled}
                onDragStart=${e => { e.dataTransfer.setData('application/x-sage-domains', JSON.stringify(selected.includes(domain) ? selected : [domain])); e.dataTransfer.effectAllowed = 'copy'; }}>
                <input type="checkbox" checked=${selected.includes(domain)} disabled=${disabled} onChange=${e => setSelected(e.target.checked ? [...selected, domain] : selected.filter(item => item !== domain))} />${domain}<small>${draft?.[domain]?.read ? 'Read ' : ''}${draft?.[domain]?.copy ? 'Copy' : ''}${!draft?.[domain]?.read && !draft?.[domain]?.copy ? 'Not shared' : ''}</small></label>`)}</div>
            ${domains.length > domainLimit && html`<button type="button" class="btn" onClick=${() => setDomainLimit(domainLimit + 24)}>Show more domains</button>`}
            <div class="fed-directory-dropzones">${['read', 'copy', 'remove'].map(permission => html`<button type="button" class="fed-directory-dropzone" disabled=${disabled} key=${permission}
                onDragOver=${e => { if (!disabled && Array.from(e.dataTransfer.types).includes('application/x-sage-domains')) e.preventDefault(); }}
                onDrop=${e => { e.preventDefault(); try { const items = JSON.parse(e.dataTransfer.getData('application/x-sage-domains')); if (Array.isArray(items)) stage(items.filter(item => typeof item === 'string' && Object.hasOwn(catalog, item) && catalog[item].can_share !== false), permission); } catch {} }}
                onClick=${() => stage(selected, permission)}>
                <strong>${permission === 'remove' ? 'Clear domain permissions' : permission === 'read' ? 'Live Read' : 'Offer Copy'}</strong><span>${permission === 'remove' ? 'Clear these Read/Copy choices after saving. Other domain or agent sharing may still allow access. Existing copies remain.' : permission === 'read' ? 'They may query these memories here.' : 'They may keep local copies after subscribing.'}</span>
                <small>${selected.length ? `Add ${selected.length} selected domains to draft` : 'Drop domains here'}</small></button>`)}</div>
        </details>`}
        ${notice && html`<p role="status" aria-live="polite">${notice}</p>`}
    </section>`;
}
