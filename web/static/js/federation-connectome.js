import { fedPipeContactsGet, fedAgentExposureGet } from './api.js';
import { filterFederationAgents, normalizeFedAgentExposure, federationAgentVisible } from './federation-directory.js';

export const agentLabel = agent => agent.display_name || agent.registered_name || String(agent.agent_id || '').slice(0, 12);

// A node's colour is derived from its chain id, never assigned and never
// negotiated: both operators hash the same id to the same swatch, so a peer
// looks identical on both screens and nothing has to be stored or synced. The
// palette is picked for contrast on the dark map, and colour is always a
// redundant cue here — the machine name and the state word are text — so the
// map still reads correctly with any colour vision or in a screenshot.
export const FEDERATION_NODE_PALETTE = Object.freeze([
    '#5ee0c8', '#7fb2ff', '#ffc06a', '#c3a2ff',
    '#ff9db0', '#9ae06a', '#64d2ff', '#ffa8e8',
]);

export function nodeColor(id) {
    const value = String(id || '');
    let hash = 0x811c9dc5;
    for (let index = 0; index < value.length; index += 1) {
        hash ^= value.charCodeAt(index);
        hash = Math.imul(hash, 0x01000193) >>> 0;
    }
    return FEDERATION_NODE_PALETTE[hash % FEDERATION_NODE_PALETTE.length];
}

// One node name rendered inside a 47px circle: at most two short lines, then a
// truncated second line with an ellipsis. "SAGE" told the operator nothing —
// every node wore the same word — while the machine name is the identity they
// actually reason about, so the name goes in the circle and the full value
// stays available in the title, the aria-label and the inspector.
export function nodeLabel(name) {
    // Break after a hyphen, dot or underscore rather than dropping it, so
    // "STUDIO-MACMINI" wraps as "STUDIO-" / "MACMINI" instead of silently
    // turning into two unrelated words.
    const words = String(name || '').trim().split(/\s+/)
        .flatMap(chunk => chunk.match(/[^\s._-]+[._-]?/g) || [])
        .filter(Boolean);
    if (!words.length) return { lines: ['This node'], fontSize: 17 };
    const join = list => list.reduce((acc, word) => (!acc ? word : acc + (/[._-]$/.test(acc) ? '' : ' ') + word), '');
    const width = 12;
    const lines = [];
    let current = [];
    let consumed = 0;
    for (const word of words) {
        consumed += 1;
        const candidate = [...current, word];
        if (!current.length || join(candidate).length <= width) { current = candidate; continue; }
        lines.push(join(current));
        current = [word];
        if (lines.length === 2) break;
    }
    if (lines.length < 2 && current.length) lines.push(join(current));
    const rendered = lines.map(line => (line.length > width ? `${line.slice(0, width - 1)}…` : line));
    const droppedWord = consumed < words.length;
    if (rendered.length && (droppedWord || rendered.some(line => line.length > width))) {
        const last = rendered[rendered.length - 1];
        if (!last.endsWith('…')) rendered[rendered.length - 1] = `${last.slice(0, width - 1)}…`;
    }
    const longest = rendered.reduce((max, line) => Math.max(max, line.length), 0);
    return { lines: rendered, fontSize: rendered.length === 1 ? (longest <= 7 ? 21 : 16) : 13 };
}
export function activityLabel(item) {
    if (item.state === 'failed') return item.kind === 'result' ? 'Reply failed' : 'Delivery failed';
    if (item.state === 'received') return item.kind === 'result' ? 'Reply received' : 'Received here';
    if (item.state === 'delivered') return item.kind === 'result' ? 'Reply delivered' : 'Delivered';
    return item.kind === 'result' ? 'Reply queued' : 'Queued';
}
const deliveryFilters = [['', 'All statuses'], ['pending', 'Queued'], ['failed', 'Failed'],
    ['delivered', 'Delivered'], ['received', 'Received here']];
const activityKey = item => JSON.stringify([item.chain_id, item.direction, item.kind, item.id, item.source, item.target]);
export function reconcileActivity(previous, items) {
    const next = new Map(items.map(item => [activityKey(item), `${item.state}:${item.at}`]));
    // The first/reconnected snapshot is historical context, never a burst of
    // pretend live traffic. Retain only this bounded window for deduplication.
    const changed = previous ? items.filter(item => previous.get(activityKey(item)) !== next.get(activityKey(item))) : [];
    return { next, changed };
}
export function constellationLayout(nodes) {
    const count = nodes.length - 1;
    return nodes.map((node, index) => {
        const angle = count <= 2 ? (index - 1) * Math.PI : (index - 1) * Math.PI * 2 / Math.max(count, 1) - Math.PI / 2;
        const x = index === 0 ? (count === 1 ? 340 : 600) : (count === 1 ? 850 : 600 + 500 * Math.cos(angle));
        const y = index === 0 || count === 1 ? 380 : 380 + 440 * Math.sin(angle);
        return { ...node, x, y, agents: (node.agents || []).map((agent, i, all) => {
            const a = i * Math.PI * 2 / Math.max(all.length, 1) - Math.PI / 2;
            const radius = all.length > 18 ? 105 + (i % 2) * 27 : 112;
            return { ...agent, x: x + radius * Math.cos(a), y: y + radius * Math.sin(a), nodeID: node.id };
        }) };
    });
}

// Ambient movement is decorative, independent of transport and presence.
export function driftConstellation(nodes, seconds) {
    return nodes.map(node => ({ ...node, agents: node.agents.map((agent, index) => {
        const phase = index * 2.399963;
        const dx = agent.x - node.x, dy = agent.y - node.y;
        const angle = Math.atan2(dy, dx) + seconds * .045 + (Math.sin(seconds / 7 + phase) - Math.sin(phase)) * .025;
        const radius = Math.hypot(dx, dy) + (Math.sin(seconds / 5 + phase) - Math.sin(phase)) * 3;
        return { ...agent, x: node.x + Math.cos(angle) * radius, y: node.y + Math.sin(angle) * radius };
    }) }));
}

// A tilted plane of SAGE networks with a smaller orbit for each directory.
// Project both through the same camera. Depth is decorative, not a trust score.
const homeAngle = { yaw: -.32, pitch: .94 };
const homeCamera = { x: 0, y: 0, zoom: 1 };
function projectNetworks(nodes, angle, time) {
    const count = nodes.length - 1;
    const sin = Math.sin(angle.pitch), cos = Math.cos(angle.pitch);
    const project = (x, z, h = 0) => {
        const scale = 2100 / (2100 - z * cos - h * sin);
        return { x: 600 + x * scale, y: 380 + (z * sin - h * cos) * scale, scale };
    };
    return nodes.map((node, index) => {
        const theta = angle.yaw + ((index - 1) / Math.max(2, count)) * 2 * Math.PI;
        const radius = count === 1 ? 238 : index === 0 ? 0 : 485;
        const x = radius * Math.cos(theta), z = radius * Math.sin(theta);
        const center = project(x, z);
        return { ...node, ...center, agents: node.agents.map((agent, i, all) => {
            const a = theta + i * 2 * Math.PI / all.length - Math.PI / 2 + time * .055;
            const r = all.length > 18 ? 133 + (i % 2) * 26 : 146;
            const pt = project(x + r * Math.cos(a), z + r * Math.sin(a), 9 * Math.sin(3 * a));
            return { ...agent, ...pt, nodeID: node.id };
        }) };
    });
}

// Deterministic wire lattice. The same network keeps its silhouette across
// sessions. Its vertices aren't agents or records and never carry activity.
function lattice(id, angle) {
    let seed = 0;
    for (const ch of id) seed = (Math.imul(seed, 31) + ch.charCodeAt(0)) >>> 0;
    const phase = seed % 360 * Math.PI / 180;
    const paths = ['', '', ''], dots = ['', '', ''];
    const rings = 13, sides = 23;
    const rows = [];
    for (let j = 0; j <= rings; j++) {
        const lat = Math.PI * (j / rings - .5);
        const row = [];
        for (let k = 0; k <= sides; k++) {
            const a = 2 * Math.PI * k / sides + j * .15;
            const r = 58 + Math.cos(lat) * (8 * Math.sin(a * (3 + seed % 3) + phase + lat * 3) + 5 * Math.cos(lat * 6));
            const t = a + angle.yaw + phase;
            const x = Math.cos(t) * Math.cos(lat) * r;
            const z = Math.sin(t) * Math.cos(lat) * r;
            const h = Math.sin(lat) * r;
            const y = z * Math.sin(angle.pitch) - h * Math.cos(angle.pitch);
            const depth = z * Math.cos(angle.pitch) + h * Math.sin(angle.pitch);
            const band = depth < 0 ? 0 : depth < 35 ? 1 : 2;
            const pt = Math.round(x) + ',' + Math.round(y);
            if (k) paths[band] += 'M' + row[k-1] + 'L' + pt;
            if (j && k) {
                paths[band] += 'M' + rows[j-1][k] + 'L' + pt + 'L' + rows[j-1][k-1];
                if (j < rings) dots[band] += 'M' + pt + 'h.1';
            }
            row.push(pt);
        }
        rows.push(row);
    }
    return { paths, dots };
}

export function permittedNodePair(enabled, remote, localAgent, remoteAgent) {
        const localContact = remote.localGrant?.contacts?.find(a => a.agent_id === localAgent.agent_id);
        return enabled && remote.known && !remote.conn?.sharing_paused && !remote.grant?.paused && !remote.localGrant?.paused &&
            acceptsNodeMessages(localContact) && acceptsNodeMessages(remoteAgent);
}

function connectionKey(localChain, conn = {}) {
    return JSON.stringify([localChain, conn.remote_chain_id, conn.peer_agent_id, conn.local_role]);
}

// Each side issues its own agreement ID. Compare each to its own previous
// value, never to the other side or to an agent's display name.
function selectionKey(localChain, node, source, agent) {
    const peer = node.local ? source : node;
    return JSON.stringify([peer && connectionKey(localChain, peer.conn),
        agent && peer?.localGrant?.agreement_id, agent && !node.local && peer?.grant?.agreement_id]);
}

function acceptsNodeMessages(agent) {
    return agent?.authorization_mode === 'node-messaging-v1' && agent.accepting === true && agent.available === true;
}

// A local agent may be visible to one network and hidden from another.
// Inspect both directories for that exact connection, independent of map filters.
function messagingGroups(enabled, remotes, selection, here) {
    if (!selection?.agentID || !enabled) return [];
    const local = selection.nodeID === here.id;
    return remotes.filter(peer => local || peer.id === selection.nodeID).map(peer => {
        const from = local ? peer.localGrant : peer.grant;
        const to = local ? peer.grant : peer.localGrant;
        const agent = from?.contacts?.find(a => a.agent_id === selection.agentID);
        let reason = '';
        if (peer.conn.sharing_paused || from?.paused || to?.paused) reason = 'Connection paused';
        else if (!peer.known || !Array.isArray(from?.contacts) || !Array.isArray(to?.contacts)) reason = 'Directory unavailable';
        else if (!agent) reason = 'Agent not listed on this page';
        else if (!acceptsNodeMessages(agent)) reason = 'Messaging not confirmed for this agent';
        const contacts = reason ? [] : to.contacts.filter(acceptsNodeMessages);
        return { id: peer.id, name: local ? peer.name : here.name, contacts, reason, conn: peer.conn, binding: selectionKey(here.id, peer, null, true) };
    });
}

// Directory pages show messaging contacts, not the saved discovery policy.
// Retain only the answer to this check, never the returned operator roster.
function VisibilityCheck({ conn, agentID, onManage }) {
    const html = window.html;
    const [answer, setAnswer] = preactHooks.useState(null);
    const pending = preactHooks.useRef();
    const chain = conn.remote_chain_id;
    preactHooks.useLayoutEffect(() => {
        const clear = () => { pending.current?.abort(); setAnswer(null); };
        document.addEventListener('visibilitychange', clear);
        return () => {
            pending.current?.abort();
            document.removeEventListener('visibilitychange', clear);
        };
    }, []);
    async function check() {
        if (answer?.checking) return;
        pending.current?.abort();
        const controller = pending.current = new AbortController();
        const timeout = setTimeout(() => {
            controller.abort();
            setAnswer({ failed: true });
        }, 15000);
        controller.signal.onabort = () => clearTimeout(timeout);
        setAnswer({ checking: true });
        try {
            const data = await fedAgentExposureGet(chain, controller.signal);
            if (controller.signal.aborted) return;
            const policy = normalizeFedAgentExposure(data, chain);
            if (!policy || data.exposure.remote_chain_id !== chain || !conn.peer_agent_id ||
                data.exposure.peer_agent_id !== conn.peer_agent_id) throw Error();
            const rule = policy.mode === 'all' ? 'All eligible agents, including future agents.' :
                policy.mode === 'none' ? 'No agents selected.' : 'Only selected agents.';
            const included = agentID && federationAgentVisible(policy, agentID);
            const eligible = included && Array.isArray(data.agents) && data.agents.some(a => a?.agent_id === agentID);
            const detail = !agentID ? '' : !included ? 'This agent is excluded by the rule.' :
                eligible ? 'This agent is included by the rule.' : 'This agent’s eligibility could not be confirmed.';
            setAnswer({ rule, detail, revision: policy.revision, checked: new Date().toLocaleTimeString() });
        } catch {
            if (!controller.signal.aborted) setAnswer({ failed: true });
        } finally {
            clearTimeout(timeout);
        }
    }
    return html`<div class="fc-visibility">
        <button class="btn" onClick=${check} aria-disabled=${!!answer?.checking}
            aria-label=${'Check agent visibility · ' + chain}>Check agent visibility</button>
        <div role="status">${answer?.checking ? 'Checking this SAGE…' : answer?.failed ?
            'Couldn’t verify the visibility rule. Check the connection and try again.' :
            answer && html`<strong>${answer.rule}</strong>
                <p>${answer.detail} Saved discovery rule for <code>${chain}</code>Checked at ${answer.checked}.</p>
                <p>Listing an agent helps others find it. Messaging and memory access have separate rules.</p>`}
        </div>
        ${agentID && answer?.rule && html`<button class="btn" onClick=${() => onManage(conn, { agentID, revision: answer.revision })}>Review connection settings</button>`}
    </div>`;
}

function MessagingReview({ groups, LocalMessages, remote, sse, agentID, onManage, visibilityRules }) {
    const html = window.html;
    return html`<details class="fc-contacts">
        <summary>Who can exchange messages? · ${groups.reduce((count, g) => count + g.contacts.length, 0)}</summary>
        <p>Both networks must allow messaging. This checks loaded directory pages, even when you search. Other pages or older connections may have more contacts.</p>
        ${groups.map(group => html`<section key=${group.id}>
            <strong>${group.name}</strong>
            ${!remote && html`<code>${group.id}</code><${VisibilityCheck} key=${JSON.stringify([group.binding, visibilityRules?.[group.id]?.revision])}
                conn=${group.conn} agentID=${agentID} onManage=${onManage} />`}
            ${group.contacts.length ? html`<ul>${group.contacts.map(agent => html`<li key=${agent.agent_id}>
                ${agentLabel(agent)}<code>${agent.address || agent.agent_id}</code>
                ${remote && LocalMessages && html`<${LocalMessages} agentID=${agent.agent_id} remote=${remote} sse=${sse} />`}
            </li>`)}</ul>` : html`<p>${group.reason || 'No confirmed contacts on this page'}</p>`}
        </section>`)}
    </details>`;
}

function NetworkVitals({ connection, status, agents, inspect }) {
    const html = window.html;
    let address;
    try {
        const url = new URL(connection.endpoint);
        if (url.protocol === 'https:' || url.protocol === 'http:') address = url.host;
    } catch { /* Relay addresses need not contain an IP. */ }
    const operator = agents.find(a => a.agent_id && a.agent_id === connection.peer_agent_id);
    return html`<dl class="fc-vitals">
        <dt>Connection check</dt><dd>${status?.checking ? 'Checking…' : status?.reachable === true ? 'Reachable' : status?.reachable === false ? 'Unreachable' : 'Not verified'}
            ${status?.checkedAt && ' · ' + new Date(status.checkedAt).toLocaleTimeString()}</dd>
        <dt>Registered address</dt><dd>${address || 'No direct address listed'}</dd>
        <dt>Paired operator ID</dt><dd>${connection.peer_agent_id || 'Not reported'}
            ${operator && html`<button class="btn" onClick=${() => inspect(operator)}>Inspect ${agentLabel(operator)}</button>`}</dd>
    </dl>`;
}

function Traffic({ items }) {
    const html = window.html;
    const bins = Array.from({ length: 24 }, () => ({ inbound: 0, outbound: 0 }));
    const now = Date.now();
    for (const item of items) {
        const bin = bins[23 - Math.floor((now - Date.parse(item.at)) / 3600000)];
        if (bin) bin[item.direction]++;
    }
    const height = 20 / Math.max(1, ...bins.flatMap(b => [b.inbound, b.outbound]));
    return html`<svg class="fc-traffic" viewBox="0 0 240 46" role="img" aria-label="Last 24 hours, newest at right. Incoming above, outgoing below.">
        <line x1="0" x2="240" y1="23" y2="23"/>
        ${bins.map((b, i) => html`<g>
            <title>${23-i}–${24-i} hours ago · ${b.inbound} incoming · ${b.outbound} outgoing</title>
            <rect x=${10*i} y=${22-b.inbound*height} width="8" height=${b.inbound*height} rx="2"/>
            <rect class="fc-out" x=${10*i} y="24" width="8" height=${b.outbound*height} rx="2"/>
        </g>`)}
    </svg>`;
}

export function FederationConnectome({ Tour, Evidence, LocalMessages, sse, connections, visibilityRules, statuses, localChain, localName, enabled, onManage, onPause, onRevoke, busyChain }) {
    const html = window.html;
    const { useState, useEffect, useRef, useMemo } = preactHooks;
    const [directories, setDirectories] = useState({});
    const [page, setPage] = useState(0);
    const [query, setQuery] = useState('');
    const [view, setView] = useState(() => window.matchMedia('(max-width:720px)').matches ? 'list' : 'graph');
    const inspectorTitle = useRef();
    const retiredNotice = useRef();
    const pauseNotice = useRef();
    const searchField = useRef();
    const listTrigger = useRef();
    const [selection, setSelection] = useState(null);
    const [camera, setCamera] = useState(homeCamera);
    const [spatial, setSpatial] = useState(true);
    const [angle, setAngle] = useState(homeAngle);
    const [flight, fly] = useState(null);
    useEffect(() => { if (!selection) fly(null); }, [selection]);
    const moved = useRef(false);
    const [activity, setActivity] = useState([]);
    const [pulses, setPulses] = useState([]);
    const [streamState, setStreamState] = useState('Connecting');
    const [notice, setNotice] = useState('');
    const [cursors, setCursors] = useState({});
    const [clock, tick] = useState(() => Date.now());
    useEffect(() => {
        const timer = setInterval(() => tick(Date.now()), 5000);
        return () => clearInterval(timer);
    }, []);
    const health = id => {
        const status = statuses[id];
        if (!enabled || (status?.remote_chain_id && status.remote_chain_id !== id)) return null;
        return status?.checkedAt && clock - status.checkedAt > 35000 ? null : status;
    };
    const [motionOn, setMotionOn] = useState(true);
    const [reducedMotion, setReducedMotion] = useState(() => window.matchMedia('(prefers-reduced-motion: reduce)').matches);
    const board = useRef();
    const tourTrigger = useRef();
    const [tour, setTour] = useState(false);
    const [visible, setVisible] = useState(true);
    useEffect(() => {
        if (!window.IntersectionObserver) return;
        const observer = new IntersectionObserver(([entry]) => setVisible(entry.isIntersecting));
        observer.observe(board.current);
        return () => observer.disconnect();
    }, []);
    const [agentHovered, setAgentHovered] = useState(false);
    const [mapDragging, setMapDragging] = useState(false);
    const [mapFocused, setMapFocused] = useState(false);
    const [ambientTime, setAmbientTime] = useState(0);
    const ambientClock = useRef(0);
    const ambientRunning = visible && !tour && motionOn && !reducedMotion && enabled && view === 'graph' && !agentHovered && !mapFocused && !mapDragging;
    useEffect(() => {
        const media = window.matchMedia('(prefers-reduced-motion: reduce)');
        const changed = () => setReducedMotion(media.matches);
        media.addEventListener('change', changed);
        return () => media.removeEventListener('change', changed);
    }, []);
    useEffect(() => {
        if (!ambientRunning) return;
        let frame = 0, last = performance.now();
        const animate = now => {
            if (document.hidden) { frame = 0; return; }
            if (now - last >= 50) {
                ambientClock.current += Math.min(now - last, 100) / 1000;
                last = now; setAmbientTime(ambientClock.current);
            }
            frame = requestAnimationFrame(animate);
        };
        const visibility = () => { cancelAnimationFrame(frame); frame = 0; if (!document.hidden) { last = performance.now(); frame = requestAnimationFrame(animate); } };
        visibility(); document.addEventListener('visibilitychange', visibility);
        return () => { cancelAnimationFrame(frame); document.removeEventListener('visibilitychange', visibility); };
    }, [ambientRunning]);
    const svgRef = useRef(null);
    const drag = useRef(null);
    const activitySeen = useRef(null);
    const inspectTraffic = useRef(false);
    const [expandedLog, expandLog] = useState(false);
    const [delivery, chooseDelivery] = useState('');
    const [logQuery, setLogQuery] = useState('');
    const logFilter = useRef();
    const logSearch = useRef();
    const [history, showHistory] = useState(null);
    const historyTrigger = useRef();
    function closeHistory() {
        showHistory(null);
        const opener = historyTrigger.current;
        historyTrigger.current = null;
        requestAnimationFrame(() => {
            if (!document.hidden && document.activeElement === document.body)
                (opener?.isConnected ? opener : logFilter.current)?.focus();
        });
    }
    // A rolling status window is not a permission check. Keep the independent
    // history read stable when a row moves, changes status or ages out.
    preactHooks.useLayoutEffect(() => {
        if (!history) return;
        const off = ['access', 'recovery'].map(name => sse?.on(name, closeHistory));
        document.addEventListener('visibilitychange', closeHistory);
        return () => {
            off.forEach(stop => stop?.());
            document.removeEventListener('visibilitychange', closeHistory);
        };
    }, [history, sse]);
    const pageSize = 6;
    const lastPage = Math.max(0, Math.ceil(connections.length / pageSize) - 1);
    const activePage = Math.min(page, lastPage);
    const visibleConnections = connections.slice(activePage * pageSize, (activePage + 1) * pageSize);
    const [directoryPeer, chooseDirectory] = useState('');
    const localSourceChain = visibleConnections.find(c => c.remote_chain_id === directoryPeer)?.remote_chain_id
        || visibleConnections[0]?.remote_chain_id;
    useEffect(() => { if (page !== activePage) { setPage(activePage); setSelection(null); } }, [page, activePage]);
    const chainsKey = JSON.stringify(visibleConnections.map(c => [connectionKey(localChain, c), !!c.sharing_paused]));
    const cursorKey = JSON.stringify(cursors);
    useEffect(() => {
        let live = true, timer;
        const pending = new Set();
        const refresh = async () => {
            // A bounded two-worker queue; an offline peer cannot cause a burst
            // of directory requests or erase a different peer's last result.
            const queue = [...visibleConnections];
            const worker = async () => { while (live && queue.length) {
                const conn = queue.shift(), chain = conn.remote_chain_id;
                const owner = connectionKey(localChain, conn);
                const position = JSON.stringify(cursors[owner] || {});
                const controller = new AbortController();
                pending.add(controller);
                const deadline = setTimeout(() => controller.abort(), 15000);
                try {
                    const data = await fedPipeContactsGet(chain, true, '', cursors[owner] || {}, controller.signal);
                    if (data.remote_chain_id !== chain) throw Error('Directory changed');
                    if (live) setDirectories(old => ({ ...old, [chain]: { owner, position, data, stale: false } }));
                } catch {
                    if (live) setDirectories(old => ({ ...old, [chain]: { owner, data: null, stale: true } }));
                } finally {
                    clearTimeout(deadline);
                    pending.delete(controller);
                }
            } };
            await Promise.all([worker(), worker()]);
            if (live) timer = setTimeout(refresh, 10000);
        };
        setDirectories(old => Object.fromEntries(visibleConnections.flatMap(conn => {
            const entry = old[conn.remote_chain_id];
            return enabled && entry?.owner === connectionKey(localChain, conn) ? [[conn.remote_chain_id, entry]] : [];
        })));
        if (enabled) refresh();
        return () => {
            live = false;
            clearTimeout(timer);
            for (const controller of pending) controller.abort();
        };
    }, [chainsKey, cursorKey, enabled]);
    const streamScope = JSON.stringify(connections.map(c => connectionKey(localChain, c)));
    const historyActive = history && enabled && connections.some(c => connectionKey(localChain, c) === history.connection);
    preactHooks.useLayoutEffect(() => {
        if (history && !historyActive) closeHistory();
    }, [history, historyActive]);
    preactHooks.useLayoutEffect(() => {
        const clearActivity = () => { activitySeen.current = null; setPulses([]); setActivity([]); };
        clearActivity();
        if (!enabled) { setStreamState('Paused'); return; }
        let es, timer, live = true;
        const connect = () => {
            if (!live || document.hidden) return;
            const source = es = new EventSource('/v1/dashboard/federation/activity');
            source.addEventListener('federation_activity', event => {
                if (!live || source !== es || document.hidden) return;
                try {
                    const data = JSON.parse(event.data);
                    if (!Array.isArray(data.items)) throw Error('Invalid activity');
                    const items = data.items.slice(0, 100).filter(item => item && typeof item.id === 'string' && typeof item.chain_id === 'string' && ['inbound','outbound'].includes(item.direction) && ['send','result'].includes(item.kind) && (item.direction === 'inbound' ? item.state === 'received' : ['pending','delivered','failed'].includes(item.state)) && Number.isFinite(Date.parse(item.at)));
                    const delta = reconcileActivity(activitySeen.current, items);
                    activitySeen.current = delta.next;
                    setActivity(items); setStreamState('Live');
                    if (delta.changed.length) setPulses(delta.changed.slice(0, 12).map(item => ({ ...item, key: `${activityKey(item)}:${item.state}:${Date.now()}` })));
                } catch { clearActivity(); setStreamState('Unavailable'); }
            });
            source.onerror = () => {
                if (!live || source !== es) return;
                source.close(); es = null; setStreamState('Reconnecting');
                // Catch-up after a gap is a snapshot, not proof of live traffic.
                clearActivity();
                timer = setTimeout(connect, 1500);
            };
        };
        const visibility = () => { clearTimeout(timer); if (es) es.close(); es = null; clearActivity(); setStreamState(document.hidden ? 'Paused' : 'Connecting'); if (!document.hidden) connect(); };
        visibility(); document.addEventListener('visibilitychange', visibility);
        return () => { live = false; clearTimeout(timer); if (es) es.close(); document.removeEventListener('visibilitychange', visibility); activitySeen.current = null; };
    }, [enabled, streamScope]);
    useEffect(() => { if (!pulses.length) return; const timer = setTimeout(() => setPulses([]), 2500); return () => clearTimeout(timer); }, [pulses]);
    const remoteNodes = visibleConnections.map(conn => {
        const entry = directories[conn.remote_chain_id];
        const owner = connectionKey(localChain, conn);
        const data = enabled && entry?.owner === owner && entry.position === JSON.stringify(cursors[owner] || {}) && entry.data;
        const status = health(conn.remote_chain_id);
        return { id: conn.remote_chain_id, name: conn.peer_name || conn.remote_chain_id, conn,
            state: !enabled ? 'Federation off' : conn.sharing_paused ? 'Paused' : status?.reachable ? 'Reachable' : status?.checking ? 'Checking' : status?.reachable === false ? 'Unreachable' : 'Not verified',
            agents: data?.remote_known ? data.remote_contacts?.contacts || [] : [],
            grant: data?.remote_known ? data.remote_contacts : null,
            localGrant: data?.local_node_contacts,
            known: !!data?.remote_known, stale: entry?.stale };
    });
    // A local continuation cursor is agreement-bound: never silently switch
    // its source peer when a different request wins a race or fails.
    const sourcePeer = remoteNodes.find(n => n.id === localSourceChain);
    const localGrant = sourcePeer?.localGrant;
    const localNode = { id: localChain || 'local', name: localName || localChain || 'Viewing this node', state: enabled ? 'Viewing this node' : 'Federation off', agents: localGrant?.contacts || [], grant: localGrant, known: !!localGrant, local: true };
    const roster = useMemo(() => [localNode, ...remoteNodes].map(node => {
        const loadedAgents = node.agents;
        const filtered = filterFederationAgents(loadedAgents, node.name.toLowerCase().includes(query.trim().toLowerCase()) ? '' : query);
        const selected = selection?.nodeID === node.id ? loadedAgents.find(a => a.agent_id === selection.agentID) : null;
        const candidates = selected && !filtered.slice(0, 24).some(a => a.agent_id === selected.agent_id) ? [selected, ...filtered.filter(a => a.agent_id !== selected.agent_id)] : filtered;
        return { ...node, loadedAgents, matchingCount: filtered.length, agents: candidates.slice(0, 24) };
    }), [directories, connections, statuses, localChain, localName, enabled, localSourceChain, query, selection, activePage, clock]);
    const nodes = spatial ? projectNetworks(roster, angle, ambientTime)
        : driftConstellation(constellationLayout(roster), ambientTime);
    const meshes = useMemo(() => spatial ? new Map([localChain || 'local', ...visibleConnections.map(c => c.remote_chain_id)]
        .map(id => [id, lattice(id, angle)])) : null, [spatial, chainsKey, localChain, angle]);
    // Preserve readable hit targets: fit the cluster extents, then let users
    // focus/zoom. Never stack six clusters or hundreds of agent targets.
    const halfWidth = spatial ? (nodes.length <= 2 ? 540 : 760) : Math.max(600, ...nodes.map(n => Math.abs(n.x - 600) + 185));
    const maxOrbit = nodes.length <= 1 ? 0 : nodes.length === 2 ? 238 : 485;
    const sinPitch = Math.sin(angle.pitch), cosPitch = Math.cos(angle.pitch);
    const sBack = 2100 / (2100 + maxOrbit * cosPitch);
    const sFront = 2100 / (2100 - maxOrbit * cosPitch);
    const spatialTop = 380 - maxOrbit * sinPitch * sBack - 195 * sBack;
    const spatialBottom = 380 + maxOrbit * sinPitch * sFront + 280 * sFront;
    const viewCenterY = spatial ? (spatialTop + spatialBottom) / 2 : 380;
    const halfHeight = spatial
        ? Math.max(nodes.length <= 2 ? 355 : nodes.length === 3 ? 445 : 540, (spatialBottom - spatialTop) / 2 + 65)
        : Math.max(380, ...nodes.map(n => Math.abs(n.y - 380) + 225));
    const fitHeight = spatial
        ? Math.max(halfHeight, ...nodes.map(n => Math.max(viewCenterY - (n.y - 195 * n.scale), (n.y + 280 * n.scale) - viewCenterY)))
        : halfHeight;
    const mapViewBox = `${600-halfWidth} ${viewCenterY-fitHeight} ${halfWidth*2} ${fitHeight*2}`;
    // Names are fitted once per node, not per render pass: the circle is 47px
    // in a fixed viewBox, so the label is a property of the identity, not of the
    // current zoom or camera.
    const nodeLabels = useMemo(() => new Map(roster.map(node => [node.id, nodeLabel(node.name)])), [roster]);
    const matches = useMemo(() => new Set(roster.flatMap(n => filterFederationAgents(n.loadedAgents, query).map(a => `${n.id}:${a.agent_id}`))), [roster, query]);
    const candidate = nodes.find(n => n.id === selection?.nodeID);
    const changed = selection && (!candidate ||
        selection.key !== selectionKey(localChain, candidate, sourcePeer, !!selection.agentID));
    const selectedNode = !changed ? candidate : null;
    const selectedAgent = selectedNode?.agents.find(a => a.agent_id === selection?.agentID);
    const unavailable = selection?.agentID && candidate && !Array.isArray(candidate.grant?.contacts);
    const retired = selection?.retired || (unavailable ? "directory" : changed ? "connection" :
        selection?.agentID && !selectedAgent ? "agent" : null);
    // Capture focus before Preact removes an obsolete inspector or map target.
    const activeControl = selection && !selection.retired && board.current?.contains(document.activeElement)
        ? document.activeElement : null;
    preactHooks.useLayoutEffect(() => {
        if (!retired || selection.retired) return;
        setTour(false);
        fly(null);
        setSelection({ retired });
        if (activeControl && !activeControl.isConnected && document.activeElement === document.body && !document.hidden)
            retiredNotice.current?.focus();
    }, [retired, selection]);
    const selectedConn = !retired && selectedNode?.conn;
    const pausedContact = selectedAgent && selectedConn && (selectedConn.sharing_paused ||
        selectedNode.grant?.paused || selectedNode.localGrant?.paused);
    const groups = useMemo(() => messagingGroups(enabled, remoteNodes, selection, localNode),
        [enabled, directories, selection, localNode.id, localNode.name, connections, activePage]);
    // The remote agent can remain listed while its local contact or message
    // permission disappears. Recover focus only if that control was removed.
    preactHooks.useLayoutEffect(() => {
        if (retired || !selectedAgent || !activeControl || activeControl.closest('.fc-activity-row') || document.hidden || document.activeElement !== document.body) return;
        if (activeControl.isConnected && !activeControl.disabled) return;
        const target = pausedContact ? pauseNotice.current : board.current?.querySelector('.fc-contacts > summary');
        target?.focus();
    }, [groups, pausedContact]);
    const center = spatial && !retired && nodes.find(n => n.id === flight);
    const zoom = camera.zoom * (center ? fitHeight / (235 * center.scale) : 1);
    const tx = camera.x + 600 - (center?.x ?? 600) * zoom;
    const ty = camera.y + viewCenterY - (center?.y ?? viewCenterY) * zoom;
    const fit = () => { fly(null); setAngle(homeAngle); setCamera(homeCamera); };
    const select = (node, agent) => {
        if (spatial && view === 'graph') { fly(node.id); setCamera(homeCamera); }
        setSelection({ nodeID: node.id, agentID: agent?.agent_id, key: selectionKey(localChain, node, sourcePeer, !!agent) });
    };
    const inspectList = (event, node, agent) => {
        listTrigger.current = event.currentTarget;
        select(node, agent);
    };
    preactHooks.useLayoutEffect(() => {
        const panel = inspectorTitle.current?.closest('.fc-inspector-selection');
        if (!selection || retired || !panel) return;
        panel.scrollTop = 0;
        if (view === 'list' || inspectTraffic.current) {
            inspectTraffic.current = false;
            inspectorTitle.current.focus({ preventScroll: true });
            inspectorTitle.current.scrollIntoView({ block: 'nearest' });
        }
    }, [selection]);
    const clearSelection = () => {
        if (spatial) fit();
        setSelection(null);
        if (retired) searchField.current?.focus();
        else if (view === 'list' && listTrigger.current?.isConnected) listTrigger.current.focus();
    };
    const focus = (node, agent) => { select(node, agent); if (spatial) { fly(node.id); setCamera(homeCamera); return; } const target = agent || node; setCamera({ x: 600 - target.x, y: 380 - target.y, zoom: 1 }); };
    const nodeMatches = n => !!query.trim() && n.name.toLowerCase().includes(query.trim().toLowerCase());
    const nodeVisible = n => !query.trim() || nodeMatches(n) || n.loadedAgents.some(a => matches.has(`${n.id}:${a.agent_id}`));
    const copy = async agent => { try { await navigator.clipboard.writeText(agent.address); setNotice('Message address copied.'); } catch { setNotice('Could not copy. Select and copy the address in the panel.'); } };
    const navigate = (node, side, cursor) => {
        const owner = connectionKey(localChain, node.local ? sourcePeer.conn : node.conn);
        setCursors(old => ({ ...old, [owner]: { ...(old[owner] || {}), [side]: cursor } })); setSelection(null);
    };
    const point = event => {
        const matrix = svgRef.current?.getScreenCTM();
        if (!matrix) return { x: 0, y: 0 };
        return new DOMPoint(event.clientX, event.clientY).matrixTransform(matrix.inverse());
    };
    const activityNodes = item => {
        const remote = nodes.slice(1).find(n => n.id === item.chain_id);
        if (!remote) return null;
        const sourceNode = item.direction === 'inbound' ? remote : nodes[0];
        const targetNode = item.direction === 'inbound' ? nodes[0] : remote;
        const source = sourceNode.agents.find(a => a.agent_id === item.source);
        const target = targetNode.agents.find(a => a.agent_id === item.target);
        return source && target ? { source, target, sourceNode, targetNode } : null;
    };
    const route = (a, b) => `M ${a.x} ${a.y} Q ${(a.x+b.x)/2} ${(a.y+b.y)/2-85} ${b.x} ${b.y}`;
    const trafficPath = item => {
        const pair = activityNodes(item);
        if (pair) return route(pair.source, pair.target);
        // The event identifies the network even when a directory page omits
        // an endpoint. Never point at an unrelated agent with a similar name.
        const peer = nodes.slice(1).find(n => n.id === item.chain_id);
        if (!peer) return null;
        return item.direction === 'inbound' ? route(peer, nodes[0]) : route(nodes[0], peer);
    };
    const shownActivity = useMemo(() => activity.filter(item => {
        if (clock - Date.parse(item.at) > 86400000) return false;
        if (retired || !connections.some(c => c.remote_chain_id === item.chain_id)) return false;
        if (selectedConn && item.chain_id !== selectedConn.remote_chain_id) return false;
        if (!selectedAgent) return true;
        const sender = !!selectedNode.local === (item.direction === 'outbound');
        return (sender ? item.source : item.target) === selectedAgent.agent_id;
    }), [activity, clock, selection, connections, retired, selectedConn, selectedAgent?.agent_id]);
    // Filter only the log. Network totals and the chart describe the whole selection.
    // Use the directory for this agreement, independent of which names fit on
    // the map or which peer is currently selected for the local directory.
    const logRows = useMemo(() => {
        const terms = logQuery.toLowerCase().trim().split(/\s+/).filter(Boolean);
        const rows = [];
        for (const item of shownActivity) {
            if (delivery && item.state !== delivery) continue;
            const network = connections.find(c => c.remote_chain_id === item.chain_id);
            const peer = roster.slice(1).find(n => n.id === item.chain_id);
            const local = peer?.localGrant?.contacts || [];
            const remote = peer?.loadedAgents || [];
            const inbound = item.direction === 'inbound';
            const endpoint = (agents, id) => {
                if (typeof id !== 'string' || !id.trim()) return '';
                const agent = agents.find(a => a.agent_id === id);
                return agent?.display_name || agent?.registered_name || id;
            };
            const from = endpoint(inbound ? remote : local, item.source);
            const to = endpoint(inbound ? local : remote, item.target);
            const fields = [network.peer_name, item.chain_id, from, to, item.source, item.target, activityLabel(item)]
                .filter(value => typeof value === 'string').map(value => value.toLowerCase());
            if (terms.every(term => fields.some(field => field.includes(term))))
                rows.push({ item, network, from, to });
        }
        return rows;
    }, [shownActivity, delivery, logQuery, connections, roster]);
    const activeRow = board.current?.contains(document.activeElement) && document.activeElement.closest('.fc-activity')
        ? document.activeElement : null;
    preactHooks.useLayoutEffect(() => {
        if (activeRow && !activeRow.isConnected && !document.hidden && document.activeElement === document.body)
            logFilter.current?.focus({ preventScroll: true });
    }, [logRows, expandedLog]);
    const chart = useMemo(() => shownActivity.length ? html`<${Traffic} items=${shownActivity}/>` : null, [shownActivity]);
    const access = (node, agent) => !enabled ? 'Federation off' : !node.local && (node.conn?.sharing_paused || node.grant?.paused || node.localGrant?.paused) ? 'Connection paused' : agent.accepting === true && agent.available === true ? 'Accepts messages' : 'Not accepting messages';
    // Directory membership is not a pairwise permission proof. Draw only
    // negotiated node-messaging relations with both current per-peer grants;
    // legacy/export and linked modes need their own relation resolver.
    const permittedAgents = !selectedAgent ? [] : selectedNode.local
        ? nodes.slice(1).flatMap(remote => remote.agents.filter(agent => permittedNodePair(enabled, remote, selectedAgent, agent)))
        : nodes[0].agents.filter(agent => permittedNodePair(enabled, selectedNode, agent, selectedAgent));
    const keySelect = (event, node, agent) => { if (event.key === 'Enter' || event.key === ' ') { event.preventDefault(); select(node, agent); } };
    function changeView(mode) {
        setView(mode === 'List' ? 'list' : 'graph');
        if (mode !== 'List') setSpatial(mode === '3D');
        setAgentHovered(false);
        setMapFocused(false);
        fit();
    }
    function begin(event) {
        if (event.target.closest('[data-entity]') || !event.isPrimary) return;
        setMapDragging(true);
        moved.current = false;
        drag.current = { x: event.clientX, y: event.clientY, start: point(event), angle, camera };
        event.currentTarget.setPointerCapture(event.pointerId);
    }
    function move(event) {
        const d = drag.current;
        if (!d || !event.isPrimary) return;
        const dx = event.clientX - d.x, dy = event.clientY - d.y;
        if (!moved.current && Math.hypot(dx, dy) < 4) return;
        moved.current = true;
        if (spatial) setAngle({ yaw: d.angle.yaw + dx / 160, pitch: Math.min(1.23, Math.max(.72, d.angle.pitch - dy / 210)) });
        else {
            const p = point(event);
            setCamera({ ...d.camera, x: d.camera.x + p.x - d.start.x, y: d.camera.y + p.y - d.start.y });
        }
    }
    function end(event) {
        if (!event.isPrimary) return;
        if (drag.current && !moved.current && event.type === 'pointerup' && spatial) clearSelection();
        drag.current = null;
        setMapDragging(false);
    }
    return html`<section ref=${board} class="fed-connectome" aria-label="Federation connectome">
        <header class="fc-heading"><div><span class="fc-eyebrow">YOUR FEDERATION</span><h2>Networks and agents</h2><p>Select a network to inspect its agents and sharing. Select an agent to see who can message it.</p></div><span class=${`fc-live ${streamState === 'Live' ? 'is-live' : ''}`}>${streamState} activity</span></header>
        <div class="fc-toolbar"><label><span>Find an agent or network</span><input ref=${searchField} type="search" placeholder="Search this view…" value=${query} onInput=${e => setQuery(e.target.value)} /></label>
            <div class="fc-view-switch" role="group" aria-label="Federation view">
                ${['3D', 'Map', 'List'].map(mode => html`<button class="btn"
                    aria-pressed=${mode === (view === 'list' ? 'List' : spatial ? '3D' : 'Map')}
                    onClick=${() => changeView(mode)}>${mode}</button>`)}
            </div>
            ${Tour && html`<button class="btn" ref=${tourTrigger} onClick=${() => setTour(true)}>Network tour</button>`}
            <span class="muted">${connections.length} trusted ${connections.length === 1 ? 'node' : 'nodes'} · ${nodes.reduce((n, node) => n + node.loadedAgents.length, 0)} agents loaded</span>
        </div>
        <div class="fc-directory-scope">
            <label>Show my agents listed for
                <select value=${localSourceChain} onChange=${e => {
                    chooseDirectory(e.currentTarget.value);
                    setSelection(null);
                }}>
                    ${remoteNodes.map(node => html`<option key=${node.id} value=${node.id}>${node.name === node.id ? node.name : node.name + ' · ' + node.id}</option>`)}
                </select>
            </label>
            <p role="status">${!localGrant ? 'Local directory unavailable.' : 'This changes only the view.'} Listing agents lets people find them. It doesn’t share memories.</p>
        </div>
        <section class="fc-metrics" aria-label="Network health and recent activity">
            <div><small>Reachable networks</small><b>${connections.filter(c => health(c.remote_chain_id)?.reachable).length} / ${connections.length}</b></div>
            <div><small>Sharing paused</small><b>${connections.filter(c => c.sharing_paused).length}</b></div>
            ${['inbound','outbound'].map(side => html`<div><small>${side === 'inbound' ? 'Incoming' : 'Outgoing'} · ${selection ? 'selection' : 'recent'}</small>
                <b>${streamState === 'Live' ? shownActivity.filter(i => i.direction === side).length : '—'}</b></div>`)}
        </section>
        <div class="fc-workspace"><div class="fc-map-area">
        ${view === 'graph' ? html`<div class=${`fc-map ${spatial ? 'fc-space' : ''} ${ambientRunning ? 'fc-ambient-running' : 'fc-ambient-paused'}`}
            onMouseMove=${event => setAgentHovered(!!event.target.closest('[data-entity="agent"]'))} onMouseLeave=${() => setAgentHovered(false)}
            onFocusCapture=${event => setMapFocused(!!event.target.closest('[data-entity]') && event.target.matches(':focus-visible'))} onBlurCapture=${event => { setMapFocused(false); }}><svg ref=${svgRef} viewBox=${mapViewBox} aria-label="Interactive federation map. Tab to a node or agent and press Enter for details."
            onPointerDown=${begin} onPointerMove=${move} onPointerUp=${end} onPointerCancel=${end} onLostPointerCapture=${end}>
            <defs>${nodes.map((node, index) => html`<radialGradient id=${`fc-halo-${index}`}><stop offset="0" stop-color=${nodeColor(node.id)} stop-opacity=".15"/><stop offset="1" stop-color=${nodeColor(node.id)} stop-opacity="0"/></radialGradient>`)}</defs>
            <g class="fc-camera" style=${{
                transform: `translate(${tx}px,${ty}px) scale(${zoom})`,
                transition: spatial && !mapDragging && motionOn && !reducedMotion ? 'transform 760ms cubic-bezier(.22,.8,.22,1)' : 'none'
            }}>
            ${spatial && html`<g class="fc-grid" aria-hidden="true">
                ${[240, 485, 710].map(r => html`<ellipse cx="600" cy="380" rx=${r} ry=${r*Math.sin(angle.pitch)} />`)}
            </g>`}
            ${nodes.slice(1).map(node => html`<g key=${node.id} class=${`fc-trust ${node.state === 'Reachable' ? 'is-reachable' : ''}`} style=${`--fc-node:${nodeColor(node.id)}`}>
                <path d=${route(nodes[0], node)} />
                <path class="fc-link-hit" data-entity="connection" role="button" tabindex="0" aria-label=${`Connection to ${node.name}`} d=${route(nodes[0], node)} onClick=${() => select(node)} onKeyDown=${e => keySelect(e, node)} />
            </g>`)}
            ${permittedAgents.map(a => html`<line class="fc-permitted" x1=${selectedAgent.x} y1=${selectedAgent.y} x2=${a.x} y2=${a.y} />`)}
            ${nodes.map((node, index) => {
                const label = nodeLabels.get(node.id) || nodeLabel(node.name);
                const labelTop = label.lines.length === 1 ? node.y + 2 : node.y - 8;
                return html`<g key=${node.id} class=${`fc-cluster ${nodeVisible(node) ? '' : 'is-dim'}`} style=${`--fc-node:${nodeColor(node.id)}`}>
                <circle cx=${node.x} cy=${node.y} r="168" fill=${`url(#fc-halo-${index})`}/>
                <ellipse class="fc-orbit" cx=${node.x} cy=${node.y} rx=${143*(node.scale || 1)} ry=${spatial ? 143*node.scale*Math.sin(angle.pitch) : 143}/>
                ${node.agents.map(agent => html`<g key=${agent.agent_id} class=${`fc-agent ${access(node,agent) === 'Accepts messages' ? '' : 'is-blocked'} ${selectedAgent?.agent_id === agent.agent_id && selectedNode?.id === node.id ? 'is-selected' : ''} ${query.trim() && !nodeMatches(node) && !matches.has(`${node.id}:${agent.agent_id}`) ? 'is-dim' : ''}`}>
                    <line x1=${node.x} y1=${node.y} x2=${agent.x} y2=${agent.y}/>
                    <g data-entity="agent" role="button" tabindex="0" aria-label=${`${agentLabel(agent)} on ${node.name}. ${access(node,agent)}`} onClick=${() => select(node,agent)} onKeyDown=${e => keySelect(e,node,agent)}>
                        <circle class="fc-agent-hit" cx=${agent.x} cy=${agent.y} r="15"/><circle class="fc-agent-core" cx=${agent.x} cy=${agent.y} r=${spatial ? 6 * agent.scale : 5}/><title>${agentLabel(agent)} · ${access(node,agent)}</title>
                        ${(query && matches.has(`${node.id}:${agent.agent_id}`) || (selectedNode?.id === node.id && selectedAgent?.agent_id === agent.agent_id)) && html`<text class="fc-agent-label" x=${agent.x} y=${agent.y - 19} text-anchor="middle">${agentLabel(agent).slice(0,30)}</text>`}
                    </g>
                </g>`)}
                <g data-entity="node" class=${`fc-node ${selectedNode?.id === node.id && !selectedAgent ? 'is-selected' : ''}`} role="button" tabindex="0" aria-label=${`${node.name}. ${node.state}. ${node.loadedAgents.length} agents loaded`} onClick=${() => select(node)} onKeyDown=${e => keySelect(e,node)}>
                    ${spatial ? html`<g transform=${`translate(${node.x} ${node.y}) scale(${node.scale})`}>
                        <circle class="fc-core-hit" r="68"/>
                        ${center?.id === node.id && html`<path class="fc-brackets"
                            d="M-55 -75H-75V-55 M55 -75H75V-55 M75 55V75H55 M-75 55V75H-55"/>`}
                        ${motionOn && !reducedMotion && health(node.id)?.checkedAt && health(node.id).reachable &&
                            html`<circle key=${health(node.id).checkedAt} class="fc-check" r="68"/>`}
                        <g class="fc-lattice" aria-hidden="true">
                            ${meshes.get(node.id).paths.map((path, band) => html`<g opacity=${[.23,.58,1][band]}>
                                <path d=${path} stroke-width=".65" />
                                <path d=${meshes.get(node.id).dots[band]} stroke-width="2.25" stroke-linecap="round"/>
                            </g>`)}
                        </g>
                        <text class="fc-caption" y="174" text-anchor="middle">${node.name.length > 25 ? node.name.slice(0,23)+'…' : node.name}</text>
                        <text class="fc-node-status" y="195" text-anchor="middle">${node.state} · ${node.known ? node.loadedAgents.length + ' agents' : 'Directory unavailable'}</text>
                    </g>` : html`
                    <circle class="fc-node-ring" cx=${node.x} cy=${node.y} r="47"/>
                    <title>${`${node.name} · ${node.state} · ${node.loadedAgents.length} agents loaded`}</title>
                    <text class="fc-node-label" x=${node.x} y=${labelTop} text-anchor="middle" style=${`font-size:${label.fontSize}px`}>${label.lines[0]}</text>
                    ${label.lines.length > 1 && html`<text class="fc-node-label" x=${node.x} y=${node.y + 11} text-anchor="middle" style=${`font-size:${label.fontSize}px`}>${label.lines[1]}</text>`}
                    <text class="fc-node-count" x=${node.x} y=${node.y + (label.lines.length === 1 ? 22 : 31)} text-anchor="middle">${node.loadedAgents.length} agents</text>
                    <text class="fc-node-status" x=${node.x} y=${node.y + 183} text-anchor="middle">${node.state}${!node.known ? ' · directory unavailable' : ''}</text>
                    `}
                    ${node.matchingCount > node.agents.length && html`<text class="fc-node-status" x=${node.x} y=${node.y + (spatial ? 216 * node.scale : 201)} text-anchor="middle">+${node.matchingCount - node.agents.length} more · search or use List</text>`}
                </g>
            </g>`; })}
            ${motionOn && !reducedMotion && pulses.map(item => { const path = trafficPath(item); if (!path) return null; return html`<g key=${item.key} class=${`fc-pulse fc-pulse-${item.state}`} aria-hidden="true"><path pathLength="1" d=${path} /></g>`; })}
            </g></svg>
            ${spatial && html`<div class="fc-frame" aria-hidden="true">
                <span>${center ? 'FOCUS' : 'OVERVIEW'} · ${zoom.toFixed(2)}×</span>
                <span>${(Math.round(angle.yaw * 180 / Math.PI) % 360 + 360) % 360}° / ${Math.round(angle.pitch * 180 / Math.PI)}°</span>
            </div>`}
            <div class="fc-map-tools">
                ${spatial && [-1,1].map(step => html`<button class="btn" aria-label=${step < 0 ? "Rotate left" : "Rotate right"}
                    onClick=${() => setAngle(a => ({ ...a, yaw:a.yaw + step*Math.PI/8 }))}>
                    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                        stroke-width="2" stroke-linecap="round" aria-hidden="true" focusable="false">
                        <path d=${step < 0 ? "M8 5l-4 4 4 4M4 9h10a6 6 0 010 12" : "M16 5l4 4-4 4M20 9H10a6 6 0 000 12"} />
                    </svg>
                </button>`)}
                <button class="btn" aria-pressed=${motionOn && !reducedMotion} disabled=${reducedMotion}
                    title="Decorative movement; pauses over an agent, during keyboard inspection, or while dragging. It does not indicate agent presence."
                    onClick=${() => setMotionOn(value => !value)}>${reducedMotion ? 'Reduced motion' : motionOn ? 'Pause motion' : 'Resume motion'}</button>
                <button class="btn" aria-label="Zoom in" onClick=${() => setCamera(c => ({ ...c, zoom: Math.min(2.5,c.zoom + .2) }))}>
                    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                        stroke-width="2" stroke-linecap="round" aria-hidden="true" focusable="false">
                        <path d="M12 5v14M5 12h14" />
                    </svg>
                </button>
                <button class="btn" aria-label="Zoom out" onClick=${() => setCamera(c => ({ ...c, zoom: Math.max(.5,c.zoom - .2) }))}>
                    <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"
                        stroke-width="2" stroke-linecap="round" aria-hidden="true" focusable="false">
                        <path d="M5 12h14" />
                    </svg>
                </button>
                <button class="btn" onClick=${fit}>Fit view</button>
            </div><div class="fc-map-hint">${spatial ? center ? 'Click empty space to pull back' : 'Drag to rotate · select a network to fly in' : 'Drag space to pan · select a dot to inspect an agent'}</div></div>` : html`<div class="fc-list">${nodes.filter(nodeVisible).map(node => html`<section key=${node.id}><button class="fc-list-node" onClick=${e => inspectList(e, node)}>${node.name}<small>${node.state}${!node.known ? " · Directory unavailable" : ""}</small></button>${filterFederationAgents(node.loadedAgents,nodeMatches(node) ? '' : query).map(agent => html`<button class="fc-list-agent" key=${agent.agent_id} onClick=${e => inspectList(e, node, agent)}><strong>${agentLabel(agent)}</strong><small>${access(node,agent)}</small></button>`)}</section>`)}</div>`}
        ${view === 'graph' && html`<div class="fc-legend"><span>● Agent</span><span>─ Trusted connection</span><span>┄ Allowed messaging on selection</span><span>Short pulse = queued or failed</span><span>Full trail = delivered or received</span><span>Ring = successful check</span><span>Drift is decorative</span></div>`}
        <div class="fc-pagination">${nodes.filter(n => n.grant?.next_cursor || (n.local ? cursors[connectionKey(localChain, sourcePeer?.conn)]?.local : cursors[connectionKey(localChain, n.conn)]?.remote)).map(n => html`<div key=${n.id}><span>${n.name}</span><button class="btn btn-sm" onClick=${() => navigate(n,n.local ? 'local':'remote','')}>First agents</button>${n.grant?.next_cursor && html`<button class="btn btn-sm" onClick=${() => navigate(n,n.local ? 'local':'remote',n.grant.next_cursor)}>Next agents</button>`}</div>`)}
            ${connections.length > pageSize && html`<button class="btn" disabled=${activePage === 0} onClick=${() => { setPage(activePage-1);setSelection(null); }}>Previous nodes</button><span>Node page ${activePage+1}</span><button class="btn" disabled=${(activePage+1)*pageSize>=connections.length} onClick=${() => {setPage(activePage+1);setSelection(null);}}>Next nodes</button>`}</div>
        <p class="fc-footnote">Search covers loaded pages. Map shows up to 24 matches per network. List shows all loaded matches. A listed agent may be offline.</p>
        </div><aside class="fc-inspector" aria-label="Federation selection details">
            ${retired ? html`<p role="status" ref=${retiredNotice} tabindex="-1">${retired === 'directory'
                    ? 'Directory unavailable. We couldn’t verify this agent’s listing.'
                    : retired === 'agent' ? 'This agent is no longer listed on this page.'
                    : 'The connection changed or could not be verified.'} Check the network and select again.</p>
                <p>To review retained messages, open Agent connections and choose the local agent’s sent or received messages.</p>
                <button class="btn" onClick=${clearSelection}>Clear selection</button>`
                : selectedNode ? html`<div class="fc-inspector-selection"><span class="fc-eyebrow">${selectedAgent ? 'AGENT' : 'NETWORK'}</span><h3 ref=${inspectorTitle} tabIndex="-1">${selectedAgent ? agentLabel(selectedAgent) : selectedNode.name}</h3><p>${selectedAgent ? access(selectedNode,selectedAgent) : selectedNode.state}</p>
                ${selectedAgent && html`<p class="muted">${selectedAgent.provider || 'Agent'} · ${selectedNode.name}</p><label>Exact message address<input readonly value=${selectedAgent.address || ''}/></label><button class="btn btn-primary" disabled=${!selectedAgent.address || pausedContact} onClick=${() => copy(selectedAgent)}>Copy message address</button><p class="fc-footnote">Messaging does not grant access to memories.</p>
                    ${selectedNode.local && LocalMessages && html`<${LocalMessages}
                        key=${JSON.stringify([selectedNode.id, selectedAgent.agent_id])}
                        agentID=${selectedAgent.agent_id} sse=${sse} />`}
                    ${pausedContact ? html`<p role="status" tabindex="-1" ref=${pauseNotice}>Messaging is paused. To review earlier exchanges, use the local agent’s sent or received messages in Agent connections.</p>`
                        : !selectedNode.local && html`<p class="fc-footnote">To message this agent, use its address from an authorized local agent. Operator notes stay on this SAGE.</p>`}
                    <${MessagingReview} key=${JSON.stringify(selection)} groups=${groups} visibilityRules=${visibilityRules} agentID=${selectedAgent.agent_id} onManage=${onManage} LocalMessages=${LocalMessages} sse=${sse}
                        remote=${!selectedNode.local && { peer_id: selectedAgent.agent_id, remote_chain_id: selectedNode.id }} />`}
                ${selectedConn && !selectedAgent && html`<${NetworkVitals} connection=${selectedConn} status=${health(selectedNode.id)}
                    agents=${selectedNode.loadedAgents} inspect=${agent => select(selectedNode, agent)} />
                    ${selectedNode.loadedAgents.length > 0 && html`<details class="fc-people">
                    <summary>Inspect agents · ${selectedNode.loadedAgents.length}</summary>
                    <div class="fc-roster">${selectedNode.loadedAgents.map(agent => html`<button class="btn" key=${agent.agent_id}
                        onClick=${() => select(selectedNode, agent)}>${agentLabel(agent)}</button>`)}</div></details>`}`}
                ${selectedConn && html`<p class="fc-scope">Network ID <code>${selectedNode.id}</code>These controls apply to the whole connection with ${selectedNode.name}.</p>`}
                ${enabled && selectedConn && !selectedAgent && html`<${VisibilityCheck}
                    key=${JSON.stringify([selectionKey(localChain, selectedNode, null, true), visibilityRules?.[selectedNode.id]?.revision])} conn=${selectedConn} />`}
                ${selectedConn && html`<button class="btn btn-primary" onClick=${() => onManage(selectedConn)}>Manage memory sharing</button><button class="btn" disabled=${busyChain === selectedConn.remote_chain_id || !enabled} onClick=${() => onPause(selectedConn,!selectedConn.sharing_paused)}>${selectedConn.sharing_paused ? 'Resume connection' : 'Pause connection'}</button><button class="btn btn-danger" disabled=${busyChain === selectedConn.remote_chain_id} onClick=${() => onRevoke(selectedConn)}>Remove trusted connection…</button><p class="fc-footnote">Pause stops sharing and work requests while preserving trust. Removing trust requires pairing again.</p>`}
                ${selectedNode.local && html`<p class="fc-footnote">Select a connected SAGE to manage its sharing or remove its trusted connection.</p>`}
                <button class="btn btn-sm" onClick=${() => { setView('graph'); focus(selectedNode, selectedAgent); }}>Focus on map</button><button class="btn btn-sm" onClick=${clearSelection}>Clear selection</button></div>` : html`<div class="fc-inspector-empty"><span class="fc-eyebrow">EXPLORE THE NETWORK</span><h3>Choose a network or agent</h3><p>Each dot is an agent. Select one to see its network and messaging contacts.</p><p>Solid lines show trusted connections. A connection alone does not share memories.</p></div>`}
            <div class="fc-activity"><h3>Message activity <small>${streamState}</small></h3><p class="fc-footnote">Up to 100 messages and replies from the last 24 hours. Delivery doesn’t confirm a read.</p>
            ${chart && html`<div class="fc-chart">${chart}<small>↑ Incoming · ↓ Outgoing · Latest at right</small></div>`}
            <label class="fc-log-filter">Filter message log
                <select ref=${logFilter} value=${delivery} onChange=${event => {
                    chooseDelivery(event.currentTarget.value);
                    expandLog(false);
                }}>
                    ${deliveryFilters.map(([value, label]) => html`<option key=${value} value=${value}>
                        ${label}${streamState === 'Live' ? ' · ' + (value ? shownActivity.filter(item => item.state === value).length : shownActivity.length) : ''}
                    </option>`)}
                </select>
            </label>
            <label class="fc-log-search">Search recent activity
                <input ref=${logSearch} type="text" placeholder="Network, agent or ID" maxlength="512" autocomplete="off" spellcheck="false"
                    value=${logQuery} onInput=${event => { setLogQuery(event.currentTarget.value); expandLog(false); }} />
            </label>
            ${logQuery && html`<div class="fc-search-result">
                <small>${streamState === 'Live' ? logRows.length + ' matching · ' : ''}Message text excluded</small>
                <button class="btn btn-sm" onClick=${() => {
                    logSearch.current.focus();
                    setLogQuery(''); expandLog(false);
                }}>Clear search</button>
            </div>`}
            ${logRows.length > 8 && html`<button class="btn btn-sm" aria-expanded=${expandedLog}
                onClick=${() => expandLog(!expandedLog)}>${expandedLog ? 'Show latest 8' : 'Show all ' + logRows.length}</button>`}
            ${logRows.slice(0, expandedLog ? 100 : 8).map(({ item, network, from, to }) => {
                const inbound = item.direction === 'inbound';
                const peer = nodes.slice(1).find(n => n.id === item.chain_id);
                const remoteID = inbound ? item.source : item.target;
                const localID = inbound ? item.target : item.source;
                const hasPair = [localID, remoteID, item.chain_id].every(id =>
                    typeof id === 'string' && id.length > 0 && id === id.trim());
                const agent = peer?.loadedAgents.find(a => remoteID && a.agent_id === remoteID);
                return html`<div class="fc-activity-row" data-state=${item.state} key=${activityKey(item)}>
                    <strong>${activityLabel(item)}</strong>
                    <small>${inbound ? 'From' : 'To'} ${network.peer_name || 'connected node'} · Network ID · ${item.chain_id}</small>
                    ${from && to && html`<small>${from} → ${to}</small>`}
                    <time datetime=${item.at}>${inbound ? 'Received' : item.state === 'delivered' ? 'Delivered' : 'Queued'} · ${new Date(item.at).toLocaleString()}</time>
                    ${item.state === 'failed' && html`<small>Failure time unavailable.</small>`}
                    ${network.sharing_paused && html`<small>Connection currently paused</small>`}
                    ${peer ? html`<button class="fc-inspect-traffic" onClick=${() => {
                        inspectTraffic.current = true;
                        setQuery('');
                        select(peer, agent);
                    }}>${agent ? 'Inspect ' + agentLabel(agent) : 'Inspect network'}</button>`
                        : html`<small>Network on another page</small>`}
                    ${Evidence && hasPair && html`<button class="fc-inspect-traffic" type="button"
                        aria-label=${'View retained conversation · ' + activityLabel(item) + ' · ' + item.chain_id + ' · ' + new Date(item.at).toLocaleString()}
                        onClick=${event => {
                            historyTrigger.current = event.currentTarget;
                            showHistory({ connection: connectionKey(localChain, network), kind: 'messages', fromTraffic: { activity_id: item.id, activity_flow: item.direction, activity_kind: item.kind },
                                participant: { direction: 'network', agent_id: localID, peer_id: remoteID, remote_chain_id: item.chain_id } });
                        }}>View retained conversation</button>`}
                </div>`;
            })}
            ${!logRows.length && html`<p class="muted">${streamState !== 'Live' ? 'Waiting for activity status…' :
                logQuery.trim() ? 'No recent activity matches this search and status.' : delivery ? 'No recent records with this status.' : 'No recent activity in this view.'}</p>`}</div>
        </aside></div>
        ${historyActive && html`<div class="memory-explorer mx-board-overlay">
            <${Evidence} request=${history} records=${[]} sse=${sse} close=${closeHistory} />
        </div>`}
        ${tour && Tour && html`<div class="memory-explorer mx-board-overlay">
            <${Tour} board=${board} trigger=${tourTrigger} close=${() => setTour(false)} />
        </div>`}
        ${notice && html`<p role="status">${notice}</p>`}
    </section>`;
}
