import { test, expect } from '@playwright/test';
import { readFile } from 'node:fs/promises';
import path from 'node:path';

// Mount the actual connection panel with a local API fixture. These tests never
// change a real connection or transmit an agent's data to a federation peer.
export async function visibilityFixtureModule() {
    const app = await readFile('web/static/js/app.js', 'utf8');
    const start = app.indexOf('function fedCatalogMap(');
    const end = app.indexOf('\nfunction FederationWarmup(', start);
    return `
import { ReaderLimits } from '/ui/js/federation-readers.js';
import { AccessGuide, classifications } from '/ui/js/access-guide.js';
import * as directory from '/ui/js/federation-directory.js';
import { federationPeerAgentCompatibility } from '/ui/js/federation-peer-capabilities.js';
const { FederationDirectory, stageFederationDomains, normalizeFedAgentExposure } = directory;
const html = window.html = htm.bind(preact.h);
const { useState, useEffect, useRef } = preactHooks;
const icons = {};
const HelpTip = () => null;
const showToast = () => {};
window.reviews = [];
const showConfirmation = async message => { window.reviews.push(message); return !window.cancelReview; };
const id = letter => letter.repeat(64);
const agent = (letter, name, provider = 'codex') => ({ agent_id: id(letter), name, registered_name: provider + '/' + name.toLowerCase(), provider, status: 'active' });
const agents = [agent('a', 'Sage'), agent('b', 'Research'), agent('c', 'Quiettype', 'claude-code')];
const requestedCount = Math.min(80, Number(new URLSearchParams(location.search).get('count') || 3));
for (let number = 4; number <= requestedCount; number++) agents.push({ ...agent('d', 'Helper ' + number, number % 2 ? 'codex' : 'claude-code'), agent_id: number.toString(16).padStart(2, '0') + '0'.repeat(62) });
agents[2].messaging_blocked = true;
window.fixtureRoster = agents;
// A registry row can be active locally without an eligible consensus enrollment.
const stale = agent('e', 'Retired enrollment');
const initialMode = new URLSearchParams(location.search).get('mode') || 'none';
const binding = { remote_chain_id: 'amy-chain', peer_agent_id: id('f'), policy_epoch: 'first', remote_ca_pin: id('1') };
let exposure = { ...binding, mode: initialMode, agent_ids: initialMode === 'selected' ? [id('a')] : [], revision: 7, configured: true };
window.exposureRequests = [];
window.rejectSave = false;
window.visibilityRefreshes = 0;
window.otherOperator = () => {
    exposure = { ...exposure, revision: 8, mode: 'selected', agent_ids: [id('c')] };
};
window.replaceConnection = () => { exposure = { ...exposure, policy_epoch: 'replacement' }; };
const fedAgentExposureGet = async () => { window.visibilityRefreshes++; return { remote_chain_id: 'amy-chain', exposure, agents: location.search.includes('missing=1') ? agents.slice(1) : agents }; };
const fedAgentExposureSet = async (chain, body) => {
    window.exposureRequests.push({ chain, ...body });
    if (window.rejectSave || body.agent_ids.includes(stale.agent_id)) {
        const error = new Error('Agent discovery changed. Refresh this connection and review it before saving.');
        error.status = 409;
        throw error;
    }
    if (body.expected_revision !== exposure.revision) throw new Error('Stale revision');
    exposure = { ...binding, ...body, revision: exposure.revision + 1, configured: true };
    return { remote_chain_id: chain, exposure };
};
const fetchAgents = async () => ({ agents: [...agents, stale] });
const fedShareableDomains = async () => ({ domains: [{ domain: 'research', can_share: true }] });
const existingRule = new URLSearchParams(location.search).has('owner');
const fedPermissionsGet = async chain => ({ remote_chain_id: chain, sharing_version: 'initial', local_permissions: existingRule ? [{ domain: 'design', read: true, copy: true }] : [], remote_permissions: ["finance", "finance.payroll", "finance.travel"].map(domain => ({ domain, read: true })), remote_known: true });
const fedSyncGet = async chain => ({ remote_chain_id: chain, subscription_version: 'initial', subscribe_domains: [] });
const fedSyncStatus = async () => ({});
const fedPeerStatus = async () => ({ reachable: false });
const fedAgentExportsGet = async chain => ({ remote_chain_id: chain, exports: existingRule && !window.pausedElsewhere ? [{
    ...binding, local_agent_id: id('a'), state: 'active', revision: 5, max_classification: 2, domain_exclusions: ['design.private']
}] : [] });
window.limits = [];
window.changeReaders = () => {
    window.limits = [{ ...binding, local_agent_id: id('a'), revision: 2, state: 'active', deny_all: true, denied_domains: null }];
};
window.limitWrites = [];
const fedReaderRestrictionsGet = async () => ({ remote_chain_id: 'amy-chain', restrictions: window.limits });
const fedReaderRestrictionSet = async (chain, body) => {
    window.limitWrites.push({ chain, ...body });
    const restriction = { ...binding, ...body, local_agent_id: body.agent_id, revision: body.expected_revision + 1 };
    window.limits = [restriction];
    return { remote_chain_id: chain, restriction: window.badReceipt ? { ...restriction, local_agent_id: id('b') } : restriction };
};
const contacts = agents.map(item => ({ ...item, display_name: item.name, available: true, accepting: true, address: item.agent_id + '@home' }));
window.exportsSent = [];
const fedAgentExportSet = async (chain, body) => {
    window.exportsSent.push({ chain, ...body });
    return { remote_chain_id: chain, export: { ...binding, local_agent_id: window.wrongOwner ? id('b') : body.agent_id, revision: body.expected_revision + 1, ...body } };
};
const fedPipeContactsGet = async chain => ({ remote_chain_id: chain, owner_review: window.noReview ? '' : 'review-1', agent_owned_shareable_domains: ['design.mobile'], local_node_contacts: { contacts: exposure.mode === 'none' ? [] : contacts.filter(item => exposure.mode === 'all' || exposure.agent_ids.includes(item.agent_id)).slice(0, 20) }, local_contacts: { contacts: contacts.filter(a => window.exportsSent.some(x => x.agent_id === a.agent_id)) }, remote_known: true, remote_contacts: { contacts: [{ ...contacts[0], display_name: 'Amy helper', address: id('d') + '@amy' }] } });
${app.slice(start, end)}
window.openAgentReview = agentReview => preact.render(html\`<\${FedPermissionsPanel}
    conn=\${{ remote_chain_id: 'amy-chain', peer_name: 'Aimee MAir', local_role: new URLSearchParams(location.search).get('role') || 'host' }}
    agentReview=\${agentReview}
    localName="L33TDAWG-SAGE" connectionStatus=\${{ capabilities: ['federated-node-messaging-v1'] }}
    onRevoke=\${() => {}} />\`, document.getElementById('fixture'));
const review = new URLSearchParams(location.search).get('review');
window.openAgentReview(review ? {chain:'amy-chain', agentID:id(review), revision:7} : null);
`;
}

async function openVisibility(page, mode = 'none', extraQuery = '') {
    const module = await visibilityFixtureModule();
    await page.route('http://federation-visibility.test/**', async route => {
        const pathname = new URL(route.request().url()).pathname;
        if (pathname === '/') return route.fulfill({ contentType: 'text/html', body: `<!doctype html><html><head><meta name="viewport" content="width=device-width, initial-scale=1"><link rel="stylesheet" href="/ui/css/sage.css"></head><body><main class="fed-page" style="max-width:1100px;margin:24px auto;padding:16px" id="fixture"></main><script src="/ui/js/vendor/preact.umd.js"></script><script src="/ui/js/vendor/preact.hooks.umd.js"></script><script src="/ui/js/vendor/htm.umd.js"></script><script type="module" src="/fixture.js"></script></body></html>` });
        if (pathname === '/fixture.js') return route.fulfill({ contentType: 'application/javascript', body: module });
        const relative = pathname.replace(/^\/ui\//, '');
        if (!/^(js\/vendor\/(preact\.umd|preact\.hooks\.umd|htm\.umd)\.js|js\/(access-guide|federation-readers|federation-directory|federation-peer-capabilities)\.js|css\/sage\.css)$/.test(relative)) return route.abort();
        return route.fulfill({ contentType: relative.endsWith('.css') ? 'text/css' : 'application/javascript', body: await readFile(path.resolve('web/static', relative)) });
    });
    await page.goto('http://federation-visibility.test/?mode=' + mode + extraQuery);
    await expect(page.getByRole('heading', { name: extraQuery.includes('review=') ? 'Review agent visibility' : 'Agents across this connection' })).toBeVisible();
}

test('map review isolates one exact agent and spells out the future enrollment change', async ({page}) => {
    await page.setViewportSize({width: 360, height: 820});
    await openVisibility(page, 'all', '&review=a');
    await expect(page.getByRole('heading', { name: 'Review agent visibility' })).toBeFocused();
    const editor = page.locator('.fed-directory');
    await expect(editor).toContainText('Local agent ID · ' + 'a'.repeat(64));
    await expect(editor).toContainText('Future agents will no longer appear automatically');
    await expect(editor.getByRole('switch')).toHaveCount(1);
    await expect(editor.getByText('Show all agents')).toHaveCount(0);
    await editor.getByRole('switch').uncheck();
    await editor.getByText('Discard').click();
    await expect(editor.getByRole('switch')).toBeChecked();
    expect(await page.evaluate(() => window.exposureRequests)).toEqual([]);
    expect(await editor.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
    await editor.getByRole('switch').uncheck();
    await editor.getByText('Save visibility').click();
    await expect.poll(() => page.evaluate(() => window.exposureRequests)).toEqual([
        {chain:'amy-chain',mode:'selected',agent_ids:['b'.repeat(64),'c'.repeat(64)],expected_revision:7}
    ]);
});

test('a previous draft or revision cannot be saved as a single-agent change', async ({page}) => {
    await openVisibility(page);
    const editor = page.locator('.fed-directory');
    await editor.getByRole('switch').first().check();
    await page.evaluate(() => window.openAgentReview({chain:'amy-chain',agentID:'b'.repeat(64),revision:7}));
    await expect(editor).toContainText('Other unsaved changes exist');
    await expect(editor.getByText('Save visibility')).toBeDisabled();
    await expect(editor.getByText('Discard')).toBeDisabled();
    await editor.getByText('Open full directory').click();
    await expect(editor.getByRole('switch').first()).toBeChecked();
    await editor.getByText('Discard').click();
    await page.evaluate(() => window.openAgentReview({chain:'amy-chain',agentID:'a'.repeat(64),revision:6}));
    await expect(editor).toContainText('saved visibility rule has changed');
    await expect(editor.getByRole('switch')).toBeDisabled();
    expect(await page.evaluate(() => window.exposureRequests)).toEqual([]);
});

test('single-agent edits cannot also retire an absent saved agent', async ({page}) => {
    await openVisibility(page, 'selected', '&review=b&missing=1');
    const editor = page.locator('.fed-directory');
    await expect(editor).toContainText('Some saved agents are missing');
    await expect(editor.getByRole('switch')).toBeDisabled();
    await expect(editor.getByText('Save visibility')).toBeDisabled();
});

test('a missing map agent never falls back to another directory entry', async ({page}) => {
    await openVisibility(page, 'selected', '&review=e');
    const editor = page.locator('.fed-directory');
    await expect(editor).toContainText('No unique eligible agent');
    await expect(editor.getByRole('switch')).toHaveCount(0);
    await editor.getByText('Open full directory').click();
    await expect(editor.getByRole('switch')).toHaveCount(3);
    expect(await page.evaluate(() => window.exposureRequests)).toEqual([]);
});

for (const role of ['host', 'guest']) test(`individual visibility saves the exact chosen agent as ${role}`, async ({ page }) => {
    const errors = [];
    page.on('pageerror', error => errors.push(error.message));
    await openVisibility(page, 'none', '&role=' + role);
    const sage = page.locator('.fed-directory-agent').filter({ hasText: 'codex/sage' });
    await sage.getByRole('switch').check();
    expect(await page.evaluate(() => window.exposureRequests)).toEqual([]);
    await page.getByRole('button', { name: 'Save visibility' }).click();
    await expect.poll(() => page.evaluate(() => window.exposureRequests)).toEqual([{ chain: 'amy-chain', mode: 'selected', agent_ids: ['a'.repeat(64)], expected_revision: 7 }]);
    await expect(sage.getByRole('switch')).toBeChecked();
    expect(errors).toEqual([]);
});

test('narrowing all agents uses the eligible roster rather than stale registry rows', async ({ page }) => {
    await openVisibility(page, 'all');
    await page.locator('.fed-directory-agent').filter({ hasText: 'codex/sage' }).getByRole('switch').uncheck();
    await expect(page.getByText('Retired enrollment', { exact: true })).toHaveCount(0);
    await page.getByRole('button', { name: 'Save visibility' }).click();
    await expect.poll(() => page.evaluate(() => window.exposureRequests)).toEqual([{ chain: 'amy-chain', mode: 'selected', agent_ids: ['b'.repeat(64), 'c'.repeat(64)], expected_revision: 7 }]);
    await expect(page.getByRole('alert')).toHaveCount(0);
});

test('search, provider and visibility filters scope bulk changes; selecting all stays explicit', async ({ page }) => {
    await openVisibility(page);
    const provider = page.getByRole('combobox', { name: 'Filter by provider' });
    await provider.selectOption('codex');
    await expect(page.locator('.fed-directory-agent')).toHaveCount(2);
    await page.getByRole('button', { name: 'Show matching' }).click();
    await page.getByRole('button', { name: 'Save visibility' }).click();
    await expect.poll(() => page.evaluate(() => window.exposureRequests[0])).toEqual({ chain: 'amy-chain', mode: 'selected', agent_ids: ['a'.repeat(64), 'b'.repeat(64)], expected_revision: 7 });
    await page.getByRole('button', { name: 'Clear filters' }).click();
    await page.getByRole('button', { name: /^Hidden/ }).click();
    await expect(page.locator('.fed-directory-agent')).toHaveCount(1);
    await page.getByRole('button', { name: 'Show matching' }).click();
    await page.getByRole('button', { name: 'Save visibility' }).click();
    await expect.poll(() => page.evaluate(() => window.exposureRequests[1])).toEqual({ chain: 'amy-chain', mode: 'selected', agent_ids: ['a'.repeat(64), 'b'.repeat(64), 'c'.repeat(64)], expected_revision: 8 });
    await page.getByRole('button', { name: 'Clear filters' }).click();
    await page.getByRole('searchbox', { name: 'Find an agent' }).fill('claude quiet');
    await expect(page.locator('.fed-directory-agent')).toHaveCount(1);
    await page.getByRole('button', { name: 'Hide matching' }).click();
    await page.getByRole('button', { name: 'Discard', exact: true }).click();
    await expect(page.getByRole('button', { name: 'Save visibility' })).toBeDisabled();
});

test('review all changes across searches and invalidate review after a further edit', async ({page}) => {
    await page.setViewportSize({width: 360, height: 820});
    await openVisibility(page, 'selected');
    const editor = page.locator('.fed-directory');
    const search = editor.getByRole('searchbox');
    await search.fill('Sage');
    await editor.getByRole('switch').uncheck();
    await search.fill('research');
    await editor.getByRole('switch').check();
    const preview = editor.getByRole('region', { name: 'Pending visibility changes' });
    await expect(preview).toContainText('Network ID · amy-chain');
    await expect(preview).toContainText('Show 1 · Hide 1 · 1 outside the current filters');
    await expect(preview.locator('li code')).toHaveText(['a'.repeat(64), 'b'.repeat(64)]);
    const save = editor.getByText('Save visibility');
    await expect(save).toBeDisabled();
    const ack = preview.getByRole('checkbox');
    await ack.press('Space');
    await expect(save).toBeEnabled();
    await editor.getByRole('switch').uncheck();
    await expect(ack).not.toBeChecked();
    await expect(save).toBeDisabled();
    await expect(preview.locator('li')).toHaveCount(1);
    expect(await editor.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
    await editor.getByText('Clear filters').click();
    await expect(save).toBeEnabled();
    await expect(ack).toHaveCount(0);
    await editor.getByText('Discard').click();
    await expect(preview).toHaveCount(0);
    expect(await page.evaluate(() => window.exposureRequests)).toEqual([]);
});

test('removing a missing saved ID requires review even without filters', async ({page}) => {
    await openVisibility(page, 'selected', '&missing=1');
    const editor = page.locator('.fed-directory');
    await editor.getByRole('switch', {name:/Research/}).check();
    await expect(editor).toContainText('Remove saved ID');
    const save = editor.getByText('Save visibility');
    await expect(save).toBeDisabled();
    await editor.getByRole('checkbox', {name:/I reviewed/}).check();
    await save.click();
    await expect.poll(() => page.evaluate(() => window.exposureRequests)).toEqual([
        {chain:'amy-chain',mode:'selected',agent_ids:['b'.repeat(64)],expected_revision:7}
    ]);
});

test('save conflicts preserve the draft and expose refresh beside the choices', async ({ page }) => {
    await openVisibility(page, 'selected');
    await page.evaluate(() => { window.rejectSave = true; });
    await page.getByRole('switch', { name: 'Make Research visible to Aimee MAir' }).check();
    await page.getByRole('button', { name: 'Save visibility' }).click();
    await expect(page.getByRole('alert')).toContainText('Refresh this connection');
    await expect(page.getByRole('switch', { name: 'Make Research visible to Aimee MAir' })).toBeChecked();
    await page.getByRole('button', { name: 'Refresh visibility' }).click();
    await expect.poll(() => page.evaluate(() => window.visibilityRefreshes)).toBe(2);
    await expect(page.getByRole('switch', { name: 'Make Research visible to Aimee MAir' })).not.toBeChecked();
    await expect(page.getByRole('alert')).toHaveCount(0);
});

test('refresh compares a failed edit without overwriting another operator’s choices', async ({ page }) => {
    await openVisibility(page, 'selected');
    const editor = page.locator('.fed-directory');
    const research = editor.getByRole('switch', {name:/Research/});
    const save = editor.getByText('Save visibility');
    await research.check();
    await page.evaluate(() => window.otherOperator());
    await save.click();
    await expect(save).toBeDisabled();
    await editor.getByText('Refresh visibility').click();
    const comparison = editor.getByRole('region', {name:'Visibility comparison'});
    await expect(comparison.getByText('Compare your earlier choices')).toBeFocused();
    await expect(comparison.locator('li')).toContainText('You chose visible · Saved now: hidden');
    await expect(comparison.locator('code')).toHaveText('b'.repeat(64));
    await expect(research).not.toBeChecked();
    await expect(editor.getByRole('switch',{name:/Quiettype/})).toBeChecked();
    await expect(editor.getByRole('switch',{name:/Sage/})).not.toBeChecked();
    await expect(save).toBeDisabled();
    expect(await page.evaluate(() => window.exposureRequests.length)).toBe(1);
    await research.check();
    await save.click();
    await expect(comparison).toHaveCount(0);
    expect(await page.evaluate(() => window.exposureRequests[1])).toEqual({
        chain:'amy-chain', expected_revision:8, mode:'selected', agent_ids:['b'.repeat(64),'c'.repeat(64)]
    });
});

test('a replaced connection cannot inherit earlier visibility choices', async ({page}) => {
    await openVisibility(page, 'selected');
    const editor = page.locator('.fed-directory');
    await editor.getByRole('switch', {name:/Research/}).check();
    await page.evaluate(() => { window.rejectSave = true; window.replaceConnection(); });
    await editor.getByText('Save visibility').click();
    await editor.getByText('Refresh visibility').click();
    await expect(editor.getByRole('alert')).toContainText('Close and reopen');
    await expect(editor.getByText('Save visibility')).toBeDisabled();
    await expect(editor.getByRole('region', {name:'Visibility comparison'})).toHaveCount(0);
});

test('remote contacts stay read-only and layouts fit mobile and increased text size', async ({ page }) => {
    await openVisibility(page, 'selected');
    await expect(page.locator('.fed-directory').getByText('Not accepting', { exact: true })).toBeVisible();
    await expect(page.getByRole('switch', { name: /visible to L33TDAWG/ })).toHaveCount(0);
    await page.getByRole('button', { name: 'Agents on Aimee MAir' }).click();
    await expect(page.getByRole('switch')).toHaveCount(0);
    await expect(page.locator('.fed-directory').getByRole('button', { name: /Copy address for Amy helper/ })).toBeVisible();
    await page.getByRole('button', { name: /^Your agents/ }).click();
    await page.locator('.fed-directory').screenshot({ path: test.info().outputPath('visibility-desktop.png') });
    await page.setViewportSize({ width: 390, height: 844 });
    await page.getByRole('button', { name: /^Hidden/ }).click();
    await page.getByRole('switch', { name: 'Make Research visible to Aimee MAir' }).focus();
    await page.keyboard.press('Space');
    await expect(page.getByRole('switch', { name: 'Make Research visible to Aimee MAir' })).toBeChecked();
    await expect(page.getByRole('switch', { name: 'Make Research visible to Aimee MAir' })).toBeFocused();
    await expect(page.locator('.fed-directory-agent')).toHaveCount(2);
    await page.getByRole('button', { name: 'Clear filters' }).click();
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
    await page.screenshot({ path: test.info().outputPath('visibility-mobile.png'), fullPage: true });
    await page.evaluate(() => {
        const elements = [...document.querySelectorAll('.fed-directory, .fed-directory *')];
        const sizes = elements.map(element => parseFloat(getComputedStyle(element).fontSize));
        elements.forEach((element, index) => { element.style.fontSize = sizes[index] * 2 + 'px'; });
    });
    expect(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth)).toBe(true);
});

test('searching the full roster preserves agents beyond the bounded contact page', async ({ page }) => {
    await openVisibility(page, 'all', '&count=80');
    await page.getByRole('searchbox', { name: 'Find an agent' }).fill('Helper 72');
    await expect(page.locator('.fed-directory-agent')).toHaveCount(1);
    await page.getByRole('button', { name: 'Hide matching' }).click();
    await page.getByRole('button', { name: 'Save visibility' }).click();
    await expect.poll(() => page.evaluate(() => window.exposureRequests.length)).toBe(1);
    const expected = await page.evaluate(() => window.fixtureRoster.filter(agent => agent.name !== 'Helper 72').map(agent => agent.agent_id).sort());
    expect(await page.evaluate(() => window.exposureRequests[0].agent_ids)).toEqual(expected);
    await expect(page.getByRole('switch')).not.toBeChecked();
});

test('visibility for future agents requires review and cancellation changes nothing', async ({ page }) => {
    await openVisibility(page, 'none');
    await page.evaluate(() => { window.cancelReview = true; });
    await page.getByRole('button', { name: 'Show all agents' }).click();
    const save = page.getByRole('button', { name: 'Save visibility' });
    await save.click();
    await expect.poll(() => page.evaluate(() => window.reviews[0])).toContain('including agents added later');
    expect(await page.evaluate(() => window.exposureRequests)).toEqual([]);
    await page.getByRole('button', { name: 'Discard', exact: true }).click();
    await expect(save).toBeDisabled();
    await expect(page.locator('.fed-directory')).toContainText('All agents hidden');
});

test('visibility and domain drafts stay separate from an agent export with a public default', async ({ page }) => {
    await openVisibility(page, 'none');
    await page.getByRole('button', { name: 'Manage sharing' }).click();
    await page.getByLabel('Allow Aimee MAir to read research').check();
    const level = page.getByLabel('Highest level this network can read through the agent');
    await expect(level).toHaveValue('0');
    await level.selectOption('2');
    await page.getByLabel('Choose an agent to review its topics').selectOption('a'.repeat(64));
    await expect.poll(() => page.evaluate(() => window.exportsSent)).toHaveLength(1);
    expect(await page.evaluate(() => window.exportsSent[0])).toMatchObject({ chain: 'amy-chain', agent_id: 'a'.repeat(64), max_classification: 2, owner_review: 'review-1' });
    expect(await page.evaluate(() => window.reviews[0])).toContain('Confidential');
    await expect(level).toHaveValue('0');
    await expect(page.getByRole('region', { name: 'Unsaved changes' })).toContainText('research');
    expect(await page.evaluate(() => window.exposureRequests)).toEqual([]);
});

test('owner sharing requires a current review and a receipt for the right agent', async ({ page }) => {
    await openVisibility(page);
    await page.getByRole('button', { name: 'Manage sharing' }).click();
    const picker = page.getByLabel('Choose an agent to review its topics');
    await page.evaluate(() => { window.noReview = true; });
    await picker.selectOption('a'.repeat(64));
    await expect(page.getByText(/Could not verify which topics/)).toBeVisible();
    expect(await page.evaluate(() => window.exportsSent)).toEqual([]);
    await page.evaluate(() => { window.noReview = false; window.wrongOwner = true; });
    await picker.selectOption('a'.repeat(64));
    await expect(page.getByText(/Could not confirm what was shared/)).toBeVisible();
    await expect(page.locator('.fed-agent-row')).not.toContainText(['Read through Public']);
});

test('an owner rule without a messaging contact can be stopped without changing topic rules', async ({ page }) => {
    await openVisibility(page, 'none', '&owner=1');
    await page.getByRole('button', { name: 'Manage sharing' }).click();
    await page.getByLabel('Allow Aimee MAir to read research').check();
    const row = page.locator('.fed-agent-row').filter({ hasText: 'Sage · codex/sage' });
    await expect(row).toContainText('Messaging status unavailable');
    const stop = row.getByRole('button', { name: 'Stop sharing…' });
    await page.evaluate(() => { window.cancelReview = true; });
    await stop.click();
    const review = await page.evaluate(() => window.reviews[0]);
    expect(review.split('\n')).toContain('design · Read and save copies');
    expect(review).not.toContain('research');
    expect(review).toContain('Copies already saved will remain');
    expect(await page.evaluate(() => window.exportsSent)).toEqual([]);
    await page.evaluate(() => { window.cancelReview = false; window.wrongOwner = true; });
    await stop.click();
    await expect(page.getByText(/Could not confirm that sharing stopped/)).toBeVisible();
    await expect(row).toBeVisible();
    await page.evaluate(() => { window.wrongOwner = false; });
    await stop.click();
    await expect(row).toHaveCount(0);
    await expect(page.getByRole('status').filter({ hasText: 'Stopped sharing through' })).toContainText('Other rules may still allow access');
    expect(await page.evaluate(() => window.exportsSent.at(-1))).toMatchObject({
        chain: 'amy-chain', agent_id: 'a'.repeat(64), state: 'paused', expected_revision: 5,
        max_classification: 2, domain_exclusions: ['design.private'],
    });
    await expect(page.getByRole('region', { name: 'Unsaved changes' })).toContainText('research');
});

test('refresh sees an owner rule stopped elsewhere while the peer is offline', async ({ page }) => {
    await openVisibility(page, 'none', '&owner=1');
    await page.getByRole('button', { name: 'Manage sharing' }).click();
    const stop = page.getByRole('button', { name: 'Stop sharing…', exact: true });
    await expect(stop).toBeVisible();
    await page.getByLabel('Allow Aimee MAir to read research').check();
    await page.evaluate(() => { window.pausedElsewhere = true; });
    await page.getByRole('button', { name: 'Refresh agent rules', exact: true }).click();
    await expect(stop).toHaveCount(0);
    await expect(page.getByRole('region', { name: 'Unsaved changes' })).toContainText('research');
    expect(await page.evaluate(() => window.exportsSent)).toEqual([]);
});

async function readers(page) {
    await page.locator('.fed-readers > summary').press('Enter');
    const panel = page.getByRole('region', { name: 'Local reader limits' });
    await expect(panel).toBeVisible();
    return panel;
}

test('reader limits preview overlapping scopes and confirm only a reduction of limits', async ({ page }) => {
    await page.setViewportSize({ width: 390, height: 844 });
    await openVisibility(page, 'none');
    await page.evaluate(() => { window.fixtureRoster[1].name = 'Sage'; });
    const panel = await readers(page);
    const picker = panel.getByLabel('Local agent');
    await expect(picker.locator('option')).toHaveCount(4);
    await picker.selectOption('a'.repeat(64));
    await expect(panel).toContainText('Agent ID · ' + 'a'.repeat(64));
    const action = name => panel.getByRole('button', { name, exact: true });
    await action('Block finance.payroll').press('Enter');
    await expect(picker).toBeDisabled();
    const row = name => panel.locator('.fed-reader-list > div').filter({ has: page.getByText(name, { exact: true }) });
    await expect(action('Block finance')).toHaveAccessibleDescription('Saved: No local block After saving: Blocked by finance.payroll');
    await expect(row('finance.travel')).not.toContainText('Blocked by');
    await expect(panel).toContainText('After saving: Blocked: finance.payroll');
    expect(await panel.evaluate(el => el.scrollWidth <= el.clientWidth)).toBe(true);
    await action('Save reader limits').click();
    await expect(panel.getByRole('status').filter({ hasText: 'Reader limits saved for Sage' })).toBeFocused();
    expect(await page.evaluate(() => window.reviews)).toEqual([]);
    expect(await page.evaluate(() => window.limitWrites)).toEqual([{
        chain: 'amy-chain', agent_id: 'a'.repeat(64), state: 'active', deny_all: false,
        denied_domains: ['finance.payroll'], expected_revision: 0,
    }]);
    await action('Remove block for finance.payroll').click();
    await page.evaluate(() => { window.cancelReview = true; });
    await action('Save reader limits').click();
    await expect.poll(() => page.evaluate(() => window.reviews[0])).toContain('After saving: No extra limits');
    await expect(action('Save reader limits')).toBeFocused();
    expect(await page.evaluate(() => window.limitWrites)).toHaveLength(1);
    await page.evaluate(() => { window.cancelReview = false; });
    await action('Save reader limits').click();
    await expect(panel).toContainText('Reader limits saved');
    expect(await page.evaluate(() => window.limitWrites[1])).toMatchObject({state: 'revoked', expected_revision: 1});
    expect(await page.evaluate(() => window.exposureRequests)).toEqual([]);
});

test('removing a parent block identifies siblings that reopen and ignores redundant changes', async ({ page }) => {
    await openVisibility(page);
    const panel = await readers(page);
    await panel.getByLabel('Local agent').selectOption('a'.repeat(64));
    const action = name => panel.getByRole('button', { name, exact: true });
    await action('Block finance.payroll').click();
    await action('Block finance').click();
    await action('Save reader limits').click();
    await expect(panel).toContainText('Reader limits saved');
    await action('Remove block for finance').click();
    const impact = panel.locator('.fed-reader-impact');
    await expect(impact).toContainText('finance.travel');
    await expect(impact).not.toContainText('finance.payroll');
    await expect(action('Block finance')).toHaveAccessibleDescription('Saved: Blocked by finance After saving: Blocked by finance.payroll');
    await page.evaluate(() => { window.cancelReview = true; });
    await action('Save reader limits').click();
    const review = await page.evaluate(() => window.reviews[0]);
    expect(review).toContain('Known searches losing their local block:\nfinance.travel\n\n');
    expect(await page.evaluate(() => window.limitWrites)).toHaveLength(1);
    await action('Discard edits').click();
    await action('Remove block for finance.payroll').click();
    await expect(impact).toHaveCount(0);
    await action('Save reader limits').click();
    await expect(panel).toContainText('Reader limits saved');
    expect(await page.evaluate(() => window.reviews)).toHaveLength(1);
    expect(await page.evaluate(() => window.limitWrites[1].denied_domains)).toEqual(['finance']);
});

test('a checked topic stays with the selected reader and the audit separates drafts from saved counts', async ({ page }) => {
    await page.setViewportSize({ width: 350, height: 690 });
    await openVisibility(page);
    const panel = await readers(page);
    const summary = panel.locator('.fed-domain-review > summary');
    await summary.press('Enter');
    await panel.getByLabel('Domain to check').fill('finance.training');
    await panel.getByRole('button', { name: /^Review Research / }).press('Enter');
    const block = panel.getByRole('button', { name: 'Block finance.training', exact: true });
    await expect(block).toHaveAccessibleDescription('Saved: No local block');
    await block.press('Enter');
    await summary.press('Enter');
    const audit = panel.locator('.fed-domain-review');
    await expect(audit).toContainText('Saved: 0 blocked · 3 without a local block');
    await expect(audit).toContainText('After saving: 1 blocked · 2 without a local block');
    await expect(audit.getByRole('button', { name: /^Review Research / })).toBeDisabled();
    await expect(audit.locator('.fed-reader-list > div').filter({ hasText: 'Research' })).toContainText('After saving: Blocked by finance.training');
    expect(await panel.evaluate(el => el.scrollWidth <= el.clientWidth + 1)).toBe(true);
    await panel.getByRole('button', { name: 'Discard edits' }).click();
    await expect(block).toBeVisible();
    await expect(audit).not.toContainText('After saving:');
    expect(await page.evaluate(() => window.limitWrites)).toEqual([]);
});

test('a renamed reader must be reviewed again before a block can be lifted', async ({ page }) => {
    await openVisibility(page);
    await page.evaluate(() => window.changeReaders());
    const panel = await readers(page);
    await panel.getByLabel('Local agent').selectOption('a'.repeat(64));
    await panel.getByRole('checkbox').uncheck();
    await page.evaluate(() => { window.fixtureRoster[0].name = 'New name'; });
    await panel.getByRole('button', { name: 'Save reader limits' }).click();
    await expect(panel.getByRole('alert')).toContainText('Couldn’t confirm');
    expect(await page.evaluate(() => window.limitWrites)).toEqual([]);
    await panel.getByText('Discard edits and reload').click();
    await expect(panel.getByLabel('Local agent').locator('option:checked')).toContainText('New name');
    await expect(panel.getByRole('checkbox')).toBeChecked();
});

test('reader controls reject unknown rules, stale changes and another agent’s receipt', async ({ page }) => {
    await openVisibility(page, 'none');
    await page.evaluate(() => { window.limits = null; });
    const panel = await readers(page);
    await expect(panel.getByRole('alert')).toContainText('Couldn’t verify');
    await expect(panel.getByLabel('Local agent')).toHaveCount(0);
    await page.evaluate(() => { window.limits = []; });
    await panel.getByText('Reload reader limits').click();
    await panel.getByLabel('Local agent').selectOption('a'.repeat(64));
    const field = panel.getByLabel('Block another domain');
    await field.fill('finance.bonus');
    await field.press('Enter');
    await page.evaluate(() => window.changeReaders());
    await panel.getByRole('button', { name: 'Save reader limits' }).click();
    await expect(panel.getByRole('alert')).toContainText('Couldn’t confirm');
    expect(await page.evaluate(() => window.limitWrites)).toEqual([]);
    await panel.getByText('Discard edits and reload').click();
    await expect(panel.getByRole('checkbox')).toBeChecked();
    await panel.getByRole('checkbox').uncheck();
    await page.evaluate(() => { window.badReceipt = true; });
    await panel.getByRole('button', { name: 'Save reader limits' }).click();
    await expect(panel.getByRole('alert')).toContainText('Couldn’t confirm');
    await expect(panel).not.toContainText('Reader limits saved');
    expect(await page.evaluate(() => window.limitWrites[0])).toMatchObject({ expected_revision: 2 });
});

test('reader limits can be audited by domain across many agents without changing access', async ({ page }) => {
    await openVisibility(page, 'none', '&count=80');
    await page.evaluate(() => window.changeReaders());
    const panel = await readers(page);
    await panel.locator('.fed-domain-review > summary').press('Enter');
    await panel.getByLabel('Domain to check').fill('finance.payroll');
    await expect(panel).toContainText('1 blocked · 79 without a local block');
    await panel.getByLabel('Filter readers').fill('Helper 72');
    await panel.getByRole('button', { name: /^Review Helper 72 / }).press('Enter');
    await expect(panel.getByLabel('Local agent')).toBeFocused();
    await expect(panel.getByLabel('Local agent')).toHaveValue('48' + '0'.repeat(62));
    await expect(panel).toContainText('Saved: No extra limits');
    expect(await page.evaluate(() => window.limitWrites)).toEqual([]);
});
