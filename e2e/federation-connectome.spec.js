import { test, expect } from '@playwright/test';
import { readFile } from 'node:fs/promises';
import path from 'node:path';
const fixture=`<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><link rel="stylesheet" href="/ui/css/sage.css"></head><body><main style="max-width:1450px;margin:24px auto;padding:16px" id="fixture"></main>
<script src="/ui/js/vendor/preact.umd.js"></script><script src="/ui/js/vendor/preact.hooks.umd.js"></script><script src="/ui/js/vendor/htm.umd.js"></script>
<script>window.html=htm.bind(preact.h);window.actions=[];window.streams=[];window.EventSource=class {constructor(){this.listeners={};window.streams.push(this)}addEventListener(k,fn){this.listeners[k]=fn}close(){this.closed=true}};window.emitActivity=items=>window.streams.at(-1).listeners.federation_activity({data:JSON.stringify({items})});</script>
<script type="module">import {FederationConnectome} from '/ui/js/federation-connectome.js';
const connections=[{remote_chain_id:'tii',peer_name:'DKAN-TII',status:'active',peer_agent_id:'operator-tii',endpoint:'https://192.0.2.18:7443'},{remote_chain_id:'studio',peer_name:'STUDIO-MACMINI',status:'active'}];
preact.render(window.html\`<\$\{FederationConnectome} connections=\$\{connections} statuses=\$\{{tii:{reachable:true,checkedAt:Date.now()},studio:{reachable:false}}} localChain="home" localName="L33TDAWG-SAGE" enabled=\$\{true} onManage=\$\{c=>actions.push(['manage',c.remote_chain_id])} onPause=\$\{(c,p)=>actions.push(['pause',c.remote_chain_id,p])} onRevoke=\$\{c=>actions.push(['revoke',c.remote_chain_id])} />\`,document.getElementById('fixture'));</script></body></html>`;
async function openMap(page, directory) {
 const agent=(id,name)=>({agent_id:id,display_name:name,registered_name:name,provider:'codex',authorization_mode:'node-messaging-v1',available:true,accepting:true,address:id+'@home'});
 const local=Array.from({length:24},(_,i)=>agent('local-'+i,i===0?'codex/sage':'research-agent-'+i));
 await page.route('http://federation-map.test/**',async route=>{
  const u=new URL(route.request().url());
  if(u.pathname==='/')return route.fulfill({contentType:'text/html',body:fixture});
  if(u.pathname.includes('/pipe-contacts')) {
   const tii=u.pathname.includes('/tii/');const next=u.searchParams.get('remote_cursor');
   if (directory) return route.fulfill({ json: directory(tii, agent, local) });
   return route.fulfill({json:{remote_chain_id:tii?'tii':'studio',local_node_contacts:{contacts:local},remote_known:tii,remote_contacts:tii?{contacts:next?[agent('next','next-page-agent')]:Array.from({length:8},(_,i)=>({...agent('remote-'+i,i===0?'codex/tii-sage':'laptop-agent-'+i),address:'remote-'+i+'@tii'})),next_cursor:next?'':'opaque-page'}:null}});
  }
  const relative=u.pathname.replace(/^\/ui\//,'');
  if(!/^(js\/(vendor\/(preact\.umd|preact\.hooks\.umd|htm\.umd)|federation-connectome|federation-directory|api)\.js|css\/sage\.css)$/.test(relative))return route.abort();
  return route.fulfill({contentType:relative.endsWith('.css')?'text/css':'application/javascript',body:await readFile(path.resolve('web/static',relative))});
 });
 await page.goto('http://federation-map.test/');
 if (page.viewportSize().width <= 720) {
   await expect(page.getByRole('button',{name:'List',exact:true})).toHaveAttribute('aria-pressed','true');
   await expect(page.locator('.fc-list-agent').filter({hasText:'codex/tii-sage'})).toBeVisible();
 } else await expect(page.getByRole('button',{name:'codex/tii-sage on DKAN-TII. Accepts messages',exact:true})).toBeVisible();
}
test('map selection, search, paging and accessible list use exact node identities',async({page})=>{
 const errors=[];page.on('pageerror',e=>errors.push(e.message));await openMap(page);
 await page.getByRole('button',{name:'codex/tii-sage on DKAN-TII. Accepts messages',exact:true}).click();
 await expect(page.getByLabel('Exact message address')).toHaveValue('remote-0@tii');
 await page.getByRole('button',{name:'Manage memory sharing',exact:true}).click();
 expect(await page.evaluate(()=>window.actions)).toEqual([['manage','tii']]);
 await page.getByRole('button',{name:'Remove trusted connection…',exact:true}).click();
 expect(await page.evaluate(()=>window.actions.at(-1))).toEqual(['revoke','tii']);
 await page.getByRole('searchbox').fill('tii-sage');
 await page.getByRole('button',{name:'List',exact:true}).click();
 await expect(page.locator('.fc-list-agent')).toHaveCount(1);
 await page.getByRole('searchbox').fill('');
 await page.getByRole('button',{name:'Next agents',exact:true}).click();
 await expect(page.locator('.fc-list-agent').filter({hasText:'next-page-agent'})).toHaveCount(1);
 expect(errors).toEqual([]);
});
test('network directory controls only the view; contacts and activity use exact sides', async ({page}) => {
 await page.setViewportSize({width:390,height:844});
 await page.emulateMedia({reducedMotion:'reduce'});
 await openMap(page, (tii, agent, local) => ({
   remote_chain_id:tii?'tii':'studio',
   local_node_contacts:{contacts:tii?[...local,agent('extra','Beyond map'),{...agent('off','Unavailable'),accepting:false}]:[agent('studio-only','Studio assistant')]},
   remote_known:true,
   remote_contacts:{contacts:tii?[{...agent('local-0','codex/tii-sage'),address:'local-0@tii'}]:[agent('other','Studio contact')]},
 }));
 const inspector=page.locator('.fc-inspector');
 const chooser=page.getByLabel('Show my agents listed for');
 await page.getByRole('button',{name:'List',exact:true}).click();
 await page.getByRole('searchbox').fill('tii-sage');
 await page.locator('.fc-list-agent').press('Enter');
 await expect(inspector.getByRole('heading',{name:'codex/tii-sage'})).toBeFocused();
 await inspector.locator('summary').press('Enter');
 await expect(inspector.locator('.fc-contacts li')).toHaveCount(25);
 await expect(inspector.locator('.fc-contacts')).toContainText('Beyond map');
 await expect(inspector.locator('.fc-contacts')).not.toContainText(/Unavailable|Studio assistant/);
 await expect(inspector).toContainText('whole connection with DKAN-TII');
 await page.evaluate(() => {
   const base={chain_id:'tii',direction:'outbound',kind:'send',at:new Date().toISOString()};
   window.emitActivity([
     {...base,id:'a',source:'local-0',target:'different',state:'failed'},
     {...base,id:'b',source:'local-1',target:'local-0',state:'delivered'},
     {...base,id:'c',direction:'inbound',source:'local-0',target:'local-1',state:'received'},
   ]);
 });
 await expect(inspector.locator('.fc-activity-row strong')).toHaveText(['Delivered','Received here']);
 await page.getByRole('searchbox').fill('');
 await page.locator('.fc-list-agent').filter({hasText:'codex/sage'}).press('Enter');
 await expect(inspector.locator('.fc-activity-row strong')).toHaveText(['Delivery failed']);
 await inspector.locator('summary').press('Enter');
 await expect(inspector.locator('.fc-contacts')).toContainText('Agent not listed on this page');
 await inspector.getByText('Clear selection').press('Enter');
 await expect(page.locator('.fc-list-agent').filter({hasText:'codex/sage'})).toBeFocused();
 await chooser.selectOption('studio');
 await expect(page.locator('.fc-list-agent').filter({hasText:'Studio assistant'})).toBeVisible();
 await expect(page.locator('.fc-list-agent').filter({hasText:'codex/sage'})).toHaveCount(0);
 await expect(inspector.locator('.fc-contacts')).toHaveCount(0);
 expect(await page.evaluate(()=>window.actions)).toEqual([]);
 expect(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth)).toBe(true);
});

test('saved discovery checks bind the operator and exact local agent without exposing the roster', async ({page}) => {
 await page.setViewportSize({width:390,height:844});
 const id='a'.repeat(64), other='b'.repeat(64);
 await openMap(page,(tii,agent)=>({
   remote_chain_id:tii?'tii':'studio',local_node_contacts:{contacts:[agent(id,'My agent')]},
   remote_known:true,remote_contacts:{contacts:[agent(id,tii?'codex/tii-sage':'Studio')]},
 }));
 let mode='all', operator='operator-tii';
 const reads=[];
 await page.route('**/tii/agent-exposure',route=>{
   reads.push(route.request().method());
   return route.fulfill({json:{remote_chain_id:'tii',
     exposure:{remote_chain_id:'tii',peer_agent_id:operator,revision:1,mode,agent_ids:mode==='selected'?[other]:[]},
     agents:[{agent_id:id},{agent_id:other,display_name:'Unrelated person'}]}});
 });
 await page.locator('.fc-list-agent').filter({hasText:'My agent'}).press('Enter');
 const inspector=page.locator('.fc-inspector');
 await inspector.locator('.fc-contacts summary').press('Enter');
 const check=inspector.getByRole('button',{name:'Check agent visibility · tii'});
 await check.press('Enter');
 await expect(inspector).toContainText('including future agents');
 await expect(check).toBeFocused();
 await expect(inspector).toContainText('This agent is included');
 await expect(inspector).not.toContainText('Unrelated person');
 mode='selected';
 await check.press('Enter');
 await expect(inspector).toContainText('This agent is excluded');
 await inspector.getByText('Review connection settings').click();
 expect(await page.evaluate(()=>window.actions)).toEqual([['manage','tii']]);
 operator='another';
 await check.press('Enter');
 await expect(inspector).toContainText('Couldn’t verify');
 await expect(inspector).not.toContainText('This agent is excluded');
 await expect(inspector.getByText('Review connection settings')).toHaveCount(0);
 expect(reads).toEqual(['GET','GET','GET']);
});

test('a mismatched directory retires the selected agent without opening network controls', async ({page}) => {
 await page.clock.install();
 await page.emulateMedia({reducedMotion:'reduce'});
 let mismatch=false;
 await openMap(page,(tii,agent,local)=>({
   remote_chain_id:tii&&!mismatch?'tii':'studio',
   local_node_contacts:{contacts:local},
   remote_known:true,
   remote_contacts:{contacts:[agent('same',tii&&!mismatch?'codex/tii-sage':'Different network')]},
 }));
 await page.getByRole('button',{name:'codex/tii-sage on DKAN-TII. Accepts messages'}).press('Enter');
 const inspector=page.locator('.fc-inspector');
 await inspector.locator('summary').press('Enter');
 await expect(inspector.locator('.fc-contacts li')).toHaveCount(24);
 await inspector.getByLabel('Exact message address').focus();
 mismatch=true;
 await page.clock.fastForward(10500);
 await expect(inspector.getByRole('status')).toContainText('Directory unavailable');
 await expect(inspector.locator('.fc-contacts, input:not(.fc-log-search input)')).toHaveCount(0);
 await expect(inspector.getByRole('status')).toBeFocused();
 await expect(inspector).not.toContainText(/codex\/tii-sage|Different network|Manage memory sharing|Pause connection/);
 mismatch=false;
 await page.clock.fastForward(10500);
 await expect(page.getByRole('button',{name:'codex/tii-sage on DKAN-TII. Accepts messages'})).toBeVisible();
 await expect(inspector.getByRole('status')).toContainText('Directory unavailable');
 await expect(inspector.locator('.fc-contacts, input:not(.fc-log-search input)')).toHaveCount(0);
 expect(await page.evaluate(()=>window.actions)).toEqual([]);
});

test('a paused or replaced agreement cannot silently restore the same contact', async ({page})=>{
 await page.clock.install();
 await page.emulateMedia({reducedMotion:'reduce'});
 let paused=false, agreement='first';
 await openMap(page,(tii,agent,local)=>({
   remote_chain_id:tii?'tii':'studio',
   local_node_contacts:{contacts:local,agreement_id:'local'},
   remote_known:tii,
   remote_contacts:{paused,agreement_id:agreement,contacts:[agent('same','codex/tii-sage')]},
 }));
 const inspector=page.locator('.fc-inspector');
 const select=page.getByRole('button',{name:'codex/tii-sage on DKAN-TII. Accepts messages'});
 await select.press('Enter');
 await inspector.locator('.fc-contacts summary').press('Enter');
 await expect(inspector.locator('.fc-contacts li')).toHaveCount(24);
 paused=true;
 await page.clock.fastForward(10500);
 await expect(inspector.getByRole('status')).toContainText('Messaging is paused');
 await expect(inspector.locator('.fc-contacts li')).toHaveCount(0);
 await expect(inspector.getByText('Copy message address')).toBeDisabled();
 paused=false;
 agreement='replacement';
 await page.getByRole('searchbox').focus();
 await page.clock.fastForward(10500);
 await expect(inspector.getByRole('status')).toContainText('connection changed');
 await expect(page.getByRole('searchbox')).toBeFocused();
 await expect(inspector.locator('.fc-contacts, input:not(.fc-log-search input), .fc-scope')).toHaveCount(0);
 await expect(select).toBeVisible();
 await select.press('Enter');
 await expect(inspector.getByText('Copy message address')).toBeEnabled();
 expect(await page.evaluate(()=>window.actions)).toEqual([]);
});

test('a stalled directory stops offering its last confirmed contacts',async({page})=>{
 await page.clock.install();
 await page.emulateMedia({reducedMotion:'reduce'});
 await openMap(page);
 await page.getByRole('button',{name:'codex/tii-sage on DKAN-TII. Accepts messages'}).press('Enter');
 const inspector=page.locator('.fc-inspector');
 await expect(inspector.getByText('Copy message address')).toBeEnabled();
 let release;
 const stalled=new Promise(resolve=>{release=resolve;});
 await page.route('**/tii/pipe-contacts*',async route=>{
   await stalled;
   await route.abort().catch(()=>{});
 });
 try {
   const request=page.waitForRequest('**/tii/pipe-contacts*');
   await page.clock.fastForward(10500);
   await request;
   await page.clock.fastForward(15500);
   await expect(inspector.getByRole('status')).toContainText('select again');
   await expect(inspector.locator('.fc-contacts, input:not(.fc-log-search input), .fc-scope')).toHaveCount(0);
 } finally {
   release();
 }
});

test('queued and failed events stay near the sender and filtering never changes traffic totals', async ({page})=>{
 await page.setViewportSize({width:390,height:844});
 await openMap(page);
 await page.getByRole('button',{name:'3D',exact:true}).click();
 const item={id:'pending',chain_id:'tii',source:'local-0',target:'remote-0',direction:'outbound',kind:'send',state:'pending',at:new Date().toISOString()};
 const failure={...item,id:'failed',state:'failed',kind:'result'};
 const arrival={...item,id:'receipt',state:'received',direction:'inbound',source:'remote-0',target:'local-0'};
 const feed=items=>page.evaluate(items=>window.emitActivity(items),items);
 await feed([]);
 await feed([item,failure,arrival,{...item,id:'bad',direction:'inbound'}]);
 const log=page.locator('.fc-activity');
 const filter=log.getByLabel('Filter message log');
 const rows=log.locator('.fc-activity-row');
 await expect(rows).toHaveCount(3);
 await expect(page.locator('.fc-pulse-pending path')).toHaveCSS('animation-name','fc-message-at-source');
 await expect(page.locator('.fc-pulse-failed path')).toHaveCSS('animation-name','fc-message-at-source');
 await expect(page.locator('.fc-pulse-received path')).toHaveCSS('animation-name','fc-message-flight');
 await filter.selectOption('failed');
 await expect(rows).toHaveCount(1);
 await expect(rows).toContainText('Reply failed');
 await expect(rows.locator('time')).toContainText('Queued ·');
 await expect(rows).toContainText('Failure time unavailable');
 await filter.selectOption('pending');
 await rows.getByRole('button').focus();
 await feed([{...item,state:'delivered'},failure,arrival]);
 await expect(filter).toBeFocused();
 await expect(log).toContainText('No recent records with this status');
 await expect(page.locator('.fc-metrics b')).toHaveText(['1 / 2','0','1','2']);
 await filter.selectOption('delivered');
 await expect(rows.locator('time')).toContainText('Delivered ·');
 expect(await page.evaluate(()=>document.documentElement.scrollWidth<=innerWidth)).toBe(true);
 expect(await page.evaluate(()=>window.actions)).toEqual([]);
});

test('real activity changes pulse; history and reconnect do not; mobile fits',async({page})=>{
 await openMap(page);
 const item={id:'test',chain_id:'tii',source:'local-0',target:'remote-0',direction:'outbound',kind:'send',state:'pending',at:new Date().toISOString()};
 await page.evaluate(item=>window.emitActivity([item]),item);
 await expect(page.locator('.fc-activity-row')).toContainText('Queued');await expect(page.locator('.fc-pulse')).toHaveCount(0);
 await page.evaluate(item=>window.emitActivity([{...item,state:'delivered'}]),item);
 await expect(page.locator('.fc-pulse')).toHaveCount(1);await expect(page.locator('.fc-activity-row')).toContainText('Delivered');
 await page.screenshot({path:test.info().outputPath('connectome-desktop.png'),fullPage:true});
 await page.evaluate(()=>window.streams.at(-1).onerror());
 await expect(page.locator('.fc-activity-row')).toHaveCount(0);
 await expect.poll(()=>page.evaluate(()=>window.streams.length)).toBe(2);
 await page.evaluate(item=>window.streams[0].listeners.federation_activity({data:JSON.stringify({items:[item]})}),item);
 await expect(page.locator('.fc-activity-row')).toHaveCount(0);
 await page.evaluate(item=>window.emitActivity([{...item,state:'delivered'}]),item);
 await expect(page.locator('.fc-pulse')).toHaveCount(0);
 await page.setViewportSize({width:390,height:844});
 expect(await page.evaluate(()=>document.documentElement.scrollWidth<=window.innerWidth)).toBe(true);
 await page.screenshot({path:test.info().outputPath('connectome-mobile.png'),fullPage:true});
});

test('ambient agents drift, pause for interaction and respect reduced motion',async({page})=>{
 await openMap(page);
 const dot=page.locator('.fc-agent-core').first();
 const before=await dot.getAttribute('cx');
 await expect.poll(()=>dot.getAttribute('cx')).not.toBe(before);
 await page.getByRole('button',{name:'Pause motion',exact:true}).click();
 await page.mouse.move(0,0);
 const paused=await dot.getAttribute('cx');
 await page.waitForTimeout(250);
 expect(await dot.getAttribute('cx')).toBe(paused);
 await page.getByRole('button',{name:'Resume motion',exact:true}).click();
 await page.mouse.move(0,0);
 await expect.poll(()=>dot.getAttribute('cx')).not.toBe(paused);
 await page.emulateMedia({reducedMotion:'reduce'});
 await expect(page.getByRole('button',{name:'Reduced motion',exact:true})).toBeDisabled();
 const reduced=await dot.getAttribute('cx');
 await page.waitForTimeout(250);
 expect(await dot.getAttribute('cx')).toBe(reduced);
});


test('motion is visible over empty map space and resumes after inspecting an agent',async({page})=>{
 await openMap(page);
 const map=page.locator('.fc-map');
 await map.hover({position:{x:30,y:30}});
 const dot=page.locator('.fc-agent-core').first();
 const position=()=>dot.evaluate(el=>{const r=el.getBoundingClientRect();return {x:r.x,y:r.y}});
 const initial=await position();
 await expect.poll(async()=>{const p=await position();return Math.hypot(p.x-initial.x,p.y-initial.y)},{timeout:4000}).toBeGreaterThan(8);
 await page.locator('[data-entity="agent"]').first().hover();
 await expect(map).toHaveClass(/fc-ambient-paused/);
 const paused=await position();
 await page.waitForTimeout(300);
 expect(await position()).toEqual(paused);
 await map.hover({position:{x:30,y:30}});
 await expect(map).toHaveClass(/fc-ambient-running/);
 await expect.poll(async()=>{const p=await position();return Math.hypot(p.x-paused.x,p.y-paused.y)},{timeout:4000}).toBeGreaterThan(8);
});


test('pointer selection releases motion and keyboard inspection holds targets steady',async({page})=>{
 await openMap(page);
 const map=page.locator('.fc-map');
 const agent=page.locator('[data-entity="agent"]').first();
 await agent.click();
 await map.hover({position:{x:30,y:30}});
 await expect(map).toHaveClass(/fc-ambient-running/);
 await page.keyboard.press('Tab');
 await expect(map).toHaveClass(/fc-ambient-paused/);
 await page.getByRole('button',{name:'Pause motion',exact:true}).focus();
 await expect(map).toHaveClass(/fc-ambient-running/);
});


test('3D fly-in centers the chosen network, shows real details and clicks away without edits',async({page})=>{
 await openMap(page);
 const map=page.locator('.fc-map');
 const node=map.locator('[data-entity="node"]').nth(1);
 const camera=map.locator('.fc-camera');
 const core=node.locator('.fc-core-hit');
 const scale=()=>camera.evaluate(el=>new DOMMatrix(getComputedStyle(el).transform).a);
 const offset=()=>core.evaluate(el=>{
   const box=el.getBoundingClientRect(),view=el.ownerSVGElement.getBoundingClientRect();
   return Math.hypot(box.x+box.width/2-view.x-view.width/2,box.y+box.height/2-view.y-view.height/2);
 });
 await expect(page.getByRole('button',{name:'3D',exact:true})).toHaveAttribute('aria-pressed','true');
 await core.click();
 await expect.poll(offset).toBeLessThan(1);
 expect(await scale()).toBeGreaterThan(1.3);
 const panel=page.locator('.fc-inspector');
 await expect(panel).toContainText('192.0.2.18:7443');
 await expect(panel).toContainText('operator-tii');
 await expect(panel.locator('.fc-roster button')).toHaveCount(8);
 await page.screenshot({path:test.info().outputPath('focus.png'),fullPage:true});
 await map.locator(':scope > svg').click({position:{x:32,y:90}});
 await expect.poll(scale).toBe(1);
 await expect(panel).not.toContainText('operator-tii');
 await page.emulateMedia({reducedMotion:'reduce'});
 await map.getByRole('button',{name:'Rotate right'}).click();
 await node.press('Enter');
 expect(await camera.evaluate(el=>getComputedStyle(el).transitionDuration)).toBe('0s');
 await expect.poll(offset).toBeLessThan(1);
 await page.getByRole('button',{name:'Map',exact:true}).click();
 await expect(map.locator('.fc-lattice')).toHaveCount(0);
 expect(await page.evaluate(()=>window.actions)).toEqual([]);
});


test('network-only events animate between networks, never invent agents or replay old events',async({page})=>{
 await page.setViewportSize({width:1440,height:1100});
 await page.clock.install();
 await openMap(page);
 const metrics=page.locator('.fc-metrics b');
 const core=page.locator('.fc-map');
 const history=Array.from({length:68},(_,i)=>({
   id:'event-'+i, chain_id:'tii', direction:i%3?'outbound':'inbound',kind:i%4?'send':'result',
   at:new Date(Date.now()-Math.floor(i*i/200)*3600000).toISOString(),
   state:i%3?'delivered':'received',source:i%3?'local-0':'remote-0',target:i%3?'remote-0':'local-0'
 }));
 await page.evaluate(items=>window.emitActivity(items),history);
 await expect(core.locator('.fc-pulse')).toHaveCount(0);
 await expect(metrics).toHaveText(['1 / 2','0','23','45']);
 const update={...history[1],id:'new',target:'outside-page',at:new Date().toISOString()};
 await page.evaluate(items=>window.emitActivity(items),[update,...history]);
 await expect(metrics).toHaveText(['1 / 2','0','23','46']);
 await expect(core.locator('.fc-pulse path')).toHaveAttribute('d',/^M 600 380 Q/);
 await page.locator('.fed-connectome').screenshot({path:test.info().outputPath('overview.png')});
 await page.clock.fastForward(41000);
 await expect(metrics.first()).toHaveText('0 / 2');
 await expect(core).toContainText('Not verified');
 await page.evaluate(()=>window.streams.at(-1).onerror());
 await expect(metrics).toHaveText(['0 / 2','0','—','—']);
});

test('search the live log by network and both endpoints without mixing same-ID agents', async ({page})=>{
 await page.setViewportSize({width:390,height:844});
 await openMap(page);
 const item={id:'shared',chain_id:'tii',source:'remote-0',target:'local-0',direction:'inbound',kind:'send',state:'received',at:new Date().toISOString()};
 const other={...item,chain_id:'studio'};
 const feed=items=>page.evaluate(items=>window.emitActivity(items),items);
 await feed([item,other]);
 const log=page.locator('.fc-activity');
 const search=log.getByLabel('Search recent activity');
 const rows=log.locator('.fc-activity-row');
 await expect(rows).toHaveCount(2);
 const totals=await page.locator('.fc-metrics').innerText();
 await page.getByRole('searchbox').fill('studio');
 await search.fill('CODEX/tii-sage local-0');
 await expect(rows).toHaveCount(1);
 await expect(rows).toContainText('Network ID · tii');
 await expect(page.locator('.fc-metrics')).toHaveText(totals,{useInnerText:true});
 await search.fill('MACMINI remote-0');
 await expect(rows).toHaveCount(1);
 await expect(rows).not.toContainText('codex/tii-sage');
 await expect(rows).toContainText('Network ID · studio');
 await log.getByLabel('Filter message log').selectOption('delivered');
 await expect(rows).toHaveCount(0);
 await expect(log).toContainText('No recent activity matches');
 await feed([item,{...other,direction:'outbound',source:'local-0',target:'remote-0',state:'delivered'}]);
 await expect(rows).toHaveCount(1);
 await expect(rows).toContainText('Delivered');
 await log.getByRole('button',{name:'Clear search'}).press('Enter');
 await expect(search).toBeFocused();
 await expect(page.getByRole('searchbox')).toHaveValue('studio');
 await expect(log.getByLabel('Filter message log')).toHaveValue('delivered');
 expect(await page.evaluate(()=>window.actions)).toEqual([]);
});

test('inspect traffic by exact remote endpoint and fall back to the network without a directory', async ({page})=>{
 await openMap(page);
 await expect(page.locator('[data-entity="agent"]').first()).toBeVisible();
 const item={id:'shared',chain_id:'tii',source:'remote-0',target:'local-0',direction:'inbound',kind:'send',state:'received',at:new Date().toISOString()};
 const rows=page.locator('.fc-activity-row');
 await page.evaluate(item=>window.emitActivity([...Array.from({length:8},(_,i)=>({...item,id:String(i)})),item,{...item,chain_id:'studio'}]),item);
 await expect(rows).toHaveCount(8);
 await page.getByRole('button',{name:'Show all 10'}).click();
 await expect(rows).toHaveCount(10);
 await expect(rows.last()).toContainText('Network ID · studio');
 await rows.last().getByRole('button',{name:'Inspect network'}).click();
 const title=page.locator('.fc-inspector-selection h3').first();
 await expect(title).toHaveText('STUDIO-MACMINI');
 await expect(title).toBeFocused();
 await expect(rows).toHaveCount(1);
 await page.getByRole('button',{name:'Clear selection'}).click();
 await rows.first().getByRole('button',{name:'Inspect codex/tii-sage'}).press('Enter');
 await expect(title).toBeFocused();
 await expect(page.getByLabel('Exact message address')).toHaveValue('remote-0@tii');
 await page.evaluate(item=>window.emitActivity([{...item,direction:'outbound',source:'local-0',target:'remote-0',state:'delivered'}]),item);
 await expect(rows).toHaveCount(1);
 await expect(rows.getByRole('button')).toHaveText('Inspect codex/tii-sage');
 expect(await page.evaluate(()=>window.actions)).toEqual([]);
});
