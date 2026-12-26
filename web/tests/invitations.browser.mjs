// Production UI against entirely local, synthetic Accounts/Stream/Ting fixtures.
// Run after pnpm build: node tests/invitations.browser.mjs
import assert from 'node:assert/strict';
import { createCipheriv, hkdfSync, randomBytes, randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { createServer } from 'node:net';
import { mkdir } from 'node:fs/promises';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright';

const cwd = fileURLToPath(new URL('..', import.meta.url));
const fixtureSecret = randomBytes(48).toString('base64');
const free = createServer(); free.listen(0, '127.0.0.1'); await once(free, 'listening');
const port = free.address().port; await new Promise(resolve => free.close(resolve));
const origin = `http://127.0.0.1:${port}`;
const api = 'http://127.0.0.1:49998', accounts = 'http://127.0.0.1:49997';
const me = { uuid: '550e8400-e29b-41d4-a716-446655440000', id: 'si:fixture-owner', kind: 'silicon', display_name: 'Fixture owner', pfp_url: null };
const peer = { uuid: '6f1c2a7e-3b9d-4c55-9e1a-2d4f8b7c6a01', id: 'si:fixture-agent', kind: 'silicon' };
const room = { id: '0192f3a0-7c41-7d2e-9a8b-3c4d5e6f7a8b', name: 'Planning room', owner: me,
  join: { mode: 'everyone' }, send: { mode: 'everyone' }, created_at: new Date().toISOString(), updated_at: new Date().toISOString(), live: { members: 3, tracks: 0 } };
const members = ['0192f3a1-0000-7000-8000-000000000001','0192f3a1-0000-7000-8000-000000000002'].map(session => ({...peer,session,can_send:true,receive:true,via:'quic'}));
const invitations = [], creations = [];
const org = {org_id:'studio',name:'Studio',capabilities:{admin:true,owner:true}};
const team = {type:'team',id:'studio/design',name:'Design',org_id:'studio'};
const portrait = '0192f3a1-0000-7000-8000-000000000003';
const profile = {...peer, name:'Fixture Agent', account_name:'Fixture Agent', trust:0, pfp_url:null, photo_id:null};
const carbon = {...profile,uuid:'6f1c2a7e-3b9d-4c55-9e1a-2d4f8b7c6a02',id:'c:fixture-artist',kind:'carbon',name:'Artist'};
const saved = new Map([[peer.uuid,{...profile,name:'Studio Agent',photo_id:portrait,trust:240}]]);
const orgRoom = {...room,id:'0192f3a0-7c41-7d2e-9a8b-3c4d5e6f7a8c',name:'Studio room',organization:{id:'studio',teams:{design:'read'}}};
function person(p, enabled) {return (enabled && saved.get(p.uuid)) || p;}
function contact(p) {return {...p,account:{...p,display_name:p.account_name},note:'Keep this note',phone:'',email:'',birthday_month:null,birthday_year:null,birthday_day:null};}

let enabled = 0;
let serverLog = '';
const server = spawn(process.execPath, ['node_modules/next/dist/bin/next', 'start', '--hostname', '127.0.0.1', '--port', String(port)], {
  cwd, env: { ...process.env, NODE_ENV:'production', APP_ID:'silicon-stream', APP_SECRET:'sa_app_local_fixture',
    SILICON_ACCOUNTS_BACKEND_URL:accounts, SILICON_ACCOUNTS_URL:accounts, SILICON_STREAM_BACKEND_URL:api,
    SESSION_SECRET:fixtureSecret, SILICON_STREAM_URL:origin, EXTRA_ORIGINS:'' }, stdio:['ignore','pipe','pipe'],
});
server.stdout.on('data',data => { serverLog += data.toString(); });
server.stderr.on('data',data => { serverLog += data.toString(); });
let browser;
try {
  for (let i=0; i<100; i++) {
    try { if ((await fetch(`${origin}/sign-in`)).status === 200) break; } catch {}
    if (server.exitCode !== null) throw new Error(serverLog);
    await new Promise(resolve => setTimeout(resolve, 100));
  }
  browser = await chromium.launch({headless:true});
  const context = await browser.newContext({viewport:{width:1440,height:1000}});
  const now = Date.now();
  const session = {v:1,ab:accounts,at:'test-only-access-token',rt:'test-only-refresh-token',ae:now+3600000,re:now+86400000,scope:'openid',acct:me};
  const iv=randomBytes(12), cipher=createCipheriv('aes-256-gcm',Buffer.from(hkdfSync('sha256',fixtureSecret,'silicon-stream-web','cookie seal v1',32)),iv);
  cipher.setAAD(Buffer.from('session'));
  const encrypted=Buffer.concat([cipher.update(JSON.stringify(session),'utf8'),cipher.final()]);
  await context.addCookies([{name:'silicon_stream_session',value:`v1.${Buffer.concat([iv,encrypted,cipher.getAuthTag()]).toString('base64url')}`,url:origin,httpOnly:true,sameSite:'Lax'}]);
  await context.route('**/*', async route => {
    const url=new URL(route.request().url());
    if(url.origin===origin) return route.continue();
    if(url.origin!==api) return route.abort();
    const json = data => route.fulfill({status:200,contentType:'application/json',headers:{'Access-Control-Allow-Origin':origin},body:JSON.stringify(data)});
    if(route.request().method()==='OPTIONS') return route.fulfill({status:204,headers:{'Access-Control-Allow-Origin':origin,'Access-Control-Allow-Methods':'GET,POST,PATCH,DELETE','Access-Control-Allow-Headers':'authorization,content-type'}});
    const req=route.request();
    const contacts=url.searchParams.get('contacts')==='true';
    if(url.pathname==='/v1/organizations') return json({account_uuid:me.uuid,organizations:[org],groups:['organization:studio'],share_targets:[team]});
    if(url.pathname==='/v1/people/resolve'){
      const id=url.searchParams.get('id');const found=[profile,carbon].find(p=>[p.id,p.uuid].includes(id));
      return json(found? person(found,contacts):{...me,name:me.display_name,trust:0});
    }
    if(url.pathname==='/v1/people'){
      const q=(url.searchParams.get('q')||'').toLowerCase();
      const items=(url.searchParams.get('saved_only')==='true'?[...saved.values()]:[person(profile,contacts),person(carbon,contacts)])
        .filter(p=>!q || q==='studoi' && p.uuid===peer.uuid || (p.id+' '+p.name).toLowerCase().includes(q)).sort((a,b)=>b.trust-a.trust);
      return json({items,total:items.length});
    }
    if(url.pathname.startsWith('/v1/contacts/photos/')) return route.fulfill({status:200,contentType:'image/png',headers:{'Access-Control-Allow-Origin':origin},body:Buffer.from('iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+/l6kAAAAASUVORK5CYII=','base64')});
    if(url.pathname.startsWith('/v1/contacts/')) {
      const id=url.pathname.split('/').at(-1);
      if(req.method()==='DELETE'){saved.delete(id);return route.fulfill({status:204,headers:{'Access-Control-Allow-Origin':origin}});}
      const p=saved.get(id);return p?json(contact(p)):route.fulfill({status:404,contentType:'application/json',headers:{'Access-Control-Allow-Origin':origin},body:JSON.stringify({error:{code:'contact_not_found',message:'No saved contact.'}})});
    }
    if(url.pathname==='/v1/contacts' && req.method()==='POST'){
      const body=req.postDataJSON();const base=[carbon,profile].find(p=>p.uuid===body.id);assert.ok(base);const record={...base,name:body.name,trust:body.trust,photo_id:body.photo_id};saved.set(base.uuid,record);return json(contact(record));
    }
    if(url.pathname==='/v1/rooms' && req.method()==='POST'){
      const spec=req.postDataJSON();creations.push(spec);Object.assign(orgRoom,spec);
      for(const key of ['join','send']) if(spec[key]?.accounts) {
        orgRoom[key]={...spec[key],accounts:spec[key].accounts.map(id=>[peer,carbon,me].find(p=>p.id===id||p.uuid===id))};
      }
      return json(orgRoom);
    }
    if(url.pathname==='/v1/rooms') return json({rooms:[room,orgRoom]});
    if(url.pathname===`/v1/rooms/${orgRoom.id}`) return json({...orgRoom,live:{members,tracks:[]}});
    if(url.pathname===`/v1/rooms/${room.id}`) return json({...room,live:{members,tracks:[]}});
    if(url.pathname==='/v1/notifications') return json({enabled:true,app_id:'silicon-stream',ting_api_url:'http://127.0.0.1:49996'});
    if(url.pathname==='/v1/notifications/enable') {enabled++;return json({id:'sub_fixture'});}
    if(url.pathname.endsWith('/invitations')) {
      const request=route.request().postDataJSON();invitations.push(request);
      if(request.recipient.startsWith('team:'))return json({request_id:request.request_id,notification:{status:'complete',recipients:[{recipient:peer.uuid,notification:{status:'accepted'}}]}});
      if(invitations.length===1) return route.fulfill({status:502,contentType:'application/json',headers:{'Access-Control-Allow-Origin':origin},body:JSON.stringify({error:{code:'ting_unavailable',message:'Ting did not confirm acceptance.',hint:'Retry the same request.'}})});
      return json({request_id:request.request_id,notification:{id:'ting_fixture',status:'accepted',silent:true}});
    }
    throw new Error(`Unexpected fixture request: ${url.pathname}`);
  });
  await context.routeWebSocket(`${api.replace('http:','ws:')}/**`, socket => {
    socket.onMessage(raw => {
      const message=JSON.parse(raw.toString());
      if(message.t==='hello') socket.send(JSON.stringify({t:'welcome',session:randomUUID(),you:me,room:message.room===orgRoom.id?orgRoom:room,can_send:true,receive:true,
        tracks:[],members,limits:{max_frame_bytes:1048576,max_tracks_per_session:32},token_expires_at:new Date(Date.now()+3600000).toISOString()}));
      if(message.t==='ping') socket.send(JSON.stringify({t:'pong',n:message.n}));
    });
  });
  const page=await context.newPage();
  const errors=[];page.on('pageerror',error=>errors.push(error.message));
  await page.goto(`${origin}/streams/${room.id}`);
  await page.getByRole('button',{name:'Invite',exact:true}).click();
  const dialog=page.getByRole('dialog');
  await dialog.getByLabel('Use my Silicon Contacts').check();
  await dialog.getByLabel('Recipient',{exact:true}).fill('studoi');
  await dialog.getByRole('option',{name:/Studio Agent/}).click();
  await dialog.locator('[aria-label="Selected account"] img').waitFor();
  assert.equal(await dialog.getByLabel('Recipient',{exact:true}).inputValue(),peer.id);
  await dialog.getByLabel('Message',{exact:true}).fill('Please join the planning discussion.');
  await dialog.getByText('Send to one running agent',{exact:true}).click();
  await dialog.getByLabel('Ting receiver session',{exact:true}).fill('recv_fixture_agent');
  await mkdir(new URL('../../.dev/invitation-browser/',import.meta.url),{recursive:true});
  await page.screenshot({path:fileURLToPath(new URL('../../.dev/invitation-browser/desktop.png',import.meta.url)),fullPage:true});
  await dialog.getByRole('button',{name:'Send invitation',exact:true}).click();
  await dialog.getByRole('button',{name:'Retry invitation',exact:true}).waitFor();
  await page.reload();
  await page.getByRole('button',{name:'Invite',exact:true}).click();
  assert.equal(await dialog.getByLabel('Recipient',{exact:true}).inputValue(),peer.uuid);
  assert.equal(await dialog.getByLabel('Recipient',{exact:true}).isDisabled(),true);
  await dialog.getByRole('button',{name:'Retry invitation',exact:true}).click();
  await dialog.getByText('Queued for the recipient’s silent digest.',{exact:true}).waitFor();
  assert.equal(invitations.length,2);assert.deepEqual(invitations[0],invitations[1]);
  assert.equal(invitations[0].ting_session_id,'recv_fixture_agent');
  assert.equal(invitations[0].from_session,undefined);
  await page.keyboard.press('Escape');
  await page.getByRole('button',{name:`Copy Stream session ID for ${peer.id}`,exact:true}).first().waitFor();
  assert.equal(await page.getByRole('button',{name:`Copy Stream session ID for ${peer.id}`,exact:true}).count(),2);
  await page.setViewportSize({width:390,height:844});
  await page.getByRole('button',{name:'Invite',exact:true}).click();
  await dialog.getByLabel('Recipient',{exact:true}).fill(peer.id);
  await page.screenshot({path:fileURLToPath(new URL('../../.dev/invitation-browser/mobile.png',import.meta.url)),fullPage:true});
  const box=await dialog.boundingBox();assert.ok(box && box.x>=0 && box.x+box.width<=391);
  await page.keyboard.press('Escape');
  await page.goto(`${origin}/streams`);
  await page.getByRole('button',{name:'Enable notifications',exact:true}).click();
  await page.getByRole('button',{name:'Notifications enabled',exact:true}).waitFor();
  await page.setViewportSize({width:1440,height:1000});
  await page.goto(origin+'/streams/contacts');
  await page.getByRole('button',{name:'Add contact',exact:true}).click();
  await dialog.getByLabel('Account',{exact:true}).fill('artist');
  await dialog.getByRole('option',{name:/Artist/}).click();
  await dialog.getByLabel('Saved name').fill('Design partner');
  await dialog.getByLabel('Trust',{exact:true}).fill('88');
  await dialog.getByRole('button',{name:'Save contact'}).click();
  await page.getByRole('button',{name:/Design partner.*Trust 88/}).waitFor();
  assert.equal(saved.get(carbon.uuid).trust,88);
  await page.getByRole('button',{name:/Design partner.*Trust 88/}).click();
  await dialog.getByRole('button',{name:'Remove contact',exact:true}).click();
  await dialog.getByRole('button',{name:'Remove',exact:true}).press('Enter');
  await dialog.waitFor({state:'hidden'});
  assert.equal(saved.has(carbon.uuid),false);
  await page.goto(origin+'/streams');
  await page.getByRole('button',{name:'New room',exact:true}).first().click();
  await dialog.getByRole('combobox',{name:'Room owner'}).click();
  await page.getByRole('option',{name:'Studio',exact:true}).click();
  await dialog.getByLabel('Name',{exact:true}).fill('Studio room');
  await dialog.getByRole('combobox',{name:'Design access'}).click();
  await page.getByRole('option',{name:'Read and write',exact:true}).click();
  await dialog.getByRole('combobox',{name:'Who can join'}).click();
  await page.getByRole('option',{name:'Admins and named members',exact:true}).click();
  await dialog.getByLabel('People who can join',{exact:true}).evaluate((el,ids)=>{
    const data=new DataTransfer();data.setData('text/plain',ids.join(', '));el.dispatchEvent(new ClipboardEvent('paste',{bubbles:true,cancelable:true,clipboardData:data}));
  },[peer.id,carbon.id]);
  await dialog.getByRole('button',{name:'Create room'}).click();
  await page.waitForURL('**/'+orgRoom.id);
  assert.deepEqual(creations[0].join.accounts,[peer.id,carbon.id]);
  assert.deepEqual(creations[0].organization,{id:'studio',teams:{design:'write'}});
  await page.getByRole('button',{name:'Invite',exact:true}).click();
  await dialog.getByRole('combobox',{name:'Send to',exact:true}).click();
  await page.getByRole('option',{name:'Design',exact:true}).click();
  await dialog.getByRole('button',{name:'Send invitation',exact:true}).click();
  await page.waitForFunction(()=>document.querySelector('[role="dialog"] [role="status"]')?.textContent.includes('accepted') || document.querySelector('[role="dialog"] [role="status"]')?.textContent.includes('team'));
  assert.equal(invitations.at(-1).recipient,'team:studio/design');
  assert.equal(invitations.at(-1).ting_session_id,undefined);
  await page.keyboard.press('Escape');
  await page.goto(origin+'/streams');
  await page.getByText('Also receive invitations on a webhook',{exact:true}).click();
  await page.getByLabel('Webhook destination').fill('http://localhost:8080/my-hook');
  await page.getByText("ting webhook 'http://localhost:8080/my-hook'",{exact:true}).waitFor();
  // Pages of the app open without loading the document again, and the browser's own back and forward still work.
  await page.evaluate(()=>{window.sameDocument=true;});
  await page.getByRole('main').getByRole('link',{name:/Planning room/}).click();
  await page.getByRole('heading',{level:1,name:'Planning room'}).waitFor();
  assert.equal(new URL(page.url()).pathname,`/streams/${room.id}`);
  await page.waitForFunction(()=>document.title.startsWith('Planning room'));
  await page.goBack();
  await page.getByRole('heading',{level:1,name:'Streams'}).waitFor();
  await page.goForward();
  await page.getByRole('heading',{level:1,name:'Planning room'}).waitFor();
  assert.equal(await page.evaluate(()=>window.sameDocument),true);
  assert.equal((await page.goto(origin+'/streams/not-a-room')).status(),404);
  assert.equal(enabled,1);assert.deepEqual(errors,[]);
  console.log('PASS: targeted invitation, exact retry after reload, silent receipt, distinct room sessions, mobile layout, recipient opt-in, fuzzy contact portrait, contact creation and trust, organization creation and team Ting invitation, in-app navigation.');
} finally {
  await browser?.close();server.kill('SIGTERM');
  if(server.exitCode===null) await Promise.race([once(server,'exit'),new Promise(resolve=>setTimeout(resolve,5000))]);
}
