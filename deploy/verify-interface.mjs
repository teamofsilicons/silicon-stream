// Smoke-test the public relay from a separate origin. Uses the shared Silicon profile in memory.
// Run with node deploy/verify-interface.mjs after refreshing that profile's Stream session.
import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import { createServer } from 'node:http';
import { once } from 'node:events';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { createRequire } from 'node:module';
const { chromium } = createRequire(new URL('../web/package.json', import.meta.url))('playwright');
const home = process.env.SILICON_HOME ?? join(homedir(), '.config/silicon/agent/home');
const session = JSON.parse(await readFile(join(home, '.stream/session.json'), 'utf8'));
assert.equal(session.account.id, 'si:saket-agents');
const api = 'https://backend.stream.teamofsilicons.com';
const local = createServer((_, res) => { res.writeHead(200, {'Content-Type':'text/html'});res.end('<!doctype html><title>Stream Interface acceptance</title>'); });
local.listen(0,'127.0.0.1'); await once(local,'listening');
const browser = await chromium.launch();
try {
  const page = await browser.newPage();
  await page.goto('http://127.0.0.1:'+local.address().port);
  const checks = await page.evaluate(async ({api, token, account}) => {
    const checks = {};
    function expect(value,label){if(!value) throw new Error(label);}
    async function request(path,{method='GET',body,status=200,bearer=token}={}) {
      const headers = bearer ? {Authorization:'Bearer '+bearer} : {};
      if (body !== undefined) headers['Content-Type']='application/json';
      const response = await fetch(api+path,{method,credentials:'omit',headers,cache:'no-store',body:body===undefined?undefined:JSON.stringify(body)});
      const text=await response.text();
      const result=text?JSON.parse(text):null;
      if(response.status!==status) throw new Error(method+' '+path.split('?')[0]+' returned '+response.status+' '+(result?.error?.code ?? ''));
      return result;
    }
    const contract=await request('/openapi.json',{bearer:null});
    expect(contract.paths['/v1/rooms/{room}/ws'].get && contract.paths['/v1/contacts'].post,'public contract');
    expect((await request('/v1/me')).id===account,'unexpected identity');
    await request('/v1/me',{bearer:null,status:401});
    checks.public_contract_and_bearer=true;
    const orgs=await request('/v1/organizations');
    expect(Array.isArray(orgs.organizations),'organization authority');
    checks.organization_memberships=orgs.organizations.length;
    await request('/v1/rooms',{method:'POST',status:403,body:{organization:{id:'interface-check-'+crypto.randomUUID(),teams:{}}}});
    checks.unauthorized_organization_creation_denied=true;
    const peer=await request('/v1/people/resolve?id=c%3Asaket&contacts=true');
    expect(peer.kind==='carbon' && !!peer.name,'resolve Carbon');
    const silicon=await request('/v1/people/resolve?id=si%3Asaket-agents');
    expect(silicon.kind==='silicon','resolve Silicon');
    checks.carbon_and_silicon_profiles=true;
    const book='/v1/contacts/'+encodeURIComponent(peer.uuid);
    const existing=await fetch(api+book,{credentials:'omit',headers:{Authorization:'Bearer '+token}});
    let room, ws, createdContact=false;
    const marker='Stream '+crypto.randomUUID().slice(0,8);
    try {
      if(existing.status===404){
        const initial=await existing.json();
        expect(initial.error?.code==='contact_not_found','unexpected Contacts absence');
        const saved=await request('/v1/contacts',{method:'POST',body:{id:peer.uuid,name:marker,trust:219}});
        createdContact=true;
        expect(saved.trust===219 && saved.name===marker,'save contact');
        const matches=await request('/v1/people?q=strema&contacts=true&saved_only=true');
        expect(matches.items.some(p=>p.uuid===peer.uuid && p.name===marker && p.trust===219),'fuzzy saved trust/name');
        const view=await request('/v1/people/resolve?id='+encodeURIComponent(peer.id)+'&contacts=true');
        expect(view.name===marker && view.pfp_url===peer.pfp_url,'saved profile');
        checks.save_and_resolve_fuzzy_contact=true;
      } else { expect(existing.ok,'contact lookup failed');checks.save_and_resolve_fuzzy_contact='existing contact preserved'; }
      room=await request('/v1/rooms',{method:'POST',body:{name:marker},status:201});
      const path='/v1/rooms/'+room.id;
      expect((await request('/v1/rooms?include=shared')).rooms.some(r=>r.id===room.id),'list private room');
      expect((await request(path,{method:'PATCH',body:{name:marker+' edited'}})).name.endsWith(' edited'),'room settings');
      expect(Array.isArray((await request(path)).live.members),'read detail');
      ws=new WebSocket(api.replace('https:', 'wss:')+path+'/ws');
      ws.binaryType='arraybuffer';
      const waitFor=(predicate)=>new Promise((resolve,reject)=>{
        const timer=setTimeout(()=>{ws.removeEventListener('message',receive);reject(new Error('WebSocket receive timeout'));},20000);
        function receive(event){
          const data=typeof event.data==='string'?JSON.parse(event.data):event.data;
          if(predicate(data)){clearTimeout(timer);ws.removeEventListener('message',receive);resolve(data);}
        }
        ws.addEventListener('message',receive);
      });
      const welcome=waitFor(data=>data.t==='welcome');
      ws.onopen=()=>ws.send(JSON.stringify({t:'hello',room:room.id,token,receive:true}));
      expect((await welcome).can_send,'WebSocket hello');
      const frame=waitFor(data=>data instanceof ArrayBuffer);
      const send=await fetch(api+path+'/send?track=check&mode=reliable',{method:'POST',credentials:'omit',headers:{Authorization:'Bearer '+token,'Content-Type':'text/plain'},body:marker});
      expect(send.status===202 && (await send.json()).delivered_to>=1,'HTTP send');
      const bytes=await frame; expect(new TextDecoder().decode(bytes.slice(9))===marker,'live frame bytes');
      const renewed=waitFor(d=>d.t==='reauthed');ws.send(JSON.stringify({t:'reauth',token}));await renewed;
      checks.room_crud_http_to_websocket_and_reauth=true;
      const enabled=await request('/v1/notifications',{bearer:null});expect(enabled.enabled,'Ting discovery');
      await request('/v1/notifications/enable',{method:'POST'});
      const invite={request_id:crypto.randomUUID(),recipient:account,message:'Stream Interface delivery verification'};
      const first=await request(path+'/invitations',{method:'POST',body:invite});
      const retry=await request(path+'/invitations',{method:'POST',body:invite});
      expect(first.notification.id && first.notification.id===retry.notification.id,'account-wide Ting retry');
      checks.account_wide_ting_without_hook_and_retry=true;
    } finally {
      ws?.close();
      try {
        if(room){await request('/v1/rooms/'+room.id,{method:'DELETE',status:204});await request('/v1/rooms/'+room.id,{status:404});checks.room_cleanup=true;}
      } finally {
        if(createdContact && (await request(book)).name===marker){await request(book,{method:'DELETE',status:204});await request(book,{status:404});checks.contact_cleanup=true;}
      }
    }
    return checks;
  }, {api,token:session.access_token,account:session.account.id});
  console.log(JSON.stringify({verified_at:new Date().toISOString(),identity:session.account.id,browser:'Chromium',checks},null,2));
} finally {
  await browser.close();local.close();
}
