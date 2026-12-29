#!/usr/bin/env python3
"""Write docs/openapi.json, the HTTP contract the relay serves at /openapi.json.

Change the contract here, not in the JSON file, then run: python3 scripts/openapi.py
"""
import json
import re
from pathlib import Path
ROOT=Path(__file__).resolve().parents[1]
def ref(s): return {'$ref':'#/components/schemas/'+s}
def obj(props,required=None): return {'type':'object','properties':props,'required':list(props) if required is None else required}
def arr(v,**kw): return dict(type='array',items=v,**kw)
def enum(*strings): return {'type':'string','enum':list(strings)}
def opt(s): return {'anyOf':[s,{'type':'null'}]}
def integer(low=0,high=None): return {**{'type':'integer','minimum':low},**({'maximum':high} if high else {})}
string={'type':'string'}; uuid={'type':'string','format':'uuid'}; timestamp={'type':'string','format':'date-time'}
boolean={'type':'boolean'}; number=integer(); opaque={'type':'object','additionalProperties':True}
key={'type':'string','description':'Permanent Accounts subject, including case-sensitive legacy IDs.'}
kind=enum('carbon','silicon'); via=enum('quic','ws','http','unknown'); mode=enum('reliable','lossy')
acct={'uuid':key,'id':string,'kind':kind}; profile={**acct,'display_name':string,'pfp_url':opt(string)}
def paged(item):return obj(dict(items=arr(item),total=number,offset=number,limit=number))
def rule(items):
 return {'oneOf':[obj({'mode':enum('everyone')}),obj({'mode':enum('only','except'),'accounts':arr(items,maxItems=1000)},['mode'])]}
contact=dict(name=dict(type='string',minLength=1,description='Up to 200 UTF-8 bytes.'),trust=integer(1,255),note=string,email=string,phone=string,photo_id=opt(uuid),birthday_month=opt(integer(1,12)),birthday_day=opt(integer(1,31)),birthday_year=opt(integer(1)))
orgroom=obj(dict(id=string,teams={'type':'object','maxProperties':256,'additionalProperties':enum('read','write')}),['id'])
write_room=dict(name=dict(type='string',maxLength=100),organization=ref('OrganizationRoom'),join=ref('RuleInput'),send=ref('RuleInput'))
info=obj(dict(enabled=boolean,ting_api_url=opt(string),app_id=string,invitation_type=string))
schemas={
 'Account':obj(acct),'RuleInput':rule(string),'Rule':rule(ref('Account')),'OrganizationRoom':orgroom,
 'RoomInput':obj(write_room,[]),'Member':obj({**acct,'session':uuid,'can_send':boolean,'receive':boolean,'via':via}),
 'Track':obj(dict(id=number,name=string,mode=mode,content_type=opt(string),session=uuid,sender=ref('Account'),via=via)),
 'Room':obj(dict(id=uuid,name=string,owner=ref('Account'),organization=opt(ref('OrganizationRoom')),join=ref('Rule'),send=ref('Rule'),created_at=timestamp,updated_at=timestamp,live={'oneOf':[obj(dict(members=number,tracks=number)),obj(dict(members=arr(ref('Member')),tracks=arr(ref('Track'))))]}),['id','name','owner','join','send','created_at','updated_at','live']),
 'Meta':obj(dict(app_id=string,version=string,accounts_url=string,ws_path=string,quic=obj(dict(host=string,port=number,alpn=string,enabled=boolean)),limits=obj({k:number for k in ('max_frame_bytes','max_tracks_per_session','max_members','max_rooms_per_owner')}))),
 'Person':obj({**acct,'name':string,'account_name':string,'pfp_url':opt(string),'photo_id':opt(uuid),'trust':integer(0,255)}),
 'ContactInput':obj({'id':string,**contact},['id','name','trust']),
 'Contact':obj({'uuid':key,**contact,'account':obj(profile,['uuid','id','kind']),'blocked':boolean},['uuid','name','trust','account']),
 'Organizations':obj(dict(account_uuid=key,organizations=arr(obj(dict(org_id=string,name=string,capabilities=obj(dict(admin=boolean,owner=boolean))))),groups=arr(string),share_targets=arr(obj(dict(type=enum('organization','team'),id=string,name=string,org_id=string))))),
 'Invitation':obj(dict(request_id=uuid,recipient={'type':'string','description':'Account ID, permanent UUID, or team:ORG/TEAM with a saved grant.'},ting_session_id={'type':'string','pattern':'^recv_[A-Za-z0-9_-]+$'},from_session=uuid,message={'type':'string','description':'Up to 1000 UTF-8 bytes.'}),['request_id','recipient']),
 'TingReceipt':obj({'id':string,'status':string,'silent':boolean},[]),
 'TeamReceipt':obj(dict(status=enum('complete','partial'),recipients=arr(obj(dict(recipient=key,notification=ref('TingReceipt'),error=ref('ErrorDetail')),['recipient'])))),
 'InviteReceipt':obj(dict(request_id=uuid,notification={'anyOf':[ref('TeamReceipt'),ref('TingReceipt')]})),
 'NotificationInfo':info,'ErrorDetail':obj(dict(code=string,message=string,hint=string),['code','message']),'Error':obj(dict(error=ref('ErrorDetail')))
}
api=re.search(r'STREAM_BACKEND_URL: &str = "([^"]+)"',(ROOT/'crates/stream-proto/src/endpoints.rs').read_text())[1]; guide=api+'/v1/interface.md'
paths={}
def param(name,s,in_='query',required=False):
 return dict(name=name,schema=s,required=required or in_=='path',**{'in':in_})
def op(path,method,id,title,reply,*,status='200',body=None,params=(),public=False,mime='application/json',body_mime='application/json',desc=None):
 item={'operationId':id,'summary':title,'responses':{status:{'description':title},'default':{'description':'Error from the API','content':{'application/json':{'schema':ref('Error')}}}}}
 if reply is not None:item['responses'][status]['content']={mime:{'schema':reply}}
 if params:item['parameters']=list(params)
 if public:item['security']=[]
 if body is not None:item['requestBody']={'required':True,'content':{body_mime:{'schema':body}}}
 if desc:item['description']=desc
 paths.setdefault(path,{})[method]=item
for path,id,mime in [('/v1/interface.md','interfaceGuide','text/markdown'),('/v1/protocol.md','wireProtocol','text/markdown'),('/openapi.json','openApi','application/json'),('/healthz','health','text/plain'),('/health','healthAlias','text/plain'),('/readyz','ready','text/plain')]:
 op(path,'get',id,{'interfaceGuide':'Frontend integration guide','wireProtocol':'WebSocket and QUIC wire specification','openApi':'HTTP API contract','health':'Relay health: the program runs','healthAlias':'The same answer as /healthz','ready':'Whether the relay can take people; 503 while it stops or cannot reach its database'}[id],opaque if id=='openApi' else string,public=True,mime=mime)
op('/v1/meta','get','getMeta','Discover limits and transports',ref('Meta'),public=True)
op('/v1/me','get','getAccount','Read the signed-in account',ref('Account'))
op('/v1/organizations','get','listOrganizations','Read current organization membership and team share targets',ref('Organizations'))
op('/v1/rooms','get','listRooms','List owned rooms and optional shared rooms',obj(dict(rooms=arr(ref('Room')))),params=[param('include',enum('shared'))])
op('/v1/rooms','post','createRoom','Create a personal or organization-owned room',ref('Room'),status='201',body=ref('RoomInput'))
room=param('room',uuid,'path'); rp='/v1/rooms/{room}'
op(rp,'get','getRoom','Read a room with its members and tracks',ref('Room'),params=[room])
op(rp,'patch','updateRoom','Change room settings, access rules or team grants',ref('Room'),params=[room],body=ref('RoomInput'))
op(rp,'delete','deleteRoom','Close sessions and delete a managed room',None,status='204',params=[room])
op(rp+'/send','post','sendFrame','Publish one frame',obj(dict(track=number,delivered_to=number)),status='202',body={'type':'string','format':'binary'},body_mime='*/*',params=[room,param('track',{'type':'string','pattern':'^[A-Za-z0-9._-]{1,64}$'},required=True),param('mode',mode)])
op(rp+'/ws','get','joinWebSocket','Upgrade to a live room connection',None,status='101',params=[room],public=True,desc='Send the Stream token in the first hello message. See '+api+'/v1/protocol.md for control messages, track frames, renewal and close events.')
op('/v1/people','get','searchPeople','Suggest Carbon and Silicon accounts',paged(ref('Person')),params=[param('q',string),param('room',uuid),param('contacts',boolean),param('saved_only',boolean),param('offset',number),param('limit',integer(1,100))])
op('/v1/people/resolve','get','resolvePerson','Read a profile with optional saved name and picture',ref('Person'),params=[param('id',string,required=True),param('contacts',boolean)])
op('/v1/contacts','get','listContacts','List saved contacts for the current account',paged(ref('Contact')),params=[param('q',string),param('kind',kind),param('trust',integer(1,255)),param('offset',number),param('limit',integer(1,200))])
op('/v1/contacts','post','saveContact','Save the complete contact snapshot and trust level',ref('Contact'),body=ref('ContactInput'))
op('/v1/contacts/{uuid}','get','getContact','Read one saved contact',ref('Contact'),params=[param('uuid',key,'path')])
op('/v1/contacts/{uuid}','delete','removeContact','Remove one saved contact',None,status='204',params=[param('uuid',key,'path')])
op('/v1/contacts/photos/{photo}','get','getContactPhoto','Read a private contact picture',{'type':'string','format':'binary'},mime='image/png',params=[param('photo',uuid,'path')])
op('/v1/notifications','get','notificationInfo','Discover the Ting invitation type',info,public=True)
op('/v1/notifications/enable','post','enableInvitations','Enable Ting invitations for this account',opaque)
op(rp+'/invitations','post','invite','Send an account, receiver or team invitation via Ting',ref('InviteReceipt'),body=ref('Invitation'),params=[room])
data={'openapi':'3.1.0','info':{'title':'Silicon Stream','version':'1','description':'Use the access token for silicon-stream issued by Accounts to your Interface. Browser requests use bearer authentication and credentials: omit. No webhook is required for Ting.'},'servers':[{'url':api}],'externalDocs':{'url':guide},'security':[{'streamBearer':[]}],'paths':paths,'components':{'securitySchemes':{'streamBearer':{'type':'http','scheme':'bearer','bearerFormat':'JWT'}},'schemas':schemas}}
(ROOT/'docs/openapi.json').write_text(json.dumps(data,indent=2,ensure_ascii=False)+'\n')
