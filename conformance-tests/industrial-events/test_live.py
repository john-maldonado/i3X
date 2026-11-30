"""Non-production black-box tests; run only against explicitly configured disposable server."""
import os, uuid, time, json
from datetime import datetime, timezone, timedelta
from pathlib import Path
import pytest, requests
from test_contract import DOC, validator, response_validator
BASE=os.getenv('I3X_TEST_BASE_URL','').rstrip('/')
pytestmark=pytest.mark.skipif(not BASE or os.getenv('I3X_TEST_ALLOW_WRITES')!='1',reason='explicit disposable server and write opt-in required')
TYPE='conformance.BatchCompleted'
FIXTURES=json.loads(Path(__file__).with_name('fixtures.json').read_text())['eventTypes']
def now(): return datetime.now(timezone.utc).isoformat()
class API:
    def __init__(self):
        self.session=requests.Session(); self.session.headers['Accept']='application/json'
        token=os.getenv('I3X_TEST_TOKEN')
        if token: self.session.headers['Authorization']='Bearer '+token
        self.client='conformance-'+uuid.uuid4().hex; self.subs=[]
        r=self.session.get(BASE+'/info',timeout=10); r.raise_for_status()
        info=r.json(); info=info.get('result',info)
        self.caps=info.get('capabilities',{}).get('events')
        assert self.caps is not None, 'event extension not advertised'
        validator('Capabilities').validate(self.caps)
    def call(self,method,path,body=None,status=200,params=None,template=None):
        r=self.session.request(method,BASE+path,json=body,params=params,timeout=15)
        assert r.status_code==status,(path,r.status_code,r.text[:1000]); data=r.json()
        op=DOC['paths'][template or path][method.lower()]
        schema=op['responses'][str(status)]['content']['application/json']['schema']
        response_validator(schema).validate(data)
        if status!=200: assert data['responseDetail']['status']==status; return data
        return data['result']
    def post(self,path,body,status=200): return self.call('POST',path,body,status)
    def event(self,version=1,weight=2400,occurred=None):
        p={'batchNumber':9,'actualWeightLb':weight}
        if version==2: p['disposition']='Accepted'
        return {'eventId':uuid.uuid4().hex,'eventType':{'elementId':TYPE,'version':version},'source':self.client,'occurredAt':occurred or now(),'payload':p}
    def publish(self,event): return self.post('/events',event)
    def filter(self,**kw): return {'sources':[self.client],'eventTypeIds':[TYPE],**kw}
    def create(self,*regs):
        s=self.post('/eventsubscriptions',{'clientId':self.client,'registrations':list(regs)})
        k={'clientId':self.client,'subscriptionId':s['subscriptionId']}; self.subs.append(k); return k,s['registrations']
    def register(self,k,f,start=None): return self.post('/eventsubscriptions/register',{**k,'registration':reg(f,start)})
    def sync(self,k,**extra): return self.post('/eventsubscriptions/sync',{**k,**extra})['registrations']
    def ack(self,k,items): return self.post('/eventsubscriptions/acknowledge',{**k,'acknowledgments':items})
    def query(self,**kw): return self.post('/events/query',{'filter':self.filter(),**kw})
    def need(self,*caps):
        for c in caps:
            if not self.caps[c]: pytest.skip('optional capability absent: '+c)
    def wait(self,k,reg,ids):
        deadline=time.monotonic()+10; found={}
        while time.monotonic()<deadline:
            for b in self.sync(k):
                if b['registrationId']==reg:
                    assert 'error' not in b,b
                    for d in b['deliveries']: found[d['event']['eventId']]=d
            if set(ids)<=found.keys(): return found
            time.sleep(.15)
        pytest.fail(f'missing deliveries {set(ids)-found.keys()}')
@pytest.fixture
def api():
    a=API()
    yield a
    for k in a.subs:
        # Best-effort cleanup; published events remain immutable.
        try: a.post('/eventsubscriptions/delete',k)
        except (AssertionError,requests.RequestException): pass
    a.session.close()
def reg(f,start=None): return {'registrationId':uuid.uuid4().hex,'filter':f,'start':start or {'mode':'live'}}
def ack(d): return {'registrationId':d['registrationId'],'cursor':d['cursor']}
def test_catalog(api):
    types=api.call('GET','/eventtypes',params={'elementId':TYPE})
    assert {1,2}<={t['version'] for t in types if t['elementId']==TYPE},'seed fixtures.json before testing'
    exact = api.call('GET','/eventtypes',params={'elementId':TYPE,'version':1})
    assert exact and all(t['elementId']==TYPE and t['version']==1 for t in exact)
def test_empty_lifecycle(api):
    k,rs=api.create(); assert rs==[]
    r=api.register(k,api.filter()); assert r['filter']==api.filter()
    listed=api.post('/eventsubscriptions/list',{'clientId':api.client}); assert any(s['subscriptionId']==k['subscriptionId'] for s in listed)
    api.post('/eventsubscriptions/unregister',{**k,'registrationId':r['registrationId']})
    api.post('/eventsubscriptions/delete',k); api.subs.remove(k)
    api.post('/eventsubscriptions/sync',k,status=404)
def test_publication(api):
    api.need('publish'); e=api.event(); r=api.publish(e); assert r['duplicate'] is False
    r2=api.publish(e); assert r2['duplicate'] is True and r2['recordedAt']==r['recordedAt']
    api.post('/events',{**e,'payload':{**e['payload'],'actualWeightLb':42}},409)
    retrieved=api.call('GET','/events/'+e['eventId'],template='/events/{eventId}')
    assert all(retrieved[k]==v for k,v in e.items()) and retrieved['recordedAt']==r['recordedAt']
    bad=api.event(); bad['payload'].pop('actualWeightLb'); api.post('/events',bad,422)
def test_live_no_coalescing_and_redelivery(api):
    api.need('publish'); old=api.event(); api.publish(old)
    k,rs=api.create(reg(api.filter())); rid=rs[0]['registrationId']
    es=[api.event() for _ in range(3)]; ids=[e['eventId'] for e in es]
    for e in es: api.publish(e)
    ds=api.wait(k,rid,ids); assert old['eventId'] not in ds
    again=api.wait(k,rid,ids); assert set(ids)<=again.keys()
    # Acknowledge the last delivered event in delivery order, not by comparing cursors.
    last=[d for d in again.values() if d['event']['eventId'] in ids][-1]
    api.ack(k,[ack(last)])
    for b in api.sync(k):
        assert not set(ids)&{d['event']['eventId'] for d in b.get('deliveries',[])}
def test_independent_registrations_and_versions(api):
    api.need('publish'); k,rs=api.create(reg(api.filter())); allid=rs[0]['registrationId']
    pinned=api.register(k,api.filter(typeVersions=[{'elementId':TYPE,'version':1}])); pid=pinned['registrationId']
    e1,e2=api.event(),api.event(2); api.publish(e1); api.publish(e2)
    ds=api.wait(k,allid,[e1['eventId'],e2['eventId']]); pds=api.wait(k,pid,[e1['eventId']]); assert e2['eventId'] not in pds
    api.ack(k,[ack(pds[e1['eventId']])]); api.post('/eventsubscriptions/unregister',{**k,'registrationId':pid})
    assert set(ds)<=api.wait(k,allid,list(ds)).keys()
def test_replay_resume(api):
    api.need('publish','replay','resume'); e=api.event(); receipt=api.publish(e)
    f=api.filter(); k,rs=api.create(reg(f,{'mode':'replay','recordedFrom':receipt['recordedAt']})); rid=rs[0]['registrationId']
    d=api.wait(k,rid,[e['eventId']])[e['eventId']]; api.ack(k,[ack(d)])
    api.post('/eventsubscriptions/delete',k); api.subs.remove(k)
    nxt=api.event(); api.publish(nxt)
    k2,r2=api.create(reg(f,{'mode':'resume','cursor':d['cursor']})); ds=api.wait(k2,r2[0]['registrationId'],[nxt['eventId']]); assert e['eventId'] not in ds
def test_snapshot_pagination(api):
    api.need('publish'); base=datetime.now(timezone.utc)-timedelta(minutes=2)
    es=[api.event(occurred=(base+timedelta(seconds=i)).isoformat()) for i in range(3)]
    for e in es: api.publish(e)
    p=api.query(limit=1); assert p['historyCoverage']=='availableOnly'; assert p.get('nextPageCursor'); snapshot=p['snapshotCursor']
    late=api.event(occurred=(base-timedelta(seconds=1)).isoformat()); api.publish(late)
    seen=[e['eventId'] for e in p['events']]
    for _ in range(10):
        if not p.get('nextPageCursor'): break
        p=api.query(limit=1,pageCursor=p['nextPageCursor']); assert p['snapshotCursor']==snapshot
        seen.extend(e['eventId'] for e in p['events'])
    else: pytest.fail('pagination did not terminate')
    assert seen==[e['eventId'] for e in es]
def test_predicate_parity(api):
    api.need('publish','payloadFilter'); f=api.filter(predicates=[{'path':'/payload/actualWeightLb','operator':'gt','value':2000}])
    k,rs=api.create(reg(f)); lo,hi=api.event(weight=1000),api.event(weight=3000); api.publish(lo); api.publish(hi)
    ds=api.wait(k,rs[0]['registrationId'],[hi['eventId']]); assert lo['eventId'] not in ds
    page=api.query(filter=f); assert [e['eventId'] for e in page['events']]==[hi['eventId']]

def test_registration_retry(api):
    k,_=api.create(); req={**k,'registration':reg(api.filter())}
    r=api.post('/eventsubscriptions/register',req); again=api.post('/eventsubscriptions/register',req)
    assert r==again
    changed={**req,'registration':{**req['registration'],'filter':api.filter(eventTypeIds=[])}}
    err=api.post('/eventsubscriptions/register',changed,409)
    assert err['responseDetail']['code']=='REGISTRATION_CONFLICT'
    api.post('/eventsubscriptions/unregister',{**k,'registrationId':r['registrationId']})
    err=api.post('/eventsubscriptions/register',req,409)
    assert err['responseDetail']['code']=='REGISTRATION_RETIRED'

def test_cursor_filter_compatibility(api):
    api.need('publish','resume'); f=api.filter(); k,rs=api.create(reg(f)); rid=rs[0]['registrationId']
    e=api.event(); api.publish(e); d=api.wait(k,rid,[e['eventId']])[e['eventId']]; api.ack(k,[ack(d)])
    start={'mode':'resume','cursor':d['cursor']}
    equivalent={**f,'eventTypeIds':[TYPE,TYPE],'includeDerivedTypes':False,'predicates':[]}
    k2,rs2=api.create(reg(equivalent,start)); assert rs2[0]['registrationId']
    bad=api.post('/eventsubscriptions/register',{**k2,'registration':reg(api.filter(eventTypeIds=[]),start)},409)
    assert bad['responseDetail']['code']=='CURSOR_FILTER_MISMATCH'


# Hierarchy fixture provisioning is backend-specific; IDs below are synthetic.
MOUNT = json.loads(Path(__file__).with_name('fixtures.json').read_text())['hierarchyMounting']
MP = 'conformance.mount.'


def mount_results(api, **selectors):
    rows = api.call('GET', '/eventdeclarations', params=selectors)
    ids = [row['elementId'] for row in rows]
    assert len(ids) == len(set(ids)), 'duplicate declaration identity'
    return {row['elementId']: row for row in rows}


def test_mounts_are_reachable_from_the_core_object_model(api):
    api.need('declarations')
    def core(path, **params):
        response = api.session.get(BASE + path, params=params, timeout=10)
        response.raise_for_status()
        return response.json()['result']

    assert MOUNT['objectTypeId'] in {t['elementId'] for t in core('/objecttypes')}
    objects = {o['elementId']: o for o in core('/objects')}
    cell = MP + 'cell'
    assert cell in objects
    for ordinal in ('mixer1', 'mixer2'):
        mixer = objects[MP + ordinal]
        assert mixer['typeElementId'] == MOUNT['objectTypeId']
        assert mixer['parentId'] == cell
        mounts = mount_results(api, relatedElementId=mixer['elementId'])
        assert mounts[MP + ordinal + '-completed']['inheritedFrom'] == MP + 'template'
        assert mounts[MP + 'shared'] == mount_results(api, declarationId=MP + 'shared')[MP + 'shared']


def test_declaration_mount_discovery(api):
    api.need('declarations')
    catalog = mount_results(api)
    expected = {row['elementId'] for row in MOUNT['declarations']}
    assert expected <= catalog.keys(), 'provision hierarchyMounting fixtures before testing'
    m1 = mount_results(api, relatedElementId=MP+'mixer1')
    m2 = mount_results(api, relatedElementId=MP+'mixer2')
    cell = mount_results(api, relatedElementId=MP+'cell')
    assert set(m1) & expected == {MP+'mixer1-completed', MP+'shared', MP+'retired'}
    assert set(m2) & expected == {MP+'mixer2-completed', MP+'shared'}
    assert set(cell) & expected == {MP+'cell-completed'}
    assert m1[MP+'shared'] == m2[MP+'shared'] == catalog[MP+'shared']
    for result, instance in [(m1, 'mixer1'), (m2, 'mixer2')]:
        declaration = result[MP+instance+'-completed']
        assert declaration['instanceElementId'] == MP+instance
        assert declaration['inheritedFrom'] == MP+'template'
        assert {'relationshipTypeElementId':'DeclaredAt','targetElementId':MP+instance} in declaration['references']
        assert declaration == catalog[declaration['elementId']]
    templates = mount_results(api, templateForTypeElementId=MOUNT['objectTypeId'])
    assert set(templates) & expected == {MP+'template'}
    active = mount_results(api, relatedElementId=MP+'mixer1', status='active')
    assert MP+'retired' not in active
    exact = mount_results(api, relatedElementId=MP+'mixer1', declarationId=MP+'shared')
    assert set(exact) == {MP+'shared'}
    assert not mount_results(api, relatedElementId=MP+'cell', declarationId=MP+'shared')


def test_mounted_declaration_consumption(api):
    api.need('declarations', 'publish')
    declaration = mount_results(api, relatedElementId=MP+'mixer1')[MP+'shared']
    f = api.filter(declarationIds=[declaration['elementId']])
    k, rs = api.create(reg(f))
    event = {**api.event(), 'declarationId':declaration['elementId']}
    unrelated = api.event()
    api.publish(event)
    api.publish(unrelated)
    received = api.wait(k, rs[0]['registrationId'], [event['eventId']])
    assert unrelated['eventId'] not in received
    page = api.query(filter=f)
    assert [e['eventId'] for e in page['events']] == [event['eventId']]
    api.ack(k, [ack(received[event['eventId']])])

def test_authenticated_principal_isolation(api):
    # Applicable to either authorization policy; configure distinct real principals.
    token = os.getenv('I3X_TEST_TOKEN')
    other_token = os.getenv('I3X_TEST_OTHER_TOKEN')
    if not token or not other_token:
        pytest.skip('two authenticated principals required; not a conformance pass')
    assert token != other_token
    k, _ = api.create(reg(api.filter()))
    with requests.Session() as other:
        other.headers.update({'Authorization': 'Bearer '+other_token, 'Accept': 'application/json'})
        listed = other.post(BASE+'/eventsubscriptions/list', json={'clientId':api.client}, timeout=15)
        assert listed.status_code in (200, 403, 404)
        if listed.status_code == 200:
            assert all(s['subscriptionId'] != k['subscriptionId'] for s in listed.json()['result'])
        for path in ('/eventsubscriptions/sync', '/eventsubscriptions/delete'):
            denied = other.post(BASE+path, json=k, timeout=15)
            assert denied.status_code in (403, 404), (path, denied.status_code)
        if api.caps['publish'] and api.caps['resume']:
            k2, rs = api.create(reg(api.filter()))
            event = api.event()
            api.publish(event)
            delivery = api.wait(k2, rs[0]['registrationId'], [event['eventId']])[event['eventId']]
            api.ack(k2, [ack(delivery)])
            body = {'clientId': 'other-'+uuid.uuid4().hex, 'registrations': [
                reg(api.filter(), {'mode':'resume', 'cursor':delivery['cursor']})]}
            denied = other.post(BASE+'/eventsubscriptions', json=body, timeout=15)
            assert denied.status_code in (403, 404, 409), denied.text
            if denied.status_code == 409:
                assert denied.json()['responseDetail']['code'] == 'CURSOR_SCOPE_MISMATCH'
