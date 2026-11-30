from pathlib import Path
import pytest, yaml
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012
DOC = yaml.safe_load((Path(__file__).resolve().parents[2] / 'spec/extensions/industrial-events/i3x-events-openapi-v0.4.yaml').read_text())
SCHEMAS = DOC['components']['schemas']
URI = 'urn:i3x:events:openapi'
REGISTRY = Registry().with_resource(URI, Resource.from_contents(DOC, default_specification=DRAFT202012))
def validator(name):
    return Draft202012Validator({'$ref': URI+'#/components/schemas/'+name}, registry=REGISTRY, format_checker=FormatChecker())
def response_validator(schema):
    # Resolve local component references against the original contract.
    def rewrite(x):
        if isinstance(x, dict): return {k: URI+v if k=='$ref' and v.startswith('#') else rewrite(v) for k,v in x.items()}
        if isinstance(x, list): return [rewrite(v) for v in x]
        return x
    return Draft202012Validator(rewrite(schema),registry=REGISTRY,format_checker=FormatChecker())
def test_openapi_formal():
    mod=pytest.importorskip('openapi_spec_validator')
    mod.validate_spec(DOC)
@pytest.mark.parametrize('name',SCHEMAS)
def test_component_schema(name):
    Draft202012Validator.check_schema(SCHEMAS[name])
def test_references():
    def walk(node):
        if isinstance(node, dict):
            for k,v in node.items():
                if k=='$ref' and v.startswith('#/'):
                    current=DOC
                    for part in v[2:].split('/'): current=current[part.replace('~1','/').replace('~0','~')]
                else: walk(v)
        elif isinstance(node,list):
            for v in node: walk(v)
    walk(DOC)
def test_operation_ids():
    ids=[o['operationId'] for ops in DOC['paths'].values() for o in ops.values()]
    assert len(ids)==len(set(ids))==13
@pytest.mark.parametrize('name,value,valid',[
 ('Start',{'mode':'live'},True),('Start',{'mode':'replay'},False),
 ('Start',{'mode':'resume','cursor':'opaque'},True),('Start',{'mode':'live','cursor':'opaque'},False),
 ('RegistrationSpec',{'filter':{}},False),('RegistrationSpec',{'registrationId':'r','filter':{}},True),('RegistrationSpec',{'registrationId':'r','filter':{},'start':{'mode':'live'}},True),
 ('Query',{'limit':0},False),('Query',{'limit':1001},False),('Query',{'limit':5},True),
 ('Filter',{'eventTypeIds':[]},True),('Filter',{'eventTypeIds':['BatchCompleted'],'includeDerivedTypes':True},True),
 ('RegistrationBatch',{'registrationId':'r','deliveries':[],'checkpointCursor':'c'},True),
 ('RegistrationBatch',{'registrationId':'r','deliveries':[]},False),
 ('RegistrationBatch',{'registrationId':'r','error':{'success':False,'responseDetail':{'title':'Gap','status':410,'detail':'Expired','code':'CURSOR_EXPIRED'}}},True),
 ('PublishEvent',{'eventId':'e','eventType':{'elementId':'BatchCompleted','version':1},'source':'test','occurredAt':'2026-11-29T12:00:00Z','payload':{}},True),
 ('PublishEvent',{'eventId':'e','eventType':{'elementId':'BatchCompleted','version':1},'source':'test','occurredAt':'2026-11-29T12:00:00Z','payload':[]},False),
 ('PublishEvent',{'eventId':'e','eventType':{'elementId':'BatchCompleted','version':1},'source':'test','occurredAt':'2026-11-29T12:00:00Z','payload':42},False),
 ('PublishEvent',{'eventId':'e','eventType':{'elementId':'BatchCompleted','version':1},'source':'test','occurredAt':'2026-11-29T12:00:00Z','payload':None},False),
 ('PublishEvent',{'eventId':'bad/id','eventType':{'elementId':'BatchCompleted','version':1},'source':'test','occurredAt':'2026-11-29T12:00:00Z','payload':{}},False),
 ('EventType',{'elementId':'e','namespaceUri':'urn:test','sourceTypeId':'e','displayName':'E','version':1,'schema':True},False),
 ('PublishEvent',{'eventId':'e','eventType':{'elementId':'BatchCompleted'},'source':'test','occurredAt':'2026-11-29T12:00:00Z','payload':{}},False),
])
def test_examples(name,value,valid):
    assert validator(name).is_valid(value)==valid

@pytest.mark.parametrize('name,value,valid',[
 ('EventPage',{'events':[],'snapshotCursor':'s'},False),
 ('EventPage',{'events':[],'snapshotCursor':'s','historyCoverage':'unknown'},True),
 ('EventPage',{'events':[],'snapshotCursor':'s','historyCoverage':'availableOnly'},True),
 ('EventPage',{'events':[],'snapshotCursor':'s','historyCoverage':'complete'},True),
 ('Checkpoint',{'registrationId':'r','cursor':'c'},True),
 ('Checkpoint',{'registrationId':'r'},False),
 ('Error',{'success':False,'responseDetail':{'status':409,'title':'Conflict','detail':'Mismatch','code':'CURSOR_FILTER_MISMATCH'}},True),
 ('Error',{'success':False,'responseDetail':{'status':410,'title':'Conflict','detail':'Mismatch','code':'CURSOR_FILTER_MISMATCH'}},False),
 ('Error',{'success':False,'responseDetail':{'status':409,'title':'Conflict','detail':'Mismatch'}},False),
])
def test_revision04_examples(name,value,valid):
    assert validator(name).is_valid(value)==valid


def test_mount_discovery_contract():
    op = DOC['paths']['/eventdeclarations']['get']
    params = {p['name']: p for p in op['parameters']}
    assert {'relatedElementId', 'templateForTypeElementId', 'declarationId', 'status'} <= params.keys()
    assert 'directly' in params['relatedElementId']['description']
    assert 'not effective' in params['templateForTypeElementId']['description']
    assert 'object-centric' in SCHEMAS['Capabilities']['properties']['declarations']['description']


def test_mount_fixture_shapes():
    import json
    fixture = json.loads(Path(__file__).with_name('fixtures.json').read_text())['hierarchyMounting']
    for declaration in fixture['declarations']:
        validator('EventDeclaration').validate(declaration)
    validator('Filter').validate({'declarationIds': ['conformance.mount.shared']})

@pytest.mark.parametrize('version,valid', [
    (1, True), (3, True), (2147483647, True), (0, False), (-1, False),
    (2147483648, False), ('1', False), ('1.0.0', False), ('rev-A', False),
    (True, False), (False, False), (1.5, False), (None, False),
])
def test_event_schema_version_contract(version, valid):
    ref = {'elementId': 'BatchCompleted', 'version': version}
    assert validator('SchemaVersion').is_valid(version) == valid
    assert validator('TypeRef').is_valid(ref) == valid
    assert validator('EventType').is_valid({
        **ref, 'namespaceUri': 'urn:test', 'sourceTypeId': 'BatchCompleted',
        'displayName': 'Batch Completed', 'schema': {}
    }) == valid
    assert validator('PublishEvent').is_valid({
        'eventId': 'e', 'eventType': ref, 'source': 'test',
        'occurredAt': '2026-11-29T12:00:00Z', 'payload': {}
    }) == valid
    assert validator('Filter').is_valid({'typeVersions': [ref]}) == valid
    assert validator('EventDeclaration').is_valid({
        'elementId': 'd', 'displayName': 'D', 'eventTypeId': 'BatchCompleted',
        'supportedVersions': [version], 'status': 'active'
    }) == valid

def test_event_version_query_and_capability_contract():
    params = DOC['paths']['/eventtypes']['get']['parameters']
    version = next(p for p in params if p['name'] == 'version')
    assert version['schema'] == {'$ref': '#/components/schemas/SchemaVersion'}
    assert SCHEMAS['Capabilities']['properties']['version']['type'] == 'string'
