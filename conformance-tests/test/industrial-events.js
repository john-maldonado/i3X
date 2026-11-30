'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const { randomUUID } = require('node:crypto');
const { once } = require('node:events');
const { runEventProfile } = require('../lib/event-profile');
const { runSuite, allTests } = require('../lib/engine');
const { startMock } = require('../mock/server');
const fixture = require('../industrial-events/fixtures.json');

const flags = { version: '0.4.0', publish: false, declarations: false, replay: false,
  resume: false, stream: false, payloadFilter: false };

async function run(capabilities, options = {}, respond) {
  const calls = [];
  const client = {
    async request(method, path, params = {}) {
      calls.push([method, path]);
      if (respond) return respond(path, params);
      let result;
      if (path === '/eventtypes') result = fixture.eventTypes.filter(t => !params.query?.version || params.query.version === t.version);
      else if (path === '/events/query') result = { events: [], snapshotCursor: 'snapshot', historyCoverage: 'availableOnly' };
      else throw new Error('Unexpected endpoint ' + path);
      return { ok: true, status: 200, json: { success: true, result } };
    }
  };
  const profile = await runEventProfile({ client, config: options,
    infoRes: { json: { result: { capabilities } } } }, () => {}, 60);
  return { profile, calls, byId: Object.fromEntries(profile.results.map(r => [r.id, r])) };
}

test('absent, malformed and unsupported advertisements never probe event endpoints', async () => {
  for (const [caps, expected] of [[{}, 'Not advertised'], [null, 'Checks failed'],
    [{ events: null }, 'Checks failed'], [{ events: { version: '2' } }, 'Partially verified'],
    [{ events: { ...flags, replay: undefined } }, 'Checks failed'], [{ events: { ...flags, extra: true } }, 'Checks failed']]) {
    const { profile, calls } = await run(caps, { eventWrites: true });
    assert.equal(profile.verdict, expected);
    assert.deepEqual(calls, []);
    assert.ok(profile.backendEvidence.every(item => item.status === 'unverified'));
  }
});

test('read-only profile checks the wire and distinguishes disabled capabilities from evidence gaps', async () => {
  const { calls, profile, byId } = await run({ events: flags });
  assert.equal(profile.verdict, 'Partially verified');
  assert.deepEqual(profile.omittedCapabilities.sort(), Object.keys(flags).filter(k => k !== 'version').sort());
  assert.equal(byId['EVT-02'].status, 'pass');
  assert.equal(byId['EVT-03'].status, 'pass');
  assert.equal(byId['EVT-06'].status, 'omitted');
  assert.equal(byId['EVT-07'].status, 'unverified');
  assert.match(byId['EVT-14'].message, /second authenticated principal/);
  assert.ok(calls.every(([, path]) => ['/eventtypes', '/events/query'].includes(path)));
});

test('disabled publication cannot excuse required history or advertised replay', async () => {
  const { byId } = await run({ events: { ...flags, replay: true } }, { eventWrites: true });
  for (const id of ['EVT-07', 'EVT-08', 'EVT-09']) {
    assert.equal(byId[id].status, 'unverified');
    assert.match(byId[id].message, /fixture event injection/);
  }
});

test('global write opt-out overrides event write consent', async () => {
  const { byId, calls } = await run({ events: { ...flags, publish: true } }, { eventWrites: true, includeWrites: false });
  assert.equal(byId['EVT-06'].status, 'unverified');
  assert.ok(calls.every(([, path]) => ['/eventtypes', '/events/query'].includes(path)));
});

test('missing fixture revisions are unverified, malformed wire responses fail', async () => {
  const { byId, profile } = await run({ events: flags }, {}, path =>
    ({ ok: true, status: 200, json: { success: true, result: path === '/eventtypes' ? [] : {} } }));
  assert.equal(byId['EVT-02'].status, 'unverified');
  assert.equal(byId['EVT-03'].status, 'fail');
  assert.equal(profile.verdict, 'Checks failed');
});

test('default and combined runs produce the same core verdict and keep independent result sets', async t => {
  const server = startMock(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => { server.closeAllConnections(); server.close(); });
  const config = { endpoint: 'http://127.0.0.1:' + server.address().port + '/v1', timeoutMs: 2500 };
  const core = await runSuite(config);
  const frames = [];
  const otherToken = randomUUID();
  const full = await runSuite({ ...config, profile: 'industrial-events', otherToken }, e => frames.push(e));
  assert.equal(core.profiles, undefined);
  assert.equal(full.results.length, allTests().length);
  assert.equal(core.summary.verdict, full.summary.verdict);
  assert.deepEqual(core.summary.counts, full.summary.counts);
  assert.equal(full.profiles['industrial-events'].verdict, 'Not advertised');
  assert.deepEqual(frames.at(-1).profiles, full.profiles);
  assert.equal(frames.find(e => e.type === 'start').total, frames.filter(e => e.type === 'test:end').length);
  assert.ok(!JSON.stringify(frames).includes(otherToken));
  assert.ok(!JSON.stringify(full).includes(otherToken));
});
