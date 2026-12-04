'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { randomUUID } = require('node:crypto');
const { once } = require('node:events');
const { spawn } = require('node:child_process');
const { createInterface } = require('node:readline');
const { startMock } = require('../mock/server');
const { runSuite } = require('../lib/engine');

function fixture(t) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'i3x-mock-'));
  const options = { industrialEvents: true, store: path.join(dir, 'events.json'), token: randomUUID(), otherToken: randomUUID() };
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return options;
}
async function launch(options) {
  const server = startMock(0, '127.0.0.1', options);
  await once(server, 'listening');
  const endpoint = 'http://127.0.0.1:' + server.address().port + '/v1';
  return {
    endpoint,
    close() {
      const closed = once(server, 'close');
      server.close();
      server.closeAllConnections();
      return closed;
    },
    async api(route, body, status = 200) {
      const res = await fetch(endpoint + route, { method: body === undefined ? 'GET' : 'POST',
        headers: { Authorization: 'Bearer ' + options.token, 'Content-Type': 'application/json' }, body: JSON.stringify(body) });
      const json = await res.json();
      assert.equal(res.status, status, route + ' ' + (json.responseDetail?.code || ''));
      return status === 200 ? json.result : json.responseDetail.code;
    }
  };
}

test('the core and Industrial Events mocks produce independent conformance verdicts', async t => {
  const options = fixture(t);
  const core = await launch({ token: options.token });
  const extended = await launch(options);
  try {
    const config = { profile: 'industrial-events', eventWrites: true, auth: { type: 'bearer', token: options.token },
      otherToken: options.otherToken, timeoutMs: 10000 };
    for (const [mock, enabled] of [[core, false], [extended, true]]) {
      const run = await runSuite({ ...config, endpoint: mock.endpoint });
      const profile = run.profiles['industrial-events'];
      t.diagnostic(JSON.stringify({ mode: enabled ? 'Industrial Events' : 'core-only', core: run.summary.counts,
        coreVerdict: run.summary.verdict, advisory: run.results.filter(r => r.status === 'warn' || r.status === 'skip').map(r => r.id),
        events: profile.counts, eventVerdict: profile.verdict }));
      assert.equal(run.summary.verdict, 'Full 1.0 Compliance', JSON.stringify(run.results.filter(r => r.status === 'fail')));
      assert.equal(profile.verdict, enabled ? 'Portable checks passed' : 'Not advertised',
        JSON.stringify(profile.results.filter(r => ['fail', 'unverified'].includes(r.status))));
      assert.equal(profile.counts[enabled ? 'pass' : 'omitted'], 15);
    }
    assert.equal((await fetch(core.endpoint + '/eventtypes')).status, 404);
    assert.ok(!(await core.api('/objects')).some(o => o.elementId === 'conformance.mount.cell'));
  } finally {
    await Promise.all([core.close(), extended.close()]);
  }
});

test('a killed writer leaves an accepted occurrence retrievable and retryable', { timeout: 15000 }, async t => {
  const options = fixture(t);
  const child = spawn(process.execPath, ['-e',
    "require('./mock/server').startMock(0, '127.0.0.1', {industrialEvents:true})"], {
    cwd: path.resolve(__dirname, '..'), stdio: ['ignore', 'pipe', 'inherit'],
    env: { ...process.env, MOCK_EVENTS_STORE: options.store, MOCK_TOKEN: options.token, MOCK_OTHER_TOKEN: options.otherToken }
  });
  const stopped = once(child, 'exit');
  const lines = createInterface({ input: child.stdout });
  const event = { eventId: randomUUID(), eventType: { elementId: 'conformance.BatchCompleted', version: 1 },
    source: 'crash-test', occurredAt: new Date().toISOString(), payload: { batchNumber: 7, actualWeightLb: 2000 } };
  let receipt;
  try {
    const [line] = await Promise.race([once(lines, 'line'), stopped.then(() => { throw new Error('Mock exited before listening'); })]);
    const port = /localhost:(\d+)\/v1/.exec(line)[1];
    const response = await fetch('http://127.0.0.1:' + port + '/v1/events', {
      method: 'POST', headers: { Authorization: 'Bearer ' + options.token, 'Content-Type': 'application/json' },
      body: JSON.stringify(event)
    });
    assert.equal(response.status, 200);
    receipt = (await response.json()).result;
  } finally {
    lines.close();
    child.kill('SIGKILL');
    await stopped;
  }
  const restarted = await launch(options);
  try {
    assert.deepEqual(await restarted.api('/events/' + event.eventId), { ...event, recordedAt: receipt.recordedAt });
    assert.deepEqual(await restarted.api('/events', event), { ...receipt, duplicate: true });
  } finally { await restarted.close(); }
});

test('restart preserves accepted events, pending deliveries, cumulative acknowledgments and scoped resume', async t => {
  const options = fixture(t);
  let mock = await launch(options);
  try {
    assert.throws(() => startMock(0, '127.0.0.1', options), /already locked/);
    const root = '/eventsubscriptions';
    const regs = ['a', 'b'].map(registrationId => ({ registrationId, filter: {} }));
    const clientId = randomUUID();
    const { subscriptionId } = await mock.api(root, { clientId, registrations: regs });
    const key = { subscriptionId, clientId };
    const event = { eventId: 'synthetic:restart', occurredAt: '2026-12-01T10:01:00.123456Z',
      eventType: { elementId: 'conformance.BatchCompleted', version: 1 }, source: 'test-mixer',
      payload: { batchNumber: 1, actualWeightLb: 10 } };
    const receipts = await Promise.all(Array.from({ length: 5 }, () => mock.api('/events', event)));
    assert.equal(receipts.filter(r => !r.duplicate).length, 1);
    const original = (await mock.api(root + '/sync', key)).registrations;
    const ack = (reg, cursor) => ({ registrationId: reg, cursor });
    const cursor = original[0].deliveries[0].cursor;
    const a = ack('a', cursor);
    const mixed = { ...key, acknowledgments: [a, ack('b', cursor)] };
    assert.equal(await mock.api(root + '/acknowledge', mixed, 422), 'INVALID_ACKNOWLEDGMENT');
    assert.equal((await mock.api(root + '/sync', key)).registrations[0].deliveries.length, 1);
    await mock.api(root + '/acknowledge', { ...key, acknowledgments: [a] });
    await mock.close();
    mock = await launch(options);
    assert.deepEqual(await mock.api('/events', event), { ...receipts[0], duplicate: true });
    const batches = (await mock.api(root + '/sync', key)).registrations;
    assert.equal(batches[0].deliveries.length, 0);
    assert.deepEqual(batches[1], original[1]);
    await mock.api(root + '/delete', key);
    const resumed = await mock.api(root, { clientId, registrations: [{ ...regs[0], start: { mode: 'resume', cursor } }] });
    assert.equal((await mock.api(root + '/sync', { clientId, subscriptionId: resumed.subscriptionId })).registrations[0].deliveries.length, 0);
  } finally { await mock.close(); }
});

test('historical pages preserve timestamp precision and reject use outside their query', async t => {
  const options = fixture(t);
  const mock = await launch(options);
  try {
    const event = { eventId: 'a', occurredAt: '2026-01-01T00:00:00.000002Z',
      eventType: { elementId: 'conformance.BatchCompleted', version: 1 },
      payload: { batchNumber: 1, actualWeightLb: 7 }, source: 'cell' };
    const raw = JSON.stringify(event).replace('"actualWeightLb":7', '"actualWeightLb":1e400');
    const invalid = await fetch(mock.endpoint + '/events', { method: 'POST', headers: {
      Authorization: 'Bearer ' + options.token, 'Content-Type': 'application/json' }, body: raw });
    assert.equal(invalid.status, 400);
    await mock.api('/events', event);
    await mock.api('/events', { ...event, eventId: 'z', occurredAt: '2025-12-31T19:00:00.000001-05:00' });
    const query = { filter: { sources: ['cell'] }, startTime: '2026-01-01T00:00:00Z', endTime: '2026-01-02T00:00:00Z' };
    const first = await mock.api('/events/query', { ...query, limit: 1 });
    assert.equal(first.events[0].eventId, 'z');
    assert.equal(first.historyCoverage, 'complete');
    assert.equal(await mock.api('/events/query', { ...query, filter: {}, pageCursor: first.nextPageCursor }, 409), 'QUERY_CURSOR_MISMATCH');
    const next = await mock.api('/events/query', { ...query, pageCursor: first.nextPageCursor });
    assert.deepEqual(next.events.map(e => e.eventId), ['a']);
    assert.equal(await mock.api('/eventsubscriptions', { clientId: 'cell', registrations: [
      { registrationId: 'r', filter: query.filter, start: { mode: 'resume', cursor: first.snapshotCursor } }
    ] }, 422), 'INVALID_CURSOR');
  } finally { await mock.close(); }
});
