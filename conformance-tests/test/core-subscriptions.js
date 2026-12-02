'use strict';

const test = require('node:test');
const assert = require('node:assert/strict');
const checks = require('../lib/tests/subscribe');

function run(id, client, timeoutMs = 3000) {
  return checks.find(check => check.id === id).run({
    client, subscriptionId: 'sub', clientId: 'tester', firstSyncBatches: [],
    config: { includeWrites: false, timeoutMs }, capabilities: { subscribe: { stream: false } }
  });
}

const response = result => ({ ok: true, status: 200, json: { success: true, result } });
const batch = { sequenceNumber: 7, updates: [
  { elementId: 'pump.temperature', value: 48, quality: 'Good', timestamp: '2026-11-30T00:00:00Z' }
] };

for (const [id, acknowledgment] of [['SUB-07', 7], ['SUB-13', -1]]) {
  test(id + ' waits for an observed update before sending its acknowledgment', async () => {
    const seen = [];
    const result = await run(id, { async request(method, path, { body }) {
      assert.equal(method, 'POST');
      assert.equal(path, '/subscriptions/sync');
      seen.push(body.lastSequenceNumber);
      return response(seen.length === 2 ? [batch] : []);
    } });
    assert.equal(result.status, 'pass');
    assert.deepEqual(seen.slice(0, 3), [undefined, undefined, acknowledgment]);
  });

  test(id + ' skips a quiet source and fails on stale acknowledged updates', async () => {
    const quiet = await run(id, { request: async () => response([]) }, 10);
    assert.equal(quiet.status, 'skip');
    const stale = await run(id, { request: async () => response([batch]) });
    assert.equal(stale.status, 'fail');
  });
}

test('SUB-12 requires an observed 501 and cleans up its probe subscription', async () => {
  for (const [status, expected] of [[501, 'pass'], [200, 'warn'], [null, 'skip']]) {
    const paths = [];
    const result = await run('SUB-12', {
      async request(method, path) {
        paths.push(path);
        return response({ subscriptionId: 'probe' });
      },
      async open() {
        if (status === null) throw new Error('timeout');
        return { status, body: { cancel() { paths.push('cancel'); } } };
      }
    });
    assert.equal(result.status, expected);
    assert.equal(paths.at(-1), '/subscriptions/delete');
    assert.equal(paths.includes('cancel'), status !== null);
  }
});
