'use strict';

const { randomUUID } = require('node:crypto');
const { isDeepStrictEqual } = require('node:util');
const fixture = require('../../industrial-events/fixtures.json');

const type = fixture.eventTypes[0].elementId;
const mounts = fixture.hierarchyMounting;
const root = '/eventsubscriptions';
const flags = ['declarations', 'publish', 'payloadFilter', 'replay', 'resume', 'stream'];
const rfc = 'https://github.com/john-maldonado/i3X/blob/ad95c1b/spec/extensions/industrial-events/i3x-events-rfc-v0.4.md';
class MissingFixture extends Error {}

function check(condition, message) {
  if (!condition) throw new Error(message);
}

async function call(client, method, path, options = {}, status = 200, code) {
  const response = await client.request(method, path, options);
  // Never copy target response bodies (which may contain opaque cursors) to reports.
  check(response.ok, method + ' ' + path + ' could not reach the server.');
  const statuses = Array.isArray(status) ? status : [status];
  check(statuses.includes(response.status), method + ' ' + path + ' returned HTTP ' + response.status + ', expected ' + statuses.join(' or ') + '.');
  const data = response.json;
  if (response.status === 200) {
    check(data?.success === true && Object.hasOwn(data, 'result'), path + ' requires a success/result envelope.');
    return data.result;
  }
  check(data?.success === false && data.responseDetail?.status === response.status &&
    typeof data.responseDetail.title === 'string' && typeof data.responseDetail.detail === 'string' &&
    typeof data.responseDetail.code === 'string' && data.responseDetail.code.length > 0,
  path + ' requires a structured error with matching status and code.');
  if (code) check(data.responseDetail.code === code, path + ' must report ' + code + '.');
}

const post = (client, path, body, status, code) => call(client, 'POST', path, { body }, status, code);
const get = (client, path, query) => call(client, 'GET', path, { query });
const filter = source => ({ sources: [source], eventTypeIds: [type] });
const registration = (id, selection, start) => ({ registrationId: id, filter: selection, ...(start && { start }) });
const publish = (client, event) => post(client, '/events', event);
const query = (client, selection, extra) => post(client, '/events/query', { filter: selection, ...extra });

function occurrence(source, version = 1) {
  return { eventId: randomUUID(), eventType: { elementId: type, version }, source,
    occurredAt: new Date().toISOString(), payload: { batchNumber: 9, actualWeightLb: 2400,
      ...(version === 2 && { disposition: 'Accepted' }) } };
}

async function withSubscription(client, registrations, work, clientId = randomUUID()) {
  const sub = await post(client, root, { clientId, registrations });
  check(typeof sub?.subscriptionId === 'string' && sub.subscriptionId.length > 0, 'Missing subscription identity.');
  const key = { clientId, subscriptionId: sub.subscriptionId };
  try {
    check(Array.isArray(sub.registrations) && sub.registrations.length === registrations.length,
      'The created subscription did not return its registrations.');
    return await work(key, sub.registrations);
  } finally {
    await post(client, root + '/delete', key);
  }
}

async function sync(client, key) {
  const batch = await post(client, root + '/sync', { ...key, limit: 100 });
  check(Array.isArray(batch?.registrations), 'Sync requires registration batches.');
  return batch.registrations;
}

function deliveries(batches, id) {
  const batch = batches.find(b => b.registrationId === id);
  check(Array.isArray(batch?.deliveries) && typeof batch.checkpointCursor === 'string', 'Missing deliveries or checkpoint.');
  check(batch.deliveries.every(d => d.registrationId === id && typeof d.cursor === 'string' &&
    d.cursor.length && typeof d.event?.eventId === 'string'), 'Invalid delivery envelope.');
  return batch.deliveries;
}

async function waitFor(client, key, id, ids, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  do {
    const rows = deliveries(await sync(client, key), id);
    if (rows.some(d => ids.includes(d.event.eventId))) return rows;
    await new Promise(resolve => setTimeout(resolve, 100));
  } while (Date.now() < deadline);
  throw new Error('Matching events were missing from sync before the run timeout.');
}

const ack = (client, key, delivery) => post(client, root + '/acknowledge', {
  ...key, acknowledgments: [{ registrationId: delivery.registrationId, cursor: delivery.cursor }]
});

async function catalog({ client }) {
  const all = await get(client, '/eventtypes');
  check(Array.isArray(all), 'Event type discovery requires an array.');
  check(all.every(t => typeof t?.elementId === 'string' && Number.isInteger(t.version) &&
    t.version >= 1 && t.version <= 2147483647), 'Every catalog entry requires an integer schema revision in range.');
  if (![1, 2].every(version => all.some(t => t.elementId === type && t.version === version))) {
    throw new MissingFixture('Provision the two BatchCompleted fixture revisions and grant the test principal discovery access.');
  }
  const types = await get(client, '/eventtypes', { elementId: type });
  check(Array.isArray(types) && [1, 2].every(rev => types.some(t => t.elementId === type && t.version === rev)),
    'Provision both BatchCompleted fixture revisions (1 and 2).');
  for (const t of types) check(t.elementId === type && Number.isInteger(t.version) && t.version > 0 &&
    t.version <= 2147483647 && t.schema && typeof t.schema === 'object' && !Array.isArray(t.schema),
  'Catalog returned an invalid type, revision, or schema document.');
  const pinned = await get(client, '/eventtypes', { elementId: type, version: 1 });
  check(pinned.length === 1 && pinned[0].version === 1, 'Exact revision discovery returned the wrong schema.');
}

async function declarations({ client }) {
  const objects = await get(client, '/objects');
  const types = await get(client, '/objecttypes');
  if (!(mounts.objects.every(obj => objects.some(o => o.elementId === obj.elementId &&
    (!obj.typeElementId || o.typeElementId === obj.typeElementId))) &&
    types.some(t => t.elementId === mounts.objectTypeId))) {
    throw new MissingFixture('Provision the object hierarchy fixture and grant the test principal access to its mounts.');
  }
  const global = await get(client, '/eventdeclarations');
  const ids = new Set(mounts.declarations.map(d => d.elementId));
  check([...ids].every(id => global.some(d => d.elementId === id)), 'Missing canonical declaration fixture.');
  for (const expected of mounts.declarations) {
    const row = global.find(d => d.elementId === expected.elementId);
    const targets = d => (d.references || []).filter(r => r.relationshipTypeElementId === 'DeclaredAt')
      .map(r => r.targetElementId).sort();
    check(row.eventTypeId === expected.eventTypeId && Array.isArray(row.supportedVersions) &&
      isDeepStrictEqual([...row.supportedVersions].sort(), [...expected.supportedVersions].sort()) &&
      isDeepStrictEqual(targets(row), targets(expected)), 'Canonical declaration has the wrong type, revisions or mounts.');
  }
  for (const obj of mounts.objects) {
    const found = await get(client, '/eventdeclarations', { relatedElementId: obj.elementId });
    const expected = mounts.declarations.filter(d => d.references?.some(r =>
      r.relationshipTypeElementId === 'DeclaredAt' && r.targetElementId === obj.elementId));
    const actual = found.filter(d => ids.has(d.elementId));
    check(actual.length === expected.length && new Set(found.map(d => d.elementId)).size === found.length,
      'Exact-object discovery returned missing, extra or repeated fixture declarations.');
    for (const e of expected) {
      const row = actual.find(d => d.elementId === e.elementId);
      check(row && row.inheritedFrom === e.inheritedFrom && row.instanceElementId === e.instanceElementId &&
        row.status === e.status && isDeepStrictEqual(row, global.find(d => d.elementId === e.elementId)),
      'Mounted and canonical catalog identities or inheritance metadata differ.');
      const canonical = await get(client, '/eventdeclarations', { declarationId: e.elementId });
      check(canonical.length === 1 && isDeepStrictEqual(row, canonical[0]), 'Canonical declaration lookup differs from its mount.');
    }
  }
  const templates = await get(client, '/eventdeclarations', { templateForTypeElementId: mounts.objectTypeId });
  check(templates.length && templates.every(d => d.templateForTypeElementId === mounts.objectTypeId) &&
    templates.some(d => d.elementId === mounts.declarations.find(d => d.templateForTypeElementId).elementId),
  'Template discovery returned the wrong declarations.');
}

async function lifecycle({ client, source }) {
  const f = filter(source);
  await withSubscription(client, [], async key => {
    const spec = registration('r', f);
    const add = s => post(client, root + '/register', { ...key, registration: s });
    const first = await add(spec);
    check(isDeepStrictEqual(first, await add(spec)) && isDeepStrictEqual(first.filter, f),
      'Identical register retry changed the registration.');
    await post(client, root + '/register', { ...key, registration: registration('r', {}) }, 409, 'REGISTRATION_CONFLICT');
    const list = await post(client, root + '/list', { clientId: key.clientId });
    check(list.some(s => s.subscriptionId === key.subscriptionId), 'Created subscription missing from list.');
    await post(client, root + '/unregister', { ...key, registrationId: 'r' });
    await post(client, root + '/register', { ...key, registration: spec }, 409, 'REGISTRATION_RETIRED');
  });
}

async function publication({ client, source }) {
  const event = occurrence(source);
  const first = await publish(client, event);
  const retry = await publish(client, event);
  check(first.eventId === event.eventId && first.duplicate === false && retry.duplicate === true &&
    Number.isFinite(Date.parse(first.recordedAt)) && retry.recordedAt === first.recordedAt, 'Duplicate retry did not preserve the receipt.');
  const stored = await get(client, '/events/' + event.eventId);
  check(Object.keys(event).every(k => isDeepStrictEqual(event[k], stored[k]) ||
    (k === 'occurredAt' && Date.parse(event[k]) === Date.parse(stored[k]))) &&
    Date.parse(stored.recordedAt) === Date.parse(first.recordedAt), 'Retrieved occurrence differs from the accepted event.');
  await post(client, '/events', { ...event, payload: { ...event.payload, batchNumber: 99 } }, 409, 'EVENT_ID_CONFLICT');
  await post(client, '/events', { ...occurrence(source), payload: {} }, 422, 'INVALID_SCHEMA');
  for (const version of ['1', '1.0.0', true, 1.5, 0, 2147483648]) {
    await post(client, '/events', { ...occurrence(source), eventType: { elementId: type, version } }, [400, 422]);
  }
}

async function live({ client, source, timeoutMs }) {
  const f = filter(source);
  const old = occurrence(source);
  await publish(client, old);
  await withSubscription(client, [registration('all', f), registration('one', { ...f, typeVersions: [{ elementId: type, version: 1 }] })], async key => {
    const events = [occurrence(source), occurrence(source, 2)];
    for (const e of events) await publish(client, e);
    const ids = events.map(e => e.eventId);
    const one = await waitFor(client, key, 'one', [ids[0]], timeoutMs);
    check(one.every(d => d.event.eventId === ids[0]), 'Pinned registration received a different revision.');
    const repeated = await waitFor(client, key, 'one', [ids[0]], timeoutMs);
    check(repeated.every(d => d.event.eventId === ids[0]), 'Unacknowledged pinned deliveries changed.');
    await ack(client, key, one.at(-1));
    const remaining = new Set(ids);
    while (remaining.size) {
      const rows = await waitFor(client, key, 'all', [...remaining], timeoutMs);
      check(rows.every(d => ids.includes(d.event.eventId)), 'A live registration included a pre-activation event.');
      for (const d of rows) remaining.delete(d.event.eventId);
      await ack(client, key, rows.at(-1));
    }
    const next = await sync(client, key);
    check(!deliveries(next, 'all').length && !deliveries(next, 'one').length, 'Acknowledged events were still pending on sync.');
  });
}

async function history({ client, source }) {
  const f = filter(source);
  const events = [occurrence(source), occurrence(source)];
  events[0].occurredAt = '2020-01-01T00:00:00Z';
  events[1].occurredAt = '2020-01-02T00:00:00Z';
  for (const e of events) await publish(client, e);
  const first = await query(client, f, { limit: 1 });
  check(first.events?.[0]?.eventId === events[0].eventId && first.nextPageCursor && first.snapshotCursor &&
    first.historyCoverage === 'availableOnly', 'Historical query did not establish a paginated snapshot.');
  await publish(client, { ...occurrence(source), occurredAt: '2020-01-01T12:00:00Z' });
  const next = await query(client, f, { limit: 1, pageCursor: first.nextPageCursor });
  check(next.events?.length === 1 && next.events[0].eventId === events[1].eventId &&
    next.snapshotCursor === first.snapshotCursor && !next.nextPageCursor, 'A later publication changed the snapshot.');
}

async function replay({ client, source, timeoutMs }) {
  const event = occurrence(source);
  const receipt = await publish(client, event);
  await withSubscription(client, [registration('r', filter(source), { mode: 'replay', recordedFrom: receipt.recordedAt })],
    async key => { await waitFor(client, key, 'r', [event.eventId], timeoutMs); });
}

async function resume({ client, source, timeoutMs }) {
  const f = filter(source);
  const event = occurrence(source);
  const cursor = await withSubscription(client, [registration('r', f)], async key => {
    await publish(client, event);
    const [d] = await waitFor(client, key, 'r', [event.eventId], timeoutMs);
    await ack(client, key, d);
    return d.cursor;
  });
  const next = occurrence(source);
  await publish(client, next);
  const start = { mode: 'resume', cursor };
  await withSubscription(client, [registration('new', { ...f, eventTypeIds: [type, type], includeDerivedTypes: false }, start)], async key => {
    const rows = await waitFor(client, key, 'new', [next.eventId], timeoutMs);
    check(rows.every(d => d.event.eventId === next.eventId), 'Resume replayed an acknowledged event.');
    await post(client, root + '/register', { ...key, registration: registration('bad', {}, start) }, 409, 'CURSOR_FILTER_MISMATCH');
  });
}

async function filtered({ client, source, timeoutMs }, mounted) {
  const f = filter(source);
  const wanted = occurrence(source), other = occurrence(source);
  if (mounted) {
    const shared = mounts.declarations.find(d => d.references?.length > 1);
    wanted.declarationId = shared.elementId;
    f.declarationIds = [shared.elementId];
  } else {
    other.payload.actualWeightLb = 1;
    f.predicates = [{ path: '/payload/actualWeightLb', operator: 'gt', value: 2000 }];
  }
  await withSubscription(client, [registration('r', f)], async key => {
    await publish(client, other);
    await publish(client, wanted);
    const rows = await waitFor(client, key, 'r', [wanted.eventId], timeoutMs);
    const page = await query(client, f);
    check(rows.every(d => d.event.eventId === wanted.eventId) && page.events?.length === 1 &&
      page.events[0].eventId === wanted.eventId, 'History and subscription filtering did not select the expected occurrence.');
  });
}

async function stream({ client, source, timeoutMs }) {
  const event = occurrence(source);
  const ids = ['left', 'right'];
  await withSubscription(client, ids.map(id => registration(id, filter(source))), async key => {
    await publish(client, event);
    const response = await client.open('POST', root + '/stream', { body: key, timeout: timeoutMs });
    try {
      check(response.status === 200 && response.headers.get('content-type')?.startsWith('text/event-stream'), 'Expected an SSE response.');
      const decoder = new TextDecoder();
      const seen = new Set();
      let buffer = '';
      for await (const chunk of response.body) {
        buffer += decoder.decode(chunk, { stream: true });
        let boundary;
        while ((boundary = /\r?\n\r?\n/.exec(buffer))) {
          const lines = buffer.slice(0, boundary.index).split(/\r?\n/);
          buffer = buffer.slice(boundary.index + boundary[0].length);
          const kind = lines.find(line => line.startsWith('event:'))?.slice(6).trim();
          if (kind !== 'industrial-event' && kind !== 'checkpoint') continue;
          let frame;
          try {
            frame = JSON.parse(lines.filter(line => line.startsWith('data:')).map(line => line.slice(5).trimStart()).join('\n'));
          } catch {
            throw new Error('SSE data must contain a JSON frame.');
          }
          check(ids.includes(frame.registrationId) && typeof frame.cursor === 'string' && frame.cursor.length,
            'SSE frames require a registration identity and cursor.');
          if (kind === 'industrial-event') {
            check(frame.event?.eventId === event.eventId, 'SSE delivery returned the wrong occurrence.');
            seen.add(frame.registrationId);
            if (seen.size === ids.length) return;
          }
        }
      }
      throw new Error('Stream closed before delivery.');
    } finally {
      if (response.body && !response.body.locked) await response.body.cancel();
    }
  });
}

async function isolation({ client, other, source }, checkResume) {
  const selection = filter(source), spec = registration('r', selection);
  // Prove the second credential has access to its own subscription before
  // accepting a denial on the first principal's subscription or cursor.
  await withSubscription(client, [spec], async (key, registrations) => {
    await withSubscription(other, [spec], async secondKey => {
      await sync(other, secondKey);
      if (checkResume) {
        const cursor = registrations[0].startCursor;
        check(typeof cursor === 'string' && cursor.length, 'Expected an issued consumption cursor.');
        await post(client, root + '/register', { ...key,
          registration: registration('own', selection, { mode: 'resume', cursor }) });
        await assertResumeDenied(other, secondKey, selection, cursor);
      } else {
        const list = await post(other, root + '/list', { clientId: key.clientId });
        check(list.some(s => s.subscriptionId === secondKey.subscriptionId) &&
          !list.some(s => s.subscriptionId === key.subscriptionId), 'Subscription listing failed principal isolation.');
        const response = await other.request('POST', root + '/sync', { body: key });
        check(response.ok && [403, 404].includes(response.status) && response.json?.success === false &&
          response.json.responseDetail?.status === response.status && response.json.responseDetail.code,
        'Another principal could access the subscription or received an invalid denial.');
      }
    }, key.clientId);
  });
}

async function assertResumeDenied(client, key, selection, cursor) {
  const response = await client.request('POST', root + '/register', { body: { ...key,
    registration: registration('foreign', selection, { mode: 'resume', cursor }) } });
  check(response.ok && [403, 404, 409].includes(response.status) && response.json?.success === false &&
    response.json.responseDetail?.status === response.status && response.json.responseDetail.code && (response.status !== 409 ||
      response.json.responseDetail.code === 'CURSOR_SCOPE_MISMATCH'), 'Cross-principal cursor scope was not enforced.');
}

module.exports = { flags, rfc, catalog, declarations, lifecycle, publication, live, history, replay, resume,
  filtered, stream, isolation, query, filter, check, MissingFixture };
