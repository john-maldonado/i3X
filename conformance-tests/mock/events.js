'use strict';

const http = require('node:http');
const { randomUUID } = require('node:crypto');
const { openStore } = require('./event-store');
const { EventError, demand, shape, string, compare, canonical, normalizeFilter, instant, matches, catalog, publish } = require('./event-model');
const { subscription, scan, actions } = require('./event-subscriptions');

const capabilities = { version: '0.4.0', declarations: true, publish: true, payloadFilter: true,
  replay: true, resume: true, stream: true };
const root = '/eventsubscriptions';
const routes = new Map(actions.map(action => [action === 'create' ? root : root + '/' + action, action]));

function parseEventBody(text) {
  return JSON.parse(text, (_, value) => {
    // Reject numeric overflow before it can serialize as null in the store.
    if (typeof value === 'number' && !Number.isFinite(value)) throw new RangeError('Number out of range.');
    return value === 0 ? 0 : value;
  });
}

function openEvents(file, objectIds, send, readJson) {
  const store = openStore(file);
  const streams = new Map();
  const snapshots = new Map();
  const pages = new Map();
  function query(body, owner) {
    demand(shape(body, [], ['filter', 'timeBasis', 'startTime', 'endTime', 'limit', 'pageCursor']));
    const { filter = {}, timeBasis = 'occurredAt', limit = 100 } = body;
    const f = normalizeFilter(filter);
    demand(['occurredAt', 'recordedAt'].includes(timeBasis) && Number.isInteger(limit) && limit >= 1 && limit <= 1000);
    const start = 'startTime' in body ? instant(body.startTime) : null;
    const end = 'endTime' in body ? instant(body.endTime) : null;
    demand(!start || !end || start <= end);
    const selection = canonical({ f, timeBasis, start, end });
    const now = Date.now();
    for (const [id, s] of snapshots) {
      if (s.expires <= now) {
        snapshots.delete(id);
        for (const token of s.pages.values()) pages.delete(token);
      }
    }
    let snapshot, offset = 0;
    if ('pageCursor' in body) {
      demand(string(body.pageCursor));
      const page = pages.get(body.pageCursor);
      demand(page, 'SNAPSHOT_EXPIRED', 'Historical snapshot is unavailable.', 410);
      snapshot = snapshots.get(page.id);
      demand(snapshot.owner === owner, 'CURSOR_SCOPE_MISMATCH', 'Snapshot is outside the authorized stream.', 409);
      demand(snapshot.selection === selection, 'QUERY_CURSOR_MISMATCH', 'Query differs from the original snapshot.', 409);
      offset = page.offset;
    } else {
      // No retention in this fixture store. Bound by the committed head even
      // when a late publication sorts before a previously returned timestamp.
      snapshot = { id: randomUUID(), owner, selection, head: store.state.events.length, pages: new Map(), expires: now + 600000 };
      snapshots.set(snapshot.id, snapshot);
    }
    const records = store.state.events.slice(0, snapshot.head).filter(r => matches(r, f))
      .map(r => ({ event: r.event, time: instant(r.event[timeBasis]) }))
      .filter(r => (!start || r.time >= start) && (!end || r.time < end))
      .sort((a, b) => compare(a.time, b.time) || compare(a.event.eventId, b.event.eventId));
    const result = { events: records.slice(offset, offset + limit).map(r => r.event), snapshotCursor: snapshot.id,
      historyCoverage: start && end ? 'complete' : 'availableOnly' };
    if (offset + limit < records.length) {
      const next = offset + limit;
      if (!snapshot.pages.has(next)) {
        const token = randomUUID();
        snapshot.pages.set(next, token);
        pages.set(token, { id: snapshot.id, offset: next });
      }
      result.nextPageCursor = snapshot.pages.get(next);
    }
    return result;
  }

  function stream(id, res) {
    const sent = new Map();
    streams.set(id, () => res.end());
    res.writeHead(200, { 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' });
    res.flushHeaders();
    function dispatch() {
      if (res.destroyed || res.writableEnded || res.writableNeedDrain) return;
      try {
        const sub = store.state.subscriptions.find(s => s.subscriptionId === id);
        if (!sub) return res.end();
        const head = store.state.events.length;
        const pending = sub.registrations.filter(r => sent.get(r.issuer) !== head);
        if (!pending.length) return;
        // Persist issued cursors before exposing them, including checkpoints.
        const batches = store.transaction(state => pending.map(r => {
          const from = Math.max(r.acknowledged, sent.get(r.issuer) ?? 0);
          return { issuer: r.issuer, ...scan(state, r, from, 50) };
        }));
        for (const { issuer, position, batch } of batches) {
          const frame = (kind, data) => res.write('event: ' + kind + '\ndata: ' + JSON.stringify(data) + '\n\n');
          for (const d of batch.deliveries) frame('industrial-event', d);
          frame('checkpoint', { registrationId: batch.registrationId, cursor: batch.checkpointCursor });
          sent.set(issuer, position);
        }
      } catch { res.destroy(); }
    }
    const timer = setInterval(dispatch, 100);
    res.once('close', () => { clearInterval(timer); streams.delete(id); });
    dispatch();
  }
  function handles(method, path) {
    return method === 'GET' && (path === '/eventtypes' || path === '/eventdeclarations' || /^\/events\/[^/]+$/.test(path)) ||
      method === 'POST' && (routes.has(path) || path === '/events' || path === '/events/query');
  }
  async function handle(req, res, url, owner) {
    try {
      const path = url.pathname.slice(3);
      demand(owner, 'UNAUTHENTICATED', 'Missing or invalid bearer token.', 401);
      let result;
      if (req.method === 'GET') {
        if (!path.startsWith('/events/')) result = catalog(path, url.searchParams);
        else {
          let id;
          try { id = decodeURIComponent(path.slice('/events/'.length)); } catch { demand(false); }
          result = store.state.events.find(r => r.event.eventId === id)?.event;
          demand(result, 'NOT_FOUND', 'Occurrence not found.', 404);
        }
      } else {
        const body = await readJson(req, parseEventBody, '');
        if (path === '/events') result = store.transaction(state => publish(state, body, objectIds));
        else if (path === '/events/query') result = query(body, owner);
        else {
          const action = routes.get(path);
          result = store.transaction(state => subscription(state, action, body, owner, streams));
          if (action === 'stream') return stream(result, res);
          if (action === 'delete') streams.get(body.subscriptionId)?.();
          if (action === 'sync') {
            const id = body.subscriptionId;
            const release = () => { if (streams.get(id) === release) streams.delete(id); };
            streams.set(id, release);
            res.once('finish', release);
            res.once('close', release);
          }
        }
      }
      send(req, res, 200, { success: true, result });
    } catch (err) {
      const expected = err instanceof EventError;
      const status = expected ? err.status : 500;
      send(req, res, status, { success: false, responseDetail: { status, title: http.STATUS_CODES[status],
        code: expected ? err.code : 'INTERNAL_ERROR', detail: expected ? err.message : 'Event store operation failed.' } });
    }
  }
  return { handles, handle, close: store.close };
}

module.exports = { openEvents, capabilities };
