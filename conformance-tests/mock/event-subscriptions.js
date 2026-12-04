'use strict';

const { randomUUID } = require('node:crypto');
const { demand, shape, string, normalizeFilter, canonical, instant, matches } = require('./event-model');

function issue(state, reg, position) {
  let token = state.cursors.find(c => c.issuer === reg.issuer && c.position === position);
  if (!token) {
    token = { cursor: randomUUID(), issuer: reg.issuer, owner: reg.owner, selection: reg.selection,
      recordedFrom: reg.recordedFrom, position };
    state.cursors.push(token);
  }
  return token.cursor;
}
const view = r => ({ registrationId: r.registrationId, filter: r.filter, startCursor: r.startCursor,
  acknowledgedCursor: r.acknowledgedCursor, historyGapAccepted: false });
const describe = s => ({ subscriptionId: s.subscriptionId, clientId: s.clientId,
  ...(s.displayName && { displayName: s.displayName }), registrations: s.registrations.map(view) });

function register(state, sub, spec, initial = false) {
  demand(shape(spec, ['registrationId', 'filter'], ['start']) && string(spec.registrationId));
  const { registrationId, filter } = spec;
  const selection = canonical(normalizeFilter(filter));
  const start = spec.start === undefined ? { mode: 'live' } : spec.start;
  demand(start && ['resume', 'replay', 'live'].includes(start.mode));
  const normalized = { mode: start.mode };
  if (start.mode === 'live') demand(shape(start, ['mode']));
  else {
    const key = start.mode === 'replay' ? 'recordedFrom' : 'cursor';
    demand(shape(start, ['mode', key], ['onHistoryGap']) && string(start[key]));
    demand(!('onHistoryGap' in start) || ['reject', 'earliestAvailable'].includes(start.onHistoryGap));
    normalized[key] = key === 'recordedFrom' ? instant(start[key]) : start[key];
    normalized.onHistoryGap = start.onHistoryGap || 'reject';
  }
  demand(!sub.retired.includes(registrationId), 'REGISTRATION_RETIRED', 'Registration ID has been retired.', 409);
  const exists = sub.registrations.find(r => r.registrationId === registrationId);
  if (exists) {
    demand(!initial && exists.selection === selection && exists.start === canonical(normalized),
      'REGISTRATION_CONFLICT', 'Registration ID already in use.', 409);
    return view(exists);
  }
  let pos = state.events.length;
  let recordedFrom = null;
  if (start.mode === 'replay') {
    recordedFrom = normalized.recordedFrom;
    const index = state.events.findIndex(r => instant(r.event.recordedAt) >= recordedFrom);
    if (index >= 0) pos = index;
  } else if (start.mode === 'resume') {
    const cursor = state.cursors.find(c => c.cursor === start.cursor);
    demand(cursor, 'INVALID_CURSOR', 'Expected a consumption cursor issued by this mock.', 422);
    demand(cursor.owner === sub.owner, 'CURSOR_SCOPE_MISMATCH', 'Cursor is outside the authorized stream.', 409);
    demand(cursor.selection === selection, 'CURSOR_FILTER_MISMATCH', 'Cursor filter differs.', 409);
    pos = cursor.position;
    recordedFrom = cursor.recordedFrom;
  }
  const reg = { issuer: randomUUID(), owner: sub.owner, registrationId, filter, selection,
    start: canonical(normalized), recordedFrom, acknowledged: pos };
  reg.startCursor = reg.acknowledgedCursor = issue(state, reg, pos);
  sub.registrations.push(reg);
  return view(reg);
}

function acknowledge(state, sub, items) {
  demand(Array.isArray(items));
  // All changes are private to the transaction until the whole array succeeds.
  for (const item of items) {
    demand(shape(item, ['registrationId', 'cursor']) && string(item.registrationId) && string(item.cursor));
    const reg = sub.registrations.find(r => r.registrationId === item.registrationId);
    const issued = state.cursors.find(c => c.cursor === item.cursor);
    demand(reg && issued && issued.issuer === reg.issuer, 'INVALID_ACKNOWLEDGMENT', 'Cursor was not issued to this registration.', 422);
    if (issued.position > reg.acknowledged) {
      reg.acknowledged = issued.position;
      reg.acknowledgedCursor = issued.cursor;
    }
  }
}
function scan(state, reg, start, limit) {
  const filter = JSON.parse(reg.selection);
  let position = start;
  const deliveries = [];
  while (position < state.events.length && deliveries.length < limit) {
    const row = state.events[position++];
    if ((!reg.recordedFrom || instant(row.event.recordedAt) >= reg.recordedFrom) && matches(row, filter)) {
      deliveries.push({ registrationId: reg.registrationId, cursor: issue(state, reg, position), event: row.event });
    }
  }
  return { position, batch: { registrationId: reg.registrationId, deliveries, checkpointCursor: issue(state, reg, position) } };
}

const fields = {
  create: [[], ['registrations', 'displayName']], list: [[], []], register: [['registration'], []],
  unregister: [['registrationId'], []], delete: [[], []], stream: [[], []],
  sync: [[], ['acknowledgments', 'limit']], acknowledge: [['acknowledgments'], []]
};
function subscription(state, action, body, owner, streams) {
  const [required, optional] = fields[action];
  const identity = ['create', 'list'].includes(action) ? ['clientId'] : ['clientId', 'subscriptionId'];
  demand(shape(body, [...identity, ...required], optional) && identity.every(k => string(body[k])));
  if (action === 'create') {
    demand(!('displayName' in body) || string(body.displayName));
    demand(!('registrations' in body) || Array.isArray(body.registrations));
    const sub = { subscriptionId: randomUUID(), clientId: body.clientId, displayName: body.displayName,
      owner, registrations: [], retired: [] };
    for (const spec of body.registrations || []) register(state, sub, spec, true);
    state.subscriptions.push(sub);
    return describe(sub);
  }
  const owned = state.subscriptions.filter(s => s.owner === owner && s.clientId === body.clientId);
  if (action === 'list') return owned.map(describe);
  const sub = owned.find(s => s.subscriptionId === body.subscriptionId);
  demand(sub, 'NOT_FOUND', 'Subscription not found.', 404);
  switch (action) {
    case 'register': return register(state, sub, body.registration);
    case 'unregister': {
      demand(string(body.registrationId));
      const index = sub.registrations.findIndex(r => r.registrationId === body.registrationId);
      demand(index >= 0, 'NOT_FOUND', 'Registration not found.', 404);
      sub.registrations.splice(index, 1);
      sub.retired.push(body.registrationId);
      return null;
    }
    case 'delete':
      state.subscriptions.splice(state.subscriptions.indexOf(sub), 1);
      return null;
    case 'acknowledge':
      demand(Array.isArray(body.acknowledgments) && body.acknowledgments.length > 0);
      acknowledge(state, sub, body.acknowledgments);
      return null;
    case 'sync':
    case 'stream':
      demand(!streams.has(sub.subscriptionId), 'DELIVERY_CONFLICT', 'Another delivery operation is active.', 409);
      if (action === 'stream') return sub.subscriptionId;
      demand(!('limit' in body) || (Number.isInteger(body.limit) && body.limit > 0 && body.limit <= 1000));
      if ('acknowledgments' in body) acknowledge(state, sub, body.acknowledgments);
      return { registrations: sub.registrations.map(r => scan(state, r, r.acknowledged, body.limit ?? 100).batch) };
  }
}

module.exports = { subscription, scan, actions: Object.keys(fields) };
