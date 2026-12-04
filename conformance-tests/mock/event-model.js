'use strict';

const { isDeepStrictEqual } = require('node:util');
const { eventTypes, hierarchyMounting: mounts } = require('../industrial-events/fixtures.json');
const { validateSchema } = require('../lib/validators');

class EventError extends Error {
  constructor(status, code, detail) {
    super(detail);
    this.status = status;
    this.code = code;
  }
}
function demand(ok, code = 'INVALID_REQUEST', detail = 'Invalid request.', status = 400) {
  if (!ok) throw new EventError(status, code, detail);
}
const string = v => typeof v === 'string' && v.length > 0;
const object = v => v !== null && typeof v === 'object' && !Array.isArray(v);
const revision = v => Number.isInteger(v) && v >= 1 && v <= 2147483647;
function shape(v, required, optional = []) {
  return object(v) && required.every(k => Object.hasOwn(v, k)) &&
    Object.keys(v).every(k => required.includes(k) || optional.includes(k));
}
const typeRef = v => shape(v, ['elementId', 'version']) && string(v.elementId) && revision(v.version);
const compare = (a, b) => Buffer.compare(Buffer.from(a), Buffer.from(b));
function ordered(v) {
  if (Array.isArray(v)) return v.map(ordered);
  if (object(v)) return Object.fromEntries(Object.keys(v).sort().map(k => [k, ordered(v[k])]));
  return v;
}
const canonical = v => JSON.stringify(ordered(v));
const unique = vs => [...new Set(vs.map(canonical))].sort().map(s => JSON.parse(s));

// Preserve sub-millisecond precision while normalizing offsets. The keys
// compare lexically by instant, including fractions of different lengths.
function instant(value) {
  const parts = typeof value === 'string' && /^(\d{4}-\d\d-\d\d)[Tt](\d\d:\d\d:\d\d)(?:\.(\d+))?([Zz]|[+-]\d\d:\d\d)$/.exec(value);
  demand(parts && Number.isFinite(Date.parse(value)), 'INVALID_REQUEST', 'Expected an RFC 3339 timestamp.');
  const date = new Date(parts[1] + 'T00:00:00Z').toISOString().slice(0, 10);
  demand(date === parts[1] && parts[2].slice(0, 2) < '24');
  return new Date(parts[1] + 'T' + parts[2] + parts[4]).toISOString().split('.')[0] + '.' + (parts[3] || '').replace(/0+$/, '');
}

const selectors = ['namespaceUris', 'eventTypeIds', 'declarationIds', 'relatedElementIds',
  'sources', 'correlationIds', 'causationIds'];
function normalizeFilter(f) {
  const valid = condition => demand(condition, 'INVALID_FILTER', 'Invalid event filter.', 422);
  valid(shape(f, [], [...selectors, 'predicates', 'includeDerivedTypes', 'typeVersions']));
  const normalized = {};
  for (const k of selectors) {
    if (!Object.hasOwn(f, k)) continue;
    valid(Array.isArray(f[k]) && f[k].every(string));
    normalized[k] = unique(f[k]);
  }
  if ('typeVersions' in f) {
    valid(Array.isArray(f.typeVersions) && f.typeVersions.every(typeRef));
    normalized.typeVersions = unique(f.typeVersions);
  }
  valid(!('includeDerivedTypes' in f) || typeof f.includeDerivedTypes === 'boolean');
  normalized.includeDerivedTypes = f.includeDerivedTypes ?? false;
  valid(!('predicates' in f) || Array.isArray(f.predicates));
  normalized.predicates = unique((f.predicates || []).map(p => {
    valid(shape(p, ['path', 'operator', 'value']) && string(p.path) && p.path.startsWith('/payload/') && !/~(?![01])/.test(p.path));
    valid(['eq', 'ne', 'gt', 'gte', 'lt', 'lte', 'in', 'exists'].includes(p.operator));
    if (p.operator === 'exists') valid(typeof p.value === 'boolean');
    if (['gt', 'gte', 'lt', 'lte'].includes(p.operator)) valid(['number', 'string'].includes(typeof p.value));
    if (p.operator !== 'in') return p;
    valid(Array.isArray(p.value));
    return { ...p, value: unique(p.value) };
  }));
  return normalized;
}
function predicateMatches(event, { path, operator, value }) {
  let field = event;
  for (const raw of path.slice(1).split('/')) {
    const key = raw.replace(/~1/g, '/').replace(/~0/g, '~');
    if ((!object(field) && !Array.isArray(field)) || !Object.hasOwn(field, key) ||
        (Array.isArray(field) && !/^(0|[1-9]\d*)$/.test(key))) {
      field = undefined;
      break;
    }
    field = field[key];
  }
  if (operator === 'exists') return (field !== undefined) === value;
  if (field === undefined) return false;
  if (operator === 'eq') return isDeepStrictEqual(field, value);
  if (operator === 'ne') return !isDeepStrictEqual(field, value);
  if (operator === 'in') return value.some(v => isDeepStrictEqual(field, v));
  if (typeof field !== typeof value) return false;
  const cmp = typeof field === 'string' ? compare(field, value) : field - value;
  return { gt: cmp > 0, gte: cmp >= 0, lt: cmp < 0, lte: cmp <= 0 }[operator];
}
function matches(row, f) {
  const e = row.event;
  const values = { namespaceUris: [row.namespace], eventTypeIds: [e.eventType.elementId],
    declarationIds: [e.declarationId], relatedElementIds: row.related, sources: [e.source],
    correlationIds: [e.correlationId], causationIds: [e.causationId] };
  // The fixed mock catalog has two revisions of one type and no derived types.
  return selectors.every(k => !f[k] || values[k].some(v => f[k].includes(v))) &&
    (!f.typeVersions || f.typeVersions.some(t => isDeepStrictEqual(t, e.eventType))) &&
    f.predicates.every(p => predicateMatches(e, p));
}

function catalog(path, params) {
  const types = path === '/eventtypes';
  const allowed = types ? ['namespaceUri', 'elementId', 'version'] :
    ['relatedElementId', 'templateForTypeElementId', 'eventTypeId', 'declarationId', 'status'];
  for (const [key, value] of params) {
    demand(allowed.includes(key) && string(value) && params.getAll(key).length === 1);
    if (key === 'version') demand(/^\d+$/.test(value) && revision(Number(value)));
    if (key === 'status') demand(['active', 'retired'].includes(value));
  }
  return (types ? eventTypes : mounts.declarations).filter(row => [...params].every(([key, value]) => {
    if (key === 'relatedElementId') return row.references?.some(r => r.relationshipTypeElementId === 'DeclaredAt' && r.targetElementId === value);
    if (key === 'declarationId') return row.elementId === value;
    if (key === 'version') return row.version === Number(value);
    return row[key] === value;
  }));
}
function publish(state, input, objectIds) {
  demand(shape(input, ['eventId', 'source', 'eventType', 'occurredAt', 'payload'],
    ['declarationId', 'references', 'causationId', 'correlationId']));
  const { eventId, eventType, payload } = input;
  demand(string(eventId) && eventId === eventId.trim() && !/[/\x00-\x1f\x7f]/.test(eventId));
  demand(string(input.source) && ['declarationId', 'correlationId', 'causationId'].every(k => !(k in input) || string(input[k])));
  instant(input.occurredAt);
  demand(typeRef(eventType), 'INVALID_EVENT_TYPE', 'Invalid type reference.', 422);
  const existing = state.events.find(r => r.event.eventId === eventId);
  if (existing) {
    const { recordedAt, ...original } = existing.event;
    demand(isDeepStrictEqual(original, input), 'EVENT_ID_CONFLICT', 'Event ID already accepted with different content.', 409);
    return { eventId, recordedAt, duplicate: true };
  }
  const type = eventTypes.find(t => t.elementId === eventType.elementId && t.version === eventType.version);
  demand(type && !type.abstract, 'INVALID_EVENT_TYPE', 'Unknown or abstract event revision.', 422);
  demand(object(payload) && Object.keys(payload).every(k => Object.hasOwn(type.schema.properties, k)) &&
    !validateSchema(type.schema, payload).length, 'INVALID_SCHEMA', 'Payload does not match the pinned schema.', 422);
  const declaration = mounts.declarations.find(d => d.elementId === input.declarationId);
  if ('declarationId' in input) demand(declaration && !declaration.templateForTypeElementId && declaration.status === 'active' &&
    declaration.eventTypeId === type.elementId && declaration.supportedVersions.includes(type.version),
    'INVALID_DECLARATION', 'Invalid declaration for this occurrence.', 422);
  const refs = input.references === undefined ? [] : input.references;
  demand(Array.isArray(refs) && refs.every(r => shape(r, ['relationshipTypeElementId', 'targetElementId']) &&
    string(r.relationshipTypeElementId) && objectIds.has(r.targetElementId)));
  const related = [...new Set([...refs, ...(declaration?.references || []).filter(r => r.relationshipTypeElementId === 'DeclaredAt')].map(r => r.targetElementId))];
  const previous = state.events.at(-1)?.event.recordedAt;
  const recordedAt = new Date(Math.max(Date.now(), previous ? Date.parse(previous) : 0)).toISOString();
  state.events.push({ event: { ...input, recordedAt }, related, namespace: type.namespaceUri });
  return { eventId, recordedAt, duplicate: false };
}

module.exports = { EventError, demand, string, shape, canonical, compare, normalizeFilter, instant, matches, catalog, publish, mounts };
