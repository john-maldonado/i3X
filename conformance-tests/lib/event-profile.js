'use strict';

const { randomUUID } = require('node:crypto');
const { makeClient, buildAuthHeaders } = require('./client');
const event = require('./tests/industrial-events');

const id = 'industrial-events';
const version = '0.4.0';
const phase = 'Industrial Events v' + version;
const model = '2-information-model';
const hierarchy = '21-hierarchy-mounting-and-object-centric-discovery';
const history = '4-filtering-and-historical-query';
const subscriptions = '6-subscription-lifecycle-and-reliability';
const security = '7-security-and-error-handling';
const backendEvidence = [
  'Verify transaction ordering, response loss and durable acceptance across a database or provider restart.',
  'Exercise schema evolution and migration, immutable revisions, retention gaps and expiration with backend controls.',
  'Revoke authentication during delivery. For restricted policies, exercise mount visibility, operation permissions and pending deliveries after revocation.'
];

async function readHistory(ctx) {
  const page = await event.query(ctx.client, event.filter(ctx.source), { limit: 1 });
  event.check(Array.isArray(page?.events) && page.events.length === 0 &&
    typeof page.snapshotCursor === 'string' && page.snapshotCursor.length && page.historyCoverage === 'availableOnly',
  'An unbounded query for a fresh source requires an empty snapshot with availableOnly coverage.');
}

const checks = [
  { name: 'Event capability advertisement', section: '3-api-surface' },
  { name: 'Integer revisions and exact schema lookup', section: model, run: event.catalog },
  { name: 'Unbounded history and coverage', section: history, run: readHistory },
  { name: 'Hierarchy mounts, inheritance and canonical identities', section: hierarchy, feature: 'declarations', run: event.declarations },
  { name: 'Independent registration lifecycle and retries', section: subscriptions, writes: true, run: event.lifecycle },
  { name: 'Idempotent publication, validation and pinned retrieval', section: '5-publication', feature: 'publish', seed: true, run: event.publication },
  { name: 'Live activation, independent acknowledgments and redelivery', section: subscriptions, seed: true, run: event.live },
  { name: 'Historical snapshot pagination under concurrent publication', section: history, seed: true, run: event.history },
  { name: 'Inclusive replay from a recorded timestamp', section: subscriptions, feature: 'replay', seed: true, run: event.replay },
  { name: 'Resume after deletion with a canonical filter', section: subscriptions, feature: 'resume', seed: true, run: event.resume },
  { name: 'Payload filter parity across history and subscriptions', section: history, feature: 'payloadFilter', seed: true, run: ctx => event.filtered(ctx, false) },
  { name: 'History and subscription by mounted declaration identity', section: hierarchy, feature: 'declarations', seed: true, mounted: true, run: ctx => event.filtered(ctx, true) },
  { name: 'Multiplexed SSE delivery', section: subscriptions, feature: 'stream', seed: true, run: event.stream },
  { name: 'Subscription ownership across authenticated principals', section: security, auth: true, writes: true, run: ctx => event.isolation(ctx, false) },
  { name: 'Consumption cursor isolation across authenticated principals', section: security, feature: 'resume', auth: true, writes: true, run: ctx => event.isolation(ctx, true) }
];

const outcome = (status, message) => ({ status, message });
const unverified = message => outcome('unverified', message);

function advertisement(ctx) {
  if (!ctx.infoRes) return unverified('A successful /info response is required.');
  const info = ctx.infoRes.json?.result ?? ctx.infoRes.json;
  const caps = info?.capabilities;
  if (!caps || typeof caps !== 'object' || Array.isArray(caps)) return outcome('fail', 'Missing capabilities object in /info.');
  if (!Object.hasOwn(caps, 'events')) return outcome('omitted', 'This server does not advertise Industrial Events.');
  const ad = caps.events;
  if (typeof ad?.version !== 'string' || !ad.version) return outcome('fail', 'The event advertisement requires a version string.');
  if (ad.version !== version) return unverified('The advertised version differs from the selected v' + version + ' profile.');
  if (event.flags.some(f => typeof ad[f] !== 'boolean') ||
      Object.keys(ad).some(f => f !== 'version' && !event.flags.includes(f))) {
    return outcome('fail', 'The v0.4.0 advertisement must contain the six defined boolean capability flags.');
  }
  return { status: 'pass', capabilities: ad };
}

async function secondPrincipal(ctx) {
  const { auth, headers, timeoutMs, otherToken } = ctx.config;
  const primary = { ...headers, ...buildAuthHeaders(auth) };
  if (!otherToken || !Object.keys(primary).length ||
      Object.entries(primary).some(([k, v]) => k.toLowerCase() === 'authorization' && v === 'Bearer ' + otherToken)) {
    return unverified('Supply credentials for two distinct authenticated principals with access to the fixture.');
  }
  const baseUrl = ctx.client.base;
  const anonymous = makeClient({ baseUrl, timeoutMs });
  const probe = await anonymous.request('GET', '/eventtypes');
  if (![401, 403].includes(probe.status)) return unverified('Authenticated isolation needs a target that requires credentials on event data.');
  const other = makeClient({ baseUrl, timeoutMs, auth: { type: 'bearer', token: otherToken } });
  for (const account of [ctx.client, other]) {
    const probe = await account.request('GET', '/eventtypes');
    if (probe.status !== 200) return unverified('Both fixture accounts must be authenticated and permitted to read event types.');
  }
  return { other };
}

async function runEventProfile(ctx, emit, offset) {
  const results = [];
  const counts = { pass: 0, fail: 0, omitted: 0, unverified: 0, total: checks.length };
  const ad = advertisement(ctx);
  const caps = ad.capabilities;
  let accounts;
  let typesAvailable = true;
  let mountsAvailable = true;
  emit({ type: 'phase', name: phase });
  for (const [i, test] of checks.entries()) {
    const meta = { id: 'EVT-' + String(i + 1).padStart(2, '0'), name: test.name, phase,
      profile: id, feature: test.feature || null, level: test.feature ? 'MAY' : 'MUST',
      index: offset + i + 1, refTitle: 'Industrial Events v0.4 RFC', refUrl: event.rfc + '#' + test.section };
    const total = offset + checks.length;
    emit({ type: 'test:start', ...meta, total });
    const started = Date.now();
    let result;
    if (!test.run) result = { status: ad.status, message: ad.message || 'v0.4.0 capabilities validated.' };
    else if (!caps) result = ad.status === 'omitted' ? outcome('omitted', ad.message) : unverified('A valid v0.4.0 advertisement is required.');
    else if (test.feature && !caps[test.feature]) result = outcome('omitted', 'Optional capability ' + test.feature + ' is disabled.');
    else if (test.auth && !ctx.config.otherToken) result = unverified('Supply a second authenticated principal to verify isolation.');
    else if ((test.seed || test.writes) && (!ctx.config.eventWrites || ctx.config.includeWrites === false)) {
      result = unverified('Enable event writes on a disposable fixture server to exercise this behavior.');
    } else if (test.seed && !caps.publish) result = unverified('This check needs fixture event injection. API publication is disabled.');
    else if (test.seed && !typesAvailable) result = unverified('This check needs the BatchCompleted fixture revisions.');
    else if (test.mounted && !mountsAvailable) result = unverified('This check needs the declaration mount fixture.');
    else {
      try {
        if (test.auth) accounts ??= await secondPrincipal(ctx);
        if (test.auth && accounts.status) result = accounts;
        else {
          await test.run({ client: ctx.client, timeoutMs: ctx.config.timeoutMs, other: accounts?.other,
            source: 'conformance-' + randomUUID() });
          result = { status: 'pass' };
        }
      } catch (e) {
        result = outcome(e instanceof event.MissingFixture ? 'unverified' : 'fail', e.message);
        if (test.run === event.catalog) typesAvailable = false;
        if (test.run === event.declarations) mountsAvailable = false;
      }
    }
    const record = { ...meta, ...result, ms: Date.now() - started };
    results.push(record);
    counts[result.status]++;
    emit({ type: 'test:end', ...record, total });
  }
  let verdict = 'Portable checks passed';
  if (counts.fail) verdict = 'Checks failed';
  else if (ad.status === 'omitted') verdict = 'Not advertised';
  else if (counts.unverified) verdict = 'Partially verified';
  return { version, verdict, counts, results,
    omittedCapabilities: caps ? event.flags.filter(f => !caps[f]) : [],
    backendEvidence: backendEvidence.map(message => unverified(message)) };
}

module.exports = { id, runEventProfile, count: checks.length };
