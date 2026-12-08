// Copyright 2026 Alexander Alten (novatechflow), NovaTechflow (novatechflow.com).
// Licensed under the Apache License, Version 2.0 (the "License").

const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const path = require('node:path');
const { test } = require('node:test');
const vm = require('node:vm');
const appPath = path.join(__dirname, 'public/app.js');
const script = new vm.Script(readFileSync(appPath, 'utf8'), { filename: appPath });

function element() {
  const classes = new Set();
  return {
    hidden: true, children: [], listeners: {}, textContent: '', value: '', style: {},
    set innerHTML(value) { this.children.length = 0; },
    get innerHTML() { return ''; },
    classList: {
      add: (...names) => names.forEach(name => classes.add(name)),
      remove: (...names) => names.forEach(name => classes.delete(name)),
      contains: name => classes.has(name),
      toggle: (name, active) => active ? classes.add(name) : classes.delete(name),
    },
    addEventListener(name, fn) { this.listeners[name] = fn; },
    appendChild(child) { this.children.push(child); },
    querySelector() { return element(); },
    querySelectorAll() { return []; },
  };
}

function app(statusResponse, clusterResponse = () => ({ ok: true, json: async () => ({}) }), extras = {}) {
  const elements = new Map();
  const get = id => {
    if (!elements.has(id)) elements.set(id, Object.assign(element(), { id }));
    return elements.get(id);
  };
  const content = Array.from({ length: 8 }, element);
  const requests = [];
  const streams = [];
  const context = vm.createContext({
    Intl, console, setInterval: () => 1, clearInterval: () => {},
    document: {
      getElementById: get,
      querySelector: get,
      querySelectorAll: selector => selector === '.lfs-enabled-content' ? content : (extras.tabs || {})[selector] || [],
      createElement: element,
    },
    fetch: async url => {
      // Leave authentication bootstrap pending; these tests drive LFS lifecycle
      // explicitly and do not replace the application functions under test.
      if (url === '/ui/api/auth/config') return new Promise(() => {});
      requests.push(url);
      if (url === '/ui/api/lfs/status') return statusResponse();
      if (url === '/ui/api/status') return clusterResponse();
      if (url === '/ui/api/guard/clients' && extras.guardClients) return extras.guardClients();
      if (url === '/ui/api/guard' && extras.guard) return extras.guard();
      return { ok: true, json: async () => ({}) };
    },
    EventSource: class {
      constructor(url) { this.url = url; this.closed = false; streams.push(this); }
      close() { this.closed = true; }
    },
  });
  script.runInContext(context);
  return { context, requests, streams, get, content };
}

function status(enabled) {
  return { ok: true, status: 200, json: async () => ({ enabled }) };
}

function deferred() {
  let resolve, reject;
  const promise = new Promise((done, fail) => { resolve = done; reject = fail; });
  return { promise, resolve, reject };
}

async function assertNoDisabledRequests(page) {
  await page.context.fetchLfsTopics();
  await page.context.fetchLfsObjects();
  await page.context.fetchLfsOrphans();
  await page.context.fetchLfsS3Browse();
  page.context.startLfsEventsStream();
  assert.deepEqual(page.requests, ['/ui/api/lfs/status']);
  assert.equal(page.streams.length, 0);
  assert.ok(page.content.every(item => item.hidden));
}

test('disabled LFS requests only status, including refresh actions', async () => {
  const page = app(() => status(false));
  await page.context.startLfsConsole();
  assert.equal(page.get('lfs-status-text').textContent, 'LFS Disabled');
  await assertNoDisabledRequests(page);
  page.get('lfs-objects-refresh').listeners.click();
  page.get('lfs-events-filter').listeners.change();
  page.get('lfs-s3-refresh').listeners.click();
  await assertNoDisabledRequests(page);
});

test('enabled LFS starts data requests only after status resolves', async () => {
  const pending = deferred();
  const page = app(() => pending.promise);
  const started = page.context.startLfsConsole();
  await assertNoDisabledRequests(page);
  pending.resolve(status(true));
  await started;
  assert.deepEqual(page.requests, [
    '/ui/api/lfs/status', '/ui/api/lfs/topics', '/ui/api/lfs/objects?limit=50',
    '/ui/api/lfs/orphans', '/ui/api/lfs/s3/browse?prefix=&delimiter=/&max_keys=100',
  ]);
  assert.equal(page.streams.length, 1);
  assert.equal(page.streams[0].url, '/ui/api/lfs/events');
  assert.ok(page.content.every(item => !item.hidden));
  page.context.stopLfsConsole();
  assert.ok(page.streams[0].closed);
  assert.ok(page.content.every(item => item.hidden));
});

for (const stage of ['response', 'json']) {
  for (const stop of ['stopLfsConsole', 'showLogin']) {
    test(`late ${stage} cannot start LFS after ${stop}`, async () => {
      const pending = deferred();
      const jsonStarted = deferred();
      const page = app(() => stage === 'response' ? pending.promise : { ok: true, status: 200, json: () => { jsonStarted.resolve(); return pending.promise; } });
      const started = page.context.startLfsConsole();
      if (stage === 'json') await jsonStarted.promise;
      page.context[stop]();
      pending.resolve(stage === 'response' ? status(true) : { enabled: true });
      await started;
      await assertNoDisabledRequests(page);
    });
  }
}

for (const code of [401, 503, 500]) {
  test(`status ${code} never starts LFS data requests`, async () => {
    const page = app(() => ({ ok: false, status: code }));
    await page.context.startLfsConsole();
    await assertNoDisabledRequests(page);
  });
}

for (const failure of ['network', 'json']) {
  test(`${failure} failure never starts LFS data requests`, async () => {
    const page = app(() => {
      if (failure === 'network') throw new Error('offline');
      return { ok: true, status: 200, json: async () => { throw new Error('invalid JSON'); } };
    });
    await page.context.startLfsConsole();
    await assertNoDisabledRequests(page);
  });
}

test('a late error from an old stream cannot close its replacement', async () => {
  const page = app(() => status(true));
  await page.context.startLfsConsole();
  const old = page.streams[0];
  await page.context.startLfsConsole();
  const current = page.streams[1];
  assert.ok(old.closed);
  old.onerror();
  assert.equal(current.closed, false);
  current.onerror();
  assert.equal(current.closed, true);
});

test('logging out closes the active LFS stream', async () => {
  const page = app(() => status(true));
  await page.context.startLfsConsole();
  page.context.showLogin();
  assert.ok(page.streams[0].closed);
  assert.ok(page.content.every(item => item.hidden));
});

test('signing back in with LFS tab selected checks status again', async () => {
  const page = app(() => status(false));
  page.get('tab-lfs').classList.add('active');
  page.context.fetchStatus = () => {};
  page.context.startMetricsStream = () => {};
  await page.context.startConsole();
  await assertNoDisabledRequests(page);
});


test('late status failure cannot overwrite a newer disabled result', async () => {
  const pending = deferred();
  let calls = 0;
  const page = app(() => ++calls === 1 ? pending.promise : status(false));
  const old = page.context.startLfsConsole();
  await page.context.startLfsConsole();
  pending.reject(new Error('old request failed'));
  await old;
  assert.equal(page.get('lfs-status-text').textContent, 'LFS Disabled');
  assert.equal(page.streams.length, 0);
});

test('stream filters replace the stream and ignore stale callbacks', async () => {
  const page = app(() => status(true));
  const received = [];
  page.context.addLfsEvent = event => received.push(event);
  await page.context.startLfsConsole();
  const old = page.streams[0];
  page.context.startLfsEventsStream('upload_completed');
  const current = page.streams[1];
  assert.ok(old.closed);
  assert.equal(current.url, '/ui/api/lfs/events?types=upload_completed');
  old.onopen();
  old.onmessage({ data: '{"event_type":"old"}' });
  assert.equal(received.length, 0);
  current.onopen();
  assert.equal(page.get('lfs-events-status').textContent, 'Connected to event stream');
  current.onmessage({ data: 'keepalive' });
  current.onmessage({ data: '{"event_type":"upload_completed"}' });
  assert.equal(received.length, 1);
  assert.equal(received[0].event_type, 'upload_completed');
});


for (const source of ['lfs', 'cluster']) {
  for (const code of [401, 503]) {
    test(`${source} status ${code} distinguishes service failure from authentication`, async () => {
      const response = () => ({ ok: false, status: code });
      const page = app(source === 'lfs' ? response : () => status(true), response);
      page.context.showApp();
      page.context.startMetricsStream();
      if (source === 'cluster') {
        await page.context.startLfsConsole();
        await page.context.fetchStatus();
      } else {
        await page.context.startLfsConsole();
      }
      const expired = code === 401;
      assert.equal(page.get('app').classList.contains('screen-active'), !expired);
      assert.equal(page.get('login-screen').classList.contains('screen-active'), expired);
      assert.ok(page.streams.every(stream => stream.closed === expired));
      if (!expired) {
        if (source === 'lfs') {
          assert.equal(page.get('lfs-status-text').textContent, 'LFS unavailable');
          assert.deepEqual(page.requests, ['/ui/api/lfs/status']);
          assert.ok(page.content.every(item => item.hidden));
        } else {
          assert.equal(page.get('cluster-summary').textContent, 'Failed to load status: status 503');
        }
      }
    });
  }
}

test('etcd snapshot access shows n/a when the stream has no access value', () => {
  const page = app(() => status(false));
  page.context.startMetricsStream();
  const stream = page.streams[page.streams.length - 1];
  const access = page.get('etcd-snapshot-access');
  stream.onmessage({ data: JSON.stringify({ metrics: { etcd_snapshot_age_s: 10, etcd_snapshot_stale: 0, etcd_snapshot_access_ok: 0 } }) });
  assert.equal(access.textContent, 'FAIL');
  stream.onmessage({ data: JSON.stringify({ metrics: { etcd_snapshot_age_s: 10, etcd_snapshot_stale: 0 } }) });
  assert.equal(access.textContent, 'n/a');
  assert.equal(page.get('etcd-snapshot-age').textContent, '10');
  stream.onmessage({ data: JSON.stringify({ metrics: { etcd_snapshot_age_s: 10, etcd_snapshot_stale: 0, etcd_snapshot_access_ok: 1 } }) });
  assert.equal(access.textContent, 'OK');
  stream.onmessage({ data: JSON.stringify({ metrics: { etcd_snapshot_age_s: 0, etcd_snapshot_stale: 0, etcd_snapshot_last_success_ts: 1700000000 } }) });
  assert.equal(page.get('etcd-snapshot-age').textContent, '0');
});

test('missing metrics render n/a and a snapshot that never succeeded renders never', () => {
  const page = app(() => status(false));
  page.context.startMetricsStream();
  const stream = page.streams[page.streams.length - 1];
  stream.onmessage({ data: JSON.stringify({ timestamp: Date.parse('2026-11-20T12:00:00Z'), metrics_available: false, metrics: {} }) });
  for (const id of ['produce-rps', 'fetch-rps', 'live-s3-latency', 's3-error-rate', 'admin-requests', 'admin-errors', 'admin-latency', 'etcd-snapshot-age']) {
    assert.equal(page.get(id).textContent, 'n/a', id);
  }
  assert.match(page.get('metrics-status').textContent, /^Metrics unavailable /);

  stream.onmessage({ data: JSON.stringify({ metrics_available: false }) });
  assert.equal(page.get('metrics-status').textContent, 'Metrics unavailable');

  stream.onmessage({ data: JSON.stringify({ metrics: { produce_rps: 0, s3_error_rate: 0 } }) });
  assert.equal(page.get('produce-rps').textContent, '0');
  assert.equal(page.get('s3-error-rate').textContent, '0%');
  assert.equal(page.get('metrics-status').textContent, 'Live metrics');

  stream.onmessage({ data: JSON.stringify({
    timestamp: Date.parse('2026-11-20T12:00:00Z'),
    metrics_available: true,
    metrics: {
      etcd_snapshot_age_s: 0,
      etcd_snapshot_stale: 1,
      etcd_snapshot_access_ok: 1,
      etcd_snapshot_last_success_ts: 0,
      etcd_snapshot_last_schedule_ts: 1700000000,
    },
  }) });
  assert.equal(page.get('etcd-snapshot-age').textContent, 'never');
  assert.equal(page.get('etcd-snapshot-stale').textContent, 'YES');
  assert.equal(page.get('etcd-snapshot-access').textContent, 'OK');
  assert.equal(page.get('etcd-snapshot-last-success').textContent, 'n/a');
  assert.notEqual(page.get('etcd-snapshot-last-schedule').textContent, 'n/a');
  assert.match(page.get('metrics-status').textContent, /^Last update /);

  stream.onmessage({ data: JSON.stringify({
    timestamp: Date.parse('2026-11-20T12:00:00Z'),
    metrics_available: false,
    metrics: {
      etcd_snapshot_age_s: 60,
      etcd_snapshot_stale: 0,
      etcd_snapshot_access_ok: 1,
      etcd_snapshot_last_success_ts: 1700000000,
      etcd_snapshot_last_schedule_ts: 1700001000,
    },
  }) });
  assert.equal(page.get('produce-rps').textContent, 'n/a');
  assert.equal(page.get('etcd-snapshot-age').textContent, '60');
  assert.equal(page.get('etcd-snapshot-stale').textContent, 'NO');
  assert.equal(page.get('etcd-snapshot-access').textContent, 'OK');
  assert.match(page.get('metrics-status').textContent, /^Metrics unavailable /);

  page.context.setMetricValue(page.get('produce-rps'), Number.NaN);
  assert.equal(page.get('produce-rps').textContent, 'n/a');
  page.context.setMetricValue(null, 1);
});


const hoursAgo = hours => new Date(Date.now() - hours * 3600 * 1000).toISOString();

function walk(node, visit) {
  visit(node);
  (node.children || []).forEach(child => walk(child, visit));
}

function collect(node, predicate) {
  const found = [];
  walk(node, item => { if (predicate(item)) found.push(item); });
  return found;
}

function texts(node) {
  return collect(node, item => item.textContent).map(item => item.textContent);
}

function links(node) {
  return collect(node, item => item.href);
}

function guardState(state, overrides = {}) {
  const headlines = { off: 'Guard setting off', retained_policy: 'TLS policy retained', protected: 'Protected', on_no_policy: 'On, no policy', degraded: 'Degraded', at_risk: 'At risk', no_cluster: 'No cluster found' };
  return {
    available: true, guard_enabled: state !== 'off' && state !== 'retained_policy', state, headline: headlines[state], summary: `summary of ${state}`,
    since: hoursAgo(3), docs_url: 'https://github.com/KafScale/platform/blob/main/docs/x.md#fix', clusters: [], ...overrides,
  };
}

test('the guard duration reads in plain words', () => {
  const { context } = app(() => status(false));
  const now = Date.parse('2026-12-04T12:00:00Z');
  const at = seconds => new Date(now - seconds * 1000).toISOString();
  const cases = [[10, 'less than a minute'], [60, '1 minute'], [300, '5 minutes'], [3600, '1 hour'], [3 * 3600 + 5, '3 hours'], [86400, '1 day'], [2 * 86400 + 99, '2 days'], [-50, 'less than a minute']];
  for (const [seconds, want] of cases) assert.equal(context.formatGuardDuration(at(seconds), now), want);
  assert.equal(context.formatGuardDuration('', now), '');
  assert.equal(context.formatGuardDuration('not a date', now), '');
  assert.equal(context.formatGuardDuration(undefined), '');
  assert.match(context.formatGuardDuration(new Date(Date.now() - 7200 * 1000).toISOString()), /^2 hours$/);
});

for (const [state, fix] of [['off', 'Upgrade guide'], ['retained_policy', 'Upgrade guide'], ['on_no_policy', 'Upgrade guide'], ['degraded', 'How to fix'], ['at_risk', 'How to fix'], ['protected', null], ['no_cluster', null]]) {
  test(`the ${state} card shows its headline, how long it lasted and the right links`, () => {
    const page = app(() => status(false));
    const card = page.get('card');
    const guard = guardState(state, state === 'protected' || state === 'no_cluster' ? { docs_url: '' } : {});
    page.context.fillGuardCard(card, guard);
    assert.ok(card.classList.contains(`guard-${state}`));
    const shown = texts(card);
    assert.ok(shown.includes('Quantum guard'));
    assert.ok(shown.includes(guard.headline));
    assert.ok(shown.includes(guard.summary));
    assert.ok(shown.includes('This condition status has lasted 3 hours.'));
    const external = links(card).filter(link => link.target === '_blank');
    if (fix) {
      assert.deepEqual(external.map(link => link.textContent), [fix]);
      assert.equal(external[0].rel, 'noopener noreferrer');
      assert.equal(external[0].href, guard.docs_url);
    } else {
      assert.equal(external.length, 0);
    }
    const open = links(card).find(link => link.textContent === 'Open Guard overview');
    assert.equal(open.href, '#guard');
    assert.equal(open.target, undefined);
  });
}

test('the card has loading, unavailable and failed states and no lifetime without a time', () => {
  const page = app(() => status(false));
  const card = page.get('card');
  page.context.fillGuardCard(card, null);
  assert.ok(card.classList.contains('guard-unknown'));
  assert.ok(texts(card).includes('Loading'));
  page.context.fillGuardCard(card, { available: false, clusters: [] });
  assert.ok(texts(card).includes('Status unavailable'));
  assert.ok(texts(card).includes('The console has no access to the cluster status.'));
  assert.equal(card.children.length, 3);
  page.context.fillGuardCard(card, { available: false, failed: true, clusters: [] });
  assert.ok(texts(card).includes('The guard status could not be loaded.'));
  page.context.fillGuardCard(card, guardState('protected', { since: '', docs_url: '' }));
  assert.ok(!texts(card).some(text => text.startsWith('This condition status has lasted')));
});

test('the card names the worst cluster only when there are several', () => {
  const page = app(() => status(false));
  const card = page.get('card');
  page.context.fillGuardCard(card, guardState('at_risk', { cluster: 'tenant/demo', clusters: [{}, {}] }));
  assert.ok(texts(card).includes('Cluster tenant/demo'));
  page.context.fillGuardCard(card, guardState('at_risk', { cluster: 'tenant/demo', clusters: [{}] }));
  assert.ok(!texts(card).includes('Cluster tenant/demo'));
});

test('a documentation link must be https', () => {
  const page = app(() => status(false));
  for (const url of ['javascript:alert(1)', 'http://example.test/', '', undefined, 5]) {
    assert.equal(page.context.guardDocsLink('x', url), null);
  }
  const card = page.get('card');
  page.context.fillGuardCard(card, guardState('at_risk', { docs_url: 'javascript:alert(1)' }));
  assert.deepEqual(links(card).map(link => link.textContent), ['Open Guard overview']);
});

test('the card link opens the Guard tab', () => {
  const names = ['ops', 'guard', 'lfs'];
  const tabs = {
    '.tab-button': names.map(name => Object.assign(element(), { getAttribute: () => name })),
    '.tab-panel': names.map(name => Object.assign(element(), { id: `tab-${name}` })),
  };
  const page = app(() => status(false), undefined, { tabs });
  const card = page.get('card');
  page.context.fillGuardCard(card, guardState('degraded'));
  let prevented = false;
  links(card).find(link => link.textContent === 'Open Guard overview').listeners.click({ preventDefault: () => { prevented = true; } });
  assert.ok(prevented);
  assert.deepEqual(tabs['.tab-button'].map(button => button.classList.contains('active')), [false, true, false]);
  assert.deepEqual(tabs['.tab-panel'].map(panel => panel.classList.contains('active')), [false, true, false]);
  tabs['.tab-button'][2].listeners.click();
  assert.deepEqual(tabs['.tab-panel'].map(panel => panel.classList.contains('active')), [false, false, true]);
  assert.ok(page.requests.includes('/ui/api/lfs/status'));
});

const guardCheck = (severity, overrides = {}) => ({
  type: 'BrokerNamespaceIsolated', status: 'False', reason: 'ForwardingKeyHistoryFull', severity, summary: 'check summary',
  message: 'operator message', since: hoursAgo(5), docs_url: 'https://github.com/KafScale/platform/blob/main/docs/x.md#fix', ...overrides,
});

test('the Guard tab lists every cluster with its checks', () => {
  const page = app(() => status(false));
  const overview = page.get('guard-overview');
  const clusters = [
    { namespace: 'tenant', name: 'demo', state: 'at_risk', headline: 'At risk', summary: 'cluster summary', since: hoursAgo(5), docs_url: 'https://github.com/KafScale/platform/blob/main/docs/x.md', policy: { profile: 'hybrid-cnsa', require_pq: true, rejecting: false }, checks: [guardCheck('at_risk'), guardCheck('ok', { status: 'True', reason: 'ok', message: '', since: '', docs_url: '' })] },
    { namespace: 'tenant', name: 'plain', state: 'on_no_policy', headline: 'On, no policy', summary: 'no policy', policy: { profile: '', require_pq: false, rejecting: false }, checks: [] },
    { namespace: 'tenant', name: 'req', state: 'protected', headline: 'Protected', summary: 'fine', policy: { profile: '', require_pq: true, rejecting: false }, checks: [] },
    { namespace: 'tenant', name: 'old', state: 'protected', headline: 'Protected', summary: 'fine', policy: { profile: 'pq-strict', require_pq: false, rejecting: true }, checks: [] },
  ];
  page.context.renderGuardOverview(guardState('at_risk', { clusters }));
  const shown = texts(overview);
  for (const wanted of ['tenant/demo', 'cluster summary', 'Proxy policy: profile hybrid-cnsa, requirePQ on. Verified replicas are logging only; weak clients are accepted.', 'No proxy policy is configured in the cluster spec. Verified replicas are logging only; weak clients are accepted.', 'Proxy policy: requirePQ on. Verified replicas are logging only; weak clients are accepted.', 'Proxy policy: profile pq-strict. Verified replicas are rejecting clients without ML-KEM-1024.', 'BrokerNamespaceIsolated', 'False (ForwardingKeyHistoryFull)', 'check summary', 'operator message', 'Check', 'Status', 'Result']) {
    assert.ok(shown.includes(wanted), wanted);
  }
  assert.ok(shown.includes('This condition status has lasted 5 hours.'));
  const fixes = links(overview);
  assert.equal(fixes.length, 2);
  assert.ok(fixes.every(link => link.target === '_blank' && link.rel === 'noopener noreferrer'));
  assert.equal(collect(overview, node => String(node.className).includes('guard-check-at_risk')).length, 1);
  assert.equal(collect(overview, node => String(node.className).includes('guard-check-ok')).length, 1);
});

test('the Guard tab says when the guard is off, empty, loading or unavailable', () => {
  const page = app(() => status(false));
  const overview = page.get('guard-overview');
  const off = { namespace: 'tenant', name: 'demo', state: 'off', headline: 'Guard setting off', summary: 'not enabled', docs_url: 'https://github.com/KafScale/platform/blob/main/docs/upgrade.md', policy: {}, checks: [] };
  page.context.renderGuardOverview(guardState('off', { clusters: [off] }));
  assert.ok(texts(overview).includes('Guard setting is off. Retained policies may still apply.'));
  assert.ok(texts(overview).includes('tenant/demo'));
  assert.deepEqual(links(overview).map(link => link.textContent), ['Upgrade guide', 'Upgrade guide']);
  assert.ok(!texts(overview).includes('Check'));
  page.context.renderGuardOverview(guardState('off', { clusters: [], docs_url: '' }));
  assert.ok(texts(overview).includes('Guard setting is off. Retained policies may still apply.'));
  assert.ok(texts(overview).includes('No KafscaleCluster was found.'));
  assert.equal(links(overview).length, 0);
  page.context.renderGuardOverview(guardState('no_cluster', { clusters: [], docs_url: '', summary: 'No KafscaleCluster was found.' }));
  assert.ok(!texts(overview).includes('Guard setting is off. Retained policies may still apply.'));
  assert.ok(texts(overview).includes('No KafscaleCluster was found.'));
  assert.equal(links(overview).length, 0);
  page.context.renderGuardOverview(null);
  assert.deepEqual(texts(overview), ['Loading the guard status.']);
  page.context.renderGuardOverview({ available: false, clusters: [] });
  assert.match(texts(overview)[0], /^The console has no access to the cluster status/);
  page.context.renderGuardOverview({ available: false, failed: true, clusters: [] });
  assert.deepEqual(texts(overview), ['The guard status could not be loaded.']);
});

test('the Guard tab renders nothing when its container is absent', () => {
  const page = app(() => status(false));
  page.context.document.getElementById = () => null;
  page.context.renderGuardOverview(guardState('off'));
});

const clusterData = () => ({ ok: true, json: async () => ({ cluster: 'c', version: 'v', brokers: { ready: 1, desired: 1, nodes: [] }, s3: {}, etcd: {}, alerts: [], topics: [] }) });

test('a status refresh draws the Quantum guard card and then fills it from the guard API', async () => {
  const guard = guardState('degraded');
  const page = app(() => status(false), clusterData, { guard: () => ({ ok: true, status: 200, json: async () => guard }) });
  await page.context.fetchStatus();
  await new Promise(resolve => setImmediate(resolve));
  assert.ok(page.requests.includes('/ui/api/guard'));
  const cards = page.get('health-cards');
  const slot = cards.children[cards.children.length - 1];
  assert.equal(slot.id, 'guard-card');
  assert.ok(texts(slot).includes('Degraded'));
  assert.ok(texts(page.get('guard-overview')).includes('No KafscaleCluster was found.'));
  await page.context.fetchStatus();
  await new Promise(resolve => setImmediate(resolve));
  const again = cards.children[cards.children.length - 1];
  assert.ok(texts(again).includes('Degraded'));
});

async function refresh(page) {
  await page.context.fetchStatus();
  await new Promise(resolve => setImmediate(resolve));
  const cards = page.get('health-cards');
  return cards.children[cards.children.length - 1];
}

test('guard API failures show as unavailable and a 401 changes nothing', async () => {
  for (const [name, response] of [
    ['503', () => ({ ok: false, status: 503 })],
    ['network', () => { throw new Error('offline'); }],
    ['json', () => ({ ok: true, status: 200, json: async () => { throw new Error('bad json'); } })],
  ]) {
    const slot = await refresh(app(() => status(false), clusterData, { guard: response }));
    assert.ok(texts(slot).includes('Status unavailable'), name);
    assert.ok(texts(slot).includes('The guard status could not be loaded.'), name);
  }
  const page = app(() => status(false), clusterData, { guard: () => ({ ok: false, status: 401 }) });
  assert.ok(texts(await refresh(page)).includes('Loading'));
  assert.deepEqual(page.get('guard-overview').children, []);
});

test('a guard answer that arrives before any card exists is kept for the next refresh', async () => {
  const page = app(() => status(false), clusterData, { guard: () => ({ ok: true, status: 200, json: async () => guardState('protected', { docs_url: '' }) }) });
  await page.context.fetchGuard();
  assert.ok(texts(page.get('guard-overview')).includes('No KafscaleCluster was found.'));
  const cards = page.get('health-cards');
  await page.context.fetchStatus();
  assert.ok(texts(cards.children[cards.children.length - 1]).includes('Protected'));
});


test('Guard client list renders metadata as text and identifies unavailable replicas', async () => {
  const subject = '<img src=x onerror=alert(1)>';
  const page = app(() => status(false), undefined, { guardClients: () => ({ ok: true, status: 200, json: async () => ({ available: true, unavailable_proxies: ['px/proxy-b'], clients: [{ proxy: 'px/proxy-a', ip: '192.0.2.1', subject, listener: 'kafka', reason: 'not_strict_ready', groups: '[X25519]', rejected: false, count: 4, first_seen: '2026-12-05T10:00:00Z', last_seen: '2026-12-05T11:00:00Z' }] }) }) });
  await page.context.fetchGuardClients();
  const shown = texts(page.get('guard-clients'));
  for (const text of ['px/proxy-a', '192.0.2.1', subject, 'Accepted', '4', 'Some proxies could not be read: px/proxy-b']) assert.ok(shown.includes(text), text);
  assert.equal(collect(page.get('guard-clients'), node => node.tagName === 'img').length, 0);
});

test('Guard client list distinguishes unavailable from no recent clients', async () => {
  for (const code of [503, 502]) {
    const page = app(() => status(false), undefined, { guardClients: () => ({ ok: false, status: code }) });
    await page.context.fetchGuardClients();
    assert.deepEqual(texts(page.get('guard-clients')), ['Weak client list unavailable.']);
  }
});


test('Guard client filter separates strict readiness from classical certificates', () => {
  const page = app(() => status(false));
  const data = { available: true, proxies: [{ proxy: 'px/proxy-a', available: true, rejecting: false }], unavailable_proxies: [], clients: [
    { proxy: 'px/proxy-a', ip: '192.0.2.1', reason: 'not_strict_ready', listener: 'kafka', groups: '[SecP384r1MLKEM1024]', count: 1 },
    { proxy: 'px/proxy-a', ip: '192.0.2.2', reason: 'classical_cert', listener: 'kafka', count: 1 },
  ] };
  page.context.renderGuardClients(data);
  assert.ok(texts(page.get('guard-clients')).includes('192.0.2.1'));
  assert.ok(!texts(page.get('guard-clients')).includes('192.0.2.2'));
  assert.ok(texts(page.get('guard-clients')).includes('px/proxy-a: Logging only'));
  page.get('guard-client-reason').value = 'all';
  page.context.renderGuardClients(data);
  assert.ok(texts(page.get('guard-clients')).includes('192.0.2.2'));
});

test('Guard default filter shows rejected TLS 1.2 clients', () => {
  const page = app(() => status(false));
  const data = { available: true, unavailable_proxies: [], clients: [
    { proxy: 'px/proxy-a', ip: '192.0.2.3', reason: 'old_tls', listener: 'kafka', rejected: true, count: 1 },
    { proxy: 'px/proxy-a', ip: '192.0.2.4', reason: 'old_tls', listener: 'lfs_http', rejected: false, count: 1 },
  ] };
  page.context.renderGuardClients(data);
  const shown = texts(page.get('guard-clients'));
  for (const text of ['192.0.2.3', 'old_tls', 'Rejected']) assert.ok(shown.includes(text), text);
  assert.ok(!shown.includes('192.0.2.4'));
  page.get('guard-client-reason').value = 'old_tls';
  page.context.renderGuardClients(data);
  for (const ip of ['192.0.2.3', '192.0.2.4']) assert.ok(texts(page.get('guard-clients')).includes(ip));
  page.get('guard-client-reason').value = 'classical_cert';
  page.context.renderGuardClients(data);
  assert.ok(!texts(page.get('guard-clients')).includes('192.0.2.3'));
});

test('Desired strict profile alone cannot claim runtime rejection', () => {
  const page = app(() => status(false));
  assert.ok(page.context.guardPolicyText({ profile: 'pq-strict' }).includes('Replica runtime mode has not been verified.'));
});

test('Logout discards an in-flight client list containing personal data', async () => {
  const pending = deferred();
  const page = app(() => status(false), undefined, { guardClients: () => pending.promise });
  const load = page.context.fetchGuardClients();
  page.context.showLogin();
  pending.resolve({ ok: true, status: 200, json: async () => ({ available: true, clients: [{ ip: '192.0.2.9', reason: 'not_strict_ready' }], unavailable_proxies: [] }) });
  await load;
  assert.deepEqual(texts(page.get('guard-clients')), []);
});


test('Expired authentication clears a previously displayed client address', async () => {
  let authenticated = true;
  const page = app(() => status(false), undefined, { guardClients: () => authenticated ? { ok: true, status: 200, json: async () => ({ available: true, clients: [{ ip: '192.0.2.1', reason: 'not_strict_ready' }], unavailable_proxies: [] }) } : { ok: false, status: 401 } });
  await page.context.fetchGuardClients();
  assert.ok(texts(page.get('guard-clients')).includes('192.0.2.1'));
  authenticated = false;
  await page.context.fetchGuardClients();
  assert.deepEqual(texts(page.get('guard-clients')), []);
});

test('Guard identifies unverified namespaces without claiming a runtime mode', () => {
  const page = app(() => status(false));
  assert.equal(page.context.guardProxyModeText({ proxy: 'tenant/proxy', namespace_unverified: true, available: false }), 'tenant/proxy: Namespace isolation not verified');
});

test('Guard distinguishes isolation timeouts and read failures from unsafe permissions', () => {
  const page = app(() => status(false));
  assert.equal(page.context.guardProxyModeText({ proxy: 'tenant/proxy', isolation_check_failed: true, isolation_check_timed_out: true }), 'tenant/proxy: Namespace isolation check timed out');
  assert.equal(page.context.guardProxyModeText({ proxy: 'tenant/proxy', isolation_check_failed: true }), 'tenant/proxy: Namespace isolation check unavailable');
});

test('Guard exposes provisioning failures with the guard on or off', () => {
  for (const state of ['degraded', 'off']) {
    const page = app(() => status(false));
    const message = 'rolebindings is forbidden: <operator> needs permission';
    const check = guardCheck('degraded', { type: 'GuardClientAccessReady', reason: 'ProvisioningFailed', summary: 'Check the operator permissions.', message });
    page.context.renderGuardOverview(guardState(state, { clusters: [{ namespace: 'tenant', name: 'demo', state, headline: 'Client access needs attention', policy: {}, checks: [check] }] }));
    const shown = texts(page.get('guard-overview'));
    for (const value of ['GuardClientAccessReady', 'False (ProvisioningFailed)', message, 'Check the operator permissions.']) assert.ok(shown.includes(value), value);
    assert.equal(collect(page.get('guard-overview'), node => node.tagName === 'operator').length, 0);
  }
});

test('Guard identifies an owned replica whose template was not verified', () => {
  const page = app(() => status(false));
  assert.equal(page.context.guardProxyModeText({ proxy: 'px/proxy-b', available: false, template_unverified: true }), 'px/proxy-b: Owned Pod template not verified');
});

test('Guard exposes shared placement and its exception before operator conditions change', () => {
  for (const state of ['protected', 'off']) {
    const page = app(() => status(false));
    const cluster = { namespace: 'tenant', name: 'demo', state, headline: 'Guard', policy: {}, checks: [], proxy_namespace: 'tenant', allow_shared_namespace: true };
    page.context.renderGuardOverview(guardState(state, { clusters: [cluster] }));
    const shown = texts(page.get('guard-overview'));
    assert.ok(shown.includes('Configured proxy namespace: tenant (shared with cluster).'));
    assert.ok(shown.includes('Shared namespace exception enabled (allowSharedNamespace=true). Tenant workloads may share the proxy namespace.'));
    assert.equal(collect(page.get('guard-overview'), node => String(node.className).includes('guard-sharing-warning')).length, 1);
    cluster.proxy_namespace = 'tenant-proxy';
    page.context.renderGuardOverview(guardState(state, { clusters: [cluster] }));
    assert.ok(texts(page.get('guard-overview')).includes('Configured proxy namespace: tenant-proxy.'));
    assert.ok(texts(page.get('guard-overview')).some(value => value.includes('allowSharedNamespace=true')));
    cluster.allow_shared_namespace = false;
    page.context.renderGuardOverview(guardState(state, { clusters: [cluster] }));
    assert.ok(!texts(page.get('guard-overview')).some(value => value.includes('allowSharedNamespace=true')));
  }
});

test('retained TLS clusters omit an empty check table', () => {
  const page = app(() => status(false));
  const cluster = { namespace: 'tenant', name: 'demo', state: 'retained_policy', headline: 'TLS policy retained', summary: 'Retained enforcement', policy: {}, checks: [] };
  page.context.renderGuardOverview(guardState('retained_policy', { clusters: [cluster] }));
  assert.ok(texts(page.get('guard-overview')).includes('TLS policy retained'));
  assert.ok(!texts(page.get('guard-overview')).includes('Check'));
});
