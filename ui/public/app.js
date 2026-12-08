const metricFormatter = new Intl.NumberFormat('en-US', { minimumFractionDigits: 0, maximumFractionDigits: 1 });
let topicsCache = [];
let brokersCache = [];
let selectedTopicName = null;
let consoleStarted = false;
let metricsSource = null;
let statusInterval = null;
let brokersExpanded = false;
let guardCache = null;
let guardCardElement = null;

// LFS state
let lfsEventsSource = null;
let lfsCurrentPath = '';
let lfsTopicsCache = [];
let lfsEnabled = false;
let lfsGeneration = 0;

const loginScreen = document.getElementById('login-screen');
const appScreen = document.getElementById('app');
const loginForm = document.getElementById('login-form');
const loginMessage = document.getElementById('login-message');
const loginError = document.getElementById('login-error');
const loginSubmit = document.getElementById('login-submit');
const logoutButton = document.getElementById('logout-button');

async function fetchStatus() {
  const summary = document.getElementById('cluster-summary');
  try {
    const resp = await fetch('/ui/api/status');
    if (resp.status === 401) {
      showLogin('Session expired. Please sign in again.');
      return;
    }
    if (!resp.ok) throw new Error('status ' + resp.status);
    const data = await resp.json();
    summary.textContent = `${data.cluster} · version ${data.version} · brokers ${data.brokers.ready}/${data.brokers.desired}`;

    renderHealth(data);
    fetchGuard();

    topicsCache = data.topics || [];
    brokersCache = data.brokers?.nodes || [];
    renderTopics(topicsCache);
  } catch (err) {
    summary.textContent = `Failed to load status: ${err.message}`;
  }
}

function renderHealth(data) {
  const container = document.getElementById('health-cards');
  container.innerHTML = '';
  const cards = [
    { title: 'Brokers', value: `${data.brokers.ready}/${data.brokers.desired}` },
    { title: 'S3 State', value: (data.s3.state || 'unknown').toUpperCase() },
    { title: 'S3 Pressure', value: (data.s3.backpressure || 'unknown').toUpperCase() },
    { title: 'etcd', value: (data.etcd.state || 'unknown').toUpperCase() },
    { title: 'Alerts', value: `${(data.alerts || []).length} active` },
  ];
  cards.forEach(card => {
    const div = document.createElement('div');
    div.className = 'card';
    div.innerHTML = `<h3>${card.title}</h3><strong>${card.value}</strong>`;
    container.appendChild(div);
  });
  const guardSlot = document.createElement('div');
  guardSlot.id = 'guard-card';
  guardCardElement = guardSlot;
  fillGuardCard(guardSlot, guardCache);
  container.appendChild(guardSlot);

  renderBrokers(data.brokers.nodes || []);

  const alerts = document.getElementById('alerts');
  alerts.innerHTML = '';
  if (!data.alerts || data.alerts.length === 0) {
    const ok = document.createElement('p');
    ok.textContent = 'No active alerts';
    alerts.appendChild(ok);
  } else {
    data.alerts.forEach(alert => {
      const div = document.createElement('div');
      div.className = `alert ${alert.level}`;
      div.textContent = alert.message;
      alerts.appendChild(div);
    });
  }
}

const guardDurationUnits = [['day', 86400], ['hour', 3600], ['minute', 60]];
const guardFixLabels = { off: 'Upgrade guide', retained_policy: 'Upgrade guide', on_no_policy: 'Upgrade guide', degraded: 'How to fix', at_risk: 'How to fix' };

function formatGuardDuration(since, nowMs = Date.now()) {
  const start = Date.parse(since);
  if (!since || Number.isNaN(start)) return '';
  const seconds = Math.max(0, Math.floor((nowMs - start) / 1000));
  for (const [unit, size] of guardDurationUnits) {
    if (seconds >= size) {
      const count = Math.floor(seconds / size);
      return `${count} ${unit}${count === 1 ? '' : 's'}`;
    }
  }
  return 'less than a minute';
}

function guardElement(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function guardDocsLink(text, url) {
  if (typeof url !== 'string' || !url.startsWith('https://')) return null;
  const link = guardElement('a', 'guard-link', text);
  link.href = url;
  link.target = '_blank';
  link.rel = 'noopener noreferrer';
  return link;
}

function guardLifetime(since) {
  const lasted = formatGuardDuration(since);
  return lasted ? `This condition status has lasted ${lasted}.` : '';
}

function fillGuardCard(card, guard) {
  card.innerHTML = '';
  card.className = 'card guard-card';
  card.appendChild(guardElement('h3', '', 'Quantum guard'));
  if (!guard) {
    card.classList.add('guard-unknown');
    card.appendChild(guardElement('strong', 'guard-headline', 'Loading'));
    return;
  }
  if (!guard.available) {
    card.classList.add('guard-unknown');
    card.appendChild(guardElement('strong', 'guard-headline', 'Status unavailable'));
    card.appendChild(guardElement('p', 'guard-detail', guard.failed ? 'The guard status could not be loaded.' : 'The console has no access to the cluster status.'));
    return;
  }
  card.classList.add(`guard-${guard.state}`);
  card.appendChild(guardElement('strong', 'guard-headline', guard.headline));
  if (guard.clusters.length > 1 && guard.cluster) {
    card.appendChild(guardElement('p', 'guard-detail', `Cluster ${guard.cluster}`));
  }
  card.appendChild(guardElement('p', 'guard-detail', guard.summary));
  if (guard.clusters.length === 1) card.appendChild(guardElement('p', 'guard-detail', guardPolicyText(guard.clusters[0].policy)));
  (guard.proxies || []).forEach(proxy => card.appendChild(guardElement('p', 'guard-detail', guardProxyModeText(proxy))));
  const lifetime = guardLifetime(guard.since);
  if (lifetime) card.appendChild(guardElement('p', 'guard-detail', lifetime));
  const links = guardElement('p', 'guard-links');
  const label = guardFixLabels[guard.state];
  const fix = label && guardDocsLink(label, guard.docs_url);
  if (fix) links.appendChild(fix);
  const open = guardElement('a', 'guard-link', 'Open Guard overview');
  open.href = '#guard';
  open.addEventListener('click', event => {
    event.preventDefault();
    showTab('guard');
  });
  links.appendChild(open);
  card.appendChild(links);
}

function guardPolicyText(policy) {
  const parts = [];
  if (policy?.profile) parts.push(`profile ${policy.profile}`);
  if (policy?.require_pq) parts.push('requirePQ on');
  const configured = parts.length ? `Proxy policy: ${parts.join(', ')}.` : 'No proxy policy is configured in the cluster spec.';
  const mode = policy?.rejecting === true ? 'Verified replicas are rejecting clients without ML-KEM-1024.' : policy?.rejecting === false ? 'Verified replicas are logging only; weak clients are accepted.' : 'Replica runtime mode has not been verified.';
  return `${configured} ${mode}`;
}

function guardCheckRow(check) {
  const row = guardElement('tr', `guard-check guard-check-${check.severity}`);
  row.appendChild(guardElement('td', '', check.type));
  row.appendChild(guardElement('td', '', `${check.status} (${check.reason})`));
  const result = guardElement('td', '');
  result.appendChild(guardElement('span', '', check.summary));
  if (check.message) result.appendChild(guardElement('p', 'guard-message', check.message));
  const lifetime = guardLifetime(check.since);
  if (lifetime) result.appendChild(guardElement('p', 'guard-detail', lifetime));
  const fix = guardDocsLink('How to fix', check.docs_url);
  if (fix) result.appendChild(fix);
  row.appendChild(result);
  return row;
}

function guardClusterSection(cluster) {
  const section = guardElement('div', `guard-cluster guard-${cluster.state}`);
  section.appendChild(guardElement('h3', '', `${cluster.namespace}/${cluster.name}`));
  section.appendChild(guardElement('strong', 'guard-headline', cluster.headline));
  section.appendChild(guardElement('p', 'guard-detail', cluster.summary));
  if (cluster.proxy_namespace) {
    const placement = cluster.proxy_namespace === cluster.namespace ? `Configured proxy namespace: ${cluster.proxy_namespace} (shared with cluster).` : `Configured proxy namespace: ${cluster.proxy_namespace}.`;
    section.appendChild(guardElement('p', 'guard-detail', placement));
  }
  if (cluster.allow_shared_namespace) {
    section.appendChild(guardElement('p', 'guard-detail guard-sharing-warning', 'Shared namespace exception enabled (allowSharedNamespace=true). Tenant workloads may share the proxy namespace.'));
  }
  const lifetime = guardLifetime(cluster.since);
  if (lifetime) section.appendChild(guardElement('p', 'guard-detail', lifetime));
  const label = guardFixLabels[cluster.state];
  const fix = label && guardDocsLink(label, cluster.docs_url);
  if (fix) section.appendChild(fix);
  section.appendChild(guardElement('p', 'guard-detail', guardPolicyText(cluster.policy)));
  if (['off', 'retained_policy'].includes(cluster.state) && !cluster.checks.length) return section;
  const table = guardElement('table', 'guard-checks');
  const head = guardElement('tr', '');
  ['Check', 'Status', 'Result'].forEach(title => head.appendChild(guardElement('th', '', title)));
  table.appendChild(head);
  cluster.checks.forEach(check => table.appendChild(guardCheckRow(check)));
  section.appendChild(table);
  return section;
}

function renderGuardOverview(guard) {
  const container = document.getElementById('guard-overview');
  if (!container) return;
  container.innerHTML = '';
  if (!guard) {
    container.appendChild(guardElement('p', '', 'Loading the guard status.'));
    return;
  }
  if (!guard.available) {
    container.appendChild(guardElement('p', '', guard.failed ? 'The guard status could not be loaded.' : 'The console has no access to the cluster status. Run it in Kubernetes with the chart service account.'));
    return;
  }
  if (!guard.guard_enabled) {
    container.appendChild(guardElement('p', 'guard-detail', 'Guard setting is off. Retained policies may still apply.'));
    const link = guardDocsLink('Upgrade guide', guard.docs_url);
    if (link) container.appendChild(link);
  }
  if (guard.clusters.length === 0) {
    container.appendChild(guardElement('p', '', 'No KafscaleCluster was found.'));
    return;
  }
  guard.clusters.forEach(cluster => container.appendChild(guardClusterSection(cluster)));
}

async function fetchGuard() {
  try {
    const resp = await fetch('/ui/api/guard');
    if (resp.status === 401) return;
    if (!resp.ok) throw new Error('status ' + resp.status);
    guardCache = await resp.json();
  } catch (err) {
    guardCache = { available: false, failed: true, clusters: [] };
  }
  if (guardCardElement) fillGuardCard(guardCardElement, guardCache);
  renderGuardOverview(guardCache);
  fetchGuardClients();
}

function showTab(target) {
  document.querySelectorAll('.tab-button').forEach(btn => {
    btn.classList.toggle('active', btn.getAttribute('data-tab') === target);
  });
  document.querySelectorAll('.tab-panel').forEach(panel => {
    panel.classList.toggle('active', panel.id === `tab-${target}`);
  });
  if (target === 'lfs') {
    startLfsConsole();
  } else {
    stopLfsConsole();
  }
}

function brokerStateRank(state) {
  const normalized = normalizeBrokerState(state);
  switch (normalized) {
    case 'unavailable':
      return 3;
    case 'degraded':
      return 2;
    case 'healthy':
      return 1;
    default:
      return 0;
  }
}

function normalizeBrokerState(state) {
  if (!state) return 'unknown';
  const value = String(state).trim().toLowerCase();
  if (value === 'ready' || value === 'up' || value === 'ok') return 'healthy';
  return value;
}

function renderBrokerSummary(nodes) {
  const summary = document.getElementById('broker-summary');
  if (!summary) return;
  if (!nodes.length) {
    summary.textContent = 'No broker data';
    const wrap = document.getElementById('broker-table-wrap');
    if (wrap) {
      wrap.style.display = 'none';
    }
    return;
  }
  let cpuMax = 0;
  let memMax = 0;
  let cpuSum = 0;
  let memSum = 0;
  let cpuCount = 0;
  let memCount = 0;
  let healthy = 0;
  let degraded = 0;
  let unavailable = 0;
  nodes.forEach(node => {
    switch (normalizeBrokerState(node.state)) {
      case 'healthy':
        healthy++;
        break;
      case 'degraded':
        degraded++;
        break;
      case 'unavailable':
        unavailable++;
        break;
      default:
        break;
    }
    if (typeof node.cpu === 'number' && node.cpu > 0) {
      cpuSum += node.cpu;
      cpuCount++;
      if (node.cpu > cpuMax) cpuMax = node.cpu;
    }
    if (typeof node.memory === 'number' && node.memory > 0) {
      memSum += node.memory;
      memCount++;
      if (node.memory > memMax) memMax = node.memory;
    }
  });
  const cpuAvg = cpuCount ? Math.round((cpuSum / cpuCount) * 10) / 10 : null;
  const memAvg = memCount ? Math.round((memSum / memCount) * 10) / 10 : null;
  const cpuSummary = cpuCount ? `${cpuAvg}% avg · ${cpuMax}% max` : 'n/a';
  const memSummary = memCount ? `${memAvg} MB avg · ${memMax} MB max` : 'n/a';
  summary.innerHTML = `
    <div><span>State</span><strong>${healthy} healthy · ${degraded} degraded · ${unavailable} unavailable</strong></div>
    <div><span>CPU</span><strong>${cpuSummary}</strong></div>
    <div><span>Mem</span><strong>${memSummary}</strong></div>
  `;
}

function renderBrokers(nodes) {
  renderBrokerSummary(nodes);
  const table = document.getElementById('broker-table');
  const body = table ? table.querySelector('tbody') : null;
  const wrap = document.getElementById('broker-table-wrap');
  if (wrap) {
    wrap.style.display = brokersExpanded ? 'block' : 'none';
  }
  if (!body) return;
  body.innerHTML = '';
  if (!nodes.length) {
    body.innerHTML = '<tr><td colspan="5">No broker data</td></tr>';
    return;
  }
  const sortSelect = document.getElementById('broker-sort');
  const sortKey = sortSelect ? sortSelect.value : 'state';
  const sorted = [...nodes].sort((a, b) => {
    if (sortKey === 'cpu') return (b.cpu ?? 0) - (a.cpu ?? 0);
    if (sortKey === 'mem') return (b.memory ?? 0) - (a.memory ?? 0);
    if (sortKey === 'name') return String(a.name).localeCompare(String(b.name));
    return brokerStateRank(b.state) - brokerStateRank(a.state);
  });
  sorted.forEach(node => {
    const row = document.createElement('tr');
    const cpu = typeof node.cpu === 'number' && node.cpu > 0 ? `${node.cpu}%` : 'n/a';
    const mem = typeof node.memory === 'number' && node.memory > 0 ? `${node.memory} MB` : 'n/a';
    const backpressure = node.backpressure ? node.backpressure.toUpperCase() : 'UNKNOWN';
    const state = normalizeBrokerState(node.state);
    row.innerHTML = `
      <td><span class="status-dot ${state}"></span></td>
      <td>${node.name}</td>
      <td><span class="metric-pill">${cpu}</span></td>
      <td><span class="metric-pill">${mem}</span></td>
      <td>${backpressure}</td>
    `;
    body.appendChild(row);
  });
  const toggle = document.getElementById('broker-toggle');
  if (toggle) {
    toggle.textContent = brokersExpanded ? 'Hide brokers' : `Show brokers (${nodes.length})`;
  }
}

function startMetricsStream() {
  const produceEl = document.getElementById('produce-rps');
  const fetchEl = document.getElementById('fetch-rps');
  const latencyEl = document.getElementById('live-s3-latency');
  const errorRateEl = document.getElementById('s3-error-rate');
  const adminReqEl = document.getElementById('admin-requests');
  const adminErrEl = document.getElementById('admin-errors');
  const adminLatencyEl = document.getElementById('admin-latency');
  const snapshotAgeEl = document.getElementById('etcd-snapshot-age');
  const snapshotStaleEl = document.getElementById('etcd-snapshot-stale');
  const snapshotAccessEl = document.getElementById('etcd-snapshot-access');
  const snapshotLastSuccessEl = document.getElementById('etcd-snapshot-last-success');
  const snapshotLastScheduleEl = document.getElementById('etcd-snapshot-last-schedule');
  const status = document.getElementById('metrics-status');
  if (metricsSource) {
    metricsSource.close();
  }
  metricsSource = new EventSource('/ui/api/metrics');
  metricsSource.onmessage = event => {
    try {
      const payload = JSON.parse(event.data);
      const metrics = payload.metrics || {};
      setMetricValue(produceEl, metrics.produce_rps);
      setMetricValue(fetchEl, metrics.fetch_rps);
      setMetricValue(latencyEl, metrics.s3_latency_ms);
      setMetricValue(errorRateEl, metrics.s3_error_rate);
      setMetricValue(adminReqEl, metrics.admin_requests_total);
      setMetricValue(adminErrEl, metrics.admin_errors_total);
      setMetricValue(adminLatencyEl, metrics.admin_latency_ms_avg);
      setMetricValue(snapshotAgeEl, metrics.etcd_snapshot_age_s);
      setMetricValue(snapshotStaleEl, metrics.etcd_snapshot_stale);
      setMetricValue(snapshotAccessEl, metrics.etcd_snapshot_access_ok);
      setMetricValue(snapshotLastSuccessEl, metrics.etcd_snapshot_last_success_ts, 'timestamp');
      setMetricValue(snapshotLastScheduleEl, metrics.etcd_snapshot_last_schedule_ts, 'timestamp');
      setEtcdFallbacks(metrics);
      if (payload.timestamp) {
        const ts = new Date(payload.timestamp);
        const stamp = ts.toLocaleTimeString();
        status.textContent = payload.metrics_available === false ? `Metrics unavailable ${stamp}` : `Last update ${stamp}`;
      } else if (payload.metrics_available === false) {
        status.textContent = 'Metrics unavailable';
      } else {
        status.textContent = 'Live metrics';
      }
    } catch (err) {
      status.textContent = 'Metrics parse error';
    }
  };
  metricsSource.onerror = () => {
    status.textContent = 'Stream disconnected';
    metricsSource.close();
  };
}

function setEtcdFallbacks(metrics) {
  const ageEl = document.getElementById('etcd-snapshot-age');
  const staleEl = document.getElementById('etcd-snapshot-stale');
  const accessEl = document.getElementById('etcd-snapshot-access');
  const lastSuccessEl = document.getElementById('etcd-snapshot-last-success');
  const lastScheduleEl = document.getElementById('etcd-snapshot-last-schedule');
  if (!ageEl || !staleEl || !accessEl || !lastSuccessEl || !lastScheduleEl) return;
  if (typeof metrics.etcd_snapshot_age_s !== 'number') {
    ageEl.textContent = 'n/a';
    staleEl.textContent = 'n/a';
    accessEl.textContent = 'n/a';
    lastSuccessEl.textContent = 'n/a';
    lastScheduleEl.textContent = 'n/a';
    return;
  }
  if (typeof metrics.etcd_snapshot_access_ok !== 'number') {
    accessEl.textContent = 'n/a';
  }
  if (typeof metrics.etcd_snapshot_last_success_ts === 'number' && metrics.etcd_snapshot_last_success_ts <= 0) {
    ageEl.textContent = 'never';
  }
}

function setMetricValue(el, value, mode) {
  if (!el) return;
  if (typeof value !== 'number' || Number.isNaN(value)) {
    el.textContent = 'n/a';
    return;
  }
  if (el.id === 's3-error-rate') {
    el.textContent = `${metricFormatter.format(value * 100)}%`;
    return;
  }
  if (mode === 'timestamp') {
    if (value <= 0) {
      el.textContent = 'n/a';
      return;
    }
    el.textContent = new Date(value * 1000).toLocaleString();
    return;
  }
  if (el.id === 'etcd-snapshot-stale') {
    el.textContent = value >= 1 ? 'YES' : 'NO';
    return;
  }
  if (el.id === 'etcd-snapshot-access') {
    el.textContent = value >= 1 ? 'OK' : 'FAIL';
    return;
  }
  el.textContent = metricFormatter.format(value);
}

function renderTopics(topics) {
  const tableBody = document.querySelector('#topic-table tbody');
  tableBody.innerHTML = '';
  if (!topics.length) {
    tableBody.innerHTML = '<tr><td colspan="3">No topics</td></tr>';
    renderTopicDetail(null);
    return;
  }
  if (!selectedTopicName || !topics.some(t => t.name === selectedTopicName)) {
    selectedTopicName = topics[0].name;
  }
  topics.forEach(topic => {
    const row = document.createElement('tr');
    row.dataset.topic = topic.name;
    row.innerHTML = `<td>${topic.name}</td><td>${topic.partitions}</td><td>${topic.state}</td>`;
    if (topic.name === selectedTopicName) {
      row.classList.add('selected');
    }
    row.addEventListener('click', () => {
      selectedTopicName = topic.name;
      updateTopicSelection();
      renderTopicDetail(topic);
    });
    tableBody.appendChild(row);
  });
  const selected = topics.find(t => t.name === selectedTopicName) || null;
  renderTopicDetail(selected);
}

function updateTopicSelection() {
  document.querySelectorAll('#topic-table tbody tr').forEach(row => {
    if (row.dataset.topic === selectedTopicName) {
      row.classList.add('selected');
    } else {
      row.classList.remove('selected');
    }
  });
}

function renderTopicDetail(topic) {
  const panel = document.getElementById('topic-detail');
  if (!panel) return;
  if (!topic) {
    panel.innerHTML = '<p>Select a topic to inspect partition layout.</p>';
    return;
  }
  const partitions = topic.partitions_details || [];
  const header = `
    <div class="topic-header">
      <h3>${topic.name}</h3>
      <p>${topic.partitions} partitions · State ${topic.state.toUpperCase()}</p>
    </div>
  `;
  if (!partitions.length) {
    panel.innerHTML = header + '<p>No partition metadata reported.</p>';
    return;
  }
  const rows = partitions.map(part => `
    <tr>
      <td>${part.id}</td>
      <td>${part.leader}</td>
      <td>${part.replicas}</td>
      <td>${part.isr}</td>
    </tr>
  `).join('');
  panel.innerHTML = `
    ${header}
    <table class="detail-table">
      <thead>
        <tr><th>Partition</th><th>Leader</th><th>Replicas</th><th>ISR</th></tr>
      </thead>
      <tbody>${rows}</tbody>
    </table>
  `;
}

function showLogin(message) {
  guardClientsRequest++;
  guardClientsData = null;
  const guardClients = document.getElementById('guard-clients');
  if (guardClients) guardClients.innerHTML = '';

  consoleStarted = false;
  stopLfsConsole();
  clearLoginAlerts();
  loginScreen.classList.add('screen-active');
  appScreen.classList.remove('screen-active');
  if (metricsSource) {
    metricsSource.close();
    metricsSource = null;
  }
  if (statusInterval) {
    clearInterval(statusInterval);
    statusInterval = null;
  }
  if (message) {
    loginMessage.textContent = message;
    loginMessage.classList.add('show');
  }
}

function showLoginError(message) {
  if (!message) return;
  loginError.textContent = message;
  loginError.classList.add('show');
}

function clearLoginAlerts() {
  loginError.textContent = '';
  loginError.classList.remove('show');
  loginMessage.classList.remove('show');
}

function showApp() {
  loginScreen.classList.remove('screen-active');
  appScreen.classList.add('screen-active');
}

async function fetchAuthConfig() {
  try {
    const resp = await fetch('/ui/api/auth/config');
    if (!resp.ok) {
      return { enabled: false, message: 'Unable to load auth configuration.' };
    }
    return await resp.json();
  } catch (err) {
    return { enabled: false, message: 'Unable to reach auth service.' };
  }
}

async function fetchSession() {
  try {
    const resp = await fetch('/ui/api/auth/session');
    if (!resp.ok) return { authenticated: false };
    return await resp.json();
  } catch (err) {
    return { authenticated: false };
  }
}

async function startConsole() {
  if (consoleStarted) return;
  consoleStarted = true;
  fetchStatus();
  startMetricsStream();
  statusInterval = setInterval(fetchStatus, 10000);
  if (document.getElementById('tab-lfs')?.classList.contains('active')) {
    await startLfsConsole();
  }
}

async function initAuth() {
  const config = await fetchAuthConfig();
  if (!config.enabled) {
    showLogin(config.message || 'UI access is disabled until credentials are set.');
    if (loginSubmit) {
      loginSubmit.disabled = true;
    }
    if (loginForm) {
      loginForm.querySelectorAll('input').forEach(input => {
        input.disabled = true;
      });
    }
    return;
  }
  const session = await fetchSession();
  if (session.authenticated) {
    showApp();
    startConsole();
    return;
  }
  showLogin();
}

const brokerSort = document.getElementById('broker-sort');
if (brokerSort) {
  brokerSort.addEventListener('change', () => {
    if (brokersExpanded) {
      renderBrokers(brokersCache);
    }
  });
}

const brokerToggle = document.getElementById('broker-toggle');
if (brokerToggle) {
  brokerToggle.addEventListener('click', () => {
    if (!brokersExpanded) {
      brokersExpanded = true;
    } else {
      brokersExpanded = false;
    }
    renderBrokers(brokersCache);
  });
}

if (loginForm) {
  loginForm.addEventListener('submit', async event => {
    event.preventDefault();
    clearLoginAlerts();
    if (!loginSubmit) return;
    loginSubmit.disabled = true;
    loginSubmit.textContent = 'Signing in…';
    const username = document.getElementById('login-username').value.trim();
    const password = document.getElementById('login-password').value;
    try {
      const resp = await fetch('/ui/api/auth/login', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ username, password }),
      });
      if (!resp.ok) {
        if (resp.status === 503) {
          showLogin('UI access is disabled until credentials are set.');
        } else {
          showLoginError('Invalid username or password.');
        }
        return;
      }
      const data = await resp.json();
      if (data.authenticated) {
        showApp();
        startConsole();
      } else {
        showLoginError(data.message || 'Login failed.');
      }
    } catch (err) {
      showLoginError('Login failed. Please try again.');
    } finally {
      loginSubmit.disabled = false;
      loginSubmit.textContent = 'Enter Console';
    }
  });
}

if (logoutButton) {
  logoutButton.addEventListener('click', async () => {
    try {
      await fetch('/ui/api/auth/logout', { method: 'POST' });
    } catch (err) {
      // Ignore logout network errors and force local state.
    }
    showLogin('Signed out. Please sign in again.');
  });
}

// LFS Dashboard Functions
function formatBytes(bytes) {
  if (bytes === 0) return '0 B';
  const k = 1024;
  const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return parseFloat((bytes / Math.pow(k, i)).toFixed(2)) + ' ' + sizes[i];
}

function formatRelativeTime(timestamp) {
  if (!timestamp) return '-';
  const date = new Date(timestamp);
  const now = new Date();
  const diff = now - date;
  if (diff < 60000) return 'just now';
  if (diff < 3600000) return `${Math.floor(diff / 60000)}m ago`;
  if (diff < 86400000) return `${Math.floor(diff / 3600000)}h ago`;
  return date.toLocaleDateString();
}

async function fetchLfsStatus(generation = lfsGeneration) {
  try {
    const resp = await fetch('/ui/api/lfs/status');
    if (generation !== lfsGeneration) return false;
    if (resp.status === 401) {
      showLogin('Session expired. Please sign in again.');
      return false;
    }
    if (!resp.ok) {
      updateLfsStatusIndicator(false, 'LFS unavailable');
      return false;
    }
    const data = await resp.json();
    if (generation !== lfsGeneration) return false;
    renderLfsStatus(data);
    return data.enabled === true;
  } catch (err) {
    if (generation === lfsGeneration) {
      updateLfsStatusIndicator(false, `Error: ${err.message}`);
    }
    return false;
  }
}

function setLfsEnabled(enabled) {
  lfsEnabled = enabled;
  document.querySelectorAll('.lfs-enabled-content').forEach(element => {
    element.hidden = !enabled;
  });
}

function updateLfsStatusIndicator(enabled, message) {
  const indicator = document.getElementById('lfs-status-indicator');
  const text = document.getElementById('lfs-status-text');
  const dot = indicator ? indicator.querySelector('.status-dot') : null;
  if (dot) {
    dot.classList.remove('healthy', 'degraded', 'unavailable');
    dot.classList.add(enabled ? 'healthy' : 'unavailable');
  }
  if (text) {
    text.textContent = message || (enabled ? 'LFS Enabled' : 'LFS Disabled');
  }
}

function updateLfsConsumerIndicator(connected, message) {
  const indicator = document.getElementById('lfs-consumer-indicator');
  const text = document.getElementById('lfs-consumer-text');
  const dot = indicator ? indicator.querySelector('.status-dot') : null;
  if (dot) {
    dot.classList.remove('healthy', 'degraded', 'unavailable');
    dot.classList.add(connected ? 'healthy' : 'unavailable');
  }
  if (text) {
    text.textContent = message || (connected ? 'LFS connection: connected' : 'LFS connection: disconnected');
  }
}

function renderLfsStatus(data) {
  updateLfsStatusIndicator(data.enabled, data.enabled ? 'LFS Enabled' : 'LFS Disabled');
  if (data.consumer_status) {
    const status = data.consumer_status;
    const message = status.connected
      ? `LFS connection: connected (last poll ${formatRelativeTime(status.last_poll_at)})`
      : `LFS connection: disconnected${status.last_error ? `: ${status.last_error}` : ''}`;
    updateLfsConsumerIndicator(Boolean(status.connected), message);
  } else {
    updateLfsConsumerIndicator(false, 'Tracker consumer unavailable');
  }

  const stats = data.stats || {};
  document.getElementById('lfs-total-objects').textContent = metricFormatter.format(stats.total_objects || 0);
  document.getElementById('lfs-total-storage').textContent = formatBytes(stats.total_bytes || 0);
  document.getElementById('lfs-uploads-24h').textContent = metricFormatter.format(stats.uploads_24h || 0);
  document.getElementById('lfs-downloads-24h').textContent = metricFormatter.format(stats.downloads_24h || 0);
  document.getElementById('lfs-errors-24h').textContent = metricFormatter.format(stats.errors_24h || 0);
  document.getElementById('lfs-orphans-count').textContent = metricFormatter.format(stats.orphans_pending || 0);

  document.getElementById('lfs-s3-bucket').textContent = data.s3_bucket || '-';
  document.getElementById('lfs-tracker-topic').textContent = data.tracker_topic || '-';

  // Update topic filter dropdown
  const topicFilter = document.getElementById('lfs-objects-topic-filter');
  if (topicFilter && data.topics_with_lfs) {
    lfsTopicsCache = data.topics_with_lfs;
    topicFilter.innerHTML = '<option value="">All Topics</option>';
    data.topics_with_lfs.forEach(topic => {
      const option = document.createElement('option');
      option.value = topic;
      option.textContent = topic;
      topicFilter.appendChild(option);
    });
  }
}

async function fetchLfsTopics() {
  if (!lfsEnabled) return;
  try {
    const resp = await fetch('/ui/api/lfs/topics');
    if (!resp.ok) return;
    const data = await resp.json();
    renderLfsTopics(data.topics || []);
  } catch (err) {
    console.error('Failed to fetch LFS topics:', err);
  }
}

function renderLfsTopics(topics) {
  const grid = document.getElementById('lfs-topics-grid');
  if (!grid) return;
  grid.innerHTML = '';

  if (!topics.length) {
    grid.innerHTML = '<p class="muted">No topics with LFS data yet.</p>';
    return;
  }

  topics.forEach(topic => {
    const card = document.createElement('div');
    card.className = 'lfs-topic-card';
    const statusDot = topic.has_lfs ? '<span class="lfs-topic-indicator" title="LFS data present"></span>' : '<span class="lfs-topic-indicator muted" title="No LFS data"></span>';
    card.innerHTML = `
      <h4>${statusDot}${topic.name}</h4>
      <div class="lfs-topic-stats">
        <div><span>Objects</span><strong>${metricFormatter.format(topic.object_count || 0)}</strong></div>
        <div><span>Size</span><strong>${formatBytes(topic.total_bytes || 0)}</strong></div>
        <div><span>Uploads (24h)</span><strong>${topic.uploads_24h || 0}</strong></div>
        <div><span>Downloads (24h)</span><strong>${topic.downloads_24h || 0}</strong></div>
        <div><span>Errors (24h)</span><strong>${topic.errors_24h || 0}</strong></div>
        <div><span>Last Event</span><strong>${formatRelativeTime(topic.last_event)}</strong></div>
      </div>
    `;
    grid.appendChild(card);
  });
}

async function fetchLfsObjects(topic = '') {
  if (!lfsEnabled) return;
  const status = document.getElementById('lfs-objects-status');
  if (status) status.textContent = 'Loading objects...';

  try {
    const url = topic ? `/ui/api/lfs/objects?topic=${encodeURIComponent(topic)}&limit=50` : '/ui/api/lfs/objects?limit=50';
    const resp = await fetch(url);
    if (!resp.ok) {
      if (status) status.textContent = 'Failed to load objects';
      return;
    }
    const data = await resp.json();
    renderLfsObjects(data.objects || [], data.total_count || 0);
  } catch (err) {
    if (status) status.textContent = `Error: ${err.message}`;
  }
}

function renderLfsObjects(objects, totalCount) {
  const tbody = document.querySelector('#lfs-objects-table tbody');
  const status = document.getElementById('lfs-objects-status');

  if (!tbody) return;
  tbody.innerHTML = '';

  if (!objects.length) {
    tbody.innerHTML = '<tr><td colspan="5">No objects found</td></tr>';
    if (status) status.textContent = 'No objects found';
    return;
  }

  objects.forEach(obj => {
    const row = document.createElement('tr');
    const shortKey = obj.s3_key ? obj.s3_key.split('/').pop() : '-';
    row.innerHTML = `
      <td title="${obj.s3_key || ''}">${shortKey}</td>
      <td>${obj.topic || '-'}</td>
      <td>${formatBytes(obj.size || 0)}</td>
      <td>${formatRelativeTime(obj.created_at)}</td>
      <td>
        <button class="ghost-button lfs-presign-btn" data-key="${obj.s3_key || ''}">Download</button>
      </td>
    `;
    tbody.appendChild(row);
  });

  if (status) status.textContent = `Showing ${objects.length} of ${totalCount} objects`;

  // Add click handlers for presign buttons
  tbody.querySelectorAll('.lfs-presign-btn').forEach(btn => {
    btn.addEventListener('click', async () => {
      const key = btn.dataset.key;
      if (!key) return;
      try {
        const resp = await fetch('/ui/api/lfs/s3/presign', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ s3_key: key, ttl_seconds: 300 })
        });
        if (!resp.ok) {
          alert('Failed to generate download URL');
          return;
        }
        const data = await resp.json();
        if (data.url) {
          window.open(data.url, '_blank');
        }
      } catch (err) {
        alert(`Error: ${err.message}`);
      }
    });
  });
}

function startLfsEventsStream(filter = '') {
  if (!lfsEnabled) return;
  const status = document.getElementById('lfs-events-status');

  if (lfsEventsSource) {
    lfsEventsSource.close();
  }

  const url = filter ? `/ui/api/lfs/events?types=${encodeURIComponent(filter)}` : '/ui/api/lfs/events';
  const source = new EventSource(url);
  lfsEventsSource = source;

  source.onopen = () => {
    if (lfsEventsSource !== source) return;
    if (status) status.textContent = 'Connected to event stream';
  };

  source.onmessage = event => {
    if (lfsEventsSource !== source) return;
    try {
      const data = JSON.parse(event.data);
      addLfsEvent(data);
    } catch (err) {
      // Ignore parse errors for keepalive messages.
    }
  };

  source.onerror = () => {
    if (lfsEventsSource !== source) return;
    if (status) status.textContent = 'Event stream disconnected';
    source.close();
    lfsEventsSource = null;
  };
}

function addLfsEvent(event) {
  const list = document.getElementById('lfs-events-list');
  if (!list) return;

  const item = document.createElement('div');
  item.className = `lfs-event-item lfs-event-${event.event_type || 'unknown'}`;

  const typeLabels = {
    'upload_started': 'Upload Started',
    'upload_completed': 'Upload Complete',
    'upload_failed': 'Upload Failed',
    'download_requested': 'Download Requested',
    'download_completed': 'Download Complete',
    'orphan_detected': 'Orphan Detected'
  };

  const label = typeLabels[event.event_type] || event.event_type;
  const time = event.timestamp ? new Date(event.timestamp).toLocaleTimeString() : '';

  item.innerHTML = `
    <span class="lfs-event-type">${label}</span>
    <span class="lfs-event-topic">${event.topic || '-'}</span>
    <span class="lfs-event-detail">${event.s3_key ? event.s3_key.split('/').pop() : '-'}</span>
    <span class="lfs-event-time">${time}</span>
  `;

  // Keep only last 100 events
  if (list.children.length >= 100) {
    list.removeChild(list.lastChild);
  }

  list.insertBefore(item, list.firstChild);
}

function clearLfsEvents() {
  const list = document.getElementById('lfs-events-list');
  if (list) list.innerHTML = '';
}

async function fetchLfsOrphans() {
  if (!lfsEnabled) return;
  try {
    const resp = await fetch('/ui/api/lfs/orphans');
    if (!resp.ok) return;
    const data = await resp.json();
    renderLfsOrphans(data.orphans || [], data.total_size || 0);
  } catch (err) {
    console.error('Failed to fetch LFS orphans:', err);
  }
}

function renderLfsOrphans(orphans, totalSize) {
  const summary = document.getElementById('lfs-orphans-summary');
  const tbody = document.querySelector('#lfs-orphans-table tbody');

  if (summary) {
    if (orphans.length === 0) {
      summary.innerHTML = '<p class="lfs-orphans-ok">No orphaned objects detected.</p>';
    } else {
      summary.innerHTML = `<p class="lfs-orphans-warning">${orphans.length} orphaned objects (${formatBytes(totalSize)} total)</p>`;
    }
  }

  if (!tbody) return;
  tbody.innerHTML = '';

  if (!orphans.length) {
    tbody.innerHTML = '<tr><td colspan="4">No orphans detected</td></tr>';
    return;
  }

  orphans.forEach(orphan => {
    const row = document.createElement('tr');
    const shortKey = orphan.s3_key ? orphan.s3_key.split('/').pop() : '-';
    row.innerHTML = `
      <td title="${orphan.s3_key || ''}">${shortKey}</td>
      <td>${orphan.topic || '-'}</td>
      <td>${formatRelativeTime(orphan.detected_at)}</td>
      <td>${orphan.reason || '-'}</td>
    `;
    tbody.appendChild(row);
  });
}

async function fetchLfsS3Browse(prefix = '') {
  if (!lfsEnabled) return;
  const status = document.getElementById('lfs-s3-status');
  const pathEl = document.getElementById('lfs-s3-path');

  lfsCurrentPath = prefix;
  if (pathEl) pathEl.textContent = '/' + prefix;
  if (status) status.textContent = 'Loading...';

  try {
    const url = `/ui/api/lfs/s3/browse?prefix=${encodeURIComponent(prefix)}&delimiter=/&max_keys=100`;
    const resp = await fetch(url);
    if (!resp.ok) {
      if (status) status.textContent = 'Failed to browse S3';
      return;
    }
    const data = await resp.json();
    renderLfsS3Browser(data.common_prefixes || [], data.objects || [], data.is_truncated);
  } catch (err) {
    if (status) status.textContent = `Error: ${err.message}`;
  }
}

function renderLfsS3Browser(prefixes, objects, isTruncated) {
  const tbody = document.querySelector('#lfs-s3-table tbody');
  const status = document.getElementById('lfs-s3-status');

  if (!tbody) return;
  tbody.innerHTML = '';

  // Render directories (prefixes)
  prefixes.forEach(prefix => {
    const row = document.createElement('tr');
    row.className = 'lfs-s3-dir';
    const name = prefix.replace(lfsCurrentPath, '').replace(/\/$/, '');
    row.innerHTML = `
      <td><span class="lfs-s3-icon">📁</span> ${name}</td>
      <td>-</td>
      <td>-</td>
      <td>-</td>
    `;
    row.addEventListener('click', () => fetchLfsS3Browse(prefix));
    tbody.appendChild(row);
  });

  // Render files (objects)
  objects.forEach(obj => {
    const row = document.createElement('tr');
    const name = obj.key ? obj.key.replace(lfsCurrentPath, '') : '-';
    row.innerHTML = `
      <td><span class="lfs-s3-icon">📄</span> ${name}</td>
      <td>${formatBytes(obj.size || 0)}</td>
      <td>${formatRelativeTime(obj.last_modified)}</td>
      <td>
        <button class="ghost-button lfs-s3-download-btn" data-key="${obj.key || ''}">Download</button>
      </td>
    `;
    tbody.appendChild(row);
  });

  if (prefixes.length === 0 && objects.length === 0) {
    tbody.innerHTML = '<tr><td colspan="4">No objects at this path</td></tr>';
  }

  if (status) {
    const count = prefixes.length + objects.length;
    status.textContent = `${count} items${isTruncated ? ' (truncated)' : ''}`;
  }

  // Add click handlers for download buttons
  tbody.querySelectorAll('.lfs-s3-download-btn').forEach(btn => {
    btn.addEventListener('click', async (e) => {
      e.stopPropagation();
      const key = btn.dataset.key;
      if (!key) return;
      try {
        const resp = await fetch('/ui/api/lfs/s3/presign', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ s3_key: key, ttl_seconds: 300 })
        });
        if (!resp.ok) {
          alert('Failed to generate download URL');
          return;
        }
        const data = await resp.json();
        if (data.url) {
          window.open(data.url, '_blank');
        }
      } catch (err) {
        alert(`Error: ${err.message}`);
      }
    });
  });
}

function navigateLfsS3Up() {
  if (!lfsCurrentPath) return;
  const parts = lfsCurrentPath.replace(/\/$/, '').split('/');
  parts.pop();
  const newPath = parts.length > 0 ? parts.join('/') + '/' : '';
  fetchLfsS3Browse(newPath);
}

function initLfsTab() {
  // Topic filter change
  const topicFilter = document.getElementById('lfs-objects-topic-filter');
  if (topicFilter) {
    topicFilter.addEventListener('change', () => {
      fetchLfsObjects(topicFilter.value);
    });
  }

  // Objects refresh button
  const objectsRefresh = document.getElementById('lfs-objects-refresh');
  if (objectsRefresh) {
    objectsRefresh.addEventListener('click', () => {
      const filter = document.getElementById('lfs-objects-topic-filter');
      fetchLfsObjects(filter ? filter.value : '');
    });
  }

  // Events filter change
  const eventsFilter = document.getElementById('lfs-events-filter');
  if (eventsFilter) {
    eventsFilter.addEventListener('change', () => {
      clearLfsEvents();
      startLfsEventsStream(eventsFilter.value);
    });
  }

  // Events clear button
  const eventsClear = document.getElementById('lfs-events-clear');
  if (eventsClear) {
    eventsClear.addEventListener('click', clearLfsEvents);
  }

  // S3 browser navigation
  const s3Up = document.getElementById('lfs-s3-up');
  if (s3Up) {
    s3Up.addEventListener('click', navigateLfsS3Up);
  }

  const s3Refresh = document.getElementById('lfs-s3-refresh');
  if (s3Refresh) {
    s3Refresh.addEventListener('click', () => fetchLfsS3Browse(lfsCurrentPath));
  }
}

async function startLfsConsole() {
  stopLfsConsole();
  const generation = lfsGeneration;
  updateLfsStatusIndicator(false, 'Checking status...');
  const enabled = await fetchLfsStatus(generation);
  if (generation !== lfsGeneration) return;
  setLfsEnabled(enabled);
  if (!enabled) return;
  fetchLfsTopics();
  fetchLfsObjects();
  fetchLfsOrphans();
  fetchLfsS3Browse('');
  startLfsEventsStream();
}

function stopLfsConsole() {
  lfsGeneration++;
  setLfsEnabled(false);
  if (lfsEventsSource) {
    lfsEventsSource.close();
    lfsEventsSource = null;
  }
}

initAuth();
initLfsTab();

document.querySelectorAll('.tab-button').forEach(button => {
  button.addEventListener('click', () => showTab(button.getAttribute('data-tab')));
});

let guardClientsData = null;
let guardClientsRequest = 0;

function guardProxyModeText(proxy) {
  const mode = proxy.isolation_check_timed_out ? 'Namespace isolation check timed out' : proxy.isolation_check_failed ? 'Namespace isolation check unavailable' : proxy.namespace_unverified ? 'Namespace isolation not verified' : proxy.template_unverified ? 'Owned Pod template not verified' : !proxy.available ? 'Runtime unavailable' : proxy.rejecting ? 'Rejecting clients without ML-KEM-1024' : 'Logging only';
  return `${proxy.proxy}: ${mode}`;
}

function renderGuardClients(data) {
  const container = document.getElementById('guard-clients');
  if (!container) return;
  container.innerHTML = '';
  if (!data?.available) {
    container.appendChild(guardElement('p', '', 'Weak client list unavailable.'));
    return;
  }
  (data.proxies || []).forEach(proxy => {
    container.appendChild(guardElement('p', 'guard-detail', guardProxyModeText(proxy)));
  });
  const filter = document.getElementById('guard-client-reason')?.value || 'strict';
  const clients = data.clients.filter(client => filter === 'all' || (filter === 'strict' ? client.rejected || ['not_strict_ready', 'classical_fallback', 'profile_mismatch'].includes(client.reason) : client.reason === filter));
  if (!clients.length) container.appendChild(guardElement('p', '', 'No recent entries for this filter. Exercise every client before switching policies.'));
  const table = guardElement('table', 'guard-clients');
  const head = guardElement('tr', '');
  ['Proxy', 'Client IP', 'Certificate subject', 'Listener', 'Reason', 'Groups offered', 'Action', 'Count', 'First seen', 'Last seen'].forEach(text => head.appendChild(guardElement('th', '', text)));
  table.appendChild(head);
  clients.forEach(client => {
    const row = guardElement('tr', '');
    [client.proxy, client.ip, client.subject || '', client.listener, client.reason, client.groups, client.rejected ? 'Rejected' : 'Accepted', client.count, client.first_seen, client.last_seen].forEach(text => row.appendChild(guardElement('td', '', String(text))));
    table.appendChild(row);
  });
  if (clients.length) container.appendChild(table);
  if (data.unavailable_proxies.length) container.appendChild(guardElement('p', '', 'Some proxies could not be read: ' + data.unavailable_proxies.join(', ')));
}

async function fetchGuardClients() {
  const request = ++guardClientsRequest;
  try {
    const resp = await fetch('/ui/api/guard/clients');
    if (resp.status === 401) {
      if (request === guardClientsRequest) {
        guardClientsData = null;
        const container = document.getElementById('guard-clients');
        if (container) container.innerHTML = '';
      }
      return;
    }
    if (!resp.ok) throw new Error('unavailable');
    const data = await resp.json();
    if (request !== guardClientsRequest) return;
    guardClientsData = data;
  } catch (err) {
    if (request !== guardClientsRequest) return;
    guardClientsData = null;
  }
  renderGuardClients(guardClientsData);
}

const guardReasonFilter = document.getElementById('guard-client-reason');
if (guardReasonFilter) guardReasonFilter.addEventListener('change', () => renderGuardClients(guardClientsData));
