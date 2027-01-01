let selectedWorkflowId = null;

async function fetchJson(url, options = {}) {
  const res = await fetch(url, options);
  if (!res.ok) {
    throw new Error(`HTTP ${res.status}`);
  }
  return res.json();
}

function renderKpis(metrics) {
  const cards = [
    { label: 'Total Workflows', value: metrics.workflows.total, cls: '' },
    { label: 'Running', value: metrics.workflows.running, cls: 'warn' },
    { label: 'Completed', value: metrics.workflows.completed, cls: 'ok' },
    { label: 'Failed', value: metrics.workflows.failed, cls: metrics.workflows.failed > 0 ? 'err' : '' },
    { label: 'Active Workers', value: metrics.workers.active, cls: 'ok' },
    { label: 'Pending Tasks', value: metrics.tasks.pending, cls: '' },
    { label: 'Expired Leases', value: metrics.tasks.expired_leases, cls: metrics.tasks.expired_leases > 0 ? 'warn' : '' },
    { label: 'Dead Letter', value: metrics.tasks.dead_lettered, cls: metrics.tasks.dead_lettered > 0 ? 'err' : '' },
    { label: 'Recovery Events', value: metrics.reliability.recovery_events, cls: '' },
    { label: 'Stale Rejections', value: metrics.reliability.stale_commit_rejections, cls: '' },
    { label: 'Duplicate Effects', value: metrics.reliability.duplicate_committed_effects, cls: metrics.reliability.duplicate_committed_effects === 0 ? 'ok' : 'err' },
    { label: 'Avg Latency (ms)', value: metrics.reliability.avg_completed_latency_ms, cls: '' }
  ];

  const grid = document.getElementById('kpi-grid');
  grid.innerHTML = cards.map(c =>
    `<div class="kpi-card"><div class="kpi-label">${c.label}</div><div class="kpi-value ${c.cls}">${c.value}</div></div>`
  ).join('');
}

function renderWorkflows(items) {
  const body = document.getElementById('workflows-body');
  body.innerHTML = items.map(wf => `
    <tr>
      <td><code>${wf.workflow_id.slice(0, 12)}...</code></td>
      <td>${wf.definition_name} v${wf.definition_version}</td>
      <td>${wf.status}</td>
      <td>${wf.last_event_seq}</td>
      <td><code>${(wf.state_digest || '').slice(0, 12)}</code></td>
      <td><button onclick="inspectWorkflow('${wf.workflow_id}')">Inspect</button></td>
    </tr>
  `).join('');
}

async function inspectWorkflow(id) {
  selectedWorkflowId = id;
  const panel = document.getElementById('detail-panel');
  panel.hidden = false;
  document.getElementById('detail-title').textContent = `Workflow ${id}`;
  document.getElementById('replay-output').textContent = 'Click "Verify Deterministic Replay" to run read-only replay.';
  const history = await fetchJson(`/workflows/${id}/history`);
  const body = document.getElementById('history-body');
  body.innerHTML = history.events.map(ev => `
    <tr>
      <td>${ev.seq_no}</td>
      <td><code>${ev.event_type}</code></td>
      <td>${ev.step_id || '-'}</td>
      <td>${ev.attempt || '-'}</td>
      <td>${ev.recorded_at}</td>
    </tr>
  `).join('');
}

async function verifyReplay() {
  if (!selectedWorkflowId) return;
  const data = await fetchJson(`/workflows/${selectedWorkflowId}/replay`, { method: 'POST' });
  document.getElementById('replay-output').textContent = JSON.stringify(data, null, 2);
}

async function refreshAll() {
  try {
    const [ready, metrics, wfData] = await Promise.all([
      fetchJson('/ready'),
      fetchJson('/metrics'),
      fetchJson('/workflows?limit=50')
    ]);
    document.getElementById('health-pill').textContent = `API: ${ready.status.toUpperCase()}`;
    renderKpis(metrics);
    renderWorkflows(wfData.workflows);
  } catch (err) {
    document.getElementById('health-pill').textContent = `API Error: ${err.message}`;
  }
}

document.getElementById('refresh-btn').addEventListener('click', refreshAll);
document.getElementById('verify-replay-btn').addEventListener('click', verifyReplay);
window.inspectWorkflow = inspectWorkflow;

refreshAll();
setInterval(refreshAll, 3000);
