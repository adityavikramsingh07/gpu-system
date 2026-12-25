// Everything on this page comes from the API: live counters, heartbeats and events.
const $ = (id) => document.getElementById(id);
const words = (s) => s.replaceAll('_', ' ').replace(/^./, (c) => c.toUpperCase()).replace(/ qa$/i, ' QA');

function el(tag, text = '', cls = '') {
  const node = document.createElement(tag);
  node.textContent = text;
  node.className = cls;
  return node;
}

// ── Agents ──────────────────────────────────────────────────────────────────
const cards = {};

function setAgent(id, state, text) {
  if (!cards[id]) return;
  cards[id].className = `agent ${state}`;
  cards[id].querySelector('span').textContent = text;
}

function setStep(name) {   // steps before it are done; 'end' finishes all, '' clears all
  const items = [...document.querySelectorAll('#steps li')];
  const now = items.findIndex((li) => li.dataset.step === name);
  items.forEach((li, i) => {
    li.className = name === 'end' || i < now ? 'done' : i === now ? 'now' : '';
  });
}

async function refresh() {
  const badge = $('health');
  try {
    const [health, metrics, agents] = await Promise.all(
      ['health', 'metrics', 'agents'].map((p) => fetch(`/v1/${p}`).then((r) => r.json())));
    const all = health.status === 'healthy';
    badge.textContent = all ? `All ${health.workers_total} agents ready` : `${health.workers_online ?? 0} agents ready`;
    badge.className = `health ${all ? 'ok' : ''}`;
    $('counters').textContent = `Since the last start: ${metrics.requests} questions, ` +
      `${metrics.jobs_completed} agent jobs done, ${metrics.retries} retries, ${metrics.dead_letters} given up.`;
    for (const { id, online } of agents) {
      if (!cards[id]) {
        cards[id] = el('div', '', 'agent');
        cards[id].append(el('b', words(id)), el('span', ''));
        $('agents').append(cards[id]);
        setAgent(id, '', 'waiting');
      }
      const text = cards[id].querySelector('span').textContent;
      if (!online) setAgent(id, 'failed', 'offline');
      else if (text === 'offline') setAgent(id, '', 'waiting');
    }
  } catch {
    badge.textContent = 'Server not reachable';
    badge.className = 'health down';
  }
}

// ── Live events ─────────────────────────────────────────────────────────────
let run = null;   // { started, session } while a question is being answered

function follow(e) {
  if (!run || Date.parse(`${e.timestamp}Z`) < run.started) return;
  if (!run.session && e.event_type === 'planning_complete') {
    run.session = e.session_id;
    setStep('send');
  }
  if (e.session_id !== run.session) return;
  let info = {};
  try { info = JSON.parse(e.detail); } catch { /* plain text */ }
  const id = e.worker_type;
  if (e.event_type === 'job_dispatched') { setAgent(id, 'queued', 'in the queue'); setStep('work'); }
  if (e.event_type === 'job_failed') setAgent(id, 'retry', `try ${info.attempt} failed`);
  if (e.event_type === 'job_requeued') setAgent(id, 'retry', `back in the queue, try ${info.next_attempt}`);
  if (e.event_type === 'job_completed') setAgent(id, 'done', `done, ${info.ms} ms`);
  if (e.event_type === 'job_dead_lettered') setAgent(id, 'failed', 'gave up');
}

function detailText(detail) {
  try {
    const value = JSON.parse(detail);
    if (typeof value !== 'object') return String(value);
    return Object.entries(value).filter(([, v]) => v !== '' && v?.length !== 0)
      .map(([k, v]) => `${k}: ${Array.isArray(v) ? v.join(', ') : v}`).join(' · ');
  } catch {
    return detail;
  }
}

new EventSource('/v1/events').onmessage = ({ data }) => {
  const e = JSON.parse(data);
  follow(e);
  const row = el('div', '', { medium: 'warn', high: 'bad', critical: 'bad' }[e.severity] || '');
  row.append(el('time', new Date(`${e.timestamp}Z`).toLocaleTimeString('en-GB')),
             el('b', words(e.event_type)),
             el('i', [e.worker_type && words(e.worker_type), detailText(e.detail)].filter(Boolean).join(' · ')));
  $('log').prepend(row);
  while ($('log').children.length > 150) $('log').lastChild.remove();
};

// ── Ask a question ──────────────────────────────────────────────────────────
$('examples').addEventListener('click', (e) => {
  if (e.target.tagName === 'BUTTON') $('question').value = e.target.textContent;
});

$('ask').addEventListener('submit', async (event) => {
  event.preventDefault();
  $('run').disabled = true;
  $('run').textContent = 'Agents are working…';
  $('report').hidden = true;
  Object.keys(cards).forEach((id) => setAgent(id, '', 'waiting'));
  setStep('plan');
  if ($('steps').getBoundingClientRect().top > innerHeight * 0.7) $('steps').scrollIntoView({ behavior: 'smooth' });
  run = { started: Date.now() - 2000, session: null };
  try {
    const metadata = $('fault').checked ? { inject_fault: 'supply_chain_forecaster' } : {};
    const res = await fetch('/v1/supply-chain/analyze', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ query: $('question').value.trim(), metadata }),
    });
    const answer = await res.json();
    if (!answer.agents) throw new Error(answer.detail?.[0]?.msg || answer.detail || 'The request failed.');
    if (answer.status === 'failed') throw new Error(answer.error || 'The agents could not answer.');
    for (const a of answer.agents) {
      const tries = a.retry_count ? `, try ${a.retry_count + 1}` : '';
      if (a.status === 'completed') setAgent(a.worker_type, 'done', `done, ${Math.round(a.execution_ms)} ms${tries}`);
      else setAgent(a.worker_type, 'failed', 'gave up');
    }
    Object.keys(cards).filter((id) => !answer.agents.some((a) => a.worker_type === id))
      .forEach((id) => setAgent(id, '', 'not needed'));
    setStep('end');
    showReport(answer);
  } catch (err) {
    setStep('');
    $('report').replaceChildren(el('p', String(err.message || err), 'error'));
    $('report').hidden = false;
  }
  run = null;
  $('run').disabled = false;
  $('run').textContent = 'Ask the agents';
  refresh();
});

function showReport(answer) {
  const done = answer.agents.filter((a) => a.status === 'completed').length;
  const tools = answer.agents.reduce((sum, a) => sum + a.mcp_calls.length, 0);
  const seconds = (answer.processing_time_ms / 1000).toFixed(1);
  const withModel = answer.mode === 'llm';
  const parts = [
    el('h2', answer.blueprint.title || 'Report'),
    el('p', `${done} of ${answer.agents.length} agents answered with ${tools} tool calls in ${seconds} seconds. ` +
      (withModel ? `Viability: ${answer.viability_score} of 10.`
                 : 'No language model is connected, so the findings are listed without a score.'), 'meta'),
  ];
  if (withModel) parts.push(el('p', answer.blueprint.executive_summary, 'summary'));
  const list = el('dl');
  for (const a of answer.agents) {
    const cell = el('dd');
    const facts = el('ul');
    const values = Object.values(a.data || {}).filter((v) => typeof v === 'string');
    (values.length ? values : [a.summary || a.error_message || 'No result']).forEach((v) => facts.append(el('li', v)));
    cell.append(facts);
    list.append(el('dt', words(a.worker_type)), cell);
  }
  parts.push(list);
  $('report').replaceChildren(...parts);
  $('report').hidden = false;
}

refresh();
setInterval(refresh, 4000);
