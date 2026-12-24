// Dashboard logic. Everything shown here comes from the API: no simulated values.

const $ = (id) => document.getElementById(id);
const nice = (s) => s.replaceAll('_', ' ').replace(/^./, (c) => c.toUpperCase());

document.querySelectorAll('.nav-item').forEach((item) => {
    item.addEventListener('click', () => {
        document.querySelectorAll('.page, .nav-item').forEach((e) => e.classList.remove('active'));
        $(`page-${item.dataset.page}`).classList.add('active');
        item.classList.add('active');
    });
});

// The 3D background loads from a CDN. If that fails, the dashboard still works.
import('./three_viz.js').then((m) => m.initThreeJS('bg-canvas')).catch((e) => console.warn('3D view unavailable', e));

// ── Status, counters and heartbeats ─────────────────────────────────────────
async function refresh() {
    try {
        const [health, metrics, agents] = await Promise.all(
            ['health', 'metrics', 'agents'].map((p) => fetch(`/v1/${p}`).then((r) => r.json())));
        $('status-text').textContent = health.status === 'healthy'
            ? `All ${health.workers_total} agents online` : `${health.workers_online ?? 0} agents online`;
        for (const [k, v] of Object.entries(metrics)) if ($(`m-${k}`)) $(`m-${k}`).textContent = v;
        $('agent-list').replaceChildren(...agents.map((a) => {
            const row = el('div', 'ac');
            const text = el('div');
            text.append(el('div', 'ac-name', nice(a.id)), el('div', 'ac-desc', `queue: ${a.id}`));
            const state = el('div', 'ac-val', a.online ? 'ONLINE' : 'OFFLINE');
            state.style.color = a.online ? 'var(--dtb)' : 'var(--svb, #ff453a)';
            row.append(text, state);
            return row;
        }));
    } catch {
        $('status-text').textContent = 'API not reachable';
    }
}
function el(tag, cls = '', text = '') {
    const e = document.createElement(tag);
    if (cls) e.className = cls;
    if (text) e.textContent = text;
    return e;
}
refresh();
setInterval(refresh, 4000);

// ── Live events ─────────────────────────────────────────────────────────────
const BADGE = { low: ['b-sys', 'OK'], medium: ['b-warn', 'WARN'], high: ['b-err', 'FAIL'], critical: ['b-err', 'FAIL'] };
new EventSource('/v1/events').onmessage = ({ data }) => {
    const e = JSON.parse(data);
    const [cls, label] = BADGE[e.severity] || BADGE.low;
    let detail = '';
    try { detail = Object.entries(JSON.parse(e.detail)).map(([k, v]) => `${k}=${typeof v === 'object' ? JSON.stringify(v) : v}`).join('  '); } catch { /* plain text */ }
    const row = el('div', 'frow');
    row.append(
        el('span', 'ftime', new Date(e.timestamp + 'Z').toLocaleTimeString('en-GB')),
        el('span', `fbadge ${e.event_type === 'job_requeued' ? 'b-heal' : cls}`, e.event_type === 'job_requeued' ? 'RETRY' : label),
        el('span', 'fmsg', `${nice(e.event_type)}  ${detail}`.slice(0, 220)),
        el('span', 'fsrc', e.source));
    $('feed-rows').prepend(row);
    while ($('feed-rows').children.length > 100) $('feed-rows').lastChild.remove();
};

// ── Ask a question ──────────────────────────────────────────────────────────
window.setQ = (chip) => { $('qinput').value = chip.textContent; };

window.runQuery = async () => {
    const query = $('qinput').value.trim();
    const box = document.querySelector('.res-box');
    box.style.display = 'block';
    if (query.length < 10) { show('Please write a longer question.', 'CHECK', ''); return; }

    $('run-btn').disabled = true;
    show('Agents are working...', 'RUNNING', '');
    try {
        const metadata = $('fault').checked ? { inject_fault: 'supply_chain_forecaster' } : {};
        const res = await fetch('/v1/supply-chain/analyze', {
            method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ query, metadata }) });
        const d = await res.json();
        if (!d.agents) throw new Error(d.detail?.[0]?.msg || d.detail || d.error || 'Request failed');

        const lines = [d.plan_reasoning, ''];
        for (const a of d.agents) {
            const tries = a.retry_count ? `, recovered on try ${a.retry_count + 1}` : '';
            lines.push(`${a.status === 'completed' ? '[OK]  ' : '[FAIL]'} ${nice(a.worker_type)} (${a.mcp_calls.length} tools, ${Math.round(a.execution_ms)} ms${tries})`,
                       `       ${a.summary || a.error_message}`);
        }
        if (d.mode === 'llm') lines.push('', d.blueprint.executive_summary, '', `Viability: ${d.viability_score}/10`);
        else lines.push('', 'No LLM key is set, so this report is joined by rules and has no viability score.');
        show(lines.join('\n'), `${d.status.toUpperCase()} in ${(d.processing_time_ms / 1000).toFixed(1)} s`, d.blueprint?.title);
    } catch (e) {
        show(String(e.message || e), 'ERROR', '');
    }
    $('run-btn').disabled = false;
    refresh();
};
function show(text, status, title) {
    $('res-body').textContent = text;
    $('res-body').style.whiteSpace = 'pre-wrap';
    $('res-status').textContent = status;
    $('res-title').textContent = title || 'Result';
}
