// UI sem framework para manter a POC focada no fluxo Synapse, nao em build frontend.
// Este arquivo apenas chama a API, recebe snapshots via Socket.IO e renderiza as tabelas.

// Socket.IO conecta no mesmo host/porta da pagina.
const socket = io();

// Helper curto para buscar elementos por id.
const el = (id) => document.getElementById(id);

// Formatter BRL para mostrar minor units como dinheiro legivel.
const fmt = new Intl.NumberFormat('pt-BR', { style: 'currency', currency: 'BRL' });

socket.on('connect', () => {
  // Indicador visual de que a UI esta recebendo eventos em tempo real.
  el('connection').textContent = 'online';
  el('connection').classList.add('online');
});

socket.on('disconnect', () => {
  // Se cair WebSocket, a API ainda pode responder, mas a tela para de atualizar sozinha.
  el('connection').textContent = 'offline';
  el('connection').classList.remove('online');
});

// `state` e o snapshot de todas as tabelas do pipeline.
socket.on('state', renderState);

// `logs` mostra as transicoes: outbox enqueued, published, inbox received, processed.
socket.on('logs', renderLogs);

// Cada botao representa uma etapa didatica do fluxo.
document.querySelectorAll('button[data-action]').forEach((button) => {
  button.addEventListener('click', async () => {
    const action = button.dataset.action;
    const account_id = el('accountId').value.trim();
    const amount = Number(el('amount').value || 0);

    // Desabilita durante a chamada para evitar duplo clique criando eventos repetidos.
    button.disabled = true;
    try {
      // Comandos de negocio: criam linhas em outbox_events.
      if (action === 'open') await post('/api/accounts/open', { account_id });
      if (action === 'deposit') await post('/api/accounts/deposit', { account_id, amount });
      if (action === 'withdraw') await post('/api/accounts/withdraw', { account_id, amount });

      // Comandos operacionais: forcam manualmente workers que tambem rodam no timer.
      if (action === 'publish') await post('/api/outbox/process', {});
      if (action === 'process') await post('/api/inbox/process', {});

      // Replay: reconstrui estado a partir do Event Store, sem confiar na projection atual.
      if (action === 'replay') await post('/api/replay', { account_id });
    } finally {
      button.disabled = false;
    }
  });
});

// Snapshot inicial para a pagina abrir preenchida mesmo antes do primeiro evento WebSocket.
fetch('/api/state').then((res) => res.json()).then(renderState);

function renderState(state) {
  // Mostra topologia real do RabbitMQ para deixar claro fila vs binding.
  el('topology').textContent = `${state.topology.exchange} -> ${state.topology.queue} (${state.topology.binding})`;

  // Contadores resumem em que fase os eventos estao.
  const counts = state.counts || {};
  el('metrics').innerHTML = [
    metric('Outbox pendente', counts.outbox_pending),
    metric('Outbox publicado', counts.outbox_published),
    metric('Inbox recebido', counts.inbox_received),
    metric('Inbox processado', counts.inbox_processed),
    metric('Event store', counts.event_store_total),
  ].join('');

  // Outbox: eventos criados pela app e ainda/ja publicados no broker.
  el('outbox').innerHTML = rows(state.outbox, (row) => `
    <div class="row-top"><b>${row.event_type}</b>${pill(row.published ? 'published' : 'pending', row.published ? 'ok' : 'wait')}</div>
    <div class="mono muted">${row.event_id}</div>
    <div class="muted">${row.aggregate_id} · attempts=${row.attempts}</div>
  `);

  // Inbox: eventos recebidos do RabbitMQ e aguardando/aplicados na projection.
  el('inbox').innerHTML = rows(state.inbox, (row) => `
    <div class="row-top"><b>${row.event_type}</b>${pill(row.status, row.status === 'processed' ? 'ok' : row.status === 'failed' ? 'fail' : 'wait')}</div>
    <div class="mono muted">${row.event_id}</div>
    <div class="muted">${row.aggregate_id} · attempts=${row.attempts}</div>
  `);

  // Event Store: historico imutavel. `sequence` e a ordem dentro da conta/agregado.
  el('events').innerHTML = rows(state.events, (row) => `
    <div class="row-top"><b>#${row.id} ${row.event_type}</b>${pill(`seq ${row.sequence}`)}</div>
    <div class="mono muted">${row.event_id}</div>
    <div class="muted">${row.aggregate_id}</div>
  `);

  // Projection: estado materializado para leitura rapida. Pode ser refeito por replay.
  el('projections').innerHTML = rows(state.projections, (row) => `
    <div class="projection-top"><b>${row.aggregate_id}</b>${pill(`${row.event_count} events`, 'ok')}</div>
    <strong>${fmt.format(Number(row.balance_minor || 0) / 100)}</strong>
    <div class="mono muted">${row.last_event_id || 'sem evento'}</div>
  `, 'projection');

  // Replay Runs: auditoria visual das hidratacoes executadas pelo botao Replay.
  el('replays').innerHTML = rows(state.replays, (row) => `
    <div class="row-top"><b>Replay #${row.id}</b>${pill(`${row.events_replayed} events`, 'ok')}</div>
    <div>${row.aggregate_id} · ${fmt.format(Number(row.balance_minor || 0) / 100)}</div>
    <div class="mono muted">${shortJson(row.hydrated_state)}</div>
  `);
}

function renderLogs(logs) {
  // Timeline curta de eventos operacionais, ordenada do mais recente para o mais antigo.
  el('logs').innerHTML = (logs || []).map((log) => `
    <div class="log-line">
      <span><b>${log.kind}</b> <span class="muted">${log.message}</span></span>
      <span class="muted">${new Date(log.at).toLocaleTimeString()}</span>
    </div>
  `).join('');
}

function rows(items, renderer, cls = 'row') {
  // Renderizador generico para listas de tabelas. Quando vazio, explicita que nao ha linhas.
  if (!items || items.length === 0) return '<div class="muted">vazio</div>';
  return items.map((item) => `<div class="${cls}">${renderer(item)}</div>`).join('');
}

function metric(label, value) {
  // Card numerico pequeno no topo.
  return `<div class="metric"><span>${label}</span><strong>${value ?? 0}</strong></div>`;
}

function pill(text, kind = '') {
  // Badge visual para status de outbox/inbox/sequence.
  return `<span class="pill ${kind}">${text}</span>`;
}

function shortJson(value) {
  // Replay grava JSON completo; a UI encurta para nao quebrar o layout.
  const text = typeof value === 'string' ? value : JSON.stringify(value);
  return text.length > 140 ? `${text.slice(0, 140)}...` : text;
}

async function post(url, body) {
  // Wrapper de POST JSON para manter os handlers dos botoes legiveis.
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!res.ok) {
    const payload = await res.json().catch(() => ({}));
    throw new Error(payload.error || res.statusText);
  }
  return res.json();
}
