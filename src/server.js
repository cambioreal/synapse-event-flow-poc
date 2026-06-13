import express from 'express';
import { createServer } from 'node:http';
import { Server } from 'socket.io';
import { connectDatabase } from './db.js';
import { connectRabbit } from './rabbitmq.js';
import {
  appendInboxFromMessage,
  deposit,
  getState,
  openAccount,
  processInbox,
  processOutbox,
  replayAggregate,
  withdraw,
} from './eventFlow.js';

// Este arquivo e a borda HTTP/WebSocket da POC.
// Ele existe para tornar visivel o pipeline do Synapse: botoes na UI disparam comandos,
// workers movem dados entre tabelas/RabbitMQ e Socket.IO atualiza a tela em tempo real.

// Express serve tanto a API quanto os arquivos estaticos da UI.
const app = express();

// Socket.IO precisa de um http.Server real, por isso criamos explicitamente.
const httpServer = createServer(app);

// CORS aberto porque a POC pode ser acessada de outro computador na LAN.
const io = new Server(httpServer, { cors: { origin: '*' } });

// Porta da UI/API. O compose publica 3100 em 0.0.0.0 para acesso na rede.
const port = Number(process.env.PORT || 3100);

// Log em memoria para a tela mostrar os ultimos eventos operacionais.
const logs = [];

// JSON body parser para comandos POST.
app.use(express.json());

// Serve public/index.html, styles.css e app.js sem build step.
app.use(express.static('public'));

app.get('/api/state', async (_req, res, next) => {
  try {
    // Snapshot completo para renderizar outbox, inbox, event store, projection e replay.
    res.json(await getState());
  } catch (error) {
    next(error);
  }
});

app.post('/api/accounts/open', async (req, res, next) => {
  try {
    // account_id opcional permite clicar rapido sem preencher formulario.
    const accountId = String(req.body.account_id || `acct-${Date.now()}`);

    // Nao abre conta direto na projection. Cria evento no outbox.
    const event = await openAccount({ accountId, currency: req.body.currency || 'BRL' });
    await broadcastState('outbox-enqueued', `open ${accountId}`);
    res.status(201).json(event);
  } catch (error) {
    next(error);
  }
});

app.post('/api/accounts/deposit', async (req, res, next) => {
  try {
    // O valor decimal da UI vira minor units antes de virar payload de evento.
    const event = await deposit({
      accountId: String(req.body.account_id),
      amountMinor: toMinor(req.body.amount),
      currency: req.body.currency || 'BRL',
    });
    await broadcastState('outbox-enqueued', `deposit ${req.body.account_id}`);
    res.status(201).json(event);
  } catch (error) {
    next(error);
  }
});

app.post('/api/accounts/withdraw', async (req, res, next) => {
  try {
    // Saque tambem e comando que vira evento. Projection so muda quando inbox processa.
    const event = await withdraw({
      accountId: String(req.body.account_id),
      amountMinor: toMinor(req.body.amount),
      currency: req.body.currency || 'BRL',
    });
    await broadcastState('outbox-enqueued', `withdraw ${req.body.account_id}`);
    res.status(201).json(event);
  } catch (error) {
    next(error);
  }
});

app.post('/api/outbox/process', async (_req, res, next) => {
  try {
    // Botao manual para mostrar a etapa outbox -> event store -> RabbitMQ.
    // O worker automatico tambem chama isso a cada segundo.
    const published = await processOutbox({ onLog: log });
    await broadcastState('outbox-drained', `${published} published`);
    res.json({ published });
  } catch (error) {
    next(error);
  }
});

app.post('/api/inbox/process', async (_req, res, next) => {
  try {
    // Botao manual para mostrar a etapa inbox -> projection.
    const processed = await processInbox({ onLog: log });
    await broadcastState('inbox-drained', `${processed} processed`);
    res.json({ processed });
  } catch (error) {
    next(error);
  }
});

app.post('/api/replay', async (req, res, next) => {
  try {
    // Replay/hydrate reconstrui estado lendo exclusivamente a tabela `events`.
    const state = await replayAggregate(String(req.body.account_id));
    await broadcastState('replay-complete', `${req.body.account_id} = ${formatMoney(state.balance_minor)}`);
    res.json(state);
  } catch (error) {
    next(error);
  }
});

app.use((error, _req, res, _next) => {
  // Handler central de erro para API. Tambem registra na UI.
  log('api-error', error.message);
  res.status(500).json({ error: error.message });
});

io.on('connection', async (socket) => {
  // Novo browser recebe estado atual imediatamente, sem esperar proximo tick.
  socket.emit('logs', logs);
  socket.emit('state', await getState());
});

// Boot sequencial: banco primeiro, porque o consumer RabbitMQ grava no inbox.
await connectDatabase();

// Consumer RabbitMQ: mensagem recebida vira linha em inbox_events.
await connectRabbit({
  onMessage: async (message, transport) => {
    await appendInboxFromMessage(message, transport);
    await broadcastState('inbox-received', `${message.event_type} ${message.event_id}`);
  },
  onLog: log,
});

setInterval(async () => {
  try {
    // Worker simples para a POC. Em producao seriam processos/commands separados:
    // outbox publisher, inbox consumer e inbox processor.
    const published = await processOutbox({ onLog: log });
    const processed = await processInbox({ onLog: log });
    if (published || processed) {
      await broadcastState('worker-tick', `published=${published} processed=${processed}`);
    }
  } catch (error) {
    log('worker-error', error.message);
  }
}, 1000);

httpServer.listen(port, () => {
  log('server-ready', `http://localhost:${port}`);
});

async function broadcastState(kind, message) {
  // Qualquer mudanca relevante atualiza log e snapshot para todos os browsers conectados.
  log(kind, message);
  io.emit('state', await getState());
  io.emit('logs', logs);
}

function log(kind, message) {
  // Log circular em memoria: suficiente para didatica, sem criar outra tabela.
  logs.unshift({ at: new Date().toISOString(), kind, message });
  logs.splice(80);
  io.emit('logs', logs);
}

function toMinor(amount) {
  // Sistemas financeiros devem evitar float no payload persistido. A UI aceita decimal,
  // mas o evento guarda inteiro em centavos/minor units.
  const normalized = Number(amount || 0);
  if (!Number.isFinite(normalized) || normalized <= 0) {
    throw new Error('amount must be greater than zero');
  }
  return Math.round(normalized * 100);
}

function formatMoney(minor) {
  // Helper apenas para mensagens de log amigaveis.
  return (Number(minor || 0) / 100).toFixed(2);
}
