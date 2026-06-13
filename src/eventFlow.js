import { randomUUID } from 'node:crypto';
import { appendLoglessEventStore, db, tableSnapshot } from './db.js';
import { publishEnvelope, rabbitTopology } from './rabbitmq.js';

// Este modulo e o mapa do fluxo Synapse em forma reduzida:
// comando HTTP -> outbox -> event store -> RabbitMQ -> inbox -> projection -> replay.
// Ele nao importa o SDK PHP para manter a POC standalone, mas respeita o envelope
// e as tabelas usadas pelo Event Engine.

// Tenant fixo da POC. Em sistemas reais, tenant_id separa dados/eventos por cliente,
// empresa ou dominio regulatorio.
const tenantId = process.env.TENANT_ID || 'poc-tenant';

export function createEventEnvelope({ type, aggregateId, payload, correlationId, causationId }) {
  // Cada evento precisa de id proprio para idempotencia fim a fim.
  // Esse event_id aparece no outbox, event store, RabbitMQ e inbox.
  const eventId = randomUUID();

  // occurredAt representa quando o fato de dominio aconteceu.
  // recorded_at/published_at sao outros tempos, de infraestrutura.
  const occurredAt = new Date().toISOString();

  // Nome humano/camelizado usado apenas para visualizacao e compatibilidade didatica.
  const eventName = eventNameFromType(type);

  return {
    // Identificador global do evento. E a chave de idempotencia mais importante.
    event_id: eventId,

    // Tipo canonico/routing key do evento. Na POC usamos sample.*, no Synapse real
    // exemplos seriam ledger.journal_entry.posted ou payment.payment.confirmed.
    event_type: type,

    // O SDK carrega event_type_name para preservar o nome estavel mesmo se classe PHP mudar.
    event_type_name: type,

    // Nome de exibicao derivado do tipo.
    event_name: eventName,

    // Stream logico. Ajuda consumers e replay/catch-up por dominio.
    event_stream: 'sample',

    // Alias mantido porque o EventEnvelope do Synapse publica `stream` tambem.
    stream: 'sample',

    // Routing key enviada ao exchange topic do RabbitMQ.
    routing_key: type,

    // Tipo do agregado event-sourced.
    aggregate_type: 'Account',

    // Identificador da instancia do agregado.
    aggregate_id: aggregateId,

    // Versao de schema para evolucao compativel do payload.
    schema_version: 1,

    // Tempo do fato de dominio.
    occurred_at: occurredAt,

    // Correlation agrupa eventos de uma mesma operacao. Se nao vier de fora,
    // o primeiro evento da operacao usa o proprio event_id.
    correlation_id: correlationId || eventId,

    // Causation aponta qual evento/comando causou este. A POC nao encadeia sagas,
    // entao fica null por padrao.
    causation_id: causationId || null,

    // Sagas nao sao implementadas aqui; o campo existe para mostrar a posicao no contrato.
    saga_id: null,

    // Tenant do envelope.
    tenant_id: tenantId,

    // Result class existe no SDK para classificar sucesso/falha/compensacao.
    // A POC nao usa essa taxonomia, entao fica null.
    result_class: null,

    // Payload e o dado de negocio do evento.
    payload,

    // Metadata carrega rastreabilidade e informacao operacional.
    metadata: {
      event_name: eventName,
      correlation_id: correlationId || eventId,
      causation_id: causationId || null,
      tenant_id: tenantId,
      schema_version: 1,
      source: 'samples/synapse-event-flow-poc',
      synapse_contract: 'CambioReal\\EventEngine\\Bus\\EventEnvelope',
    },
  };
}

export async function enqueueAccountEvent(input) {
  // A aplicacao nao publica direto no RabbitMQ. Primeiro grava outbox.
  // Esta e a decisao essencial do Outbox Pattern: commit de negocio e evento
  // ficam no banco antes de qualquer I/O externo.
  const envelope = createEventEnvelope(input);

  await db().query(
    `INSERT INTO outbox_events (
      event_id, event_type, event_stream, routing_key, aggregate_type, aggregate_id,
      payload, metadata, occurred_at
    ) VALUES (?, ?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), ?)`,
    [
      envelope.event_id,
      envelope.event_type,
      envelope.event_stream,
      envelope.routing_key,
      envelope.aggregate_type,
      envelope.aggregate_id,
      JSON.stringify(envelope.payload),
      JSON.stringify(envelope.metadata),
      mysqlDate(envelope.occurred_at),
    ],
  );

  return envelope;
}

export async function openAccount({ accountId, currency = 'BRL' }) {
  // Evento de criacao do agregado. Nao altera saldo, mas inicializa moeda e existencia.
  return enqueueAccountEvent({
    type: 'sample.account.opened',
    aggregateId: accountId,
    payload: { account_id: accountId, currency },
  });
}

export async function deposit({ accountId, amountMinor, currency = 'BRL' }) {
  // Dinheiro em minor units evita erro de ponto flutuante. 125.50 vira 12550.
  return enqueueAccountEvent({
    type: 'sample.money.deposited',
    aggregateId: accountId,
    payload: { account_id: accountId, amount_minor: Number(amountMinor), currency },
  });
}

export async function withdraw({ accountId, amountMinor, currency = 'BRL' }) {
  // Saque e evento proprio, nao deposito negativo. Isso deixa auditoria semantica clara.
  return enqueueAccountEvent({
    type: 'sample.money.withdrawn',
    aggregateId: accountId,
    payload: { account_id: accountId, amount_minor: Number(amountMinor), currency },
  });
}

export async function processOutbox({ limit = 10, onLog } = {}) {
  // Worker de outbox: pega eventos ainda nao publicados e com tentativas disponiveis.
  // O limite pequeno deixa o comportamento visivel na UI e evita monopolizar o loop.
  const [rows] = await db().query(
    `SELECT * FROM outbox_events
     WHERE published = 0 AND attempts < max_attempts
     ORDER BY id ASC
     LIMIT ?`,
    [Number(limit)],
  );

  let published = 0;
  for (const row of rows) {
    const normalized = normalizeOutboxRow(row);
    try {
      // Primeiro append no Event Store. Se RabbitMQ falhar depois, o evento historico
      // permanece gravado e o outbox pode tentar publicar novamente.
      await appendLoglessEventStore(normalized);

      // Depois publica o envelope no exchange topic do RabbitMQ.
      await publishEnvelope(toSynapseMessage(normalized));

      // So marca como publicado depois que o publish nao lancou erro.
      await db().query(
        `UPDATE outbox_events
         SET published = 1, published_at = NOW(6), last_error = NULL
         WHERE id = ?`,
        [row.id],
      );
      published++;
      onLog?.('outbox-published', `${row.event_type} ${row.event_id}`);
    } catch (error) {
      // Falhas ficam no registro para diagnostico e retry.
      await db().query(
        `UPDATE outbox_events
         SET attempts = attempts + 1, last_error = ?
         WHERE id = ?`,
        [error.message, row.id],
      );
      onLog?.('outbox-error', error.message);
    }
  }

  return published;
}

export async function appendInboxFromMessage(message, transport) {
  // Consumer RabbitMQ: ao receber a mensagem, a primeira acao e persistir inbox.
  // O handler de negocio roda depois. Assim um crash entre consume e process nao perde evento.
  await db().query(
    `INSERT INTO inbox_events (
      event_id, event_type, event_stream, routing_key, aggregate_type, aggregate_id,
      payload, metadata, status, consumed_at
    ) VALUES (?, ?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), 'received', NOW(6))
    ON DUPLICATE KEY UPDATE event_id = event_id`,
    [
      message.event_id,
      message.event_type,
      message.event_stream || message.stream || 'sample',
      transport.routingKey || message.routing_key,
      message.aggregate_type,
      message.aggregate_id,
      JSON.stringify(message.payload || {}),
      JSON.stringify({
        ...(message.metadata || {}),
        rabbitmq_message_id: transport.messageId,
        rabbitmq_headers: transport.headers,
      }),
    ],
  );
}

export async function processInbox({ limit = 10, onLog } = {}) {
  // Processor de inbox: aplica eventos `received` na projection.
  // Separar receive de process permite backoff, DLQ e reprocessamento controlado.
  const [rows] = await db().query(
    `SELECT * FROM inbox_events
     WHERE status = 'received'
     ORDER BY id ASC
     LIMIT ?`,
    [Number(limit)],
  );

  let processed = 0;
  for (const row of rows) {
    try {
      await applyProjection(row);
      await db().query(
        `UPDATE inbox_events
         SET status = 'processed', attempts = attempts + 1, processed_at = NOW(6), last_error = NULL
         WHERE id = ?`,
        [row.id],
      );
      processed++;
      onLog?.('inbox-processed', `${row.event_type} ${row.event_id}`);
    } catch (error) {
      await db().query(
        `UPDATE inbox_events
         SET status = 'failed', attempts = attempts + 1, last_error = ?
         WHERE id = ?`,
        [error.message, row.id],
      );
      onLog?.('inbox-error', error.message);
    }
  }

  return processed;
}

export async function replayAggregate(aggregateId) {
  // Replay/hydration: ignora a projection atual e reconstrui o estado lendo os eventos.
  // Para agregado especifico, a ordem correta e `sequence ASC`.
  const [events] = await db().query(
    `SELECT event_id, event_type, payload, sequence, occurred_at
     FROM events
     WHERE aggregate_type = 'Account' AND aggregate_id = ?
     ORDER BY sequence ASC`,
    [aggregateId],
  );

  const state = hydrateAccount(events.map((event) => ({
    ...event,
    payload: parseJson(event.payload),
  })));

  // Atualiza a projection com o estado reidratado para demonstrar rebuild de read model.
  await db().query(
    `INSERT INTO account_projections (
      aggregate_id, currency, balance_minor, event_count, last_event_id, last_replayed_at
    ) VALUES (?, ?, ?, ?, ?, NOW(6))
    ON DUPLICATE KEY UPDATE
      currency = VALUES(currency),
      balance_minor = VALUES(balance_minor),
      event_count = VALUES(event_count),
      last_event_id = VALUES(last_event_id),
      last_replayed_at = NOW(6)`,
    [
      aggregateId,
      state.currency,
      state.balance_minor,
      state.event_count,
      state.last_event_id,
    ],
  );

  // Registra a execucao do replay para a UI mostrar historico de hidratacao.
  await db().query(
    `INSERT INTO replay_runs (aggregate_id, events_replayed, balance_minor, hydrated_state)
     VALUES (?, ?, ?, CAST(? AS JSON))`,
    [aggregateId, events.length, state.balance_minor, JSON.stringify(state)],
  );

  return state;
}

export async function getState() {
  // Estado agregado para a UI: topologia RabbitMQ + snapshots de banco.
  return {
    topology: rabbitTopology(),
    ...(await tableSnapshot()),
  };
}

async function applyProjection(row) {
  // Projection e o read model atualizado por eventos. Ela deve ser idempotente,
  // porque consumers podem receber redelivery do RabbitMQ.
  const payload = parseJson(row.payload);
  const connection = await db().getConnection();

  try {
    await connection.beginTransaction();

    // Tenta registrar que este evento foi aplicado. Se ja existe, nao aplica saldo de novo.
    await connection.query(
      `INSERT INTO projection_applied_events (event_id, aggregate_id)
       VALUES (?, ?)
       ON DUPLICATE KEY UPDATE event_id = event_id`,
      [row.event_id, row.aggregate_id],
    );

    // ROW_COUNT = 0 significa duplicado sem mudanca real no MySQL.
    const [applied] = await connection.query('SELECT ROW_COUNT() AS affected');

    if (Number(applied[0].affected) === 0) {
      await connection.commit();
      return;
    }

    if (row.event_type === 'sample.account.opened') {
      // Criacao de conta inicializa a projection. Se ela ja existir, apenas incrementa
      // a contagem para manter rastreio do evento aplicado.
      await connection.query(
        `INSERT INTO account_projections (
          aggregate_id, currency, balance_minor, event_count, last_event_id
        ) VALUES (?, ?, 0, 1, ?)
        ON DUPLICATE KEY UPDATE
          currency = VALUES(currency),
          event_count = event_count + 1,
          last_event_id = VALUES(last_event_id)`,
        [row.aggregate_id, payload.currency || 'BRL', row.event_id],
      );
    } else {
      // Deposito soma, saque subtrai. A projection nao precisa conhecer toda a historia,
      // so aplicar o delta do evento recebido.
      const delta = row.event_type === 'sample.money.withdrawn'
        ? -Number(payload.amount_minor || 0)
        : Number(payload.amount_minor || 0);

      await connection.query(
        `INSERT INTO account_projections (
          aggregate_id, currency, balance_minor, event_count, last_event_id
        ) VALUES (?, ?, ?, 1, ?)
        ON DUPLICATE KEY UPDATE
          balance_minor = balance_minor + VALUES(balance_minor),
          event_count = event_count + 1,
          last_event_id = VALUES(last_event_id)`,
        [row.aggregate_id, payload.currency || 'BRL', delta, row.event_id],
      );
    }

    await connection.commit();
  } catch (error) {
    await connection.rollback();
    throw error;
  } finally {
    connection.release();
  }
}

function hydrateAccount(events) {
  // Funcao pura de event sourcing: estado atual = reduce(eventos ordenados).
  return events.reduce((state, event) => {
    if (event.event_type === 'sample.account.opened') {
      state.currency = event.payload.currency || state.currency;
      state.opened = true;
    }
    if (event.event_type === 'sample.money.deposited') {
      state.balance_minor += Number(event.payload.amount_minor || 0);
    }
    if (event.event_type === 'sample.money.withdrawn') {
      state.balance_minor -= Number(event.payload.amount_minor || 0);
    }
    state.event_count += 1;
    state.last_event_id = event.event_id;
    return state;
  }, {
    opened: false,
    currency: 'BRL',
    balance_minor: 0,
    event_count: 0,
    last_event_id: null,
  });
}

function normalizeOutboxRow(row) {
  // MySQL pode devolver JSON como string ou objeto, dependendo da versao/driver.
  // Normalizar aqui evita espalhar essa preocupacao pelo resto do fluxo.
  return {
    ...row,
    payload: parseJson(row.payload),
    metadata: parseJson(row.metadata),
    occurred_at: mysqlDate(row.occurred_at),
  };
}

function toSynapseMessage(row) {
  // Converte a linha de outbox no corpo publicado pelo EventEnvelope do Synapse.
  return {
    event_id: row.event_id,
    event_type: row.event_type,
    event_type_name: row.event_type,
    event_name: row.metadata.event_name || eventNameFromType(row.event_type),
    event_stream: row.event_stream,
    stream: row.event_stream,
    routing_key: row.routing_key,
    aggregate_type: row.aggregate_type,
    aggregate_id: row.aggregate_id,
    schema_version: Number(row.metadata.schema_version || 1),
    occurred_at: new Date(row.occurred_at).toISOString(),
    correlation_id: row.metadata.correlation_id || null,
    causation_id: row.metadata.causation_id || null,
    saga_id: null,
    tenant_id: row.metadata.tenant_id || tenantId,
    result_class: null,
    payload: row.payload,
    metadata: {
      ...row.metadata,
      published_at: new Date().toISOString(),
    },
  };
}

function eventNameFromType(type) {
  // sample.money.deposited -> SampleMoneyDeposited.
  return type.split('.').map((part) => part[0].toUpperCase() + part.slice(1)).join('');
}

function parseJson(value) {
  // Aceita string JSON, objeto ja parseado ou vazio. Isso simplifica chamadas de UI/DB.
  if (!value) return {};
  if (typeof value === 'object') return value;
  return JSON.parse(value);
}

function mysqlDate(value) {
  // MySQL DATETIME nao recebe o sufixo Z; guardamos em UTC truncado a milissegundos.
  const date = value instanceof Date ? value : new Date(value);
  return date.toISOString().slice(0, 23).replace('T', ' ');
}
