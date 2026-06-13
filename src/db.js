import mysql from 'mysql2/promise';

// Este arquivo concentra a camada de persistencia da POC.
// A ideia e deixar explicito como o Synapse/Event Engine separa:
// 1. escrita de negocio/outbox,
// 2. event store append-only,
// 3. inbox idempotente,
// 4. projection/read model,
// 5. replay/hydration.

// Configuracao do pool MySQL.
// Cada propriedade vem de env para o mesmo container poder rodar localmente,
// via Docker Compose ou apontando para outro banco de desenvolvimento.
const config = {
  // Host do MySQL. No Docker Compose e o service name `mysql`; fora dele usa localhost.
  host: process.env.DB_HOST || '127.0.0.1',

  // Porta do MySQL. No container e 3306; no host o compose publica 3319.
  port: Number(process.env.DB_PORT || 3306),

  // Usuario dedicado da POC. Evita usar root e deixa claro que e ambiente isolado.
  user: process.env.DB_USER || 'synapse_poc',

  // Senha simples porque a POC e local/dev. Em runtime real viria de secret.
  password: process.env.DB_PASSWORD || 'synapse_poc',

  // Banco unico da POC. No Synapse real o event store costuma ser uma conexao dedicada.
  database: process.env.DB_DATABASE || 'synapse_poc',

  // Mantem chamadas esperando conexao em vez de falhar sob pequenos picos de UI/worker.
  waitForConnections: true,

  // Pool pequeno porque a POC tem uma API, um worker de outbox e um consumer RabbitMQ.
  connectionLimit: 10,

  // Deixado ligado para facilitar futuras queries nomeadas, mesmo que as atuais usem `?`.
  namedPlaceholders: true,

  // UTC evita drift visual entre event timestamps, replay e banco.
  timezone: 'Z',
};

// Pool singleton. A POC imita uma aplicacao longa: cria o pool uma vez no boot.
let pool;

export async function connectDatabase() {
  // Se o server ja chamou connectDatabase, reaproveita o pool existente.
  if (pool) return pool;

  // MySQL pode demorar alguns segundos para aceitar conexoes mesmo depois do container subir.
  // O retry deixa o sample robusto sem exigir scripts externos de wait-for-it.
  for (let attempt = 1; attempt <= 30; attempt++) {
    try {
      pool = mysql.createPool(config);
      await pool.query('SELECT 1');
      await migrate();
      return pool;
    } catch (error) {
      if (pool) {
        await pool.end().catch(() => {});
        pool = undefined;
      }
      if (attempt === 30) throw error;
      await sleep(1000);
    }
  }
}

export function db() {
  // Falha alto se algum modulo tentar usar o banco antes do boot.
  if (!pool) throw new Error('Database is not connected');
  return pool;
}

export async function migrate() {
  // Migrations inline deixam o exemplo autocontido. Em producao seriam migrations versionadas.
  const statements = [
    // Sequencia por agregado. Esta tabela e o ponto didatico do event sourcing:
    // cada Account tem sequencia propria, independente do id global de `events`.
    `CREATE TABLE IF NOT EXISTS aggregate_sequences (
      aggregate_type varchar(80) NOT NULL,
      aggregate_id varchar(120) NOT NULL,
      last_sequence bigint NOT NULL DEFAULT 0,
      PRIMARY KEY (aggregate_type, aggregate_id)
    ) ENGINE=InnoDB`,

    // Event Store append-only. Esta tabela e a fonte de verdade historica.
    // `id` e cursor global para catch-up de stream; `sequence` e ordem dentro do agregado.
    `CREATE TABLE IF NOT EXISTS events (
      id bigint unsigned NOT NULL AUTO_INCREMENT,
      event_id char(36) NOT NULL,
      stream varchar(80) NOT NULL,
      aggregate_type varchar(80) NOT NULL,
      aggregate_id varchar(120) NOT NULL,
      event_type varchar(160) NOT NULL,
      schema_version int NOT NULL DEFAULT 1,
      payload json NOT NULL,
      metadata json NOT NULL,
      sequence bigint NOT NULL,
      correlation_id char(36) NULL,
      causation_id char(36) NULL,
      tenant_id varchar(80) NULL,
      occurred_at datetime(6) NOT NULL,
      recorded_at datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
      PRIMARY KEY (id),
      UNIQUE KEY uk_events_event_id (event_id),
      UNIQUE KEY uk_events_aggregate_sequence (aggregate_type, aggregate_id, sequence),
      KEY idx_events_stream_id (stream, id),
      KEY idx_events_aggregate (aggregate_type, aggregate_id, sequence)
    ) ENGINE=InnoDB`,

    // Transactional Outbox. A aplicacao grava aqui primeiro, no mesmo banco da operacao.
    // O worker so publica no RabbitMQ depois que o registro foi persistido.
    `CREATE TABLE IF NOT EXISTS outbox_events (
      id bigint unsigned NOT NULL AUTO_INCREMENT,
      event_id char(36) NOT NULL,
      event_type varchar(160) NOT NULL,
      event_stream varchar(80) NOT NULL,
      routing_key varchar(160) NOT NULL,
      aggregate_type varchar(80) NOT NULL,
      aggregate_id varchar(120) NOT NULL,
      payload json NOT NULL,
      metadata json NOT NULL,
      published tinyint(1) NOT NULL DEFAULT 0,
      published_at datetime(6) NULL,
      attempts int NOT NULL DEFAULT 0,
      max_attempts int NOT NULL DEFAULT 5,
      last_error text NULL,
      occurred_at datetime(6) NOT NULL,
      locked_until datetime(6) NULL,
      PRIMARY KEY (id),
      UNIQUE KEY uk_outbox_event_id (event_id),
      KEY idx_outbox_unpublished (published, attempts, occurred_at)
    ) ENGINE=InnoDB`,

    // Inbox idempotente. O consumer RabbitMQ grava primeiro aqui e so depois processa.
    // `event_id` unico evita aplicar duas vezes a mesma mensagem em caso de redelivery.
    `CREATE TABLE IF NOT EXISTS inbox_events (
      id bigint unsigned NOT NULL AUTO_INCREMENT,
      event_id char(36) NOT NULL,
      event_type varchar(160) NOT NULL,
      event_stream varchar(80) NOT NULL,
      routing_key varchar(160) NOT NULL,
      aggregate_type varchar(80) NOT NULL,
      aggregate_id varchar(120) NOT NULL,
      payload json NOT NULL,
      metadata json NOT NULL,
      status enum('received','processed','failed') NOT NULL DEFAULT 'received',
      attempts int NOT NULL DEFAULT 0,
      last_error text NULL,
      consumed_at datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
      processed_at datetime(6) NULL,
      PRIMARY KEY (id),
      UNIQUE KEY uk_inbox_event_id (event_id),
      KEY idx_inbox_status (status, id)
    ) ENGINE=InnoDB`,

    // Projection/read model. Ela e derivada dos eventos e pode ser reconstruida por replay.
    `CREATE TABLE IF NOT EXISTS account_projections (
      aggregate_id varchar(120) NOT NULL,
      currency char(3) NOT NULL DEFAULT 'BRL',
      balance_minor bigint NOT NULL DEFAULT 0,
      event_count int NOT NULL DEFAULT 0,
      last_event_id char(36) NULL,
      last_replayed_at datetime(6) NULL,
      updated_at datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) ON UPDATE CURRENT_TIMESTAMP(6),
      PRIMARY KEY (aggregate_id)
    ) ENGINE=InnoDB`,

    // Ledger de idempotencia da projection. Separar esta tabela da projection deixa claro
    // que o mesmo evento nao deve alterar saldo duas vezes.
    `CREATE TABLE IF NOT EXISTS projection_applied_events (
      event_id char(36) NOT NULL,
      aggregate_id varchar(120) NOT NULL,
      applied_at datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
      PRIMARY KEY (event_id),
      KEY idx_applied_aggregate (aggregate_id)
    ) ENGINE=InnoDB`,

    // Historico de replays. Nao e obrigatorio para event sourcing, mas ajuda a UI a mostrar
    // quando o estado foi reidratado a partir do event store.
    `CREATE TABLE IF NOT EXISTS replay_runs (
      id bigint unsigned NOT NULL AUTO_INCREMENT,
      aggregate_id varchar(120) NOT NULL,
      events_replayed int NOT NULL,
      balance_minor bigint NOT NULL,
      hydrated_state json NOT NULL,
      created_at datetime(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
      PRIMARY KEY (id),
      KEY idx_replay_aggregate (aggregate_id, id)
    ) ENGINE=InnoDB`,
  ];

  for (const statement of statements) {
    await pool.query(statement);
  }
}

export async function appendLoglessEventStore(row) {
  // Esta funcao reproduz a decisao central do Synapse: antes de publicar no broker,
  // o evento entra no Event Store de forma idempotente e sequencial.
  const connection = await db().getConnection();
  try {
    await connection.beginTransaction();

    // Idempotencia por event_id. Se o outbox for reprocessado apos uma falha,
    // o mesmo evento nao entra duas vezes no store.
    const [existing] = await connection.query(
      'SELECT id FROM events WHERE event_id = ? LIMIT 1',
      [row.event_id],
    );
    if (existing.length > 0) {
      await connection.commit();
      return false;
    }

    // Garante que existe uma linha de sequencia para o agregado.
    // O ON DUPLICATE sem mudanca torna a operacao idempotente.
    await connection.query(
      `INSERT INTO aggregate_sequences (aggregate_type, aggregate_id, last_sequence)
       VALUES (?, ?, 0)
       ON DUPLICATE KEY UPDATE last_sequence = last_sequence`,
      [row.aggregate_type, row.aggregate_id],
    );

    // Lock pessimista: dois workers nao podem alocar a mesma sequence para o agregado.
    const [sequenceRows] = await connection.query(
      `SELECT last_sequence FROM aggregate_sequences
       WHERE aggregate_type = ? AND aggregate_id = ?
       FOR UPDATE`,
      [row.aggregate_type, row.aggregate_id],
    );

    const nextSequence = Number(sequenceRows[0].last_sequence) + 1;

    // Persiste a nova sequencia antes do insert do evento, dentro da mesma transacao.
    await connection.query(
      `UPDATE aggregate_sequences
       SET last_sequence = ?
       WHERE aggregate_type = ? AND aggregate_id = ?`,
      [nextSequence, row.aggregate_type, row.aggregate_id],
    );

    // Append-only: nunca atualizamos eventos antigos. Cada fato recebe payload, metadata,
    // correlation/causation e tenant para rastreabilidade.
    await connection.query(
      `INSERT INTO events (
        event_id, stream, aggregate_type, aggregate_id, event_type, schema_version,
        payload, metadata, sequence, correlation_id, causation_id, tenant_id,
        occurred_at, recorded_at
      ) VALUES (?, ?, ?, ?, ?, ?, CAST(? AS JSON), CAST(? AS JSON), ?, ?, ?, ?, ?, NOW(6))`,
      [
        row.event_id,
        row.event_stream,
        row.aggregate_type,
        row.aggregate_id,
        row.event_type,
        Number(row.metadata.schema_version || 1),
        JSON.stringify(row.payload),
        JSON.stringify(row.metadata),
        nextSequence,
        row.metadata.correlation_id || null,
        row.metadata.causation_id || null,
        row.metadata.tenant_id || null,
        row.occurred_at,
      ],
    );

    await connection.commit();
    return true;
  } catch (error) {
    await connection.rollback();
    // Duplicate entry tambem pode acontecer por corrida entre workers. Para a POC,
    // tratar como no-op ilustra appendIfAbsent do SDK.
    if (error.code === 'ER_DUP_ENTRY') return false;
    throw error;
  } finally {
    connection.release();
  }
}

export async function tableSnapshot() {
  // Snapshot otimizado para UI. Ele mostra as ultimas linhas de cada etapa do pipeline.
  const [outbox] = await db().query(
    `SELECT id, event_id, event_type, routing_key, aggregate_id, published,
            attempts, last_error, occurred_at, published_at
     FROM outbox_events ORDER BY id DESC LIMIT 20`,
  );
  const [inbox] = await db().query(
    `SELECT id, event_id, event_type, routing_key, aggregate_id, status,
            attempts, last_error, consumed_at, processed_at
     FROM inbox_events ORDER BY id DESC LIMIT 20`,
  );
  const [events] = await db().query(
    `SELECT id, event_id, event_type, stream, aggregate_id, sequence,
            occurred_at, recorded_at
     FROM events ORDER BY id DESC LIMIT 20`,
  );
  const [projections] = await db().query(
    `SELECT aggregate_id, currency, balance_minor, event_count, last_event_id,
            last_replayed_at, updated_at
     FROM account_projections ORDER BY updated_at DESC LIMIT 20`,
  );
  const [replays] = await db().query(
    `SELECT id, aggregate_id, events_replayed, balance_minor, hydrated_state, created_at
     FROM replay_runs ORDER BY id DESC LIMIT 10`,
  );
  const [[counts]] = await db().query(
    `SELECT
      (SELECT COUNT(*) FROM outbox_events WHERE published = 0) AS outbox_pending,
      (SELECT COUNT(*) FROM outbox_events WHERE published = 1) AS outbox_published,
      (SELECT COUNT(*) FROM inbox_events WHERE status = 'received') AS inbox_received,
      (SELECT COUNT(*) FROM inbox_events WHERE status = 'processed') AS inbox_processed,
      (SELECT COUNT(*) FROM events) AS event_store_total`,
  );

  return { outbox, inbox, events, projections, replays, counts };
}

function sleep(ms) {
  // Pequeno helper para retries de boot sem depender de biblioteca externa.
  return new Promise((resolve) => setTimeout(resolve, ms));
}
