import amqp from 'amqplib';

// Este arquivo encapsula o transporte AMQP.
// O objetivo didatico e mostrar a mesma decisao de topologia do Synapse:
// exchange topic `cambioreal.events`, routing keys por dominio e fila propria do consumer.

// URL do RabbitMQ. No Docker Compose aponta para o service `rabbitmq`.
// Fora do compose, a porta publicada e 5689.
const url = process.env.RABBITMQ_URL || 'amqp://synapse_poc:synapse_poc@127.0.0.1:5689/%2f';

// Exchange canonico usado pelo Synapse/Event Engine.
// A POC usa um broker proprio, mas preserva o nome para compatibilidade conceitual.
const exchange = process.env.SYNAPSE_EXCHANGE || 'cambioreal.events';

// Fila propria da POC. Nao e `sample`; `sample.#` e o binding/routing pattern.
const queue = process.env.SYNAPSE_QUEUE || 'synapse.poc.events';

// Binding topic: a fila recebe qualquer evento cujo routing key comece com sample.
const binding = process.env.SYNAPSE_BINDING || 'sample.#';

// Conexao e canais ficam em memoria porque a app e um processo long-running.
let connection;
let publishChannel;
let consumeChannel;

export async function connectRabbit({ onMessage, onLog }) {
  // RabbitMQ tambem pode demorar para aceitar conexoes apos o container ficar healthy.
  // O retry deixa o sample iniciar de forma previsivel.
  for (let attempt = 1; attempt <= 30; attempt++) {
    try {
      connection = await amqp.connect(url);

      // Canal separado para publish evita misturar backpressure de consumo e publicacao.
      publishChannel = await connection.createChannel();

      // Canal separado para consume permite prefetch e ack/nack independentes.
      consumeChannel = await connection.createChannel();

      // Exchange topic: roteamento flexivel por routing key, igual ao desenho do Synapse.
      await publishChannel.assertExchange(exchange, 'topic', { durable: true });
      await consumeChannel.assertExchange(exchange, 'topic', { durable: true });

      // Dead-letter exchange demonstrativo. Mensagens rejeitadas sem requeue vao para DLQ.
      await consumeChannel.assertExchange(`${exchange}.dlx`, 'topic', { durable: true });

      // Fila durable para sobreviver a restart do broker.
      // A DLX mostra onde mensagens com erro iriam parar em um consumer real.
      await consumeChannel.assertQueue(queue, {
        durable: true,
        arguments: {
          'x-dead-letter-exchange': `${exchange}.dlx`,
          'x-dead-letter-routing-key': `${queue}.dlq`,
        },
      });

      // Liga a fila ao exchange por pattern, nao por evento unico.
      await consumeChannel.bindQueue(queue, exchange, binding);

      // Limita mensagens simultaneas nao ackadas. Valor 5 e suficiente para demo visual.
      await consumeChannel.prefetch(5);

      await consumeChannel.consume(queue, async (msg) => {
        if (!msg) return;
        try {
          // O corpo publicado e JSON no formato EventEnvelope.
          const body = JSON.parse(msg.content.toString('utf8'));

          // Entrega para a camada de aplicacao persistir no inbox.
          await onMessage(body, {
            routingKey: msg.fields.routingKey,
            messageId: msg.properties.messageId,
            headers: msg.properties.headers || {},
          });

          // Ack so depois de gravar inbox. Assim uma falha antes disso causa redelivery.
          consumeChannel.ack(msg);
        } catch (error) {
          onLog?.('consumer-error', error.message);

          // nack sem requeue envia para DLQ. Para uma POC visual isso evidencia falha
          // imediatamente; em producao poderia haver retry/backoff antes da DLQ.
          consumeChannel.nack(msg, false, false);
        }
      });

      onLog?.('rabbitmq-ready', `${exchange} -> ${queue} (${binding})`);
      return;
    } catch (error) {
      onLog?.('rabbitmq-wait', error.message);
      await sleep(1000);
    }
  }

  throw new Error('RabbitMQ connection failed after 30 attempts');
}

export async function publishEnvelope(envelope) {
  if (!publishChannel) throw new Error('RabbitMQ publish channel is not ready');

  publishChannel.publish(
    exchange,

    // Routing key vem do evento. O exchange decide quais filas recebem.
    envelope.routing_key,

    // Corpo completo do evento, espelhando EventEnvelope do Synapse.
    Buffer.from(JSON.stringify(envelope)),
    {
      // Persistente: RabbitMQ grava em disco quando a fila/exchange tambem sao durable.
      persistent: true,

      // Content type explicito ajuda ferramentas e consumers genericos.
      contentType: 'application/json',

      // messageId = event_id para correlacionar RabbitMQ com outbox/inbox/event store.
      messageId: envelope.event_id,

      // Timestamp AMQP em segundos.
      timestamp: Math.floor(Date.now() / 1000),

      // Identifica o publicador nas propriedades AMQP.
      appId: 'synapse-event-flow-poc',

      // Headers duplicam metadados essenciais para observabilidade e filtros futuros.
      headers: {
        event_type: envelope.event_type,
        event_type_name: envelope.event_type_name,
        event_name: envelope.event_name,
        schema_version: envelope.schema_version,
        correlation_id: envelope.correlation_id,
        causation_id: envelope.causation_id,
        tenant_id: envelope.tenant_id,
      },
    },
  );
}

export function rabbitTopology() {
  // Exposto para a UI mostrar exatamente qual exchange, fila e binding estao ativos.
  return { exchange, queue, binding };
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
