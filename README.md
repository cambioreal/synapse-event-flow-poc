# Synapse Event Flow POC

Standalone sample for the Synapse/Event Engine runtime contract.

It intentionally keeps the main SDK untouched and demonstrates the same moving
parts used by `CambioReal\EventEngine`:

- `outbox_events`: transactional outbox rows created by the app.
- `events`: append-only event store with per-aggregate sequence.
- RabbitMQ topic exchange `cambioreal.events`.
- Dedicated queue `synapse.poc.events` bound to `sample.#`.
- `inbox_events`: idempotent consumer inbox.
- `account_projections`: consolidated read model.
- `replay_runs`: event-sourced hydrate/replay result from `events`.

## Run

```bash
cd samples/synapse-event-flow-poc
docker compose up --build
```

Open:

- App: http://localhost:3100
- LAN app access from another computer: `http://<host-lan-ip>:3100`
- RabbitMQ management: http://localhost:15689 (`synapse_poc` / `synapse_poc`)
- MySQL: `127.0.0.1:3319`, database/user/password `synapse_poc`

On the current host, `hostname -I` reported `192.168.5.81`, so the LAN URL is normally:

```text
http://192.168.5.81:3100
```

## Flow

1. Click `Abrir`, `Depositar`, or `Sacar`.
2. The app inserts an event in `outbox_events`.
3. The outbox worker appends the same event to `events` and publishes the
   Synapse-compatible envelope to RabbitMQ.
4. The RabbitMQ consumer inserts the message into `inbox_events`.
5. The inbox processor applies the event to `account_projections`.
6. `Replay` hydrates account state from the append-only `events` table.

The worker loop runs every second. The manual `Publicar outbox` and
`Processar inbox` buttons are there to make each phase visible.

## Synapse contract used

The published body mirrors `CambioReal\EventEngine\Bus\EventEnvelope`:

```json
{
  "event_id": "...",
  "event_type": "sample.money.deposited",
  "event_type_name": "sample.money.deposited",
  "event_stream": "sample",
  "routing_key": "sample.money.deposited",
  "aggregate_type": "Account",
  "aggregate_id": "acct-demo-001",
  "schema_version": 1,
  "correlation_id": "...",
  "tenant_id": "poc-tenant",
  "payload": { "amount_minor": 12550, "currency": "BRL" },
  "metadata": {
    "source": "samples/synapse-event-flow-poc",
    "synapse_contract": "CambioReal\\EventEngine\\Bus\\EventEnvelope"
  }
}
```

This makes the POC compatible with the same exchange/routing-key model used by
the SDK without requiring a Laravel application around the sample.
