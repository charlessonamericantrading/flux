/**
 * Lo que solo se ve cuando caduca `ack_wait` o se agota `max_deliver`, contra un nats-server REAL.
 *
 * Los plazos canónicos (30 s … 30 min) harían estas pruebas de media hora, así que este fichero —y solo él: cada fichero de
 * test es un proceso— acorta `CONSUMER_DEFAULTS` antes de conectar. Las reglas y el código son los mismos.
 */

import { afterEach, beforeEach, test } from "node:test";
import assert from "node:assert/strict";

import { connect as natsConnect, type NatsConnection } from "@nats-io/transport-node";
import { jetstreamManager, type JetStreamManager } from "@nats-io/jetstream";

import { connect, RetryableError, type ConnectOptions, type FluxBus } from "../../src/index.js";
import { CONSUMER_DEFAULTS } from "../../src/protocol.js";
import { describeBroker, dormir, esperarHasta, mensajesDe, startBroker, type Broker } from "./broker.js";

Object.assign(CONSUMER_DEFAULTS, { ackWaitMs: 1_000, maxDeliver: 3, backoffMs: [1_000, 1_000] });
const SUBJECT = "pedidos.pedido.v1.creado";

describeBroker("entrega con los plazos acortados", () => {
  let broker: Broker;
  let nc: NatsConnection;
  let jsm: JetStreamManager;
  const abiertos: FluxBus[] = [];
  const abrir = async (service: string, extra: Partial<ConnectOptions> = {}) => {
    const bus = await connect({ servers: broker.url, service, environment: "test", version: "1.0.0", schemaBaseUrl: "https://schemas.internal", ...extra });
    abiertos.push(bus);
    return bus;
  };

  // Un broker por prueba: borrar y recrear el mismo stream sin pausa devuelve a veces los mensajes viejos (A-279).
  beforeEach(async () => {
    broker = await startBroker(({ port, store }) => `listen: "127.0.0.1:${port}"\njetstream { store_dir: "${store}" }\n`);
    nc = await natsConnect({ servers: broker.url });
    jsm = await jetstreamManager(nc);
  });
  afterEach(async () => {
    await Promise.all(abiertos.splice(0).map((b) => b.close().catch(() => {})));
    await nc?.close();
    await broker?.stop();
  });

  test("un handler lento que nunca falla ejecuta cada evento UNA vez, también si se vuelve lento de golpe (A-264)", { timeout: 60_000 }, async () => {
    const productor = await abrir("pedidos-api");
    for (let i = 0; i < 60; i++) await productor.publish(SUBJECT, { i });
    const veces = new Map<number, number>();
    let intentoMayor = 0;
    let total = 0;
    const bus = await abrir("facturacion-api");
    await bus.subscribe<{ i: number }>(SUBJECT, async (e, ctx) => {
      veces.set(e.data.i, (veces.get(e.data.i) ?? 0) + 1);
      intentoMayor = Math.max(intentoMayor, ctx.attempt);
      // Los 20 primeros, rápidos: el SDK pide lotes grandes. Los demás, lentos: 40 × 100 ms son 4 plazos de ack_wait.
      if (++total > 20) await dormir(100);
    });
    assert.ok(await esperarHasta(() => veces.size === 60, 20_000));
    await dormir(1_500);
    assert.equal([...veces.values()].reduce((a, b) => a + b, 0), 60, "ejecuciones para 60 eventos");
    assert.equal(intentoMayor, 1, "un primer intento real no debe llegar como el segundo");
  });

  test("la DLQ no contesta en la ÚLTIMA entrega: el evento acaba en ella cuando vuelve (A-268)", { timeout: 60_000 }, async () => {
    const l: string[] = [];
    const bus = await abrir("facturacion-api", { logger: { warn: () => {}, error: (m: string) => void l.push(m) } });
    const intentos: number[] = [];
    await bus.subscribe(SUBJECT, async (_e, ctx) => {
      intentos.push(ctx.attempt);
      if (ctx.attempt === 2) await jsm.streams.delete("DLQ_PEDIDOS");
      throw new RetryableError("dependencia caída", { code: "HTTP_503" });
    });
    const e = await bus.publish(SUBJECT, { i: 1 });
    assert.ok(await esperarHasta(() => l.some((m) => /ÚLTIMA entrega/.test(m)), 15_000), `el log debe decir la verdad: ${l.join(" | ")}`);
    await dormir(2_500); // varios ack_wait: sin WIP, el broker ya lo habría abandonado
    await jsm.streams.add({ name: "DLQ_PEDIDOS", subjects: ["dlq.pedidos.>"] });
    assert.ok(
      await esperarHasta(async () => (await jsm.streams.info("DLQ_PEDIDOS")).state.messages === 1, 12_000),
      "el evento desapareció: ni en la DLQ ni pendiente",
    );
    const [muerto] = await mensajesDe(jsm, "DLQ_PEDIDOS");
    assert.deepEqual([muerto.id, muerto.dlqreason, muerto.dlqattempts], [e.id, "retryable", 3]);
    assert.deepEqual(intentos, [1, 2, 3], "se insiste con la DLQ, no con el handler");
  });
});
